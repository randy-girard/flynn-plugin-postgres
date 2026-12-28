package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/randy-girard/flynn-plugin-postgres"
	ct "github.com/randy-girard/flynn/controller/types"
	discoverd "github.com/randy-girard/flynn/discoverd/client"
	"github.com/randy-girard/flynn/pkg/pluginkit"
)

const autoFailoverGrace = 30 * time.Second
const autoFailoverTick = 5 * time.Second

func runningAppHost(c interface {
	JobList(string) ([]*ct.Job, error)
}, app string) (string, error) {
	if c == nil || strings.TrimSpace(app) == "" {
		return "", nil
	}
	jobs, err := c.JobList(app)
	if err != nil {
		return "", err
	}
	for _, j := range jobs {
		if j == nil || strings.TrimSpace(j.HostID) == "" {
			continue
		}
		switch j.State {
		case ct.JobStateUp, ct.JobStateStarting, ct.JobStatePending:
			return j.HostID, nil
		}
	}
	return "", nil
}

func clusterHasOtherHost(c interface {
	JobListActive() ([]*ct.Job, error)
}, avoid string) bool {
	if c == nil {
		return false
	}
	jobs, err := c.JobListActive()
	if err != nil {
		return false
	}
	for _, j := range jobs {
		if j != nil && j.HostID != "" && j.HostID != avoid {
			return true
		}
	}
	return false
}

func appJobRunning(c interface {
	JobList(string) ([]*ct.Job, error)
}, app string) bool {
	host, err := runningAppHost(c, app)
	return err == nil && host != ""
}

func (h *handler) fenceIsolatedApp(app string) error {
	if h == nil || strings.TrimSpace(app) == "" {
		return nil
	}
	return fenceRunningApp(h, app)
}

// fenceRunningApp scales the release that is actually running to 0 and waits
// until that job is gone. A list or scale error refuses promotion.
func fenceRunningApp(h *handler, app string) error {
	ids, err := h.releasesInUse(app)
	if err != nil {
		return err
	}
	if len(ids) == 0 {
		rel, err := h.releaseOf(app)
		if err != nil {
			return err
		}
		if rel != nil && rel.ID != "" {
			ids[rel.ID] = struct{}{}
		}
	}
	timeout := 60 * time.Second
	for id := range ids {
		if err := h.scaleTo(app, id, ct.ScaleOptions{
			Processes: map[string]int{postgres.ProcessName: 0},
			Timeout:   &timeout,
		}); err != nil {
			return err
		}
	}
	// The scheduler ends a job without a host too, and says so a moment later. Before that
	// it can start when its host is back.
	for deadline := time.Now().Add(unplacedStopWait); ; time.Sleep(unplacedStopPoll) {
		jobs, err := h.listAppJobs(app)
		if err != nil {
			return err
		}
		if !slices.ContainsFunc(jobs, pluginkit.JobCanRun) {
			return nil
		}
		if occupied(jobs) || time.Now().After(deadline) {
			return fmt.Errorf("primary %s did not stop", app)
		}
	}
}

// unplacedStopWait is how long a fence waits for the end of a job that has no host, and
// unplacedStopPoll how often it asks.
var unplacedStopWait, unplacedStopPoll = 15 * time.Second, time.Second

// releasesInUse are the releases of app that have a postgres job, or whose
// formation asks for one. When its host is lost a job does not run, but the
// scheduler starts it again as soon as the host is back. A job also stays on
// an older release when its app's release is stamped without a restart.
func (h *handler) releasesInUse(app string) (map[string]struct{}, error) {
	jobs, err := h.listAppJobs(app)
	if err != nil {
		return nil, err
	}
	ids := map[string]struct{}{}
	for _, j := range jobs {
		if pluginkit.JobCanRun(j) && strings.TrimSpace(j.ReleaseID) != "" {
			ids[j.ReleaseID] = struct{}{}
		}
	}
	formations, err := h.listFormations(app)
	if err != nil {
		return nil, fmt.Errorf("list the formations of %s: %w", app, err)
	}
	for _, f := range formations {
		if f != nil && f.Processes[postgres.ProcessName] > 0 {
			ids[f.ReleaseID] = struct{}{}
		}
	}
	return ids, nil
}

func (h *handler) listFormations(app string) ([]*ct.Formation, error) {
	if h.formations != nil {
		return h.formations(app)
	}
	if h.client == nil {
		return nil, nil
	}
	return h.client.FormationList(app)
}

func (h *handler) listAppJobs(app string) ([]*ct.Job, error) {
	if h != nil && h.jobs != nil {
		return h.jobs(app)
	}
	if h == nil || h.client == nil {
		return nil, fmt.Errorf("missing controller")
	}
	return h.client.JobList(app)
}

func (h *handler) releaseOf(app string) (*ct.Release, error) {
	if h != nil && h.getRelease != nil {
		return h.getRelease(app)
	}
	if h == nil || h.client == nil {
		return nil, fmt.Errorf("missing controller")
	}
	return h.client.GetAppRelease(app)
}

func (h *handler) scaleTo(app, release string, opts ct.ScaleOptions) error {
	if h != nil && h.scaleRelease != nil {
		return h.scaleRelease(app, release, opts)
	}
	if h == nil || h.client == nil {
		return fmt.Errorf("missing controller")
	}
	return h.client.ScaleAppRelease(app, release, opts)
}

// primaryObservedDown is true only when a successful job list shows no job on any
// host. A list error is not "down". The scheduler can still have a job that waits for a
// lost host.
func primaryObservedDown(h *handler, app string) (down, known bool) {
	jobs, err := h.listAppJobs(app)
	if err != nil {
		return false, false
	}
	return !occupied(jobs), true
}

// occupied is whether a job of jobs runs on a host, or is about to start or to stop there.
func occupied(jobs []*ct.Job) bool { return slices.ContainsFunc(jobs, pluginkit.JobRuns) }

const failoverServiceName = "postgres-failover"

var (
	readReplicaRecovery  = queryFollowerReplay
	readPrimaryWAL       = queryWalBytes
	readBasebackupActive = basebackupActive
)

func (h *handler) startFailoverWatch() {
	if h == nil || h.client == nil || h.store == nil {
		return
	}
	// Both tick at the same time, so the watch can take the jobs that the sample lists.
	ticker := time.NewTicker(autoFailoverTick)
	go h.samplePrimaries(context.Background(), autoFailoverTick)
	go h.failoverLeaseLoop(ticker.C)
}

// failoverTerm is the time in which this process has the failover lease. down
// is what it saw in that time: a new term waits a full grace period that it
// observed itself before promoting. ctx ends with the term, and so do the
// tasks that have it.
type failoverTerm struct {
	ctx  context.Context
	end  context.CancelFunc
	down *failoverDowntime
}

func newFailoverTerm() *failoverTerm {
	ctx, end := context.WithCancel(context.Background())
	return &failoverTerm{ctx: ctx, end: end, down: newFailoverDowntime()}
}

func (h *handler) failoverLeaseLoop(ticks <-chan time.Time) {
	port := os.Getenv("PORT")
	if port == "" {
		port = "3000"
	}
	for {
		dc := postgres.NewDiscoverdClient()
		hb, err := dc.AddServiceAndRegister(failoverServiceName, ":"+port)
		if err != nil {
			if h.log != nil {
				h.log.Error("postgres failover lease", "err", err)
			}
			time.Sleep(time.Second)
			continue
		}
		leaders := make(chan *discoverd.Instance)
		stream, err := dc.Service(failoverServiceName).Leaders(leaders)
		if err != nil {
			_ = hb.Close()
			time.Sleep(time.Second)
			continue
		}
		h.watchFailoverLease(hb.Addr(), leaders, ticks)
		_ = hb.Close()
		if stream != nil {
			_ = stream.Close()
		}
		time.Sleep(time.Second)
	}
}

// watchFailoverLease starts the ticks and follows the lease until the leader
// stream ends. It waits for nothing else, so a lost lease ends the running
// tasks at once.
func (h *handler) watchFailoverLease(self string, leaders <-chan *discoverd.Instance, ticks <-chan time.Time) {
	var term *failoverTerm
	defer func() {
		if term != nil {
			term.end()
		}
	}()
	for {
		select {
		case inst, ok := <-leaders:
			if !ok {
				return
			}
			switch {
			case inst == nil:
			case inst.Addr != self:
				if term != nil {
					term.end()
					term = nil
				}
			case term == nil:
				term = newFailoverTerm()
			default:
				// Still this process, but another one may have been in between.
				term.down.reset()
			}
		case <-ticks:
			h.startFailoverTick(term)
		}
	}
}

// reapEvery is how often the lease holder looks for instances that nothing
// uses.
const reapEvery = time.Minute

// startFailoverWork starts what the lease holder does in a tick. A primary with
// its failover target is one task, and so is each other follower: a slow one
// does not keep the watch from seeing that another primary is gone.
func (h *handler) startFailoverWork(term *failoverTerm, apps []*ct.App) {
	h.startSettling(term, apps)
	h.work.start(term.ctx, h.checks, []string{"cut off"}, func(*workTask) { h.tendCutOff(apps) })
	mode, err := h.currentAvailability()
	if err != nil {
		if term.down.waits.Say("", "", h.now()) {
			h.logFailover("no failover target was looked at for over a minute: the availability mode cannot be read", "err", err)
		}
		return
	}
	term.down.waits.Over("")
	system := mode == postgres.AvailabilitySystem
	h.work.start(term.ctx, h.checks, []string{"synchronous"}, func(*workTask) { h.tendSync(apps, system) })
	type failoverGroup struct {
		names   []string
		targets []*postgres.Instance
		needs   *postgres.Instance
	}
	groups, target, notes := map[string]*failoverGroup{}, map[string]bool{}, followerNotes(apps)
	group := func(ref string) *failoverGroup {
		if leader := h.store.Known(ref); leader != nil {
			ref = leader.App
		}
		if groups[ref] == nil {
			groups[ref] = &failoverGroup{names: []string{ref}}
		}
		return groups[ref]
	}
	targets := h.store.PlatformReplicas()
	if !system {
		targets = h.store.AutoFailoverFollowers()
		for _, primary := range h.store.NeedsReplica() {
			group(primary.ID).needs = primary
		}
	}
	for _, fol := range targets {
		if fol == nil || fol.PlatformReplica != system {
			continue
		}
		g := group(fol.LeaderID)
		g.names, g.targets = append(g.names, fol.App), append(g.targets, fol)
		target[fol.App] = true
	}
	for _, g := range groups {
		h.work.start(term.ctx, h.checks, g.names, func(t *workTask) {
			for _, fol := range g.targets {
				h.considerFailover(t, term.down, fol)
			}
			if g.needs != nil {
				_ = h.ensureAutoFailoverReplica(t, g.needs)
			}
			for _, fol := range g.targets {
				// One on the host of the lost primary would hold up the next look.
				if !term.down.down(fol.ID) {
					h.replaceIfBroken(t, fol, notes[fol.App])
				}
			}
		})
	}
	if system {
		h.startMissingPlatformReplicas(term)
	}
	h.startFollowerChecks(term, target, notes)
	// A new copy is in no resource until it has caught up, and the reaper would
	// take it for one that nothing uses.
	if len(h.copies) == 0 && h.due(&h.lastReap, reapEvery) {
		h.work.start(term.ctx, h.checks, []string{"reap"}, h.reapOrphanInstances)
	}
	if h.due(&h.lastFence, reapEvery) {
		h.work.start(term.ctx, h.checks, []string{"fence"}, h.fenceRetired)
	}
	h.work.start(term.ctx, h.checks, []string{"left apps"}, h.moveLeftApps)
	h.work.start(term.ctx, h.checks, []string{"logins"}, func(*workTask) { h.tendLogins(apps) })
}

// startFollowerChecks replaces the followers that left recovery. The failover
// targets are checked with their primary.
func (h *handler) startFollowerChecks(term *failoverTerm, target map[string]bool, notes map[string]followerNote) {
	for _, fol := range h.store.All() {
		if fol != nil && fol.Role == postgres.RoleFollower && !target[fol.App] {
			h.work.start(term.ctx, h.checks, []string{fol.App}, func(t *workTask) {
				h.replaceIfBroken(t, fol, notes[fol.App])
			})
		}
	}
}

// due tells whether every has passed since at, and sets at.
func (h *handler) due(at *atomic.Int64, every time.Duration) bool {
	last, now := at.Load(), h.now().UnixNano()
	return now-last >= int64(every) && at.CompareAndSwap(last, now)
}

// fenceRetired stops every retired primary that still runs or whose formation
// asks for a job. A failover used to scale only the current release to 0, so an
// older one could start a second primary when its host came back (NEW-130).
func (h *handler) fenceRetired(t *workTask) {
	if h.client == nil {
		return
	}
	all, err := h.liveInstances()
	if err != nil {
		h.logFailover("list the retired primaries", "err", err)
		return
	}
	for _, l := range all {
		if l.Role != postgres.RoleDeposed {
			continue
		}
		ids, err := h.releasesInUse(l.App)
		if err == nil && len(ids) > 0 {
			err = h.fenceOneRetired(t, l.Instance)
		}
		if err != nil {
			h.logFailover("stop a retired primary", "app", l.App, "err", err)
		}
	}
}

func (h *handler) fenceOneRetired(t *workTask, inst *postgres.Instance) error {
	check, release, err := h.claimRemoval(inst) // also refuses while a switch is stored
	if err != nil {
		return err
	}
	defer release()
	// A promote that was undone since the list was read made it the primary
	// again.
	rel, err := h.instanceRelease(inst)
	if err != nil || !strings.EqualFold(strings.TrimSpace(rel.Env["FLYNN_POSTGRES_ROLE"]), string(postgres.RoleDeposed)) {
		return err
	}
	if err := errors.Join(check(), t.mayChange()); err != nil {
		return err
	}
	if err := h.fenceIsolatedApp(inst.App); err != nil {
		return err
	}
	h.logFailover("stopped a retired primary that could start again", "app", inst.App)
	return nil
}

// retargetFollowerJobs restamps each user follower of primary and restarts
// its job when the release changed, or when an earlier try left it without a
// job on that release. One that had more than primary (noteHadMore, in note) does not start. The
// error is errNotMarked when the release of such a one does not say so.
func (h *handler) retargetFollowerJobs(primary *postgres.Instance, note map[string]string) error {
	if h == nil || h.store == nil || primary == nil {
		return nil
	}
	var errs []string
	marked := true
	for _, fol := range h.userFollowers(primary) {
		if err := h.retargetFollowerJob(fol, note[noteHadMorePrefix+fol.App]); err != nil && !isNotFound(err) {
			errs = append(errs, fol.App+": "+err.Error())
			marked = marked && !errors.Is(err, errNotMarked)
			if h.log != nil {
				h.log.Error("retarget follower", "app", fol.App, "err", err)
			}
		}
	}
	if len(errs) == 0 {
		return nil
	}
	err := errors.New(strings.Join(errs, "; "))
	if !marked {
		return notMarked{err}
	}
	return err
}

// userFollowers are the followers of primary without the replica of the platform.
func (h *handler) userFollowers(primary *postgres.Instance) []*postgres.Instance {
	var all []*postgres.Instance
	for _, id := range primary.Followers {
		if fol, err := h.store.Get(id); err == nil && fol.Role == postgres.RoleFollower && !fol.PlatformReplica {
			all = append(all, fol)
		}
	}
	return all
}

// retargetFollowerJob is retargetFollowerJobs for fol. hadMore goes into its release as
// EnvHadMore. Once it had more it has data of its own, whatever its next primaries have.
func (h *handler) retargetFollowerJob(fol *postgres.Instance, hadMore string) error {
	if h.client == nil {
		return nil
	}
	before, err := h.releaseOf(fol.App)
	next := *fol
	if err == nil && before != nil {
		next.HadMore = firstNonEmptyLocal(hadMore, before.Env[postgres.EnvHadMore])
		if old := before.Env[postgres.EnvHadMore]; old != "" && strings.HasSuffix(hadMore, " 0") {
			next.HadMore = old // no answer now, but what it had more is known
		}
		err = h.stampIsolatedRole(&next)
	}
	if err != nil && hadMore != "" && !isNotFound(err) {
		return notMarked{err}
	}
	if err != nil || before == nil {
		return err
	}
	if why, err := h.ownData(fol); err != nil {
		return err
	} else if why != "" && !h.lostItsHost(fol, firstNonEmptyLocal(hadMore, next.HadMore)) {
		h.logFailover("follower not restarted for its new primary", "app", fol.App, "reason", why)
		return nil
	}
	after, err := h.releaseOf(fol.App)
	if err != nil || after == nil {
		return err
	}
	if after.ID == before.ID {
		jobs, err := h.listAppJobs(fol.App)
		if err != nil {
			return err
		}
		if slices.ContainsFunc(jobs, func(j *ct.Job) bool {
			return pluginkit.JobCanRun(j) && j.ReleaseID == after.ID
		}) {
			return nil
		}
	}
	if err := h.fenceIsolatedApp(fol.App); err != nil {
		return err
	}
	return h.scaleTo(fol.App, after.ID, instanceScaleOptions())
}

// lostItsHost tells whether fol, with hadMore in its release, gave no answer at the promote and no
// job of it is up. The scheduler starts it on another host, with an empty volume. On its old
// release it would wait there for the old primary for ever.
func (h *handler) lostItsHost(fol *postgres.Instance, hadMore string) bool {
	if !strings.HasSuffix(hadMore, " 0") {
		return false
	}
	noted, err := h.noted(fol)
	if err != nil || noted {
		return false
	}
	jobs, err := h.listAppJobs(fol.App)
	return err == nil && upRelease(jobs) == ""
}

func (h *handler) rejectPlatformReplicaControl(id string) error {
	if h == nil || h.store == nil {
		return nil
	}
	inst, err := h.store.Get(id)
	if err != nil || inst == nil || !inst.PlatformReplica {
		return nil
	}
	return platformReplicaError(inst)
}

var errPlatformReplica = errors.New("the platform replica is managed by the cluster")

// platformReplicaError is errPlatformReplica with what a cluster admin can do when the watch
// does not promote fol.
func platformReplicaError(fol *postgres.Instance) error {
	return fmt.Errorf("%w. When its primary is lost for good and the plugin does not promote it, run %s", errPlatformReplica, forcedPromote(fol))
}

// adminPromote is a promote of app with --force for a cluster admin. The job of an app may name
// only an instance that the app has a resource of (pluginJobAllowed).
func adminPromote(app string) string {
	return "flynn -a postgres-plugin run /bin/flynn-postgres-api task promote " + app + " --force"
}

// forcedPromote is the promote of fol with --force. The replica of the platform is no resource.
func forcedPromote(fol *postgres.Instance) string {
	if fol.PlatformReplica {
		return adminPromote(fol.App) + " (by a cluster admin)"
	}
	return "pg:promote --force " + fol.App
}

func (h *handler) currentAvailability() (string, error) {
	if h != nil && h.availability != nil {
		return h.availability()
	}
	return fetchPostgresAvailability()
}

func (h *handler) startMissingPlatformReplicas(term *failoverTerm) {
	var ids []string
	for _, primary := range h.store.MissingPlatformReplica() {
		if primary == nil {
			continue
		}
		ids = append(ids, firstNonEmptyLocal(primary.ID, primary.App))
	}
	for _, id := range postgres.BatchIDs(ids, postgres.PlatformReplicaBatch) {
		primary := h.store.Known(id)
		if primary == nil {
			continue
		}
		h.work.start(term.ctx, h.checks, []string{primary.App}, func(t *workTask) {
			if h.upgradeInProgress(primary.ID) || h.upgradeInProgress(primary.App) {
				return
			}
			host, _ := runningAppHost(h.client, primary.App)
			if host == "" || !h.otherHostFits(host, &postgres.Instance{Runtime: primary.Runtime}, primary) {
				_ = h.store.SetReplicaPending(primary.ID, true)
				return
			}
			if err := h.createPlatformReplica(t, primary); err != nil {
				_ = h.store.SetReplicaPending(primary.ID, true)
				if h.log != nil {
					h.log.Error("platform replica", "primary", primary.App, "err", err)
				}
			}
		})
	}
}

func (h *handler) createPlatformReplica(t *workTask, primary *postgres.Instance) error {
	if h == nil || h.store == nil || primary == nil {
		return nil
	}
	if err := t.moveTo(h.copies); err != nil {
		return err
	}
	inst, _, err := h.store.ProvisionTrusted(postgres.ProvisionRequest{
		Starting:        true,
		Tenant:          firstNonEmptyLocal(primary.Tenant, primary.App),
		Follow:          firstNonEmptyLocal(primary.ID, primary.App),
		Runtime:         primary.Runtime,
		PlatformReplica: true,
	})
	if err != nil {
		return err
	}
	if err := h.startInstance(inst); err != nil {
		h.store.Forget(inst.ID)
		return err
	}
	h.clearReplicaPending(primary.ID)
	return nil
}

// otherHostFits is whether a host other than avoid has room for a replica of leader
// that inst describes.
func (h *handler) otherHostFits(avoid string, inst, leader *postgres.Instance) bool {
	hosts, err := h.currentHostFits()
	if err != nil {
		return false
	}
	mem, disk := h.replicaNeed(inst, leader)
	_, ok := postgres.OtherHostCanTake(hosts, avoid, mem, disk)
	return ok
}

// currentHostFits reuses one host-fit read for hostFitTTL. An error is
// never cached, and the cache is shared by request handlers and the watch
// under hostFitMu (DATA-25).
func (h *handler) currentHostFits() ([]postgres.HostFit, error) {
	if h == nil {
		return nil, fmt.Errorf("missing handler")
	}
	h.hostFitMu.Lock()
	defer h.hostFitMu.Unlock()
	now := h.now()
	if !h.hostFitAt.IsZero() && now.Sub(h.hostFitAt) < hostFitTTL && !now.Before(h.hostFitAt) {
		return h.hostFit, nil
	}
	var hosts []postgres.HostFit
	var err error
	if h.hostFits != nil {
		hosts, err = h.hostFits()
	} else {
		hosts, err = h.loadHostFits()
	}
	if err != nil {
		h.hostFit, h.hostFitAt = nil, time.Time{}
		return nil, err
	}
	h.hostFit, h.hostFitAt = hosts, now
	return hosts, nil
}

func (h *handler) ensureAutoFailoverReplica(t *workTask, primary *postgres.Instance) error {
	if h == nil || h.store == nil || primary == nil {
		return nil
	}
	primary, err := h.store.Get(firstNonEmptyLocal(primary.ID, primary.App))
	if err != nil || primary == nil {
		return err
	}
	// One process at a time (DATA-168): a promote runs in the one that was asked, and the watch in the
	// other one looks for the same primary. Each of them would make a replica.
	if h.locks != nil {
		lock, err := h.locks.Acquire("replica/" + primary.App)
		if errors.Is(err, pluginkit.ErrLocked) {
			return nil
		}
		if err != nil {
			return err
		}
		defer lock.Release()
	}
	// A second API worker has an empty store after plugin:update or a host
	// restart. Adopt the follower apps that already exist before provisioning
	// another one.
	h.adoptLiveFollowers(primary)
	if h.upgradeInProgress(primary.ID) || h.upgradeInProgress(primary.App) {
		return nil
	}
	if fol := autoFailoverFollowerOf(h, primary); fol != nil {
		if skip := h.skipFollowerReplace(fol); skip != "" {
			if h.followerStreaming(fol) {
				h.clearReplicaPending(primary.ID)
			}
			return nil
		}
		if h.followerStreaming(fol) {
			h.clearReplicaPending(primary.ID)
			return nil
		}
		recovering, _, ok := queryFollowerReplay(fol.MaintenanceURL())
		if ok && !recovering { // replaceIfBroken replaces one that is cut off.
			return h.recreateFollower(t, fol, primary)
		}
		return nil
	}
	// The other API process, or a user destroying the replacement replica
	// (DATA-56), may have cleared the need already: the release decides.
	if !h.releaseWantsReplica(primary) {
		_ = h.store.SetReplicaPending(primary.ID, false)
		return nil
	}
	// A user follower still starts when no other host can take the volume.
	// autoFailoverPlacementTags then omits flynn-avoid-host-ids.
	tenant := h.replicaOwner(primary)
	if err := t.moveTo(h.copies); err != nil {
		return err
	}
	_, err = h.provisionFollow(tenant, tenant, firstNonEmptyLocal(primary.App, primary.ID), primary.Runtime, true)
	if err != nil {
		_ = h.store.SetReplicaPending(primary.ID, true)
		return err
	}
	if err := t.mayChange(); err != nil {
		// The next lease holder finds the replica and clears it.
		return err
	}
	h.clearReplicaPending(primary.ID)
	return nil
}

// releaseWantsReplica is the primary's release FLYNN_POSTGRES_REPLICA_PENDING.
// Without a controller (tests) the store's flag stands.
func (h *handler) releaseWantsReplica(primary *postgres.Instance) bool {
	if h == nil || h.client == nil || primary == nil || !postgres.IsolatedInstanceApp(primary.App) {
		return true
	}
	rel, err := h.client.GetAppRelease(primary.App)
	if err != nil || rel == nil {
		return false
	}
	return releaseReplicaPending(rel)
}

func releaseReplicaPending(rel *ct.Release) bool {
	return strings.EqualFold(strings.TrimSpace(rel.Env["FLYNN_POSTGRES_REPLICA_PENDING"]), "true")
}

// clearReplicaPending records in the store and the primary's release that it
// no longer needs a replacement replica, so neither API process makes one.
func (h *handler) clearReplicaPending(id string) {
	if h == nil || h.store == nil {
		return
	}
	_ = h.store.SetReplicaPending(id, false)
	if inst, err := h.store.Get(id); err == nil && inst != nil && inst.Role == postgres.RolePrimary {
		_ = h.stampIsolatedRole(inst)
	}
}

// replicaOwner is the tenant app that owns a replacement replica: the
// primary's tenant, else the owner of its controller resource. A primary
// loaded from its release has no tenant, and the instance app must never own
// the replica (DATA-56: the tenant could not destroy it).
func (h *handler) replicaOwner(primary *postgres.Instance) string {
	if primary == nil {
		return ""
	}
	if t := strings.TrimSpace(primary.Tenant); t != "" && !postgres.IsolatedInstanceApp(t) {
		return t
	}
	if r := h.findControllerResource(primary.ID, primary.App); r != nil {
		if owner := strings.TrimSpace(r.OwnerApp); owner != "" {
			return owner
		}
		if n := len(r.Apps); n > 0 {
			return r.Apps[n-1]
		}
	}
	return firstNonEmptyLocal(primary.Tenant, primary.App)
}

func autoFailoverFollowerOf(h *handler, primary *postgres.Instance) *postgres.Instance {
	if h == nil || h.store == nil || primary == nil {
		return nil
	}
	for _, id := range primary.Followers {
		fol, err := h.store.Get(id)
		if err == nil && fol != nil && fol.AutoFailover && fol.Role == postgres.RoleFollower {
			return fol
		}
	}
	for _, fol := range h.store.AutoFailoverFollowers() {
		if fol.LeaderID == primary.ID || fol.LeaderID == primary.App {
			return fol
		}
	}
	return nil
}

func firstNonEmptyLocal(vals ...string) string {
	for _, v := range vals {
		if strings.TrimSpace(v) != "" {
			return v
		}
	}
	return ""
}

func (h *handler) scaleIsolatedUp(app string, tags map[string]map[string]string) error {
	if h == nil || h.client == nil {
		return fmt.Errorf("missing controller")
	}
	rel, err := h.client.GetAppRelease(app)
	if err != nil || rel == nil {
		return err
	}
	timeout := instanceReadyTimeout
	return h.client.ScaleAppRelease(app, rel.ID, ct.ScaleOptions{
		Processes: map[string]int{postgres.ProcessName: postgres.DefaultNodes},
		Tags:      tags,
		Timeout:   &timeout,
		NoWait:    true,
	})
}

// replicaHealthy is the dashboard's "protected" check while the primary
// runs: the replica is connected to it, not copying its base backup and within
// FailoverLagBoundBytes of the primary. Auto-failover with the primary gone
// uses failoverTargetBehind instead (NEW-33).
func (h *handler) replicaHealthy(fol, leader *postgres.Instance) bool {
	if fol == nil || leader == nil {
		return false
	}
	recovering, replay, ok := readReplicaRecovery(fol.MaintenanceURL())
	if !ok || !h.followerStreaming(fol) {
		return false
	}
	wal, wok := readPrimaryWAL(leader.MaintenanceURL())
	lag := wal - replay
	if lag < 0 {
		lag = 0
	}
	active, bok := readBasebackupActive(leader.MaintenanceURL())
	if !bok {
		return false
	}
	if why, err := h.ownData(fol); err != nil || why != "" {
		return false // No failover goes to it.
	}
	return postgres.ReplicaPromotable(postgres.ReplicaHealth{
		InRecovery: recovering,
		LagBytes:   lag,
		LagKnown:   wok,
		Basebackup: active,
	})
}
