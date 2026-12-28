package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/randy-girard/flynn-plugin-postgres"
	ct "github.com/randy-girard/flynn/controller/types"
	"github.com/randy-girard/flynn/pkg/pluginkit"
)

// autoFailoverMaxGap is the longest pause between two sightings of a down
// primary that still counts as one continuous outage. A longer gap (lease
// lost, controller errors, a stalled loop) starts the grace period over,
// since the primary may have come back in between.
const autoFailoverMaxGap = 2 * autoFailoverTick

// failoverSampleMaxAge is how long before the primary stopped its last
// running sighting may be. Auto-failover promotes only a follower that
// replayed the primary's WAL position at that sighting, so an older sample
// would let a follower that stopped streaming long before the outage be
// promoted.
const failoverSampleMaxAge = autoFailoverGrace

// failoverDowntime records, per auto-failover target, when this lease holder
// first saw the target's primary down (since) and when it last saw it down
// (seen). Both are cleared on every lease change.
type failoverDowntime struct {
	mu     sync.Mutex
	since  map[string]time.Time
	seen   map[string]time.Time
	logged map[string]string
	tried  map[string]failures
	// waits tells once why a target waits for long.
	waits pluginkit.Waits
}

func newFailoverDowntime() *failoverDowntime {
	d := &failoverDowntime{}
	d.reset()
	return d
}

func (d *failoverDowntime) reset() {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.since = map[string]time.Time{}
	d.seen = map[string]time.Time{}
	d.logged = map[string]string{}
	d.tried = map[string]failures{}
	d.waits.Reset()
}

func (d *failoverDowntime) forget(id string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	delete(d.since, id)
	delete(d.seen, id)
	delete(d.logged, id)
	delete(d.tried, id)
}

// failures are when the first try of something began and the last one ended.
type failures struct{ first, last time.Time }

// failed records a try of id that failed. failedFor returns how long ago the
// first one began, and failedSince whether one ended after t.
func (d *failoverDowntime) failed(id string, start, end time.Time) {
	d.mu.Lock()
	defer d.mu.Unlock()
	f, ok := d.tried[id]
	if !ok {
		f.first = start
	}
	f.last = end
	d.tried[id] = f
}

// waited records that a try of id, which ended at now, only had to wait. The next one
// has the same pause as after a failure, and the time of the failures counts anew.
func (d *failoverDowntime) waited(id string, now time.Time) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.tried[id] = failures{first: now, last: now}
}

func (d *failoverDowntime) failedSince(id string, t time.Time) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.tried[id].last.After(t)
}

func (d *failoverDowntime) failedFor(id string, now time.Time) time.Duration {
	d.mu.Lock()
	defer d.mu.Unlock()
	if f, ok := d.tried[id]; ok {
		return now.Sub(f.first)
	}
	return 0
}

// down is whether the primary of id was down at the last look.
func (d *failoverDowntime) down(id string) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	_, ok := d.since[id]
	return ok
}

// firstNote is true the first time msg is noted for id in this outage, so a
// target that stays unpromotable is logged once, not every tick.
func (d *failoverDowntime) firstNote(id, msg string) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.logged[id] == msg {
		return false
	}
	d.logged[id] = msg
	return true
}

// observeDown records a down sighting at now and returns how long the
// primary has been down without a gap longer than autoFailoverMaxGap.
func (d *failoverDowntime) observeDown(id string, now time.Time) time.Duration {
	d.mu.Lock()
	defer d.mu.Unlock()
	since, ok := d.since[id]
	if !ok || now.Sub(d.seen[id]) > autoFailoverMaxGap || now.Before(d.seen[id]) {
		since = now
		d.since[id] = now
	}
	d.seen[id] = now
	return now.Sub(since)
}

func (h *handler) now() time.Time {
	if h != nil && h.clock != nil {
		return h.clock()
	}
	return time.Now()
}

// primaryEnd is the last known WAL position of a primary that is gone, and when it was read. A
// zero time says that the primary shut down there, so nothing comes after it.
type primaryEnd struct {
	wal    int64
	readAt time.Time
}

func endAt(seen pluginkit.Sighting) (primaryEnd, error) {
	wal, err := strconv.ParseInt(seen.Position, 10, 64)
	return primaryEnd{wal, seen.At}, err
}

// lastPosition is the position of the last sighting of the primary app, whose last
// job ended at stopped (pluginkit.Sightings).
func (h *handler) lastPosition(app string, jobs []*ct.Job, stopped time.Time) (primaryEnd, error) {
	seen, err := h.sightings.Last(app, jobs, stopped, h.now(), failoverSampleMaxAge)
	if err != nil {
		return primaryEnd{}, err
	}
	return endAt(seen)
}

// volumeOfLast is the volume of the job of jobs that had one last, "" when it is not known.
func volumeOfLast(jobs []*ct.Job) string {
	last := pluginkit.LastJob(slices.DeleteFunc(slices.Clone(jobs), func(j *ct.Job) bool { return j == nil || len(j.VolumeIDs) == 0 }))
	if last == nil {
		return ""
	}
	return strings.Join(last.VolumeIDs, ",")
}

// refuseRunning asks the primary leader, whose job the controller lists as down, once
// more right before the failover stops it. It can answer again after the last look of
// the watch.
func (h *handler) refuseRunning(leader *postgres.Instance) error {
	at := h.now()
	jobs, err := h.listAppJobs(leader.App)
	if err != nil {
		return err
	}
	if occupied(jobs) {
		return errors.New("its job runs again")
	}
	h.look(leader, jobs, at)
	if _, err := h.sightings.Last(leader.App, jobs, at, h.now(), failoverSampleMaxAge); !errors.Is(err, pluginkit.ErrNoSighting) {
		return err
	}
	return nil
}

// refuseRanAgain is an error when the primary leader, which is stopped now, ran after the
// watch had seen it down with the jobs before. It can have taken writes then.
func (h *handler) refuseRanAgain(leader *postgres.Instance, before []*ct.Job) error {
	jobs, err := h.listAppJobs(leader.App)
	if err == nil && pluginkit.RanSince(before, jobs) {
		err = errors.New("its host was back, and it ran again before it was stopped")
	}
	if err != nil {
		return fmt.Errorf("primary %s: %w", leader.App, err)
	}
	return nil
}

func (h *handler) look(leader *postgres.Instance, jobs []*ct.Job, at time.Time) {
	h.sightings.Look(leader.App, leader.ServiceHost+":5432", jobs, at, readsPosition(leader))
}

func readsPosition(leader *postgres.Instance) pluginkit.Read {
	return func(addr string) (string, error) {
		return readPosition(postgres.ProbeURL(leader.MaintenanceURL(), addr))
	}
}

// considerCrashLoop promotes fol when its primary leader starts and ends again and again
// (NEW-150). Such a primary has a job for most of the time, so it never counts as down.
// pluginkit.Sightings.CrashFailover has the rule, and says which primaries it leaves out.
//
// What can get lost is what leader acknowledged and fol did not receive: in the seconds
// between the last position that a process read and the end of that run, and in later runs
// that were too short for a sample.
func (h *handler) considerCrashLoop(t *workTask, down *failoverDowntime, fol, leader *postgres.Instance, jobs []*ct.Job) {
	down.forget(fol.ID)
	note := fol.ID + " crash loop"
	if pluginkit.CrashNote(&ct.App{}, jobs, h.now()) == "" {
		down.forget(note)
	}
	if i := slices.IndexFunc(jobs, pluginkit.JobRuns); i >= 0 {
		if upRelease(jobs) != "" {
			down.waits.Over(fol.ID)
		} else {
			h.targetWaits(down, fol, leader.App, "the job of the primary is "+string(jobs[i].State), nil)
		}
	}
	if !pluginkit.CrashLoops(jobs) || leader.Role != postgres.RolePrimary {
		return
	}
	if s, err := h.switchOn(leader.App); err != nil || s != nil {
		h.targetWaits(down, fol, leader.App, primaryChanges, err)
		return // Somebody restarts or replaces it.
	}
	end, err := h.crashPosition(leader, fol, jobs)
	why := ""
	switch {
	case errors.Is(err, pluginkit.ErrNoCrashLoop):
		h.targetWaits(down, fol, leader.App, "the primary is in a crash loop, and somebody deploys it, or it runs again", nil)
		return
	case errors.Is(err, pluginkit.ErrAnswered):
		h.targetWaits(down, fol, leader.App, "the primary is in a crash loop, and has not been silent for two minutes yet", nil)
		return
	case errors.Is(err, pluginkit.ErrNoSighting):
		why = "no position of the primary from shortly before the end of its last longer run is known; run " + forcedPromote(fol) + " to promote anyway"
	case err != nil:
		why = err.Error()
	default:
		_, why = h.failoverTargetBehind(fol, end.wal)
	}
	if why != "" {
		if down.firstNote(note, why) {
			h.logFailover("the primary is in a crash loop, and its follower is not promoted", "primary", leader.App, "target", fol.App, "reason", why)
		}
		return
	}
	if t.moveTo(h.promotes) == nil {
		h.failOver(down, note, fol, leader, promoteOptions{PrimaryDown: true, Crashing: true, Target: end.wal, Task: t}, "reason", "crash loop")
	}
}

// crashNote is what pg:info says about an instance that ends again and again.
func (h *handler) crashNote(name string) string {
	jobs, err := h.listAppJobs(name)
	if err != nil || h.client == nil {
		return ""
	}
	app, err := h.client.GetApp(name)
	if err != nil {
		return ""
	}
	return pluginkit.CrashNote(app, jobs, h.now())
}

// crashPosition is the last known position of the primary leader when it is in a crash
// loop, and nobody restarts, changes or replaces it.
func (h *handler) crashPosition(leader, fol *postgres.Instance, jobs []*ct.Job) (primaryEnd, error) {
	seen, err := h.sightings.CrashFailover(h.client, leader.App, fol.App, jobs, h.releasesInUse, h.now(), failoverSampleMaxAge)
	return h.positionAtStop(leader.App, jobs, seen, err)
}

// positionAtStop is the position of seen. When the primary app, which had jobs, shut down
// cleanly and postgres has not started since, that stop says exactly how far it was.
func (h *handler) positionAtStop(app string, jobs []*ct.Job, seen pluginkit.Sighting, err error) (primaryEnd, error) {
	if err != nil && !errors.Is(err, pluginkit.ErrNoSighting) {
		return primaryEnd{}, err
	}
	if i := slices.IndexFunc(jobs, pluginkit.JobWaits); i >= 0 {
		if end, ok := h.stoppedTarget(app, jobs[i].ReleaseID); ok {
			return end, nil
		}
	}
	if err != nil {
		return primaryEnd{}, err
	}
	return endAt(seen)
}

// beginCrashFailover asks the primary leader once more right before the failover stops it,
// and records the failover. It returns the position that fol must have, and the jobs of
// leader.
func (h *handler) beginCrashFailover(leader, fol *postgres.Instance) (int64, []*ct.Job, error) {
	at := h.now()
	jobs, err := h.listAppJobs(leader.App)
	if err != nil {
		return 0, nil, err
	}
	h.look(leader, jobs, at)
	end, err := h.crashPosition(leader, fol, jobs)
	if err != nil {
		return 0, nil, err
	}
	return end.wal, jobs, pluginkit.BeginCrashFailover(h.client, leader.App, fol.App, h.now())
}

// crashTarget is the position that the follower must have when the failover has stopped
// the primary of sw. That one can have run once more since beginCrashFailover.
func (h *handler) crashTarget(sw *dbSwitch) (primaryEnd, error) {
	jobs, err := h.listAppJobs(sw.leader.App)
	if err != nil {
		return primaryEnd{}, err
	}
	seen, err := h.sightings.CrashStopped(sw.leader.App, sw.crashing, jobs, h.now(), failoverSampleMaxAge)
	return h.positionAtStop(sw.leader.App, sw.crashing, seen, err)
}

// refuseRunsOn is an error while the primary leader runs although the controller lists its
// job as down. Nothing can stop it then, so fol must not take its place, not even when
// the user forces that.
func (h *handler) refuseRunsOn(leader, fol *postgres.Instance) error {
	at := h.now()
	jobs, err := h.listAppJobs(leader.App)
	if err != nil {
		return fmt.Errorf("list the jobs of primary %s: %w; nothing was changed", leader.App, err)
	}
	if occupied(jobs) {
		return nil // The controller reaches its host, and stops it.
	}
	out, err := runSQL(fol.MaintenanceURL(), sqlReceivers)
	runs := err == nil && strings.TrimSpace(out) != "0"
	if !runs {
		h.look(leader, jobs, at)
		_, err := h.sightings.Last(leader.App, jobs, at, h.now(), failoverSampleMaxAge)
		runs = errors.Is(err, pluginkit.ErrRunsOn)
	}
	if runs {
		return fmt.Errorf("primary %s still runs, or did until a moment ago, and the controller lists its job as down; nothing was changed. Look at flynn-host on its host, or switch that host off and try again after 2 minutes", leader.App)
	}
	return nil
}

// laterWAL is whether WAL position a is after b.
func laterWAL(a, b string) bool {
	x, errX := strconv.ParseInt(a, 10, 64)
	y, errY := strconv.ParseInt(b, 10, 64)
	return errX == nil && errY == nil && x > y
}

// failoverPrimaries are the primaries of this process's auto-failover
// followers (or platform replicas in system mode), once each.
func (h *handler) failoverPrimaries() []*postgres.Instance {
	if h == nil || h.store == nil {
		return nil
	}
	seen := map[string]bool{}
	var out []*postgres.Instance
	targets := append(h.store.AutoFailoverFollowers(), h.store.PlatformReplicas()...)
	for _, fol := range targets {
		if fol == nil || strings.TrimSpace(fol.LeaderID) == "" {
			continue
		}
		leader, err := h.store.Get(fol.LeaderID)
		if err != nil || leader == nil || leader.Role != postgres.RolePrimary || seen[leader.App] {
			continue
		}
		seen[leader.App] = true
		out = append(out, leader)
	}
	return out
}

// samplePrimaries reads the WAL position of every primary that has an auto-failover
// target, also when the controller lists it as down, and stores what is new, until ctx
// ends. Every API process does, because any of them can get the lease next. It waits for
// no tick of the watch: those ask the controller, which can hang after the loss of the
// host that ran its database, for longer than a position may be old.
func (h *handler) samplePrimaries(ctx context.Context, every time.Duration) {
	h.sightings.SampleEvery(ctx, every, h.sampled, h.now, h.samplesNotStored)
}

func (h *handler) samplesNotStored(err error) {
	h.logFailover("last sightings of the primaries not stored; the next check tries again", "err", err)
}

func (h *handler) sampled() (out []pluginkit.Primary) {
	for _, leader := range h.failoverPrimaries() {
		out = append(out, pluginkit.Primary{
			App: leader.App, Endpoint: leader.ServiceHost + ":5432",
			Jobs: func() ([]*ct.Job, error) { return h.listAppJobs(leader.App) },
			Read: readsPosition(leader),
		})
	}
	return out
}

// readPosition is the WAL position of the primary at connURL. A primary that has
// no connection for the plugin, or that starts again after a crash, runs too.
func readPosition(connURL string) (string, error) {
	out, err := runSQL(connURL, sqlWalBytes)
	if err != nil {
		if runsWithoutAnswer.MatchString(err.Error()) {
			runs := pluginkit.ErrNoPosition
			if startsAgain.MatchString(err.Error()) {
				runs = pluginkit.ErrStarting
			}
			return "", fmt.Errorf("%w: %w", runs, err)
		}
		if strings.Contains(err.Error(), "timeout expired") {
			// libpq had a connection, or waited for one.
			err = fmt.Errorf("%w (%w)", err, os.ErrDeadlineExceeded)
		}
		return "", err
	}
	wal := firstSQLLine(out)
	_, err = strconv.ParseInt(wal, 10, 64)
	return wal, err
}

var runsWithoutAnswer = regexp.MustCompile(`FATAL: +(too many connections|sorry, too many clients|remaining connection slots|the database system is)`)

// startsAgain is said by one that takes no writes yet.
var startsAgain = regexp.MustCompile(`FATAL: +the database system is (starting up|in recovery mode|not (yet )?accepting connections)`)

// startFailoverTick starts one watch tick and returns. Every process adopts the
// failover targets it did not create; only the lease holder acts (term is nil in the
// others). The next tick starts nothing for an instance whose work still runs.
func (h *handler) startFailoverTick(term *failoverTerm) {
	if h == nil || h.store == nil {
		return
	}
	h.work.start(context.Background(), h.checks, []string{"tick"}, func(*workTask) {
		var apps []*ct.App
		if h.client != nil {
			apps = h.adoptFailoverTargets(h.client)
		}
		if term != nil && term.ctx.Err() == nil {
			h.startFailoverWork(term, apps)
		}
	})
}

// adoptFailoverTargets loads the followers from the controller into this
// process's store. The store is per API process, so the lease holder may never
// have served the follower it must promote or replace (the other process
// provisioned it, or plugin:update restarted both). It also brings the instances that this store has up to date, and
// drops the ones that are gone (DATA-55): the watch must not promote a copy
// that the other process unfollowed. Each app's release is read again only when
// it changes. It returns all apps, for the rest of the tick.
func (h *handler) adoptFailoverTargets(c appListReleaser) []*ct.App {
	if h == nil || h.store == nil || c == nil {
		return nil
	}
	known := h.store.All()
	apps, err := c.AppList()
	if err != nil || len(apps) == 0 {
		return nil
	}
	h.adoptMu.Lock()
	defer h.adoptMu.Unlock()
	if h.adoptSeen == nil {
		h.adoptSeen = map[string]string{}
	}
	live := make(map[string]struct{}, len(apps))
	names := make(map[string]struct{}, len(apps))
	for _, app := range apps {
		if !pluginkit.IsInstance(app, postgres.IsolatedInstanceApp) || instanceDeleting(app) {
			continue
		}
		live[app.ID] = struct{}{}
		names[app.Name] = struct{}{}
		if s, err := pluginkit.SwitchOf(app); err == nil && s != nil {
			// A switch renames the apps in more than one step.
			names[s.Temp], names[s.Original] = struct{}{}, struct{}{}
		}
		if app.ReleaseID != "" && h.adoptSeen[app.ID] == app.ReleaseID {
			continue
		}
		rel, err := c.GetAppRelease(app.ID)
		if err != nil || rel == nil || rel.Env == nil {
			continue
		}
		inst := postgres.InstanceFromEnv(app.ID, app.Name, rel.Env)
		if inst != nil && inst.App != app.Name {
			// A switch is about to rename it.
			continue
		}
		cur := h.store.Known(app.Name)
		if cur != nil && h.changing(cur) {
			continue
		}
		h.adoptSeen[app.ID] = app.ReleaseID
		if inst == nil {
			continue
		}
		inst.App = app.Name
		if cur != nil {
			h.store.Refresh(inst)
			_ = h.store.SetReplicaPending(cur.ID, inst.ReplicaPending)
			continue
		}
		if inst.Role != postgres.RoleFollower {
			continue
		}
		h.store.Adopt(inst)
	}
	for _, inst := range known {
		if _, ok := names[inst.App]; !ok && postgres.IsolatedInstanceApp(inst.App) && !h.changing(inst) {
			h.forgetInstance(inst)
		}
	}
	for id := range h.adoptSeen {
		if _, ok := live[id]; !ok {
			delete(h.adoptSeen, id)
		}
	}
	return apps
}

// considerFailover promotes fol when its primary's job has been gone for
// autoFailoverGrace, but only through the verified promote (DATA-03) and
// only when fol has replayed the WAL position the primary had when it was
// last seen running (NEW-33). With no such sighting it waits and logs once:
// a promote with --force is the operator's way out. A primary that still answers, or
// from which fol still receives, runs whatever the controller says: the scheduler
// lists the jobs of a host that it cannot reach as down. When it does not answer any
// more, its host counts as lost (NEW-139). An upgrade or a manual promote stops the
// primary itself, in this or the other API process.
func (h *handler) considerFailover(t *workTask, down *failoverDowntime, fol *postgres.Instance) {
	if h == nil || h.store == nil || down == nil || fol == nil {
		return
	}
	leader, err := h.store.Get(fol.LeaderID)
	if err != nil || leader == nil {
		h.targetWaits(down, fol, fol.LeaderID, "the plugin does not know the primary", err)
		return
	}
	jobs, err := h.sightings.Jobs(leader.App, func() ([]*ct.Job, error) { return h.listAppJobs(leader.App) })
	if err != nil {
		h.targetWaits(down, fol, leader.App, "the controller does not list the jobs of the primary", err)
		return
	}
	// A crash loop waits for its next start with a job that has no host yet.
	if occupied(jobs) || pluginkit.CrashLoops(jobs) {
		h.considerCrashLoop(t, down, fol, leader, jobs)
		return
	}
	now := h.now()
	downFor := down.observeDown(fol.ID, now)
	if downFor < autoFailoverGrace {
		h.targetWaits(down, fol, leader.App, "the primary was not seen down for "+autoFailoverGrace.String()+" without a gap", nil)
		return
	}
	// Somebody stopped it on purpose. Not knowing that counts as yes.
	if s, err := h.switchOn(leader.App); err != nil || s != nil {
		down.forget(fol.ID)
		h.targetWaits(down, fol, leader.App, primaryChanges, err)
		return
	}
	stopped, release := now.Add(-downFor), ""
	if last := pluginkit.LastJob(jobs); last != nil {
		// The clock of the controller's database can be ahead.
		if release = last.ReleaseID; last.UpdatedAt.Before(stopped) {
			stopped = *last.UpdatedAt
		}
	}
	end, ok := h.stoppedTarget(leader.App, release)
	if !ok {
		end, err = h.lastPosition(leader.App, jobs, stopped)
		switch {
		case errors.Is(err, pluginkit.ErrRunsOn):
			if down.firstNote(fol.ID, "runs on") {
				h.logFailover("failover target not promoted: "+primaryRunsOn, "primary", leader.App, "target", fol.App)
			}
			return
		case errors.Is(err, pluginkit.ErrNoSighting):
			if down.firstNote(fol.ID, "no sighting") {
				h.logFailover("failover target not promoted: no clean stop is recorded, and no sighting of the running primary within "+failoverSampleMaxAge.String()+" of its stop; run "+forcedPromote(fol)+" to promote anyway", "primary", leader.App, "target", fol.App, "err", err)
			}
			return
		case err != nil:
			if down.firstNote(fol.ID, "unknown") {
				h.logFailover("failover target not promoted yet: the last sighting of the primary cannot be read; the next check tries again", "primary", leader.App, "target", fol.App, "err", err)
			}
			return
		}
	}
	if behind, why := h.failoverTargetBehind(fol, end.wal); behind {
		if down.firstNote(fol.ID, why) {
			msg := "failover target not promotable"
			if why != stillConnected && why != unsavedTimeline { // A forced promote would make a second primary, or lose more.
				msg += "; when the reason stays, run " + forcedPromote(fol) + " to promote it anyway"
			}
			h.logFailover(msg, "primary", leader.App, "target", fol.App, "reason", why)
		}
		return
	}
	if why := h.lostNotRead(leader.App, fol.App, jobs); why != "" {
		if down.firstNote(fol.ID, why) {
			h.logFailover("failover target not promoted: the primary can still run on its host; when that is off, run "+forcedPromote(fol), "primary", leader.App, "target", fol.App, "reason", why)
		}
		return
	}
	if t.moveTo(h.promotes) != nil {
		return
	}
	if stillDown, known := primaryObservedDown(h, leader.App); !known || !stillDown {
		h.targetWaits(down, fol, leader.App, "the primary has a job again, or the controller does not list its jobs", nil)
		return
	}
	h.failOver(down, fol.ID, fol, leader, promoteOptions{PrimaryDown: true, Target: end.wal, ReadAt: end.readAt, Down: jobs, Task: t}, "primary_down_for", downFor.Truncate(time.Second))
}

// primaryChanges is why a target waits while the switch of its primary is stored.
const primaryChanges = "an upgrade, a promote or a restart of the primary is not complete"

// targetWaits logs once for each reason why fol waits, when it has done so for over a
// minute. Nobody would know otherwise why nothing happens (NEW-220).
func (h *handler) targetWaits(down *failoverDowntime, fol *postgres.Instance, primary, why string, err error) {
	if down.waits.Say(fol.ID, why, h.now()) {
		h.logFailover("failover target has waited for over a minute", "primary", primary, "target", fol.App, "reason", why, "err", err)
	}
}

// failOver promotes fol in place of leader. note is what its failure is noted for.
func (h *handler) failOver(down *failoverDowntime, note string, fol, leader *postgres.Instance, opts promoteOptions, why ...any) {
	res, err := h.promoteFollower(fol.ID, opts)
	if errors.Is(err, errLeaseLost) {
		return
	}
	if err != nil {
		if down.firstNote(note, "promote failed") {
			h.logFailover("failover promote failed", "primary", leader.App, "target", fol.App, "err", err)
		}
		return
	}
	down.forget(note)
	if res != nil && res.Promoted != nil {
		h.logFailover("failover promoted", append([]any{"primary", leader.App, "target", res.Promoted.App}, why...)...)
	}
}

// primaryRunsOn is said of a primary whose job the controller lists as down. A forced
// promote would make a second one.
const primaryRunsOn = "the primary still runs, and the controller lists its job as down; look at flynn-host on its host"

// stoppedTarget is the position that a follower must have replayed to have
// every write of a primary that shut down cleanly on release, for example
// because its host was drained. It is known also when no API process saw it.
func (h *handler) stoppedTarget(app, release string) (primaryEnd, bool) {
	if h.records == nil || release == "" {
		return primaryEnd{}, false
	}
	rec, _, err := h.records.Get(app)
	if err != nil || !rec.Stopped || rec.Release != release {
		return primaryEnd{}, false
	}
	return primaryEnd{wal: rec.WAL + 1}, true
}

const stillConnected = "still connected to the primary, so that can run"

// unsavedTimeline is why nothing starts a follower as a primary for up to five minutes, the
// checkpoint_timeout of its server.
const unsavedTimeline = "its server has changed to a new timeline and has not saved that yet; on its older image a kill during the start as a primary would lose all since the last promote. It saves that within about 5 minutes"

// refuseUnsaved is for a follower that is about to be started as a primary. --force does not help:
// it is for writes that the follower never got.
func (h *handler) refuseUnsaved(fol *postgres.Instance) error {
	if h.records != nil {
		if rec, _, err := h.records.Get(fol.App); err == nil && rec.NewTimeline {
			return nil
		}
	}
	out, err := runSQL(fol.MaintenanceURL(), postgres.TimelinesSQL)
	if err != nil {
		return fmt.Errorf("ask follower %s for its timeline: %w", fol.App, err)
	}
	if saved, err := postgres.TimelineSaved(out); err != nil {
		return err
	} else if !saved {
		return errors.New(unsavedTimeline)
	}
	return nil
}

// failoverTargetBehind is checked before anything is stopped: with its
// primary gone a follower receives nothing more, so one that has applied
// all it received but is still short of target cannot catch up.
func (h *handler) failoverTargetBehind(fol *postgres.Instance, target int64) (bool, string) {
	recovering, _, ok := readReplicaRecovery(fol.MaintenanceURL())
	if !ok {
		return true, "follower not answering"
	}
	if !recovering {
		return true, "follower not in recovery"
	}
	if out, err := runSQL(fol.MaintenanceURL(), sqlReceivers); err != nil {
		return true, "follower not answering"
	} else if strings.TrimSpace(out) != "0" {
		// A connection to a host without power ends after 60 s at most
		// (wal_receiver_timeout).
		return true, stillConnected
	}
	at, all, err := readApplied(fol.MaintenanceURL())
	if err != nil {
		return true, "follower not answering" // The watch logs each reason once.
	}
	if at.replayed >= target || all && at.received >= target {
		// Nobody knows then which writes of the primary it has.
		if why, err := h.ownData(fol); err != nil {
			return true, "the controller does not tell whether it has data that its primary lacked"
		} else if why != "" {
			return true, "it has data that its primary lacked, so each of the two can lack writes of the other: " + why
		}
		if err := h.refuseUnsaved(fol); err != nil {
			return true, err.Error()
		}
		if why := h.syncLacks(fol); why != "" {
			return true, why
		}
		return false, ""
	}
	if !all {
		return true, "still applying received WAL"
	}
	return true, "behind the primary's last sighting"
}

func (h *handler) logFailover(msg string, ctx ...interface{}) {
	if h != nil && h.log != nil {
		h.log.Info(msg, ctx...)
	}
}

// countsTowardHostProcessCap matches the scheduler: datastore apps and tenant
// apps count toward flynn-max-processes, other system apps do not.
func countsTowardHostProcessCap(meta map[string]string) bool {
	if meta["flynn-datastore"] == "true" {
		return true
	}
	return meta["flynn-system-app"] != "true"
}

// hostFitTTL is how long one host-fit read is reused. It is short so the
// API process that is not the lease holder does not place a follower from a
// stale view (DATA-25).
const hostFitTTL = autoFailoverTick

// countHostJobs is each host's process and volume-job count, skipping jobs
// the scheduler does not count toward its process cap.
func countHostJobs(jobs []*ct.Job, apps []*ct.App) (procs, singletons map[string]int) {
	meta := make(map[string]map[string]string, len(apps))
	for _, a := range apps {
		if a != nil {
			meta[a.ID] = a.Meta
		}
	}
	procs = map[string]int{}
	singletons = map[string]int{}
	for _, j := range jobs {
		if !pluginkit.JobRuns(j) || j.HostID == "" {
			continue
		}
		if !countsTowardHostProcessCap(meta[j.AppID]) {
			continue
		}
		procs[j.HostID]++
		if len(j.VolumeIDs) > 0 {
			singletons[j.HostID]++
		}
	}
	return procs, singletons
}
