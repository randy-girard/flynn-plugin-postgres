package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/randy-girard/flynn-plugin-postgres"
	controller "github.com/randy-girard/flynn/controller/client"
	ct "github.com/randy-girard/flynn/controller/types"
	"github.com/randy-girard/flynn/pkg/pluginkit"
)

func (h *handler) adoptLiveFollowers(leader *postgres.Instance) {
	if h == nil || h.store == nil {
		return
	}
	var c appListReleaser
	if h.client != nil {
		c = h.client
	}
	adoptLiveFollowers(h.store, c, leader)
}

func adoptLiveFollowers(s *postgres.Store, c appListReleaser, leader *postgres.Instance) {
	if s == nil || c == nil || leader == nil {
		return
	}
	apps, err := c.AppList()
	if err != nil {
		return
	}
	for _, app := range apps {
		if !pluginkit.IsInstance(app, postgres.IsolatedInstanceApp) || app.Name == leader.App {
			continue
		}
		rel, relErr := c.GetAppRelease(app.ID)
		if relErr != nil || rel == nil || rel.Env == nil {
			rel, relErr = c.GetAppRelease(app.Name)
		}
		if relErr != nil || rel == nil || rel.Env == nil {
			continue
		}
		inst := postgres.InstanceFromEnv(app.ID, app.Name, rel.Env)
		if inst == nil || inst.Role != postgres.RoleFollower {
			continue
		}
		inst.App = app.Name
		if inst.LeaderID != leader.App && inst.LeaderID != leader.ID {
			continue
		}
		s.Adopt(inst)
	}
}

func (h *handler) startUpgrade(id string, opts postgres.UpgradeOptions) (*postgres.Task, error) {
	if h == nil || h.store == nil {
		return nil, postgres.ErrNotFound
	}
	inst, err := h.refreshInstance(id)
	if err != nil {
		return nil, err
	}
	if inst != nil {
		h.adoptLiveFollowers(inst)
	}
	if h.live() {
		inst, err := h.store.Get(id)
		if err != nil {
			return nil, err
		}
		// The other API process has its own list of upgrades. The switch itself
		// takes the lock of the app: until then a failover must be possible.
		if h.locks == nil {
			return nil, errors.New("the plugin is not connected to discoverd")
		}
		lock, err := h.locks.Acquire("upgrade/" + inst.App)
		if errors.Is(err, pluginkit.ErrLocked) {
			return nil, postgres.ErrUpgradeInProgress
		}
		if err != nil {
			return nil, err
		}
		opts.Finished = lock.Release
		err = h.refuseStored(inst.App)
		if err == nil {
			err = h.refuseUpgradeOfLostData(inst)
		}
		if err != nil {
			lock.Release()
			return nil, err
		}
	}
	task, err := h.store.StartUpgrade(id, opts)
	if err != nil && opts.Finished != nil {
		opts.Finished()
	}
	return task, err
}

func (h *handler) upgradeInProgress(id string) bool {
	if h == nil || h.store == nil {
		return false
	}
	task := h.store.LatestUpgrade(id)
	if task == nil {
		return false
	}
	return task.Status != postgres.TaskDone && task.Status != postgres.TaskFailed
}

// followerStreaming is whether fol is a standby that is connected to its primary.
func (h *handler) followerStreaming(fol *postgres.Instance) bool {
	at, ok := queryFollower(fol)
	return ok && at.recovering && at.receiver != "" && !at.waits
}

// followerRecovers is whether fol is a standby, connected or not.
func (h *handler) followerRecovers(fol *postgres.Instance) bool {
	at, ok := queryFollower(fol)
	return ok && at.recovering
}

// sqlFollower is whether a server is in recovery, the process that is connected to its primary, 0
// without one, whether that waits, and how far the server has replayed. Each connection is another
// process. Every role may read that. Only the state of the process needs pg_monitor: without it
// nobody hears that it waits.
const sqlFollower = `SELECT pg_is_in_recovery()::int, COALESCE((SELECT pid FROM pg_stat_wal_receiver), 0), COALESCE((SELECT status = 'waiting' FROM pg_stat_wal_receiver), false)::int, COALESCE(pg_wal_lsn_diff(pg_last_wal_replay_lsn(), '0/0'), 0)`

// followerLook is an answer to sqlFollower. receiver is "" when the follower is not connected.
type followerLook struct {
	recovering bool
	receiver   string
	// waits: it has everything of a timeline that its primary has left. A follower that is well
	// goes on with the new one at once. One that had more than the promoted follower cannot: it
	// keeps its connection and gets nothing (DATA-112).
	waits    bool
	replayed int64
}

func queryFollower(fol *postgres.Instance) (at followerLook, ok bool) {
	if fol == nil || strings.TrimSpace(fol.MaintenanceURL()) == "" {
		return at, false
	}
	out, err := runSQL(postgres.ProbeURL(fol.MaintenanceURL(), ""), sqlFollower)
	if err != nil {
		return at, false
	}
	part := strings.Split(firstSQLLine(out), "|")
	if len(part) != 4 {
		return at, false
	}
	at = followerLook{recovering: part[0] == "1", receiver: part[1], waits: part[2] == "1"}
	if at.receiver == "0" {
		at.receiver = ""
	}
	at.replayed, err = strconv.ParseInt(part[3], 10, 64)
	return at, err == nil
}

// followerCutOff is how long a standby has no connection to its primary, which answers,
// before it counts as broken. Postgres tries again every 5 s for ever, also when the primary
// has already removed the WAL that it needs (wal_keep_size).
const followerCutOff = 10 * time.Minute

// cutFollowers is since when each follower that has no connection is seen without one.
type cutFollowers struct {
	mu    sync.Mutex
	since map[string]cutFollower
	// follows is how far a follower with a note of noteAhead was when it was connected at the
	// last look.
	follows map[string]followed
	// compared is for which connection the data of a follower and its primary were compared, and
	// when.
	compared map[string]compared
}

type compared struct {
	receiver string
	at       time.Time
}

type cutFollower struct {
	since, seen time.Time
	replayed    int64
	// waits is that a look has seen it wait, when it had replayed waitsAt.
	waits   bool
	waitsAt int64
}

type followed struct {
	at       time.Time
	replayed int64
}

func (c *cutFollowers) over(app string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.since, app)
	delete(c.follows, app)
}

// waits tells whether app, at the look at, cannot go on to the timeline of its primary. Every few
// seconds it gets the end of the old one again, and streams for a moment. It has not gone on
// before it replays more.
func (c *cutFollowers) waits(app string, at followerLook) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	cut := c.since[app]
	return at.waits || cut.waits && cut.waitsAt == at.replayed
}

// wasCompared tells whether that was done for the connection receiver. After lookGap it counts
// as another one: after a restart of the follower its process can have the same number.
func (c *cutFollowers) wasCompared(app, receiver string, now time.Time) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	last := c.compared[app]
	return last.receiver == receiver && now.Sub(last.at) < lookGap
}

func (c *cutFollowers) setCompared(app, receiver string, now time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.compared == nil {
		c.compared = map[string]compared{}
	}
	c.compared[app] = compared{receiver, now}
}

// goesOn tells whether app has replayed more since the last look. It was connected then, and
// is now. After a longer time it can be the WAL on its own volume, after a restart.
func (c *cutFollowers) goesOn(app string, replayed int64, now time.Time) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.since, app)
	was, ok := c.follows[app]
	if c.follows == nil {
		c.follows = map[string]followed{}
	}
	c.follows[app] = followed{now, replayed}
	return ok && now.Sub(was.at) < lookGap && replayed > was.replayed
}

// lookGap is how long two looks can be apart that belong together.
const lookGap = 5 * time.Minute

// see notes that app has no connection, and returns for how long. It starts anew when app
// has replayed more: after a restart it first replays the WAL on its own volume. So it does
// when this process did not look, because another one had the lease.
func (c *cutFollowers) see(app string, replayed int64, look followerLook, now time.Time) time.Duration {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.follows, app)
	if c.since == nil {
		c.since = map[string]cutFollower{}
	}
	cut, ok := c.since[app]
	if !ok || cut.replayed != replayed || now.Sub(cut.seen) > lookGap {
		cut = cutFollower{since: now, replayed: replayed}
	}
	if cut.seen = now; look.waits {
		cut.waits, cut.waitsAt = true, look.replayed
	}
	c.since[app] = cut
	return now.Sub(cut.since)
}

// copiesMeta is on the app of a follower that replaced one: how many copies in a row were made
// for it, and when it got its place. Each one can be cut off too, and a copy reads the whole
// primary.
const copiesMeta = "flynn-postgres-copies"

const (
	// copyWaitMax is the longest time between two of them, and copiesOver how long the last
	// one has to stay for the count to start anew.
	copyWaitMax = 6 * time.Hour
	copiesOver  = 24 * time.Hour
)

func copiesOf(app *ct.App) (n int, last time.Time) {
	if app != nil {
		count, at, _ := strings.Cut(app.Meta[copiesMeta], " ")
		if t, err := time.Parse(time.RFC3339, at); err == nil {
			n, _ = strconv.Atoi(count)
			return max(n, 0), t
		}
	}
	return 0, last
}

// nextCopy is when a follower that is cut off may be replaced.
func nextCopy(app *ct.App) time.Time {
	n, last := copiesOf(app)
	if n == 0 {
		return last
	}
	return last.Add(min(followerCutOff<<min(n, 10), copyWaitMax))
}

// Waits between two tries to replace the same follower. A try copies the whole
// database, or deploys a tenant app that failed to deploy before.
const (
	replaceRetryMin = 5 * time.Minute
	replaceRetryMax = time.Hour
)

type replaceRetry struct {
	at   time.Time
	wait time.Duration
}

// replaceRetries holds the followers whose last replacement failed.
type replaceRetries struct {
	mu    sync.Mutex
	byApp map[string]replaceRetry
}

func (r *replaceRetries) note(app string, now time.Time, err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if err == nil {
		delete(r.byApp, app)
		return
	}
	wait := min(max(2*r.byApp[app].wait, replaceRetryMin), replaceRetryMax)
	if r.byApp == nil {
		r.byApp = map[string]replaceRetry{}
	}
	r.byApp[app] = replaceRetry{at: now.Add(wait), wait: wait}
}

func (r *replaceRetries) waiting(app string, now time.Time) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return now.Before(r.byApp[app].at)
}

const (
	leaving = "leaving"
	joining = "joining"
)

// recreateFollower starts a new streaming replica, rewrites the old follower's
// controller attachments onto it, then drops the old isolated app. An app that
// does not deploy leaves both followers up: its URL names the old one, and the
// resource names the new one. The next try finishes with that new one
// (DATA-22).
func (h *handler) recreateFollower(t *workTask, old, primary *postgres.Instance) error {
	if h == nil || h.store == nil || old == nil || primary == nil {
		return nil
	}
	if _, running := h.replacing.LoadOrStore(old.App, leaving); running {
		return nil
	}
	defer h.replacing.Delete(old.App)
	// The other API process must not promote old meanwhile: it goes at the end.
	check, release, err := h.claim(old.App)
	if errors.Is(err, pluginkit.ErrLocked) {
		return nil
	}
	if err != nil {
		return err
	}
	defer release()
	err = h.replaceFollower(t, old, primary, check)
	if !errors.Is(err, errLeaseLost) {
		h.replaceRetries.note(old.App, h.now(), err)
	}
	return err
}

func (h *handler) replaceFollower(t *workTask, old, primary *postgres.Instance, check func() error) error {
	if err := t.moveTo(h.copies); err != nil {
		return err
	}
	primary, err := h.store.Get(firstNonEmptyLocal(primary.ID, primary.App))
	if err != nil || primary == nil {
		return err
	}
	old, err = h.store.Get(firstNonEmptyLocal(old.ID, old.App))
	if err != nil || old == nil {
		return err
	}
	if err := h.lostData(primary, old); err != nil {
		return err
	}
	nf, err := h.startedReplacement(old, primary)
	if err != nil {
		return err
	}
	if nf == nil {
		if err := h.recordReplacedResources(old); err != nil {
			return err
		}
		if nf, err = h.startReplacement(t, old, primary); err != nil {
			return err
		}
		defer h.replacing.Delete(nf.App)
	} else {
		if _, running := h.replacing.LoadOrStore(nf.App, joining); running {
			// nf is new, or it is being replaced itself.
			return nil
		}
		defer h.replacing.Delete(nf.App)
		if named, err := h.namedReplacement(old, primary); err != nil {
			return err
		} else if named == nil { // An earlier try did not see the end of the copy.
			if err := h.finishCopy(t, nf, primary); err != nil {
				return err
			}
		} else if !h.followerStreaming(nf) {
			return fmt.Errorf("%s, the replacement of %s, is not streaming", nf.App, old.App)
		}
	}
	primary = h.primaryOf(old, primary)
	err = h.lostData(primary, old) // it can be another one since the copy began
	if errors.Is(err, errDataUnknown) {
		return err // The copy is complete. The next try goes on from here.
	}
	if err == nil {
		// It goes on, and keeps its release.
		if err := h.takePlace(nf, old); err != nil {
			return err // The next try goes on from here too.
		}
		if err := check(); err != nil {
			return err
		}
		_, err = h.moveAttachedApps(t, old, nf)
		primary = h.primaryOf(old, primary) // A failover may have changed it while the apps moved.
	}
	if err != nil {
		if named, listErr := h.namedReplacement(old, primary); listErr == nil && named == nil {
			return h.dropCopy(nf, primary, err) // Nothing moved.
		}
		return err
	}
	if h.log != nil {
		h.log.Info("replaced follower", "from", old.App, "to", nf.App, "primary", primary.App)
	}
	h.emitTopology(postgres.CodeFollowerStarted, nf, primary.App, nf.App, "replaced="+old.App)
	if err := errors.Join(t.mayChange(), check()); err != nil {
		return err
	}
	dropErr := h.afterDrop()(old)
	h.store.Forget(old.ID)
	return dropErr
}

// primaryOf is the primary of fol now: a failover can have changed it. It was primary.
func (h *handler) primaryOf(fol, primary *postgres.Instance) *postgres.Instance {
	if cur := h.store.Known(fol.ID); cur != nil {
		if now := h.store.Known(cur.LeaderID); now != nil {
			return now
		}
	}
	return primary
}

// replacedResourcesMeta is on the app of a follower that is being replaced:
// the resources that named it before the move. A resource names one instance,
// and its external ID stays that of the first one, so after the move nothing
// else tells which follower the resource left.
const replacedResourcesMeta = "flynn-postgres-replaced-resources"

func (h *handler) recordReplacedResources(old *postgres.Instance) error {
	if h.client == nil {
		return nil
	}
	list, err := h.allResources()
	if err != nil {
		return err
	}
	app, err := h.client.GetApp(old.App)
	if errors.Is(err, controller.ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	ids := replacedResources(app)
	n := len(ids)
	for _, r := range list {
		if namesInstance(r, old) && !slices.Contains(ids, r.ID) {
			ids = append(ids, r.ID)
		}
	}
	if len(ids) == n {
		return nil
	}
	next := *app
	next.Meta = cloneEnv(app.Meta)
	next.Meta[replacedResourcesMeta] = strings.Join(ids, ",")
	return h.client.UpdateAppMeta(&next)
}

func replacedResources(app *ct.App) []string {
	if app == nil || app.Meta[replacedResourcesMeta] == "" {
		return nil
	}
	return strings.Split(app.Meta[replacedResourcesMeta], ",")
}

func namesInstance(r *ct.Resource, inst *postgres.Instance) bool {
	return resourceMatchesInstance(r, inst.App) || resourceMatchesInstance(r, inst.ID)
}

// replacesFollowerMeta on the app of a follower names the one that it replaces. Until a
// resource names it nothing else tells that.
const replacesFollowerMeta = "flynn-postgres-replaces-follower"

// startedReplacement is the replica an earlier try made for old, if any.
func (h *handler) startedReplacement(old, primary *postgres.Instance) (*postgres.Instance, error) {
	nf, err := h.namedReplacement(old, primary)
	lister, ok := h.client.(appListReleaser)
	if nf != nil || err != nil || !ok {
		return nf, err
	}
	apps, err := lister.AppList()
	if err != nil {
		return nil, err
	}
	for _, app := range apps {
		if !pluginkit.IsInstance(app, postgres.IsolatedInstanceApp) || instanceDeleting(app) || app.Meta[replacesFollowerMeta] != old.App {
			continue
		}
		if nf, err := h.store.Get(app.Name); err == nil && nf.Role == postgres.RoleFollower && (nf.LeaderID == primary.ID || nf.LeaderID == primary.App) {
			return nf, nil
		}
	}
	return nil, nil
}

func (h *handler) markReplacement(nf, old *postgres.Instance) error {
	return h.setAppMeta(nf.App, replacesFollowerMeta, old.App)
}

// namedReplacement is the replacement of old that a resource names, if any: one that named
// old names it now.
func (h *handler) namedReplacement(old, primary *postgres.Instance) (*postgres.Instance, error) {
	list, err := h.allResources()
	if err != nil {
		return nil, err
	}
	var recorded []string
	if h.client != nil {
		app, err := h.client.GetApp(old.App)
		if err != nil && !errors.Is(err, controller.ErrNotFound) {
			return nil, err
		}
		recorded = replacedResources(app)
	}
	for _, r := range list {
		if r == nil || !namesInstance(r, old) && !slices.Contains(recorded, r.ID) {
			continue
		}
		app := strings.TrimSpace(r.Env["FLYNN_POSTGRES"])
		if app == "" || app == old.App {
			continue
		}
		nf, err := h.store.Get(app)
		if err != nil || nf.ID == old.ID || nf.Role != postgres.RoleFollower || nf.LeaderID != primary.ID && nf.LeaderID != primary.App {
			continue
		}
		return nf, nil
	}
	return nil, nil
}

// startReplacement starts a replica of primary that can take over from old,
// and waits until it has caught up. It keeps a size of its own that old has (NEW-215).
func (h *handler) startReplacement(t *workTask, old, primary *postgres.Instance) (*postgres.Instance, error) {
	own, err := h.ownSize(old, primary)
	if err != nil {
		return nil, err
	}
	runtime := old.Runtime
	if own == nil && h.client != nil {
		runtime = "" // that of primary
	}
	nf, _, err := h.store.ProvisionTrusted(postgres.ProvisionRequest{
		Starting:     true,
		Follow:       firstNonEmptyLocal(primary.ID, primary.App),
		Mode:         postgres.ModeStreaming,
		Runtime:      runtime,
		Own:          own,
		AutoFailover: old.AutoFailover,
		Replaces:     old.ID,
		Tenant:       firstNonEmptyLocal(old.Tenant, primary.Tenant, primary.App),
		// cutoverAttachedApps rewrites only the host; the old follower's
		// tenants keep authenticating with the same reader login.
		ReaderUser:     old.ReaderUser,
		ReaderPassword: old.ReaderPassword,
	})
	if err != nil {
		return nil, err
	}
	h.replacing.Store(nf.App, joining)
	err = h.startCopy(nf)
	if cur := h.store.Known(nf.ID); err == nil && cur != nil && cur.LeaderID != nf.LeaderID {
		// A failover changed the primary before nf had a release to change.
		err = h.retargetFollowerJob(cur, "")
	}
	if err == nil {
		err = h.markReplacement(nf, old)
	}
	if err != nil {
		h.dropReplacement(nf)
		return nil, err
	}
	if err := h.finishCopy(t, nf, primary); err != nil {
		h.replacing.Delete(nf.App)
		return nil, err
	}
	return nf, nil
}

// primaryAway is how long the primary may not answer before a replacement gives up, and
// copyLook how often it is asked. The old follower is claimed meanwhile, and once the
// primary is lost somebody may have to promote it.
var (
	primaryAway = 30 * time.Second
	copyLook    = 5 * time.Second
)

// finishCopy waits until nf has copied primary, and drops nf when it cannot.
func (h *handler) finishCopy(t *workTask, nf, primary *postgres.Instance) error {
	ctx, cancel := context.WithTimeout(t.context(), postgres.DefaultUpgradeTimeout)
	defer cancel()
	for seen := time.Now(); ; {
		look, end := context.WithTimeout(ctx, copyLook)
		err := h.store.Wait(look, nf.ID)
		looked := look.Err() != nil && ctx.Err() == nil
		end()
		if lost := t.mayChange(); lost != nil {
			err = lost
		} else if err == nil {
			h.noteAgainLocked(nf)
			return nil
		} else if looked {
			if err = h.answers(primary); err == nil {
				seen = time.Now()
				continue
			}
			away := time.Since(seen)
			if away <= primaryAway {
				continue
			}
			err = fmt.Errorf("no answer of the primary for %s", away.Round(time.Second))
		}
		return h.dropCopy(nf, primary, err)
	}
}

// answers is why inst does not run, nil when it does. One whose connections are all in use
// runs.
func (h *handler) answers(inst *postgres.Instance) error {
	if !h.live() {
		return nil
	}
	if _, err := readPosition(postgres.ProbeURL(inst.MaintenanceURL(), "")); !errors.Is(err, pluginkit.ErrNoPosition) {
		return err
	}
	return nil
}

// dropCopy deletes nf, a copy of primary that nothing names, and returns cause. While the
// primary does not answer nf stays: it can have the better copy, and the next try goes on
// with it.
func (h *handler) dropCopy(nf, primary *postgres.Instance, cause error) error {
	if err := h.answers(primary); err != nil {
		h.noteAgainLocked(nf)
		return fmt.Errorf("%w (%s stays, and the next try goes on with it: the primary %s does not answer: %w)", cause, nf.App, primary.App, err)
	}
	h.dropReplacement(nf)
	return cause
}

// dropReplacement deletes nf, unless it can have the only copy: its primary can lose the data
// when nf has them. The reaper deletes it once the primary has them.
func (h *handler) dropReplacement(nf *postgres.Instance) {
	h.replacing.Delete(nf.App)
	err := h.dropIf(h.refuseLastCopy)(nf)
	if errors.Is(err, errLastCopy) || errors.Is(err, errDataUnknown) {
		h.noteAgainLocked(nf)
		return
	}
	h.store.Forget(nf.ID)
}

// replaceIfBroken is one look at fol. A replacement that was started is finished, also when fol
// follows again: some of its apps and its resource can use the new one already.
func (h *handler) replaceIfBroken(t *workTask, fol *postgres.Instance, note followerNote) {
	if h == nil || h.store == nil || !h.live() || fol == nil {
		return
	}
	// This task may just have promoted it.
	if fol = h.store.Known(fol.ID); fol == nil || fol.Role != postgres.RoleFollower || h.changing(fol) {
		return
	}
	// Nearly every follower is connected, and then the controller is not asked (NEW-210).
	look, ok := queryFollower(fol)
	recovering, receiver := look.recovering, look.receiver
	if h.cut.waits(fol.App, look) {
		receiver = ""
	}
	if !ok || receiver == "" {
		h.cut.setCompared(fol.App, "", h.now())
	}
	if !ok {
		h.cut.over(fol.App)
		return
	}
	// One that had more than the promoted follower connects after a start of its job, and has a
	// mix of the data then. It counts as cut off.
	mixes := fol.HadMore != "" && note.ahead == ""
	primary, err := h.store.Get(fol.LeaderID)
	started := false // and fol follows again
	if note.replaced && recovering && receiver != "" && err == nil && primary != nil && !h.replaceRetries.waiting(fol.App, h.now()) {
		nf, err := h.startedReplacement(fol, primary)
		started = err == nil && nf != nil
	}
	if recovering && receiver != "" && !mixes && !started {
		h.lookAtConnected(fol, receiver, note.ahead)
		return
	}
	var has *serverData
	if recovering && err == nil && primary != nil {
		// Before the reasons to wait: the primary writes on meanwhile.
		has, _ = h.noteAhead(fol, primary)
	}
	if h.skipFollowerReplace(fol) != "" {
		h.cut.over(fol.App)
		return
	}
	if err != nil || primary == nil {
		return
	}
	if recovering && !started {
		if has == nil {
			h.cut.over(fol.App)
			return
		}
		if mixes {
			has.replayed = 0 // It can replay the WAL of its primary, and still counts.
		}
		if h.cut.see(fol.App, has.replayed, look, h.now()) < followerCutOff {
			return
		}
		if app, err := h.client.GetApp(fol.App); err != nil || h.now().Before(nextCopy(app)) {
			return
		}
	}
	if err := h.recreateFollower(t, fol, primary); err != nil && h.log != nil {
		h.log.Error("replace broken follower", "app", fol.App, "err", err)
	}
}

// lookAtConnected is the look at fol while its process receiver is connected to its primary.
func (h *handler) lookAtConnected(fol *postgres.Instance, receiver, ahead string) {
	if ahead != "" {
		h.followsAgain(fol, receiver, ahead)
		return
	}
	h.cut.over(fol.App)
	if h.cut.wasCompared(fol.App, receiver, h.now()) {
		return
	}
	primary, err := h.store.Get(fol.LeaderID)
	if err != nil || primary == nil {
		return
	}
	if _, sure := h.noteAhead(fol, primary); sure {
		h.cut.setCompared(fol.App, receiver, h.now())
	}
}

// skipFollowerReplace is why this replica must not be torn down. A second API
// worker used to treat a just-promoted primary as a writable "broken follower"
// of the old leader and replace it (fjord/valley).
func (h *handler) skipFollowerReplace(fol *postgres.Instance) string {
	if h == nil {
		return "not a follower"
	}
	var primary *postgres.Instance
	if h.store != nil && fol != nil && strings.TrimSpace(fol.LeaderID) != "" {
		primary, _ = h.store.Get(fol.LeaderID)
	}
	leaderSwap := false
	leaderGone := false
	leaderDown := false
	if primary != nil {
		// A follower of a stopped primary is what auto-failover promotes;
		// it must not be torn down as broken (NEW-33, as redis NEW-20).
		down, known := primaryObservedDown(h, primary.App)
		leaderDown = down && known
		leaderSwap = h.imageSwapClaimed(primary.App) || h.imageSwapClaimed(fol.LeaderID)
		if h.client != nil && !leaderSwap {
			s, err := h.switchOn(primary.App)
			leaderSwap = err == nil && s != nil
		}
		if h.client != nil {
			if _, err := h.client.GetApp(primary.App); err != nil {
				leaderGone = true
			}
		}
	}
	if why := followerReplaceSkip(fol, primary, livePostgresRole(h.client, folApp(fol)), h.upgradeInProgress(folLeader(fol)) || h.upgradeInProgress(folApp(fol)), leaderSwap, leaderGone, leaderDown); why != "" {
		return why
	}
	if h.followerJobStarting(fol) {
		return "follower starting"
	}
	// The upgrade can run in the other process, and it copies the followers itself.
	if h.locks != nil && primary != nil {
		if held, err := h.locks.Held(); err == nil && held["upgrade/"+primary.App] {
			return "upgrade in progress"
		}
	}
	if h.replaceRetries.waiting(folApp(fol), h.now()) {
		return "the last replacement failed"
	}
	return ""
}

// followerStartGrace is how long a new follower job may take to start
// streaming before it counts as broken.
const followerStartGrace = 2 * time.Minute

// followerJobStarting is true while the follower's newest job is younger than
// followerStartGrace.
func (h *handler) followerJobStarting(fol *postgres.Instance) bool {
	if h == nil || fol == nil || strings.TrimSpace(fol.App) == "" {
		return false
	}
	jobs, err := h.listAppJobs(fol.App)
	if err != nil {
		return false
	}
	now := h.now()
	for _, j := range jobs {
		if !pluginkit.JobWaits(j) || j.CreatedAt == nil {
			continue
		}
		if now.Sub(*j.CreatedAt) < followerStartGrace {
			return true
		}
	}
	return false
}

func folApp(fol *postgres.Instance) string {
	if fol == nil {
		return ""
	}
	return fol.App
}

func folLeader(fol *postgres.Instance) string {
	if fol == nil {
		return ""
	}
	return fol.LeaderID
}

// followerReplaceSkip is the replace-follower guard. liveRole is POSTGRES_ROLE
// on the isolated app (not the in-memory store), so a just-promoted primary is
// not torn down by another worker that still has RoleFollower in memory.
func followerReplaceSkip(fol, primary *postgres.Instance, liveRole string, upgradeBusy, leaderSwap, leaderGone, leaderDown bool) string {
	if fol == nil || fol.Role != postgres.RoleFollower {
		return "not a follower"
	}
	if upgradeBusy {
		return "upgrade in progress"
	}
	switch strings.ToLower(strings.TrimSpace(liveRole)) {
	case "primary", "standalone", "deposed":
		return "live role " + strings.ToLower(strings.TrimSpace(liveRole))
	}
	if primary == nil {
		return "leader missing"
	}
	if primary.Role == postgres.RoleDeposed || primary.Role == postgres.RoleFollower {
		return "leader not primary"
	}
	if leaderSwap {
		return "leader image swap"
	}
	if leaderGone {
		return "leader app gone"
	}
	if leaderDown {
		return "leader down"
	}
	return ""
}

func livePostgresRole(c interface {
	GetAppRelease(string) (*ct.Release, error)
}, app string) string {
	if c == nil {
		return ""
	}
	app = strings.TrimSpace(app)
	if app == "" {
		return ""
	}
	rel, err := c.GetAppRelease(app)
	if err != nil || rel == nil || rel.Env == nil {
		return ""
	}
	return strings.ToLower(strings.TrimSpace(rel.Env["FLYNN_POSTGRES_ROLE"]))
}

// imageSwapClaimed reports whether an API job swaps the image of app. The claim
// has the id of that job, and a job that died does not remove it.
func (h *handler) imageSwapClaimed(app string) bool {
	token := imageSwapClaim(h.client, app)
	if token == "" {
		return false
	}
	plugin, own := os.Getenv("FLYNN_APP_ID"), os.Getenv("FLYNN_JOB_ID")
	if plugin == "" || own == "" || token == own {
		return true
	}
	jobs, err := h.listAppJobs(plugin)
	if err != nil || !slices.ContainsFunc(jobs, func(j *ct.Job) bool { return j != nil && j.ID == own }) {
		return true // This list does not tell.
	}
	return slices.ContainsFunc(jobs, func(j *ct.Job) bool { return pluginkit.JobCanRun(j) && j.ID == token })
}

func imageSwapClaim(c interface {
	GetApp(string) (*ct.App, error)
}, app string) string {
	if c == nil || strings.TrimSpace(app) == "" {
		return ""
	}
	a, err := c.GetApp(strings.TrimSpace(app))
	if err != nil || a == nil {
		return ""
	}
	return strings.TrimSpace(a.Meta[imageSwapMetaKey])
}
