package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/randy-girard/flynn-plugin-postgres"
	controller "github.com/randy-girard/flynn/controller/client"
	ct "github.com/randy-girard/flynn/controller/types"
	"github.com/randy-girard/flynn/pkg/dbruntime"
	"github.com/randy-girard/flynn/pkg/pluginkit"
)

// A switch restarts an instance in another role (DATA-21): an upgrade, a
// promote, an automatic failover, an unfollow, or a restart on the current
// image. An upgrade also puts new followers in place of the old ones. All of them
// are a pluginkit.Adoption with the same rules:
//
//   - One switch at a time per database, for all API jobs (claim). A job that
//     lost its lock does nothing more.
//   - The switch is stored on the app before the first step
//     (pluginkit.MetaSwitch). The failover watch ends one whose job died
//     (startSettling), and promotes nothing before that.
//   - A primary is replaced only after it shut down cleanly and the replica has
//     its last record (proveComplete). Else it starts again.
//   - The new primary registers with discoverd only after it accepted a write
//     and recorded that (postgres.InstanceRecord, Open). Before that an undo
//     closes its release, so it never will. After that it stays the primary,
//     because clients may have written to it.
const (
	switchUpgrade  = "upgrade"
	switchPromote  = "promote"
	switchFailover = "failover"
	switchUnfollow = "unfollow"
	switchRestart  = "restart"
	switchReplace  = "replacement"
	switchRefresh  = "refresh" // of a follower
)

const (
	noteKind = "kind"
	// noteRecords is "true" when the image of the new primary keeps an
	// InstanceRecord. Older ones do not.
	noteRecords = "records"
	// noteOnlyCopy is "true" when the new primary can have the only copy of changes.
	noteOnlyCopy = "only-copy"
	// noteHadMorePrefix is before the app of another follower that had more than the new
	// primary, with EnvHadMore for it.
	noteHadMorePrefix = "had-more/"
	// noteRan is "false" when the new primary never started.
	noteRan = "ran"
	// noteKept is "true" once it is decided that the new primary stays.
	noteKept = "kept"

	switchLocks = "postgres-plugin-locks"
)

// Tests shorten them.
var (
	// stopRecordWait is how long the record of a clean stop can take to show
	// up. The instance writes it before its job ends.
	stopRecordWait = 10 * time.Second
	// recordTimeout is longer than a leader election of discoverd.
	recordTimeout = 30 * time.Second
	// settleBackWait is how long the watch waits for a primary that it started
	// again.
	settleBackWait = 30 * time.Second
	// finishWait is how long the watch tries again to do what is left of a switch
	// that has its new primary, for example to deploy an app. It is longer than a
	// failover of the controller. The switch keeps other changes away meanwhile.
	finishWait = 2 * time.Minute
	// settleAgain is the pause between two such tries. A failover needs the same
	// instances, and gets its turn then.
	settleAgain = 20 * time.Second
)

// errUnfinished says that the instances of a switch are in their new roles, but
// what follows is not done. The switch stays stored, for another try.
var errUnfinished = errors.New("a step after the switch failed")

// errLater says that what is left of a switch waits for a later change of its new
// primary. That is no failed try: to give up would leave the apps on the stopped
// old primary.
var errLater = errors.New("a later change of its new primary is not finished")

// errNotMarked says that the release of a follower that can have more than the new primary does
// not say so yet. It may not follow then: nobody can compare the two again. The switch stays
// stored until it does, however long that takes. It keeps no failover away.
var errNotMarked = errors.New("the release of a follower that can have more than the new primary does not say so yet")

// notMarked is an error that is errNotMarked too.
type notMarked struct{ error }

func (notMarked) Is(target error) bool { return target == errNotMarked }

// dbSwitch makes fol the primary. Without leader there is none to stop.
type dbSwitch struct {
	kind        string
	check       func() error
	fol, leader *postgres.Instance
	// promoted is fol in its new role.
	promoted *postgres.Instance
	// leaderRelease is the release that the primary runs on.
	leaderRelease string
	// target is a WAL position that fol must have replayed. readAt is when a failover read it
	// from leader, zero when leader shut down there.
	target     int64
	haveTarget bool
	readAt     time.Time
	// lostAfter is EnvLostAfter for leader, and deposed EnvDeposed.
	lostAfter, deposed string
	// complete is whether leader shut down and fol has replayed past the last thing that it
	// wrote, which ended before proven.
	complete bool
	proven   int64
	// applied is how far fol is when the primary is stopped and fol has replayed all.
	applied followerWAL
	// note is that of the stored switch.
	note map[string]string
	// ahead is why fol and leader have different data, nil when they have not. onlyCopy is
	// whether nobody else has those of fol, and stopped whether it does not run.
	ahead             error
	onlyCopy, stopped bool
	// force goes on without the proof that fol has every write, and unproved is whether it did.
	force, unproved bool
	// syncLost is why fol does not take over the synchronous replication of leader, nil when it
	// does, or when that is off.
	syncLost error
	// canRun is why leader can still run when fol was promoted by force, "" when it does not.
	canRun string
	// locks is whether the other followers of leader have postgres.MaxLocks.
	locks bool
	// crashing are the jobs of a leader in a crash loop from right before it was
	// stopped.
	crashing []*ct.Job
	// down are the jobs of a lost leader from when the watch saw it down.
	down []*ct.Job
}

// claim takes the lock of each app until release. check fails when one of them
// is lost, or when discoverd does not answer. Until release the store is ahead
// of the releases (changing).
func (h *handler) claim(apps ...string) (check func() error, release func(), err error) {
	check, unlock, err := h.lock(apps...)
	if err != nil {
		return nil, nil, err
	}
	for _, name := range apps {
		// This process can know it from before another one destroyed it.
		if app, err := h.client.GetApp(name); err == nil && instanceDeleting(app) {
			unlock()
			return nil, nil, fmt.Errorf("%s is being removed; nothing was changed", name)
		}
	}
	unmark := h.markSwitching(apps...)
	// Once: later the mark can be that of another change.
	return check, sync.OnceFunc(func() {
		unmark()
		unlock()
	}), nil
}

func (h *handler) markSwitching(apps ...string) (unmark func()) {
	for _, app := range apps {
		h.switching.Store(app, struct{}{})
	}
	return func() {
		for _, app := range apps {
			h.switching.Delete(app)
		}
	}
}

func (h *handler) lock(apps ...string) (check func() error, release func(), err error) {
	if h.locks == nil || h.records == nil {
		return nil, nil, errors.New("the plugin is not connected to discoverd; nothing was changed")
	}
	var held []*pluginkit.Lock
	release = func() {
		for _, lock := range held {
			lock.Release()
		}
	}
	for _, app := range apps {
		lock, err := h.locks.Acquire(app)
		if err != nil {
			release()
			if errors.Is(err, pluginkit.ErrLocked) {
				return nil, nil, fmt.Errorf("a promote, unfollow, upgrade or replacement of %s is already running; retry when it finishes: %w", app, err)
			}
			return nil, nil, fmt.Errorf("nothing was changed: %w", err)
		}
		held = append(held, lock)
	}
	return func() error {
		for _, lock := range held {
			if err := lock.Check(); err != nil {
				return err
			}
		}
		return nil
	}, release, nil
}

// claimRemoval keeps every switch away from inst until release, so that nobody
// removes the copy that a switch goes to, or comes back to. It refuses during a
// switch, also during one that is only stored.
func (h *handler) claimRemoval(inst *postgres.Instance) (check func() error, release func(), err error) {
	if !h.live() || h.client == nil || strings.TrimSpace(inst.App) == "" {
		return func() error { return nil }, func() {}, nil
	}
	check, release, err = h.lock(inst.App)
	if err != nil {
		return nil, nil, err
	}
	if err := h.refuseStored(inst.App); err != nil {
		release()
		return nil, nil, err
	}
	return check, release, nil
}

// refuseStored returns an error while a switch of name is stored.
func (h *handler) refuseStored(name string) error {
	stored, err := h.storedSwitches(name)
	if len(stored) > 0 {
		return fmt.Errorf("a promote, unfollow or upgrade of %s is not finished; the plugin finishes or undoes it as soon as it can. Retry after that; nothing was changed%s", name, h.waitsForMark(stored...))
	}
	return err
}

// waitsForMark says which followers keep the switches on apps stored (errNotMarked), and what
// ends that. It is "" when none does.
func (h *handler) waitsForMark(apps ...*ct.App) string {
	text := ""
	for _, app := range apps {
		s, err := pluginkit.SwitchOf(app)
		if err != nil || s == nil {
			continue
		}
		for _, key := range slices.Sorted(maps.Keys(s.Note)) {
			name, ok := strings.CutPrefix(key, noteHadMorePrefix)
			if !ok {
				continue
			}
			if fol, err := h.liveInstance(name); isNotFound(err) || err == nil && (fol.Role != postgres.RoleFollower || fol.HadMore != "") {
				continue
			}
			text += fmt.Sprintf(". It waits: the release of the follower %[1]s that can have more data is not written yet. If that lasts, remove %[1]s and add a new follower", name)
		}
	}
	return text
}

// storedSwitches returns the apps that have an unfinished switch of name, the
// newest switch first. There are two when the new primary of an unfinished promote
// was replaced or restarted. What is left of the older one depends on how the newer
// one ends. A switch that cannot be read counts for the app that it is on, and as
// the newest.
func (h *handler) storedSwitches(name string) ([]*ct.App, error) {
	apps, err := h.client.AppList()
	if err != nil {
		return nil, fmt.Errorf("%w: look for an unfinished switch of %s: %w", errControllerUnavailable, name, err)
	}
	return slices.DeleteFunc(newestSwitches(apps), func(app *ct.App) bool {
		names := []string{app.Name}
		if s, err := pluginkit.SwitchOf(app); err == nil {
			names = append(names, switchNames(s)...)
		}
		return !slices.Contains(names, name)
	}), nil
}

// newestSwitches returns the apps of instances that have an unfinished switch, the newest first.
func newestSwitches(apps []*ct.App) (found []*ct.App) {
	at := map[*ct.App]time.Time{}
	for _, app := range apps {
		// Else a tenant could write a switch of an instance on an own app.
		if !postgresApp(app) || app.Meta[pluginkit.MetaSwitch] == "" {
			continue
		}
		at[app] = time.Now()
		if s, err := pluginkit.SwitchOf(app); err == nil {
			at[app] = s.At
		}
		found = append(found, app)
	}
	slices.SortStableFunc(found, func(a, b *ct.App) int { return at[b].Compare(at[a]) })
	return found
}

// settleStored ends the unfinished switches of name, which the caller has claimed,
// so that a repeated command need not wait for the watch. After an undo it
// waits until the primary is back. force goes on without it: it may be gone.
//
// When a switch is kept and what is left of it fails, it stays stored for the
// watch, and the command fails with errUnfinished. With force the command goes on:
// it can start a primary that hangs, or replace it. The watch then moves the apps
// to the one that serves (finishForSuccessor).
func (h *handler) settleStored(name string, force bool, check func() error) error {
	apps, err := h.storedSwitches(name)
	if err != nil {
		return err
	}
	for _, app := range apps {
		if err := h.settleOne(app, name, force, check); err != nil {
			return err
		}
	}
	return nil
}

func (h *handler) settleOne(app *ct.App, name string, force bool, check func() error) error {
	s, err := pluginkit.SwitchOf(app)
	if err != nil {
		return err
	}
	what, err := h.settleSwitch(app, name, check, keepUnfinished)
	if force && errors.Is(err, errUnfinished) {
		h.logSwitch("go on although an earlier switch is not finished", "app", app.Name, "err", err)
		return nil
	}
	if err != nil {
		hint := ""
		if errors.Is(err, errNotMarked) {
			hint = h.waitsForMark(app)
		}
		return fmt.Errorf("an earlier switch of %s is not finished, and cannot be ended yet: %w%s", name, err, hint)
	}
	h.logSwitch("settled an unfinished switch", "app", app.Name, "result", what)
	if !strings.HasSuffix(what, settledUndone) || s.Old.App == "" || s.Note[noteKind] == switchReplace {
		return nil
	}
	old, err := h.liveInstance(s.Old.App)
	if err == nil && force {
		_ = h.waitBack(old, settleBackWait)
		return nil
	}
	if err == nil {
		err = h.waitBack(old, manualVerifyTimeout)
	}
	if err != nil {
		return fmt.Errorf("an earlier switch of %s was undone, and its primary is not back yet: %w", name, err)
	}
	return nil
}

func keepUnfinished(error) bool { return false }

// claimSettled is claim, and ends an unfinished switch of the first app. While that
// cannot be done yet it waits, without a lock, because the watch needs them.
func (h *handler) claimSettled(apps ...string) (check func() error, release func(), err error) {
	waits := false
	for deadline := time.Now().Add(followerLockWait); ; time.Sleep(manualPoll) {
		check, release, err = h.claim(apps...)
		if err == nil {
			if err = h.settleStored(apps[0], false, check); err == nil {
				return check, release, nil
			}
			release()
			waits = errors.Is(err, errUnfinished)
		} else {
			waits = waits && errors.Is(err, pluginkit.ErrLocked)
		}
		if !waits || time.Now().After(deadline) {
			return nil, nil, err
		}
	}
}

// noteKept stores in the switch on app that its new primary stays. It served
// clients, and it can run on another release, or not at all, before the rest is
// done. What the switch left in the records does not tell then.
func (h *handler) noteKept(id string) error {
	app, err := h.client.GetApp(id)
	if err != nil {
		return err
	}
	s, err := pluginkit.SwitchOf(app)
	if err != nil || s == nil || s.Note[noteKept] == "true" {
		return err
	}
	if s.Note == nil {
		s.Note = map[string]string{}
	}
	s.Note[noteKept] = "true"
	data, err := json.Marshal(s)
	if err != nil {
		return err
	}
	next := *app
	next.Meta = cloneEnv(app.Meta)
	next.Meta[pluginkit.MetaSwitch] = string(data)
	return h.client.UpdateApp(&next)
}

// settleFollowers ends what a dead process left of a change of a follower of
// leader: an undo makes it copy leader again. The caller has locked leader, so a
// change that runs has not stored anything yet, or only has apps to deploy. It has
// settled the switches of held.
func (h *handler) settleFollowers(leader *postgres.Instance, held ...string) error {
	apps, err := h.client.AppList()
	if err != nil {
		return fmt.Errorf("%w: look for unfinished changes of the followers of %s: %w", errControllerUnavailable, leader.App, err)
	}
	for _, app := range newestSwitches(apps) {
		if s, err := pluginkit.SwitchOf(app); err == nil && slices.ContainsFunc(switchNames(s), func(name string) bool { return slices.Contains(held, name) }) {
			continue
		}
		follows, err := h.followsOrDid(app, leader)
		if err != nil {
			// It can be a database of somebody else.
			h.logSwitch("an instance with an unfinished change cannot be read", "app", app.Name, "err", err)
			return fmt.Errorf("%w: read another instance that has an unfinished change: %w", errControllerUnavailable, err)
		}
		if !follows {
			continue
		}
		what, err := h.settleSwitch(app, "", nil, keepUnfinished)
		if errors.Is(err, errUnfinished) {
			continue // What is left does not need leader, and the watch does it.
		}
		if err != nil {
			return fmt.Errorf("a change of the follower %s is not finished, and cannot be ended yet: %w", app.Name, err)
		}
		h.logSwitch("settled an unfinished switch", "app", app.Name, "result", what)
	}
	return nil
}

// followsOrDid reports whether app, which has a stored switch, follows leader now
// or did before that switch.
func (h *handler) followsOrDid(app *ct.App, leader *postgres.Instance) (bool, error) {
	var releases []*ct.Release
	rel, err := h.client.GetAppRelease(app.ID)
	if err != nil && !isNotFound(err) {
		return false, err
	}
	releases = append(releases, rel)
	if s, err := pluginkit.SwitchOf(app); err == nil && s.New.Release != "" {
		before, err := h.client.GetRelease(s.New.Release)
		if err != nil && !isNotFound(err) {
			return false, err
		}
		releases = append(releases, before)
	}
	return slices.ContainsFunc(releases, func(rel *ct.Release) bool {
		if rel == nil {
			return false
		}
		inst := postgres.InstanceFromEnv(app.ID, "", cloneEnv(rel.Env)) // It may have the name of a retired app.
		return inst != nil && liveInstance{Instance: inst}.follows(leader)
	}), nil
}

// refuseUndecided keeps a failover away from apps with a stored switch that can
// still be undone: that starts the old primary again. One that only has work
// left does not hold up the failover.
func (h *handler) refuseUndecided(apps ...string) error {
	for _, name := range apps {
		stored, err := h.storedSwitches(name)
		if err != nil {
			return err
		}
		for _, app := range stored {
			stays := false
			s, err := pluginkit.SwitchOf(app)
			if err == nil {
				stays, err = h.opened(s)
			}
			if stays {
				err = h.noteKept(app.ID)
			}
			if !stays || err != nil {
				return errors.Join(fmt.Errorf("an earlier switch of %s is not settled yet; nothing was changed", name), err)
			}
		}
	}
	return nil
}

// checkRoles reads the roles under the lock. Until then the other API process
// can have finished a switch that this one has not seen.
func (h *handler) checkRoles(leader, fol string) error {
	for app, want := range map[string]postgres.Role{leader: postgres.RolePrimary, fol: postgres.RoleFollower} {
		inst, err := h.liveInstance(app)
		if err != nil {
			return fmt.Errorf("read the role of %s: %w; nothing was changed", app, err)
		}
		a, err := h.client.GetApp(app)
		if err != nil {
			return fmt.Errorf("read %s: %w; nothing was changed", app, err)
		}
		if instanceDeleting(a) {
			return fmt.Errorf("%s is being removed; nothing was changed", app)
		}
		if inst.Role != want {
			return fmt.Errorf("%s is not the %s any more, its role is %s; nothing was changed", app, want, inst.Role)
		}
	}
	return nil
}

func upRelease(jobs []*ct.Job) string {
	for _, j := range jobs {
		if j != nil && j.State == ct.JobStateUp {
			return j.ReleaseID
		}
	}
	return ""
}

// recordOf returns the record of a running instance and its release. ok is
// false when it has none: its image is older than the records.
func (h *handler) recordOf(app string) (rec postgres.InstanceRecord, release string, ok bool, err error) {
	jobs, err := h.listAppJobs(app)
	if err != nil {
		return rec, "", false, fmt.Errorf("list the jobs of %s: %w", app, err)
	}
	if rec, _, err = h.records.Get(app); err != nil {
		return rec, "", false, fmt.Errorf("read the record of %s: %w", app, err)
	}
	release = upRelease(jobs)
	return rec, release, release != "" && rec.Release == release && !rec.Stopped, nil
}

// waitOpen waits until postgres of app accepts writes on release, or on the
// release of its job when that is empty. The instance itself has checked it: a
// connection from here can fail because the tenants use all of them.
func (h *handler) waitOpen(app, release string, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for {
		rec, running, ok, err := h.recordOf(app)
		if release == "" {
			ok = ok && rec.Open
		} else {
			ok = err == nil && rec.Release == release && rec.Open
		}
		if ok {
			return nil
		}
		if time.Now().After(deadline) {
			if err == nil {
				err = fmt.Errorf("release %q runs, the last start was that of %q", running, rec.Release)
			}
			return fmt.Errorf("%s did not accept a write within %s: %w", app, timeout, err)
		}
		time.Sleep(manualPoll)
	}
}

// waitBack waits until a primary that was started again accepts writes. One on
// an older image has no record.
func (h *handler) waitBack(inst *postgres.Instance, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for {
		err := h.waitOpen(inst.App, "", 0)
		if err == nil {
			return nil
		}
		if _, perr := runSQL(inst.MaintenanceURL(), sqlWriteProbe); perr == nil {
			return nil
		}
		if time.Now().After(deadline) {
			return err
		}
		time.Sleep(manualPoll)
	}
}

// ensureRecords makes sure that the running primary will record its stop, and
// returns its release. One on an older image restarts on the current image.
func (h *handler) ensureRecords(leader *postgres.Instance, check func() error) (string, error) {
	_, release, ok, err := h.recordOf(leader.App)
	if err != nil {
		return "", fmt.Errorf("%w; nothing was changed", err)
	}
	if ok {
		return release, nil
	}
	// Maintenance adds what it lacks; a promote does not wait for that.
	if err := h.restartOnImage(leader, pluginkit.Backfill{Engine: dbruntime.EnginePostgres}, false, check); err != nil {
		return "", fmt.Errorf("primary %s does not record a clean stop, and its restart on the current image failed: %w", leader.App, err)
	}
	if _, release, ok, err = h.recordOf(leader.App); err == nil && !ok {
		err = fmt.Errorf("primary %s has no record of its start", leader.App)
	}
	return release, err
}

// restartOnImage restarts a primary on the current image, with the same data and
// with what it lacks (fill). locks: its followers have postgres.MaxLocks, so it gets them.
func (h *handler) restartOnImage(inst *postgres.Instance, fill pluginkit.Backfill, locks bool, check func() error) error {
	image := controllerArtifactID(h.rolloutImageID())
	if image == "" {
		return errors.New("the id of the plugin image is not known")
	}
	ad := h.settleAdoption(check)
	ad.Note = map[string]string{noteKind: switchRestart, noteRecords: "true"}
	var next *ct.Release
	ad.Prepare = func(rel *ct.Release, _ pluginkit.Identity) error {
		if clusterUpgradeEngine(rel, inst.EngineVersion) {
			return fmt.Errorf("it runs another PostgreSQL version than %s", postgres.EngineVersion())
		}
		rel.ArtifactIDs = []string{image}
		rel.Env["ENGINE_VERSION"] = postgres.EngineVersion()
		rel.Env["POSTGRES_VERSION"] = postgres.EngineVersion()
		if locks {
			rel.Env[postgres.EnvMaxLocks] = strconv.Itoa(postgres.MaxLocks)
		}
		stampInstanceMetricsPort(rel.Env)
		fill.Apply(rel)
		next = rel
		return nil
	}
	ad.Verify = func(pluginkit.Identity) error { return h.waitOpen(inst.App, next.ID, manualVerifyTimeout) }
	err := ad.Promote(h.client, pluginkit.Identity{}, pluginkit.Identity{App: inst.App})
	if err != nil && !errors.Is(err, pluginkit.ErrKept) {
		return err
	}
	h.store.SetEngineVersion(inst.App, postgres.EngineVersion())
	return ad.Done(h.client, inst.App)
}

// clusterUpgradeEngine tells whether rel is for another engine than this
// image. Its data directory does not fit then.
func clusterUpgradeEngine(rel *ct.Release, stored string) bool {
	return !clusterUpgradeSkip(rel, nil, stored)
}

// settleAdoption has what an undo needs. It is the same in every API job.
func (h *handler) settleAdoption(check func() error) pluginkit.Adoption {
	ad := instanceAdoption()
	ad.Resumable = true
	ad.Holding = check
	ad.Served = h.clientsUsed
	ad.Back = h.releaseBack
	return ad
}

func (h *handler) switchAdoption(sw *dbSwitch) (pluginkit.Adoption, error) {
	ad := h.settleAdoption(sw.check)
	rec, _, records, err := h.recordOf(sw.fol.App)
	if err != nil {
		return ad, fmt.Errorf("%w; nothing was changed", err)
	}
	ad.Note = map[string]string{noteKind: sw.kind}
	if records = records || sw.stopped && rec.Release != ""; records {
		ad.Note[noteRecords] = "true"
	}
	if sw.onlyCopy {
		ad.Note[noteOnlyCopy] = "true"
	}
	sw.note = ad.Note
	if sw.leader != nil {
		ad.Stopped = func() error {
			if err := h.waitCutOff(sw); err != nil {
				return err
			}
			if err := h.proveComplete(sw); err != nil {
				return err
			}
			if sw.kind != switchUpgrade { // That copies them again.
				h.noteHadMore(sw, ad.Note)
			}
			// Its data is old from now on. Deposed refuses to start.
			deposed := *sw.leader
			deposed.Role, deposed.ReadOnly = postgres.RoleDeposed, true
			if sw.kind != switchUpgrade {
				deposed.LeaderID = sw.fol.ID
			}
			if _, complete, _ := h.syncComplete(sw.leader.App, sw.fol.App); !sw.readAt.IsZero() && !complete {
				sw.lostAfter = postgres.LostAfter(sw.target, sw.readAt, volumeOfLast(slices.Concat(sw.down, sw.crashing)))
			}
			deposed.LostAfter = sw.lostAfter
			if sw.kind != switchUpgrade { // The reaper of pluginkit removes what that puts aside.
				sw.deposed = h.deposedNow(sw)
			}
			deposed.Deposed = sw.deposed
			if err := h.stampIsolatedRole(&deposed); err != nil {
				return fmt.Errorf("stamp %s deposed: %w", sw.leader.App, err)
			}
			return nil
		}
	}
	var next *ct.Release
	ad.Prepare = func(rel *ct.Release, id pluginkit.Identity) error {
		sw.promoted.App, sw.promoted.ServiceHost, sw.promoted.TLSCA = id.App, id.ServiceHost, id.TLSCA
		rel.Env = isolatedRoleEnv(sw.promoted, rel.Env, nil)
		delete(rel.Env, envReseed)
		if sw.locks {
			rel.Env[postgres.EnvMaxLocks] = strconv.Itoa(postgres.MaxLocks)
		}
		next = rel
		return nil
	}
	ad.Verify = func(id pluginkit.Identity) error {
		if records {
			return h.waitOpen(id.App, next.ID, manualVerifyTimeout)
		}
		return h.verifyWritable(sw.promoted, sw.target, sw.haveTarget, manualVerifyTimeout)
	}
	return ad, nil
}

// proveComplete runs when the primary is stopped and before anything is done to
// fol: has fol every write that the primary acknowledged? The shutdown
// checkpoint is the last thing that postgres writes, so fol has everything when
// it replayed past it. Without that record the primary was killed, and what it
// had not sent is only in its own volume.
func (h *handler) proveComplete(sw *dbSwitch) error {
	if sw.stopped {
		return nil // Its user has decided, and it cannot be asked.
	}
	// The watch decided on a failover with what it knows of the dead primary.
	if sw.kind != switchFailover {
		end, err := h.stoppedAt(sw.leader.App, sw.leaderRelease)
		if err == nil {
			sw.target, sw.haveTarget = end+1, true
		} else if !sw.force {
			return err
		} else {
			sw.unproved = true
		}
	} else if sw.crashing != nil {
		end, err := h.crashTarget(sw)
		if err != nil {
			return fmt.Errorf("read how far primary %s was when it stopped: %w", sw.leader.App, err)
		}
		sw.target, sw.readAt = end.wal, end.readAt
	} else if sw.down != nil {
		if err := h.refuseRanAgain(sw.leader, sw.down); err != nil {
			return err
		}
	}
	var err error
	sw.applied, err = h.waitApplied(sw.fol, sw.target, sw.haveTarget)
	if err == nil {
		// A position that the watch read is not the end of the primary, and a forced promote
		// has none that counts.
		sw.proven = sw.target
		sw.complete = sw.haveTarget && sw.readAt.IsZero() && !sw.unproved && sw.ahead == nil && sw.applied.replayed >= sw.target
		// The primary can have been seen inside a record that fol has only a part of. As a
		// primary fol writes from before that record.
		sw.target = min(sw.target, sw.applied.replayed)
	}
	if err == nil || !sw.force {
		return err
	}
	var lacks error
	if sw.applied, lacks = h.waitApplied(sw.fol, 0, false); lacks != nil {
		return lacks
	}
	sw.unproved = true
	h.logSwitch("FORCED PROMOTE: the follower lacks writes of the primary, they are lost", "primary", sw.leader.App, "follower", sw.fol.App, "err", err)
	return nil
}

// stoppedAt returns the position of the shutdown checkpoint of app's last run.
func (h *handler) stoppedAt(app, release string) (int64, error) {
	deadline := time.Now().Add(stopRecordWait)
	for {
		rec, _, err := h.records.Get(app)
		if err == nil && rec.Stopped && rec.Release == release {
			return rec.WAL, nil
		}
		if time.Now().After(deadline) {
			if err != nil {
				return 0, fmt.Errorf("read how primary %s stopped: %w", app, err)
			}
			return 0, fmt.Errorf("primary %s did not shut down cleanly in time, so its last writes may be only in its own volume", app)
		}
		time.Sleep(manualPoll)
	}
}

// switchService is the service that the new primary of s registers first. Its
// record is there.
func switchService(s *pluginkit.Switch) string {
	if s.Retired != "" {
		return s.Original
	}
	return s.Temp
}

var errOpened = errors.New("opened")

// opened tells whether the new primary of s stays, as clientsUsed does, and
// changes nothing.
func (h *handler) opened(s *pluginkit.Switch) (bool, error) {
	if s.Next == "" {
		return false, nil
	}
	if s.Note[noteKept] == "true" {
		return true, nil
	}
	switch {
	case s.Note[noteKind] == switchReplace:
		return h.replacementRuns(s)
	case s.Note[noteKind] == switchRefresh:
		return h.wantsJob(s.New.App, s.Next)
	case s.Note[noteRecords] != "true":
		return h.everStarted(s.New.App, s.Next)
	}
	rec, _, err := h.records.Get(switchService(s))
	return err == nil && openedAs(s, rec), err
}

func openedAs(s *pluginkit.Switch, rec postgres.InstanceRecord) bool {
	// After a failover there is no primary to go back to, and the replica has left
	// its place in the old WAL as soon as it started.
	return rec.Release == s.Next && (rec.Open || s.Note[noteKind] == switchFailover)
}

// replacementRuns tells whether the new follower of s runs on the release that the
// switch made, or on a later one: a promote or a failover of their primary
// restarts it on the new one.
func (h *handler) replacementRuns(s *pluginkit.Switch) (bool, error) {
	jobs, err := h.client.JobList(s.New.App)
	return slices.ContainsFunc(jobs, func(j *ct.Job) bool {
		return j != nil && j.State == ct.JobStateUp && j.ReleaseID != s.New.Release && j.ReleaseID != s.New.Running
	}), err
}

// clientsUsed is Adoption.Served. When it answers no, the release is closed.
func (h *handler) clientsUsed(s *pluginkit.Switch) (used bool, err error) {
	if s.Note[noteKept] == "true" {
		return true, nil
	}
	if s.Note[noteKind] == switchRefresh {
		// The scheduler starts it, when it does not run yet.
		return h.wantsJob(s.New.App, s.Next)
	}
	if s.Note[noteKind] == switchReplace {
		// A follower has no writes of its own. The new one stays if it runs.
		return h.replacementRuns(s)
	}
	if s.Note[noteRecords] != "true" {
		// Such an instance registers as soon as it runs.
		return h.everStarted(s.New.App, s.Next)
	}
	_, err = postgres.UpdateInstanceRecord(h.records, switchService(s), recordTimeout, func(rec *postgres.InstanceRecord) error {
		if used = openedAs(s, *rec); used {
			return errOpened
		}
		// An earlier try to settle this may have started the old primary, whose
		// record is in the same place after an upgrade.
		s.Note[noteRan] = fmt.Sprint(rec.Release == s.Next || rec.IsClosed(s.Next))
		rec.Close(s.Next)
		return nil
	})
	if used {
		return true, nil
	}
	return false, err
}

// wantsJob tells whether the scheduler runs app on release, or will.
func (h *handler) wantsJob(app, release string) (bool, error) {
	f, err := h.client.GetFormation(app, release)
	if errors.Is(err, controller.ErrNotFound) {
		return false, nil
	}
	return err == nil && f != nil && f.Processes[postgres.ProcessName] > 0, err
}

func (h *handler) everStarted(app, release string) (bool, error) {
	if wants, err := h.wantsJob(app, release); err != nil || wants {
		return wants, err
	}
	jobs, err := h.client.JobList(app)
	for _, j := range jobs {
		if j != nil && j.ReleaseID == release {
			return true, nil
		}
	}
	return false, err
}

// envReseed makes a follower copy its primary again, once per value (start.sh).
const envReseed = "FLYNN_POSTGRES_RESEED"

// releaseBack is Adoption.Back. A replica that has started as a primary has left the history of
// the old one. It wrote WAL of its own on a new timeline, and cannot follow any more. On an image
// from before DATA-112 the timeline is the same, and replication would go on over that WAL with
// wrong data. So it gets a new copy, but not when it can have the only copy of changes: then it
// stays stopped.
func (h *handler) releaseBack(s *pluginkit.Switch) (string, error) {
	if s.Note[noteOnlyCopy] == "true" {
		return "", nil
	}
	if s.Next == "" || s.Note[noteRecords] != "true" || s.Note[noteRan] == "false" || s.Note[noteKind] == switchRestart {
		return s.New.Release, nil
	}
	rel, err := h.client.GetRelease(s.New.Release)
	if err != nil {
		return "", err
	}
	next := *rel
	next.ID = ""
	next.Env = cloneEnv(rel.Env)
	next.Env[envReseed] = s.Next
	delete(next.Env, postgres.EnvHadMore)
	if err := h.client.CreateRelease(s.New.App, &next); err != nil {
		return "", err
	}
	return next.ID, nil
}

// switchOn returns the unfinished switch that is stored on app.
func (h *handler) switchOn(app string) (*pluginkit.Switch, error) {
	if h.client == nil {
		return nil, nil
	}
	a, err := h.client.GetApp(app)
	if err != nil {
		return nil, err
	}
	return pluginkit.SwitchOf(a)
}

// startSettling ends the switches whose API job died, or lost the controller or
// its lock in the middle. Only the holder of the failover lease calls it, on
// every tick. Until such a switch is settled, considerFailover leaves its
// instances alone. One that has begun to settle goes on without the lease: it
// has the lock.
func (h *handler) startSettling(term *failoverTerm, apps []*ct.App) {
	if !h.live() || h.locks == nil || h.records == nil {
		return
	}
	// Of two switches with an app in common, only the first starts now.
	for _, app := range newestSwitches(apps) {
		names := []string{app.Name}
		if s, err := pluginkit.SwitchOf(app); err == nil {
			names = switchNames(s)
		}
		key := "settle " + app.ID
		if term.down.failedSince(key, h.now().Add(-settleAgain)) {
			continue
		}
		h.work.start(term.ctx, h.promotes, names, func(*workTask) {
			start := h.now()
			what, err := h.settleSwitch(app, "", nil, func(err error) bool {
				return !errors.Is(err, errLater) && term.down.failedFor(key, start) >= finishWait
			})
			switch {
			case errors.Is(err, errLater):
				term.down.waited(key, h.now())
			case errors.Is(err, errUnfinished):
				term.down.failed(key, start, h.now())
			}
			switch {
			case errors.Is(err, pluginkit.ErrLocked):
				// It still runs, or a later change does.
			case err != nil:
				if term.down.firstNote(key, err.Error()) {
					h.logSwitch("an unfinished switch cannot be settled yet", "app", app.Name, "err", err)
				}
			case what != "":
				term.down.forget(key)
				h.logSwitch("settled an unfinished switch", "app", app.Name, "result", what)
			}
		})
	}
}

func switchNames(s *pluginkit.Switch) []string {
	names := []string{s.Temp}
	if s.Original != "" {
		names = append(names, s.Original)
	}
	return names
}

func postgresApp(app *ct.App) bool {
	_, retired := pluginkit.RetiredFrom(app, postgres.IsolatedInstanceApp)
	return retired || pluginkit.IsInstance(app, postgres.IsolatedInstanceApp)
}

// settledUndone ends what settleSwitch says about a switch that it undid.
const settledUndone = " undone"

// settleSwitch ends the switch that is stored on app. held is an app that the
// caller has claimed, with its check, or "". When the new primary stays and what
// follows fails, the switch stays too (errUnfinished), unless giveUp says so:
// then the user gets an event, and nobody tries again.
func (h *handler) settleSwitch(app *ct.App, held string, heldCheck func() error, giveUp func(error) bool) (what string, err error) {
	s, err := pluginkit.SwitchOf(app)
	if err != nil {
		return "", err
	}
	names := slices.DeleteFunc(switchNames(s), func(name string) bool { return name == held })
	check, release, err := h.claim(names...)
	if err != nil {
		return "", err
	}
	defer release()
	if held != "" {
		own := check
		check = func() error { return errors.Join(heldCheck(), own()) }
	}
	// The job that did the switch may have finished it by now.
	if s, err = h.switchOn(app.ID); err != nil || s == nil {
		return "", err
	}
	ad := h.settleAdoption(check)
	kept, err := ad.Settle(h.client, s)
	if err != nil {
		return "", err
	}
	kind := s.Note[noteKind]
	if !kept {
		if kind == switchUpgrade || kind == switchReplace {
			h.dropUndoneCopy(s)
		}
		return kind + settledUndone, nil
	}
	if err := h.noteKept(app.ID); err != nil {
		return "", fmt.Errorf("store that %s stays: %w", s.New.App, err)
	}
	if err := h.finishSwitch(s); err != nil {
		if errors.Is(err, errNotMarked) || !giveUp(err) {
			return "", fmt.Errorf("%s: %w: %w", kind, errUnfinished, err)
		}
		h.reportUnfinished(s, err)
	}
	return kind + " finished", ad.Done(h.client, app.ID)
}

// reportUnfinished tells the user what is left of a switch that nobody comes
// back to.
func (h *handler) reportUnfinished(s *pluginkit.Switch, err error) {
	name := switchService(s)
	command := "pg:promote " + name
	// A deploy keeps the address and the login of the release that runs. Only
	// attaching gives the app those of the resource.
	const attach = "detaching the database from the app and attaching it again (flynn addons:detach, flynn addons:attach)"
	if now, liveErr := h.liveInstance(s.New.App); liveErr == nil && isReplica(now) {
		command = attach // finishForSuccessor
	}
	switch s.Note[noteKind] {
	case switchUnfollow:
		command = "pg:unfollow " + name
	case switchReplace:
		command = attach
	}
	h.logSwitch("a finished switch left work", "app", name, "kind", s.Note[noteKind], "repair", command, "err", err)
	h.emitTopology(postgres.CodeSwitchUnfinished, &postgres.Instance{App: name}, "", name, fmt.Sprintf("%v; %s does the rest", err, command))
}

// dropUndoneCopy deletes the copy of an upgrade when the old primary serves
// again. Else it stays, and reapOrphanPostgresApps keeps it as long as the
// primary does not run. A copy of a follower is no use to anybody.
func (h *handler) dropUndoneCopy(s *pluginkit.Switch) {
	if s.Note[noteKind] == switchUpgrade {
		old, err := h.liveInstance(s.Old.App)
		if err == nil {
			err = h.waitBack(old, settleBackWait)
		}
		if err != nil {
			h.logSwitch("the copy of an undone upgrade stays", "app", s.Original, "copy", s.Temp, "err", err)
			return
		}
	}
	if h.dropIf(h.refuseLastCopy)(&postgres.Instance{App: s.Temp}) == nil {
		h.store.Forget(s.Temp)
	}
}

// liveInstance reads an instance from the app with this id.
func (h *handler) liveInstance(id string) (*postgres.Instance, error) {
	app, err := h.client.GetApp(id)
	if err != nil {
		return nil, err
	}
	rel, err := h.client.GetAppRelease(app.ID)
	if err != nil {
		return nil, err
	}
	inst := postgres.InstanceFromEnv(app.ID, "", rel.Env)
	if inst == nil {
		return nil, fmt.Errorf("the release of %s is not one of an instance", app.Name)
	}
	inst.App = app.Name
	return inst, nil
}

// finishSwitch does what follows a switch whose own job is gone.
func (h *handler) finishSwitch(s *pluginkit.Switch) error {
	kind := s.Note[noteKind]
	if kind == switchRestart || kind == switchRefresh {
		return nil
	}
	// This needs no answer of the new primary. What follows does, and can be given up.
	if err := h.markHadMore(s.Note); err != nil {
		return err
	}
	fol, err := h.liveInstance(s.New.App)
	if err != nil {
		return err
	}
	if kind == switchUnfollow {
		// The former release names the leader, where its login has to go.
		if rel, err := h.client.GetRelease(s.New.Release); err == nil {
			if was := postgres.InstanceFromEnv(fol.ID, fol.App, cloneEnv(rel.Env)); was != nil && was.Role == postgres.RoleFollower {
				was.App = fol.App
				fol = h.store.Refresh(was)
			}
		}
		_, err := h.finishUnfollow(fol)
		return err
	}
	if kind == switchUpgrade || kind == switchReplace {
		old, err := h.liveInstance(s.Old.App)
		if err != nil {
			return err
		}
		h.store.Refresh(fol)
		if kind == switchUpgrade {
			return h.cutoverAttachedApps(old, byStableName(fol))
		}
		if err := h.cutoverAttachedApps(old, fol); err != nil {
			return err
		}
		return h.afterDrop()(old)
	}
	if isReplica(fol) {
		return h.finishForSuccessor(s, fol)
	}
	rel, err := h.instanceRelease(fol)
	if err != nil {
		return err
	}
	all, old, err := h.retiredFor(fol)
	if err != nil {
		return err
	}
	if old == nil {
		return fmt.Errorf("no primary is retired for %s", fol.App)
	}
	if cur := h.store.Known(fol.App); cur != nil {
		fol = cur
	} else {
		fol.Role = postgres.RoleFollower // so that this process reports the promotion
	}
	_, err = h.finishPromote(fol, rel, all, old, promoteOptions{PrimaryDown: kind == switchFailover, Settling: true, Note: s.Note})
	return err
}

// finishForSuccessor does what is left of a promote when its new primary, was, is
// none any more: a failover followed. To record the promote now would make was a
// primary again, next to the one that serves.
func (h *handler) finishForSuccessor(s *pluginkit.Switch, was *postgres.Instance) error {
	if s.Note[noteKind] == switchFailover {
		return nil // The apps use a name that went to the successor.
	}
	cur := was
	for range 10 {
		if err := h.refuseLater(cur, s); err != nil {
			return err
		}
		if !isReplica(cur) {
			break
		}
		next, err := h.liveInstance(cur.LeaderID)
		if err != nil {
			return fmt.Errorf("the primary after %s: %w", cur.App, err)
		}
		cur = next
	}
	if cur.Role != postgres.RolePrimary {
		return fmt.Errorf("no primary is known after %s", was.App)
	}
	// Nobody may promote a follower of cur while the apps move to it.
	_, release, err := h.claim(cur.App)
	if err != nil {
		return fmt.Errorf("%w: %w", errLater, err)
	}
	defer release()
	now, err := h.liveInstance(cur.App)
	if err != nil {
		return err
	}
	if now.Role != postgres.RolePrimary {
		return fmt.Errorf("%w: %s was the primary a moment ago", errLater, cur.App)
	}
	all, old, err := h.retiredFor(was)
	if err != nil || old == nil {
		return err // Without an error the old primary was destroyed since.
	}
	target := h.store.Refresh(cur)
	if target.StableService() == was.App {
		// A failover keeps the name and the login. The apps that had moved to was
		// stay on them, and the rest goes there too.
		target = promotedCopy(was, old.Instance, false)
	}
	errs := []error{
		// A resource can name cur already, and still have the URLs of old.
		h.cutoverAttachedApps(old.Instance, target, cur.App),
		h.nameServingPrimary(&postgres.PromoteResult{Promoted: cur, PreviousLeader: was}),
	}
	for _, l := range all {
		if l.Role == postgres.RoleFollower && l.follows(old.Instance) {
			errs = append(errs, fmt.Errorf("follower %s copies %s, which is stopped; destroy it and add another one", l.App, old.App))
		}
	}
	return errors.Join(errs...)
}

// refuseLater returns an error while inst has another stored switch than s: what
// it changed can still be undone.
func (h *handler) refuseLater(inst *postgres.Instance, s *pluginkit.Switch) error {
	stored, err := h.storedSwitches(inst.App)
	if err != nil {
		return err
	}
	for _, app := range stored {
		if app.ID != s.Old.App {
			return fmt.Errorf("%w: a switch of %s is stored", errLater, inst.App)
		}
	}
	return nil
}

// retiredReplaced is RetiredReaper.Serving: does current do the work of
// retired? A retired primary goes only when current is the primary and accepts
// a write now, and has the data of the retired one.
func (h *handler) retiredReplaced(current, retired *ct.App) (bool, error) {
	old, err := h.client.GetAppRelease(retired.ID)
	if err != nil {
		return false, err
	}
	if strings.EqualFold(strings.TrimSpace(old.Env["FLYNN_POSTGRES_ROLE"]), "follower") {
		return true, nil
	}
	rel, err := h.client.GetAppRelease(current.ID)
	if err != nil {
		return false, err
	}
	if !strings.EqualFold(strings.TrimSpace(rel.Env["FLYNN_POSTGRES_ROLE"]), "primary") {
		return false, nil
	}
	inst := postgres.InstanceFromEnv(current.ID, current.Name, rel.Env)
	if inst == nil {
		return false, nil
	}
	if _, err := runSQL(inst.MaintenanceURL(), sqlWriteProbe); err != nil {
		return false, nil
	}
	return hasDataOf(inst, retired)
}

func (h *handler) logSwitch(msg string, ctx ...any) {
	if h.log != nil {
		h.log.Warn(msg, ctx...)
	}
}
