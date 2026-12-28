package main

import (
	"errors"
	"fmt"
	"maps"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/julienschmidt/httprouter"

	"github.com/randy-girard/flynn-plugin-postgres"
	ct "github.com/randy-girard/flynn/controller/types"
	"github.com/randy-girard/flynn/pkg/httphelper"
	"github.com/randy-girard/flynn/pkg/pluginkit"
)

// Synchronous replication of a database (DATA-151): each commit waits until the follower that a
// failover promotes has it. The API says in the record of the primary which one that is, and the
// job of the primary does the rest (cmd/flynn-postgres/sync.go). The followers have the setting
// too, for the time after their promote. The primary decides for all of them (tendSync), so what
// a process that died has left half done is finished or undone.

var (
	// syncConfirmWait is how long pg:sync waits for the job of the primary, and for the follower
	// to confirm the first commit.
	syncConfirmWait = 30 * time.Second
	// syncCopyWait is how long it waits for a follower that starts again or catches up.
	syncCopyWait = time.Minute
	// syncChangeWait is how long a change of the plugin waits for the follower.
	syncChangeWait = 10 * time.Second
	// olderImageAfter is how long the record of an instance that runs has to be without a state. The
	// job puts one back within 2 seconds.
	olderImageAfter = 10 * time.Second
)

var (
	errNoSync = errors.New("its image is from before synchronous replication")
	// errOtherOrder is the answer when somebody has changed an order since it was read.
	errOtherOrder = errors.New("its order was changed meanwhile")
	errSaidOff    = errors.New("pg:sync off was given meanwhile")
)

// syncAnswer is the answer to pg:sync.
type syncAnswer struct {
	App string `json:"app"`
	// Synchronous is what pg:info says.
	Synchronous string `json:"synchronous"`
}

func (h *handler) sync(w http.ResponseWriter, r *http.Request, p httprouter.Params) {
	var body struct {
		// State is on, off, or empty for a question.
		State string `json:"state"`
	}
	err := decode(r, &body)
	var inst *postgres.Instance
	if err == nil {
		inst, err = h.setSync(p.ByName("id"), strings.TrimSpace(body.State))
	}
	var rec postgres.InstanceRecord
	if err == nil {
		rec, _, err = h.records.Get(inst.App)
	}
	if err != nil {
		writeAPIError(w, err)
		return
	}
	said := syncState(inst.App, rec)
	if said == "" {
		said = "off, until pg:maintenance: " + errNoSync.Error()
	}
	httphelper.JSON(w, 200, syncAnswer{App: inst.App, Synchronous: said})
}

func (h *handler) setSync(id, state string) (*postgres.Instance, error) {
	if state != "" && state != "on" && state != "off" {
		return nil, fmt.Errorf("the state of synchronous replication is on or off, not %q", state)
	}
	if !h.live() || h.records == nil {
		return nil, errors.New("the plugin is not connected to the cluster")
	}
	// First of all: pg:sync off has no lock, and each one from now on counts. The rest asks the
	// controller, and that can be slow.
	app := id
	if inst := h.store.Known(id); inst != nil {
		app = inst.App
	}
	var before postgres.InstanceRecord
	var err error
	if state == "on" {
		if before, _, err = h.records.Get(app); err != nil {
			return nil, fmt.Errorf("read the record of %s: %w", app, err)
		}
	}
	inst, err := h.refreshInstance(id)
	if err != nil {
		return nil, err
	}
	if state == "on" && inst.App != app { // id was another name of it.
		if before, _, err = h.records.Get(inst.App); err != nil {
			return nil, fmt.Errorf("read the record of %s: %w", inst.App, err)
		}
	}
	if isReplica(inst) {
		leader := inst.LeaderID
		if known := h.store.Known(leader); known != nil {
			leader = known.App
		}
		return nil, fmt.Errorf("%s is a follower, or was a primary: synchronous replication belongs to the primary %s", inst.App, leader)
	}
	switch state {
	case "on":
		err = h.syncOn(inst, before.Offs())
	case "off":
		err = h.syncOff(inst)
	}
	return inst, err
}

// syncOn returns when the follower of primary that a failover promotes confirms each commit. When
// that fails the option is off again. offs is InstanceRecord.Offs at the start of the command.
func (h *handler) syncOn(primary *postgres.Instance, offs int64) error {
	_, release, err := h.claim(primary.App)
	if err != nil {
		return fmt.Errorf("synchronous replication is not turned on: %w", err)
	}
	defer release()
	refused := func(format string, args ...any) error {
		return fmt.Errorf("synchronous replication of %s is not turned on: %w", primary.App, fmt.Errorf(format, args...))
	}
	followers, err := h.refreshFollowers(primary)
	if err != nil {
		return refused("%w", err)
	}
	rec, _, err := h.records.Get(primary.App)
	if err != nil {
		return refused("read its record: %w", err)
	}
	if on, known := rec.SyncWanted(); !known {
		return refused("%w. Run pg:maintenance first", errNoSync)
	} else if on && rec.SyncState.On {
		return nil // tendSync looks for the follower.
	}
	fol, err := h.syncFollower(primary)
	if err != nil {
		return refused("%w", err)
	}

	// First the followers: once the option is on, a failover must not end it. tendSync does those
	// again that are no target of a failover.
	for _, app := range followers {
		if err := h.orderSync(app, postgres.SyncOrder{On: true}); err != nil && app == fol.App {
			return errors.Join(refused("follower %s: %w. Run pg:maintenance first", app, err), h.syncOff(primary))
		}
	}
	undo := func(err error) error {
		if back := h.syncOff(primary); back != nil {
			return fmt.Errorf("%w. %w", err, back)
		}
		return fmt.Errorf("%w. It is off again", err)
	}
	var at postgres.InstanceRecord
	ready := func(rec postgres.InstanceRecord) bool {
		at = rec
		return rec.Named && rec.Open && rec.SyncState != nil && rec.SyncState.On
	}
	if !h.waitSync(fol.App, syncCopyWait, ready) {
		if !at.Named {
			return undo(refused("the job of follower %s did not start again to tell its primary its name", fol.App))
		}
		return undo(refused("follower %s did not take the setting: its job does not run, or does not reach discoverd", fol.App))
	}
	for deadline := time.Now().Add(syncCopyWait); !h.replicaHealthy(fol, primary); time.Sleep(manualPoll) {
		if time.Now().After(deadline) {
			return undo(refused("follower %s is not connected, or has not caught up. pg:wait %s tells when it has", fol.App, fol.App))
		}
	}
	err = h.changeOrder(primary.App, postgres.SyncOrder{On: true, Standby: fol.App, Of: at.Release}, func(now postgres.InstanceRecord) bool {
		return now.Offs() == offs
	})
	if errors.Is(err, errOtherOrder) {
		return undo(refused("%w", errSaidOff))
	}
	if err != nil {
		return undo(refused("%w", err))
	}
	confirms := h.waitSync(primary.App, syncConfirmWait, func(rec postgres.InstanceRecord) bool {
		at = rec
		return rec.Offs() != offs || rec.SyncState != nil && rec.SyncState.On && rec.SyncState.Standby == fol.App
	})
	if at.Offs() != offs {
		return undo(refused("%w", errSaidOff))
	}
	if !confirms {
		return undo(refused("follower %s did not confirm a commit within %s", fol.App, syncConfirmWait))
	}
	return nil
}

// syncFollower is the follower that is to confirm the commits of primary.
func (h *handler) syncFollower(primary *postgres.Instance) (*postgres.Instance, error) {
	system, err := h.systemReplicas()
	if err != nil {
		return nil, fmt.Errorf("read which followers a failover promotes: %w", err)
	}
	targets := h.syncTargets(primary, system)
	if len(targets) == 0 && system {
		return nil, errors.New("the platform has no replica of it yet, which a failover can promote. It makes one when another host has room")
	}
	if len(targets) == 0 {
		return nil, fmt.Errorf("it has no follower that a failover can promote. Add one on another host with pg:follow %s --auto-failover", primary.App)
	}
	fol := targets[0]
	on, err := h.hostOf(primary.App)
	if err != nil {
		return nil, err
	}
	at, err := h.hostOf(fol.App)
	if err != nil {
		return nil, err
	}
	if at == "" || on == "" {
		return nil, fmt.Errorf("%s and its follower %s do not both run", primary.App, fol.App)
	}
	if on == at {
		return nil, fmt.Errorf("follower %s is on the host of its primary, %s, so both are lost with it", fol.App, on)
	}
	return fol, nil
}

func (h *handler) hostOf(app string) (string, error) {
	jobs, err := h.listAppJobs(app)
	if err != nil {
		return "", fmt.Errorf("list the jobs of %s: %w", app, err)
	}
	if i := slices.IndexFunc(jobs, pluginkit.JobRuns); i >= 0 {
		return jobs[i].HostID, nil
	}
	return "", nil
}

// systemReplicas tells whether a failover promotes the replicas of the platform.
func (h *handler) systemReplicas() (bool, error) {
	mode, err := h.currentAvailability()
	return mode == postgres.AvailabilitySystem, err
}

// syncTargets are the followers of primary that a failover can promote.
func (h *handler) syncTargets(primary *postgres.Instance, system bool) (out []*postgres.Instance) {
	for _, fol := range h.store.All() {
		if fol == nil || fol.Role != postgres.RoleFollower || fol.PlatformReplica != system || !system && !fol.AutoFailover {
			continue
		}
		if leader := h.store.Known(fol.LeaderID); leader != nil && leader.App == primary.App {
			out = append(out, fol)
		}
	}
	slices.SortFunc(out, func(a, b *postgres.Instance) int { return strings.Compare(a.App, b.App) })
	return out
}

// syncOff ends the waiting of commits. It needs no follower, and no lock: also while a promote
// hangs, a user can let the writes go on.
func (h *handler) syncOff(primary *postgres.Instance) error {
	// First the followers: when one of them is promoted meanwhile, it is off there too. And once
	// more after the primary: until then a promote gives its follower the option (keepSync).
	followers := func() {
		for _, app := range h.followerApps(primary) {
			_ = h.orderSync(app, postgres.SyncOrder{}) // tendSync does it again.
		}
	}
	followers()
	err := h.orderSync(primary.App, postgres.SyncOrder{})
	if errors.Is(err, errNoSync) {
		return nil
	}
	followers()
	if err != nil {
		return fmt.Errorf("synchronous replication of %s is not turned off: %w", primary.App, err)
	}
	if !h.waitSync(primary.App, syncConfirmWait, func(rec postgres.InstanceRecord) bool {
		return rec.SyncState == nil || rec.SyncState.Equal(postgres.SyncState{})
	}) {
		return fmt.Errorf("the job of %s has not turned synchronous replication off yet: it does not run, or does not reach discoverd. It does that as soon as it can, and writes can wait until then", primary.App)
	}
	return nil
}

// orderSync writes order in the record of app.
func (h *handler) orderSync(app string, order postgres.SyncOrder) error {
	return h.changeOrder(app, order, func(postgres.InstanceRecord) bool { return true })
}

// syncChange is an order that takes the place of was.
type syncChange struct {
	postgres.SyncOrder
	was *postgres.SyncOrder
}

// correctOrder writes change, unless was is not the order any more. pg:sync off has no lock, and
// its user got an OK.
func (h *handler) correctOrder(app string, change syncChange) error {
	return h.changeOrder(app, change.SyncOrder, func(rec postgres.InstanceRecord) bool {
		now := rec.Sync
		return now == change.was || now != nil && change.was != nil && *now == *change.was
	})
}

func (h *handler) changeOrder(app string, order postgres.SyncOrder, may func(now postgres.InstanceRecord) bool) error {
	_, err := postgres.UpdateInstanceRecord(h.records, app, recordTimeout, func(rec *postgres.InstanceRecord) error {
		if rec.SyncState == nil {
			return errNoSync
		}
		if !may(*rec) {
			return errOtherOrder
		}
		next := order
		if next.Offs = rec.Offs(); !next.On {
			next.Offs++
		}
		rec.Sync = &next
		return nil
	})
	return err
}

// waitSync waits until the record of app is as wanted.
func (h *handler) waitSync(app string, timeout time.Duration, wanted func(postgres.InstanceRecord) bool) bool {
	for deadline := time.Now().Add(timeout); ; time.Sleep(manualPoll) {
		if rec, _, err := h.records.Get(app); err == nil && wanted(rec) {
			return true
		}
		if time.Now().After(deadline) {
			return false
		}
	}
}

// tendSync keeps the orders right, on every tick of the lease holder: a primary asks the follower
// that a failover promotes now, and its followers have its setting. system is systemReplicas.
func (h *handler) tendSync(apps []*ct.App, system bool) {
	if h.records == nil || h.client == nil || h.locks == nil {
		return
	}
	followers := map[string][]*postgres.Instance{}
	for _, fol := range h.store.All() {
		if fol == nil || fol.Role != postgres.RoleFollower {
			continue
		}
		// The watch adopts only the followers. This also reads a primary that this process does not
		// know.
		if leader, err := h.store.Get(fol.LeaderID); err == nil {
			followers[leader.App] = append(followers[leader.App], fol)
		}
	}
	for _, app := range apps {
		if !pluginkit.IsInstance(app, postgres.IsolatedInstanceApp) || instanceDeleting(app) {
			continue
		}
		primary := h.store.Known(app.Name)
		if primary == nil || isReplica(primary) {
			continue
		}
		if orders := h.syncOrders(primary, followers[primary.App], system); len(orders) > 0 {
			h.correctSync(primary, followers[primary.App], system)
		}
	}
}

// correctSync writes the orders that are missing. While pg:sync or a promote has the primary, it
// has the word.
func (h *handler) correctSync(primary *postgres.Instance, followers []*postgres.Instance, system bool) {
	_, release, err := h.claim(primary.App)
	if err != nil {
		return
	}
	defer release()
	orders := h.syncOrders(primary, followers, system)
	for _, app := range slices.Sorted(maps.Keys(orders)) {
		if err := h.correctOrder(app, orders[app]); err != nil {
			h.logFailover("the setting of synchronous replication is not in a record yet; the next check tries again", "primary", primary.App, "instance", app, "err", err)
		} else if app == primary.App {
			h.logFailover("synchronous replication", "primary", app, "confirmed_by", orders[app].Standby)
		}
	}
}

// syncOrders are the orders that primary and its followers should have and do not have.
func (h *handler) syncOrders(primary *postgres.Instance, followers []*postgres.Instance, system bool) map[string]syncChange {
	rec, _, err := h.records.Get(primary.App)
	on, known := rec.SyncWanted()
	if older := h.unsaid.older(primary.App, !known && rec.Release != "", h.now()); err != nil || !known && !older {
		return nil
	}
	// A primary on an image from before the option has it off. Its followers can have it on: their
	// volumes are copies of one that has the setting.
	orders, ready := map[string]syncChange{}, map[string]string{}
	for _, fol := range followers {
		at, _, err := h.records.Get(fol.App)
		has, known := at.SyncWanted()
		if err != nil || !known {
			continue
		}
		if has != on {
			orders[fol.App] = syncChange{postgres.SyncOrder{On: on}, at.Sync}
		} else if on && at.SyncState.On && at.Named && at.Open {
			ready[fol.App] = at.Release
		}
	}
	if !on {
		return orders
	}
	now := postgres.SyncOrder{On: true, Standby: rec.SyncState.Standby, Of: rec.SyncState.Of}
	if rec.Sync != nil {
		now = *rec.Sync
	}
	next := postgres.SyncOrder{On: true, Offs: now.Offs}
	targets := h.syncTargets(primary, system)
	present := slices.IndexFunc(targets, func(f *postgres.Instance) bool { return f.App == now.Standby })
	if present >= 0 {
		next = now
		if release := ready[now.Standby]; release != "" {
			next.Of = release
		}
	}
	if present < 0 || waitsForFollower(rec) {
		// While one is replaced there are two. The job of the primary counts the new one when that
		// has everything, so no confirmed commit is only on the one before.
		for _, fol := range targets {
			if fol.App == now.Standby || ready[fol.App] == "" || !h.followerStreaming(fol) {
				continue
			}
			if present < 0 || !h.followerStreaming(targets[present]) {
				next.Standby, next.Of = fol.App, ready[fol.App]
			}
			break
		}
	}
	if rec.Sync == nil || *rec.Sync != next {
		orders[primary.App] = syncChange{next, rec.Sync}
	}
	return orders
}

// unsaidSync is since when the record of a primary that runs says nothing about the option.
type unsaidSync struct {
	mu    sync.Mutex
	looks map[string]unsaidLook
}

type unsaidLook struct{ since, seen time.Time }

// older tells whether the image of app is from before the option. An API from before it takes the
// state out of a record that it writes too, and then the job puts it back. After lookGap it starts
// anew: another process had the lease, and can have seen the state.
func (u *unsaidSync) older(app string, unsaid bool, now time.Time) bool {
	u.mu.Lock()
	defer u.mu.Unlock()
	if !unsaid {
		delete(u.looks, app)
		return false
	}
	if u.looks == nil {
		u.looks = map[string]unsaidLook{}
	}
	look := u.looks[app]
	if now.Sub(look.seen) > lookGap { // Also the first time.
		look.since = now
	}
	look.seen = now
	u.looks[app] = look
	return now.Sub(look.since) >= olderImageAfter
}

// syncState is the line of pg:info about app, a primary with this record. It is empty for an
// image from before the option.
func syncState(app string, rec postgres.InstanceRecord) string {
	on, known := rec.SyncWanted()
	switch {
	case !known:
		return ""
	case !on && !rec.SyncState.On:
		return "off"
	case !on:
		return "being turned off"
	}
	standby := rec.SyncState.Standby
	if rec.Sync != nil {
		standby = rec.Sync.Standby
	}
	switch state := rec.SyncState; {
	case state.Waits != nil:
		why := standby + " does not confirm them"
		if standby == "" {
			why = "it has no follower yet that a failover can promote"
		}
		return fmt.Sprintf("on: WRITES WAIT since %s, because %s. pg:sync %s off ends that at once", state.Waits.UTC().Format("2006-01-02 15:04:05 MST"), why, app)
	case !state.On:
		return "being turned on"
	case state.Standby == "":
		return "on: each commit waits for " + standby + ", which has not all earlier ones yet"
	}
	return "on: each commit waits for " + standby
}

// syncInfo is syncState for inst, "" for others than a primary.
func (h *handler) syncInfo(inst *postgres.Instance) string {
	if h.records == nil || isReplica(inst) {
		return ""
	}
	rec, _, err := h.records.Get(inst.App)
	if err != nil {
		return ""
	}
	return syncState(inst.App, rec)
}

// syncComplete tells whether the primary leader has the option on, and whether fol has every commit
// that it confirmed. The primary says so in its record, which is there when it is gone.
func (h *handler) syncComplete(leader, fol string) (on, complete bool, err error) {
	if h.records == nil {
		return false, false, nil
	}
	rec, _, err := h.records.Get(leader)
	if err != nil || rec.SyncState == nil || !rec.SyncState.On {
		return false, false, err
	}
	// Off counts at once, also when the primary is gone and cannot do it any more.
	on, _ = rec.SyncWanted()
	at, _, err := h.records.Get(fol)
	return on, err == nil && rec.SyncState.Standby == fol && rec.SyncState.Of == at.Release, err
}

// syncLacks is why a failover must not go to fol, "" when it may.
func (h *handler) syncLacks(fol *postgres.Instance) string {
	leader := h.leaderOf(fol)
	if leader == nil {
		return ""
	}
	on, complete, err := h.syncComplete(leader.App, fol.App)
	switch {
	case err != nil:
		return "discoverd does not tell whether synchronous replication is on"
	case on && !complete:
		return "synchronous replication is on, and the primary has not recorded that this follower has every commit that it confirmed"
	}
	return ""
}

// keepSync makes sure that fol goes on with the synchronous replication of leader after a promote, or
// without it. An error is why it does not go on with it. The watch gives a follower the setting only
// in its next tick. A leader on an image from before the option has it off, and the volume of fol, a
// copy, can have the setting all the same.
func (h *handler) keepSync(leader, fol string) error {
	if h.records == nil {
		return nil
	}
	rec, _, err := h.records.Get(leader)
	if err != nil {
		return fmt.Errorf("whether that is on is not known: %w", err)
	}
	if on, _ := rec.SyncWanted(); on {
		if err := h.orderSync(fol, postgres.SyncOrder{On: true}); err != nil {
			return err
		}
		if rec, _, err = h.records.Get(leader); err != nil {
			return fmt.Errorf("whether it is still on is not known: %w", err)
		}
	}
	switch on, known := rec.SyncWanted(); {
	case on, !known && rec.Release == "": // A record that is lost does not say that it is off.
		return nil
	case !known:
		at, _, err := h.records.Get(fol)
		if has, _ := at.SyncWanted(); err == nil && !has {
			return nil
		}
		if h.waitSync(leader, olderImageAfter, func(rec postgres.InstanceRecord) bool { return rec.SyncState != nil }) {
			return h.keepSync(leader, fol)
		}
	}
	if err := h.orderSync(fol, postgres.SyncOrder{}); err != nil && !errors.Is(err, errNoSync) {
		return fmt.Errorf("it is off, and that is not in the record of %s: %w", fol, err)
	}
	return nil
}

// copySync is keepSync for a copy that gets the name of leader, and its record with that. When the
// image of leader is from before the option, that one says nothing, and the volume of the copy
// decides. So the job of the copy has to take the setting away first.
func (h *handler) copySync(leader, fol string) error {
	if h.records == nil {
		return nil
	}
	if err := h.keepSync(leader, fol); err != nil {
		return err
	}
	rec, _, err := h.records.Get(leader)
	if err != nil {
		return fmt.Errorf("whether that is on is not known: %w", err)
	}
	if _, known := rec.SyncWanted(); known || rec.Release == "" {
		return nil
	}
	if !h.waitSync(fol, syncConfirmWait, func(rec postgres.InstanceRecord) bool { return rec.SyncState == nil || !rec.SyncState.On }) {
		return fmt.Errorf("it is off, and the job of %s has not taken the setting away within %s", fol, syncConfirmWait)
	}
	return nil
}

// refuseWaiting is for a change that a user gets an OK for: while writes wait nobody can say when
// a follower has it.
func (h *handler) refuseWaiting(app string) error {
	if h.records == nil {
		return nil
	}
	rec, _, err := h.records.Get(app)
	if err != nil {
		return fmt.Errorf("read whether writes of %s wait for a follower: %w; nothing was changed", app, err)
	}
	if !waitsForFollower(rec) {
		return nil
	}
	return fmt.Errorf("writes wait: synchronous replication of %s is %s. Nothing was changed", app, syncState(app, rec))
}

func waitsForFollower(rec postgres.InstanceRecord) bool {
	return rec.SyncState != nil && rec.SyncState.On && rec.SyncState.Waits != nil
}

// writesWait tells whether writes of app are known to wait for a follower.
func (h *handler) writesWait(app string) bool {
	if h.records == nil {
		return false
	}
	rec, _, err := h.records.Get(app)
	return err == nil && waitsForFollower(rec)
}

// confirmed makes a change that a user gets an OK for.
func (h *handler) confirmed(inst *postgres.Instance, change func() error) error {
	if err := h.refuseWaiting(inst.App); err != nil {
		return err
	}
	if err := change(); err != nil {
		return err
	}
	return h.confirmChange(inst)
}

// sqlFlushed is how far the server is. It is read after a change.
const sqlFlushed = "SELECT pg_current_wal_flush_lsn()"

// confirmChange waits until the follower that confirms the commits of inst has the change that was
// just made. The statements of the plugin wait for no follower (postgres.PsqlURLStatement).
func (h *handler) confirmChange(inst *postgres.Instance) error {
	if h.records == nil {
		return nil
	}
	at := ""
	var err error
	for deadline := time.Now().Add(syncChangeWait); ; time.Sleep(manualPoll) {
		var rec postgres.InstanceRecord
		rec, _, err = h.records.Get(inst.App)
		if err == nil && (rec.SyncState == nil || !rec.SyncState.On) {
			return nil
		}
		if err == nil && at == "" {
			at, err = runSQL(inst.MaintenanceURL(), sqlFlushed)
			at = strings.TrimSpace(at)
		}
		if err == nil && rec.SyncState.Standby != "" {
			var n string
			n, err = runSQL(inst.MaintenanceURL(), fmt.Sprintf("SELECT count(*) FROM pg_stat_replication WHERE application_name = '%s' AND flush_lsn >= '%s'", postgres.StandbyName(rec.SyncState.Standby), at))
			if err == nil && strings.TrimSpace(n) != "0" {
				return nil
			}
		}
		if time.Now().After(deadline) {
			return errors.Join(fmt.Errorf("the change is done on %s, but its follower has not confirmed it. A failover before that loses it; pg:info %s tells whether writes wait", inst.App, inst.App), err)
		}
	}
}
