package main

import (
	"errors"
	"fmt"
	"maps"
	"strconv"
	"strings"
	"time"

	"github.com/randy-girard/flynn-plugin-postgres"
	ct "github.com/randy-girard/flynn/controller/types"
	"github.com/randy-girard/flynn/pkg/pluginkit"
)

// A primary whose host was lost can come back on an empty volume. Its follower has the
// only copy of the data then (NEW-223). So nothing deletes an instance that a user did not
// ask to delete before this has compared the two.

// sqlDataOf is the identifier of a server's data, whether it is in recovery, how far it has
// replayed the WAL of its primary, how far its own WAL is, and when it started. Every role may
// read it.
const sqlDataOf = `SELECT system_identifier, pg_is_in_recovery()::int, COALESCE(pg_wal_lsn_diff(pg_last_wal_replay_lsn(), '0/0'), 0), CASE WHEN pg_is_in_recovery() THEN 0 ELSE pg_wal_lsn_diff(pg_current_wal_lsn(), '0/0') END, extract(epoch FROM pg_postmaster_start_time())::bigint FROM pg_control_system()`

// serverData says which data a server has.
type serverData struct {
	// system is the identifier that initdb gave them. Every copy is a base backup and keeps
	// it, also the copy of an upgrade. An empty volume gets another one.
	system   string
	recovery bool
	// replayed and written are WAL positions. A primary that was promoted has in replayed how
	// far it was then, until its next start.
	replayed, written int64
	// started is the Unix time of its start.
	started int64
}

func readData(inst *postgres.Instance) (d serverData, err error) {
	out, err := runSQL(inst.MaintenanceURL(), sqlDataOf)
	if err != nil {
		return d, err
	}
	f := strings.Split(firstSQLLine(out), "|")
	if len(f) != 5 || f[0] == "" {
		return d, fmt.Errorf("unreadable answer %q", firstSQLLine(out))
	}
	d.system, d.recovery = f[0], f[1] == "1"
	for i, to := range []*int64{&d.replayed, &d.written, &d.started} {
		if *to, err = strconv.ParseInt(f[2+i], 10, 64); err != nil {
			return d, err
		}
	}
	return d, nil
}

// readPrimaryData is readData, and an error for a server that takes no writes.
func readPrimaryData(primary *postgres.Instance) (serverData, error) {
	d, err := readData(primary)
	if err == nil && d.recovery {
		err = errors.New("it is in recovery")
	}
	return d, err
}

// has tells whether a primary with the data d has all that was replayed from its data had.
func (d serverData) has(had serverData) bool {
	return d.system == had.system && d.written >= had.replayed
}

// errDataUnknown is the answer when one of the two servers cannot be read.
var errDataUnknown = errors.New("it is not known whether the primary still has the data")

// errLastCopy is the answer when old can have the only copy.
var errLastCopy = errors.New("it can have the only copy of the data")

// lostData is an error when old, a follower or another copy of primary, can have the only
// copy of the data: those of primary began on another volume, or lack WAL that old has. When
// one of the two cannot be read it is errDataUnknown: old stays, and the caller tries again
// later. A copy that never served has nothing to lose.
func (h *handler) lostData(primary, old *postgres.Instance) error {
	if !h.live() {
		return nil
	}
	// The follower first: what it has replayed, a primary that is well had before.
	had, err := readData(old)
	if err != nil {
		if h.neverServed(old.App) {
			return nil
		}
		var noted bool
		if had, noted = h.copyNote(old.App); !noted {
			return fmt.Errorf("%w, so %s stays: read %s: %w. Start it again, or remove it when %s has all the data. When it is no resource of an app, a cluster admin can do that: flynn -a %s apps:destroy", errDataUnknown, old.App, old.App, err, primary.App, old.App)
		}
	}
	now, err := readPrimaryData(primary)
	if err != nil {
		return fmt.Errorf("%w, so %s stays: read %s: %w", errDataUnknown, old.App, primary.App, err)
	}
	has, err := h.hasAllOf(now, had, old)
	if err != nil {
		return fmt.Errorf("%w, so %s stays: read its release: %w", errDataUnknown, old.App, err)
	}
	if has {
		ahead, err := h.wasAhead(old, had)
		if err != nil {
			return fmt.Errorf("%w, so %s stays: read its note: %w", errDataUnknown, old.App, err)
		}
		if !ahead {
			return nil
		}
	}
	why := "began on another, empty volume"
	if now.system == had.system {
		why = "lacks changes that " + old.App + " has"
	}
	return fmt.Errorf("%s stays, because %w: primary %s %s. Compare the two. %s", old.App, errLastCopy, primary.App, why, h.useOrGiveUp(old))
}

// useOrGiveUp says what the user can do with fol, which has data that its primary lacks. The
// dump comes first: postgres can have written the WAL of the primary over that of fol, and the
// next start replays it.
func (h *handler) useOrGiveUp(fol *postgres.Instance) string {
	if fol.PlatformReplica || h.noResource(fol) {
		return fmt.Sprintf("It is no resource of an app, so a cluster admin has to act. A restart of %[1]s can destroy the data that only it has, and a promote restarts it: first dump it with pg_dump from leader.%[1]s.discoverd. To use the copy, run %[2]s. To give it up, run flynn -a %[1]s apps:destroy", fol.App, adminPromote(fol.App))
	}
	return fmt.Sprintf("A restart of %[1]s can destroy the data that only it has, and a promote restarts it: first run pg:dump %[1]s. To use the copy, run pg:promote --force %[1]s. To give it up, remove %[1]s and add a new follower", fol.App)
}

// noResource is whether no resource has the name of fol. The commands of an app cannot name it
// then.
func (h *handler) noResource(fol *postgres.Instance) bool {
	list, err := h.postgresResources()
	return err == nil && matchPostgresResource(list, fol.App) == nil
}

// onlyCopy is why fol can have the only copy of changes, nil when it has not. A primary that
// cannot be read says nothing about a follower with a note.
func (h *handler) onlyCopy(primary, fol *postgres.Instance) (why, err error) {
	if why = h.lostData(primary, fol); errors.Is(why, errLastCopy) {
		return why, nil
	}
	noted, err := h.noted(fol)
	if err != nil || !noted {
		return nil, err
	}
	return fmt.Errorf("%w: primary %s lacked changes that %s has. %s", errLastCopy, primary.App, fol.App, h.useOrGiveUp(fol)), nil
}

// copyMeta is on the app of a copy that an upgrade or a replacement makes: its first release,
// and which data it has: those that its primary had when the copy began, and its own once it is
// complete. A copy that does not run, because the new image crashes for example, need not be
// read then. Another primary, a promote and the place of the old instance give it another
// release. It can have more data then, and the note does not count.
const copyMeta = "flynn-postgres-copy"

// startCopy is startInstance for a copy that has no place yet.
func (h *handler) startCopy(nf *postgres.Instance) error {
	if h.live() && nf != nil {
		// Without a note the copy stays if it can never be read.
		if primary, err := h.store.Get(nf.LeaderID); err == nil {
			if data, err := readPrimaryData(primary); err == nil {
				data.replayed = data.written
				nf.CopyOf = data.note()
			}
		}
	}
	return h.startInstance(nf)
}

func (d serverData) note() string { return fmt.Sprintf("%s %d", d.system, d.replayed) }

// copyNote is what copyMeta says about app.
func (h *handler) copyNote(name string) (d serverData, ok bool) {
	app, err := h.client.GetApp(name)
	if err != nil {
		return d, false
	}
	f := strings.Fields(app.Meta[copyMeta])
	if len(f) != 3 || f[0] != app.ReleaseID {
		return d, false
	}
	d.system = f[1]
	d.replayed, err = strconv.ParseInt(f[2], 10, 64)
	return d, err == nil
}

// noteAgain writes into the note of the copy inst which data it has now. A long copy has more
// than its primary had when it began (NEW-223). A note that does not count stays as it is, and
// so does one of a copy that cannot be read. The caller has the lock of inst: this writes all
// metadata of the app.
func (h *handler) noteAgain(inst *postgres.Instance) {
	if !h.live() {
		return
	}
	if _, ok := h.copyNote(inst.App); !ok {
		return
	}
	has, err := readData(inst)
	if err != nil {
		return
	}
	if app, err := h.client.GetApp(inst.App); err == nil {
		_ = h.setAppMeta(inst.App, copyMeta, app.ReleaseID+" "+has.note())
	}
}

// noteAgainLocked is noteAgain for a caller without the lock. When another change has it, the
// note stays as it is.
func (h *handler) noteAgainLocked(inst *postgres.Instance) {
	if !h.live() {
		return
	}
	if _, release, err := h.claim(inst.App); err == nil {
		defer release()
		h.noteAgain(inst)
	}
}

// takePlace removes the note of nf, which is to have the place of old, and counts the copy.
func (h *handler) takePlace(nf, old *postgres.Instance) error {
	if !h.live() {
		return nil
	}
	_, release, err := h.claim(nf.App)
	if err != nil {
		return err
	}
	defer release()
	was, err := h.client.GetApp(old.App)
	if err != nil && !isNotFound(err) {
		return err
	}
	n, last := copiesOf(was)
	if h.now().Sub(last) > copiesOver {
		n = 0
	}
	return h.setAppMetas(nf.App, map[string]string{
		copyMeta:   "",
		copiesMeta: fmt.Sprintf("%d %s", n+1, h.now().UTC().Format(time.RFC3339)),
	})
}

// neverServed is true for an instance whose first copy has not ended, or that is gone.
func (h *handler) neverServed(app string) bool {
	jobs, err := h.listAppJobs(app)
	if err != nil {
		return isNotFound(err)
	}
	if len(jobs) == 0 {
		_, err := h.client.GetApp(app)
		return isNotFound(err)
	}
	return pluginkit.NeverUp(jobs)
}

// Tests shorten them.
var (
	// lostDataWait is how long an upgrade that has replaced the primary waits for an answer
	// of a follower, or of the new primary.
	lostDataWait = time.Minute
	// upgradeReadWait is how long the start of an upgrade waits for one. A request waits
	// for it.
	upgradeReadWait = 5 * time.Second
)

// lostDataSoon is lostData, and asks again for wait when a server does not answer.
func (h *handler) lostDataSoon(primary, old *postgres.Instance, wait time.Duration) error {
	return untilKnown(wait, func() error { return h.lostData(primary, old) })
}

func untilKnown(wait time.Duration, ask func() error) error {
	for deadline := time.Now().Add(wait); ; time.Sleep(manualPoll) {
		if err := ask(); !errors.Is(err, errDataUnknown) || time.Now().After(deadline) {
			return err
		}
	}
}

// refuseUpgradeOfLostData is an error when a follower of primary can have the only copy of
// the data. An upgrade copies primary, and each follower from that copy.
func (h *handler) refuseUpgradeOfLostData(primary *postgres.Instance) error {
	names, err := h.refreshFollowers(primary)
	if err != nil {
		return err
	}
	for _, name := range names {
		fol, err := h.store.Get(name)
		if errors.Is(err, postgres.ErrNotFound) {
			fol, err = h.liveInstance(name)
		}
		if isNotFound(err) {
			continue
		}
		if err == nil {
			err = h.lostDataSoon(primary, fol, upgradeReadWait)
		}
		if err != nil {
			return fmt.Errorf("the upgrade of %s is refused, and nothing was changed: %w", primary.App, err)
		}
	}
	return nil
}

// refuseLastCopy is lostData for a copy that is to go because nothing uses it: its release
// names its primary.
func (h *handler) refuseLastCopy(old *postgres.Instance) error {
	inst, err := h.liveInstance(old.App)
	if isNotFound(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("%w, so %s stays: %w", errDataUnknown, old.App, err)
	}
	if h.neverServed(inst.App) {
		return nil
	}
	primary, err := h.liveInstance(inst.LeaderID)
	// A promote put a deposed primary aside. It names the one that has its data now.
	for range 8 {
		if err != nil || primary.Role != postgres.RoleDeposed || primary.LeaderID == "" || primary.LeaderID == primary.App {
			break
		}
		primary, err = h.liveInstance(primary.LeaderID)
	}
	if err != nil {
		return fmt.Errorf("%w, so %s stays: read its primary %s: %w", errDataUnknown, inst.App, inst.LeaderID, err)
	}
	return h.lostData(primary, inst)
}

// keepOrphan is an error when the reaper may not delete the follower app, which nothing uses.
// Its primary runs, or a user destroyed it.
func (h *handler) keepOrphan(app string) error {
	err := h.refuseLastCopy(&postgres.Instance{App: app})
	if isNotFound(err) {
		return nil
	}
	if err != nil {
		h.logFailover("an instance that nothing uses is not deleted", "app", app, "reason", err)
	}
	return err
}

// upgradeGuard keeps what an upgrade would delete as long as it can be the last copy.
type upgradeGuard struct {
	h *handler
	// next is the new primary, previous the ID of the old one, and data what the old one
	// had when it was stopped.
	next     *postgres.Instance
	previous string
	data     serverData
}

// dataMeta is on the app of a primary that an upgrade puts aside: the identifier of its data.
// Nobody can ask it any more once it is stopped.
const dataMeta = "flynn-postgres-data"

// switchOver is upgradeSwitch. The primary can have lost its data since the copy was made:
// then it is not put aside, and drop keeps the copy.
func (g *upgradeGuard) switchOver(fol, leader *postgres.Instance) error {
	h := g.h
	if !h.live() {
		return h.upgradeSwitch(fol, leader)
	}
	var data serverData
	// Under the lock of the switch: a mark writes all metadata of the app, and a promote in
	// the other process stores its switch in them.
	err := h.upgradeSwitch(fol, leader, func() error {
		if has, err := readData(fol); err == nil {
			// Its primary can lose changes from now on. When this fails, the note from its
			// start stays.
			if app, err := h.client.GetApp(fol.App); err == nil {
				_ = h.setAppMeta(fol.App, copyMeta, app.ReleaseID+" "+has.note())
			}
		}
		err := h.lostData(leader, fol)
		if err != nil {
			return err
		}
		if data, err = readPrimaryData(leader); err != nil {
			return fmt.Errorf("read it: %w", err)
		}
		// Before the switch: when this process ends in it, the watch finishes it.
		if err := h.setAppMeta(leader.App, dataMeta, data.system); err != nil {
			return fmt.Errorf("note which data it has: %w", err)
		}
		return nil
	})
	if err != nil {
		return err
	}
	data.replayed = data.written
	g.next, g.previous, g.data = fol, leader.ID, data
	return nil
}

func (h *handler) setAppMeta(name, key, value string) error {
	return h.setAppMetas(name, map[string]string{key: value})
}

func (h *handler) setAppMetas(name string, metas map[string]string) error {
	if h.client == nil {
		return nil
	}
	app, err := h.client.GetApp(name)
	if err != nil {
		return err
	}
	next := *app
	next.Meta = cloneEnv(app.Meta)
	maps.Copy(next.Meta, metas)
	return h.client.UpdateAppMeta(&next)
}

// drop deletes the old primary, or a copy that did not get to its place.
func (g *upgradeGuard) drop(inst *postgres.Instance) error {
	err := g.h.dropIf(func(inst *postgres.Instance) error {
		return untilKnown(lostDataWait, func() error {
			if g.previous == "" || inst.ID != g.previous {
				return g.h.refuseLastCopy(inst)
			}
			now, err := readPrimaryData(g.next)
			if err != nil {
				return fmt.Errorf("%w, so %s stays: read %s: %w", errDataUnknown, inst.App, g.next.App, err)
			}
			if !now.has(g.data) {
				return fmt.Errorf("%s stays, because %w: the new primary %s lost what it had at the switch", inst.App, errLastCopy, g.next.App)
			}
			return nil
		})
	})(inst)
	if err != nil {
		g.h.noteAgainLocked(inst)
	}
	return err
}

// hasDataOf tells whether primary still has the data of retired, which an upgrade put aside.
// One that an older plugin put aside does not say which it has, so it stays until its resource
// is removed.
func hasDataOf(primary *postgres.Instance, retired *ct.App) (bool, error) {
	want := retired.Meta[dataMeta]
	if want == "" {
		return false, nil
	}
	now, err := readPrimaryData(primary)
	return err == nil && now.system == want, err
}

// aheadMeta is on the app of a follower that had more than its primary: the identifier of its
// data, when its server started, and its volume when the controller knows it. The primary came back on an older volume. It writes on,
// and its position passes that of the follower, but it never gets the changes that only the
// follower has. Those are safe only in the server that runs: postgres writes the WAL that the
// primary sends over the last segment of the follower, and a start replays it. So nothing here
// restarts such a follower.
const aheadMeta = "flynn-postgres-ahead"

// wasAhead tells whether the data had of fol have changes that its primary never got. Once fol
// is promoted, its own followers get them.
func (h *handler) wasAhead(fol *postgres.Instance, had serverData) (bool, error) {
	if fol.Role != postgres.RoleFollower {
		return false, nil
	}
	app, err := h.client.GetApp(fol.App)
	if isNotFound(err) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	system, _, _ := splitAhead(app.Meta[aheadMeta])
	return system == had.system, nil
}

func splitAhead(note string) (system string, started int64, volume string) {
	system, rest, _ := strings.Cut(note, " ")
	at, volume, _ := strings.Cut(rest, " ")
	started, _ = strconv.ParseInt(at, 10, 64)
	return system, started, volume
}

// volumeOf is the volume of the job of app that runs, "" when that is not known.
func (h *handler) volumeOf(app string) string {
	jobs, err := h.listAppJobs(app)
	if err != nil {
		return ""
	}
	for _, j := range jobs {
		if j != nil && j.State == ct.JobStateUp && len(j.VolumeIDs) > 0 {
			return strings.Join(j.VolumeIDs, ",")
		}
	}
	return ""
}

// noted tells whether fol has a note of noteAhead.
func (h *handler) noted(fol *postgres.Instance) (bool, error) {
	if !h.live() || fol.Role != postgres.RoleFollower {
		return false, nil
	}
	app, err := h.client.GetApp(fol.App)
	if isNotFound(err) {
		return false, nil
	}
	return err == nil && app.Meta[aheadMeta] != "", err
}

// noteAhead notes that fol has more than primary (hasAllOf). fol can be connected: postgres sends
// a WAL segment from its start, also when fol is further in it. has is what fol has, nil when
// fol cannot be read or primary does not run. sure is whether this need not be asked again
// while the two stay connected.
func (h *handler) noteAhead(fol, primary *postgres.Instance) (has *serverData, sure bool) {
	if h.answers(primary) != nil {
		return nil, false // Its host can be lost, and this waits for 5 s only.
	}
	// The follower first, as in lostData.
	had, err := readData(fol)
	if err != nil {
		return nil, false
	}
	now, err := readPrimaryData(primary)
	if err != nil {
		return &had, false
	}
	if has, err := h.hasAllOf(now, had, fol); has || err != nil {
		return &had, has
	}
	ahead, err := h.wasAhead(fol, had)
	if err == nil && !ahead {
		h.setAhead(fol, h.aheadNote(fol, had))
	}
	return &had, ahead
}

// aheadNote is the value of aheadMeta for fol, which has had.
func (h *handler) aheadNote(fol *postgres.Instance, had serverData) string {
	return strings.TrimSpace(fmt.Sprintf("%s %d %s", had.system, had.started, h.volumeOf(fol.App)))
}

// noteOnlyCopyOf is noteAhead for a caller that has the lock of fol, and knows that fol can have
// the only copy of changes. A note that is there stays.
func (h *handler) noteOnlyCopyOf(fol *postgres.Instance) error {
	if noted, err := h.noted(fol); noted || err != nil {
		return err
	}
	had, err := readData(fol)
	if err != nil {
		return err
	}
	return h.setAppMeta(fol.App, aheadMeta, h.aheadNote(fol, had))
}

// hasAllOf tells whether now, the data of a primary, have all of had, those of its follower fol.
// What a failover gave up does not count: fol had more than the follower that was promoted, and
// has replayed nothing since.
func (h *handler) hasAllOf(now, had serverData, fol *postgres.Instance) (bool, error) {
	if now.has(had) || fol.Role != postgres.RoleFollower {
		return now.has(had), nil
	}
	rel, err := h.releaseOf(fol.App)
	if err != nil || rel == nil {
		return false, err
	}
	var promoted, at int64
	if n, _ := fmt.Sscan(rel.Env[postgres.EnvHadMore], &promoted, &at); n == 2 && had.replayed <= at {
		had.replayed = promoted
	}
	return now.has(had), nil
}

// othersWait is how long a promote asks the other followers, and twice that is the longest that
// it waits for them. Tests shorten it.
var othersWait = 2 * time.Second

// noteHadMore writes into note, that of the switch sw, which other followers of the old primary
// have more than sw.fol. No primary runs now. The new one can take the name of the old one, and
// then they follow it before its promote is recorded: later nobody can tell. What a follower has
// received it replays, so that counts. When sw.fol has other data than its primary, so has each of
// them. One that does not answer, or still replays what it has on its disk, can have more: the
// note says so with 0 for its position. One whose first copy has not ended has nothing.
func (h *handler) noteHadMore(sw *dbSwitch, note map[string]string) {
	leader := h.store.Known(sw.leader.ID)
	if leader == nil {
		return
	}
	others := map[string]*postgres.Instance{}
	for _, fol := range h.userFollowers(leader) {
		if fol.App != sw.fol.App {
			others[fol.App] = fol
		}
	}
	type look struct {
		app string
		at  followerWAL
		all bool
		err error
	}
	got := make(chan look, len(others))
	end, poll := time.Now().Add(othersWait), manualPoll
	for _, fol := range others {
		go func() {
			for {
				at, all, err := readApplied(postgres.ProbeURL(fol.MaintenanceURL(), ""))
				if err == nil && at.started && !at.waits {
					err = errors.New("it still replays what it has on its disk")
				}
				if err == nil || !time.Now().Before(end) {
					got <- look{fol.App, at, all, err}
					return
				}
				time.Sleep(poll)
			}
		}()
	}
	late := time.After(2 * othersWait)
	for range len(others) {
		select {
		case p := <-got:
			if p.err != nil {
				continue
			}
			delete(others, p.app)
			// A longer part of a record that sw.fol has a part of is not more.
			more := p.at.received > sw.applied.received && !(p.all && p.at.replayed <= sw.applied.replayed)
			if more || sw.ahead != nil {
				note[noteHadMorePrefix+p.app] = fmt.Sprintf("%d %d", sw.applied.replayed, p.at.received)
			}
			continue
		case <-late:
		}
		break
	}
	for app := range others {
		if h.neverServed(app) {
			continue
		}
		note[noteHadMorePrefix+app] = fmt.Sprintf("%d 0", sw.applied.replayed)
		h.logSwitch("a follower did not answer, so it can have more than the one that is promoted, and gets a new copy of the data", "app", app, "promoted", sw.fol.App)
	}
}

// markHadMore is what is left of retargetFollowerJobs when another failover came first: the
// releases of the followers in note say what noteHadMore found. The error is errNotMarked.
func (h *handler) markHadMore(note map[string]string) error {
	var errs []error
	for key, hadMore := range note {
		app, ok := strings.CutPrefix(key, noteHadMorePrefix)
		if !ok {
			continue
		}
		fol, err := h.liveInstance(app)
		if err == nil && fol.Role == postgres.RoleFollower && fol.HadMore == "" {
			fol.HadMore = hadMore
			err = h.stampIsolatedRole(fol)
		}
		if err != nil && !isNotFound(err) {
			errs = append(errs, fmt.Errorf("%w: %s: %w", errNotMarked, app, err))
		}
	}
	return errors.Join(errs...)
}

// ownData is why nothing here may restart fol as a follower, "" when it may: fol has data that
// its primary never had. After a start postgres replays the WAL of the primary over them. The
// follower counts as healthy then, with a mix of the data of both.
func (h *handler) ownData(fol *postgres.Instance) (string, error) {
	if !h.live() || fol.Role != postgres.RoleFollower {
		return "", nil
	}
	if noted, err := h.noted(fol); err != nil {
		return "", err
	} else if noted {
		return "it can have the only copy of changes. " + h.useOrGiveUp(fol), nil
	}
	rel, err := h.releaseOf(fol.App)
	if err != nil || rel == nil || rel.Env[postgres.EnvHadMore] == "" {
		return "", err
	}
	why := "it had more than the follower that was promoted"
	if strings.HasSuffix(rel.Env[postgres.EnvHadMore], " 0") {
		why = "it did not answer when another follower was promoted, and can have had more"
	}
	return why + ", so a new copy of the data replaces it after " + followerCutOff.String(), nil
}

// setAhead does nothing when another change has the lock of fol, or when the controller does
// not answer. The next look tries again.
func (h *handler) setAhead(fol *postgres.Instance, note string) {
	if _, release, err := h.claim(fol.App); err == nil {
		defer release()
		_ = h.setAppMeta(fol.App, aheadMeta, note)
	}
}

// followsAgain removes note, that of fol, once it replays what its primary writes. It is
// connected by the process receiver. A follower on another history connects too, but only for
// a moment. After a start of its server it can replay the WAL of its primary with a part of its
// own data gone. Then the note stays, and the user has to decide, unless it has a new volume:
// that has a new copy of the primary.
func (h *handler) followsAgain(fol *postgres.Instance, receiver, note string) {
	has, err := readData(fol)
	if err != nil {
		h.cut.over(fol.App)
		return
	}
	if !h.cut.goesOn(fol.App, has.replayed, h.now()) {
		return
	}
	if _, started, volume := splitAhead(note); started != has.started {
		if h.cut.wasCompared(fol.App, receiver, h.now()) {
			return
		}
		h.cut.setCompared(fol.App, receiver, h.now())
		if now := h.volumeOf(fol.App); volume == "" || now == "" || now == volume {
			return
		}
	}
	h.setAhead(fol, "")
}

// followerNote is what the apps say of a follower.
type followerNote struct {
	ahead    string // the note of noteAhead
	replaced bool   // a replacement of it was started
}

// followerNotes are the notes by the names of the followers.
func followerNotes(apps []*ct.App) map[string]followerNote {
	notes := map[string]followerNote{}
	for _, app := range apps {
		if app == nil {
			continue
		}
		if note := app.Meta[aheadMeta]; note != "" {
			n := notes[app.Name]
			n.ahead = note
			notes[app.Name] = n
		}
		if app.Meta[replacedResourcesMeta] != "" { // its replacement can have been replaced itself
			n := notes[app.Name]
			n.replaced = true
			notes[app.Name] = n
		}
		if old := app.Meta[replacesFollowerMeta]; old != "" {
			n := notes[old]
			n.replaced = true
			notes[old] = n
		}
	}
	return notes
}
