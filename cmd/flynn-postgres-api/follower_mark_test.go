package main

import (
	"errors"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/randy-girard/flynn-plugin-postgres"
	ct "github.com/randy-girard/flynn/controller/types"
	"github.com/randy-girard/flynn/pkg/pluginkit"
)

// noNewReleaseCtl fails the next left new releases of app.
type noNewReleaseCtl struct {
	*replaceCtl
	app  string
	left int
}

func (c *noNewReleaseCtl) CreateRelease(app string, rel *ct.Release) error {
	if c.key(app) == c.app && c.left > 0 {
		c.left--
		return errors.New("503")
	}
	return c.replaceCtl.CreateRelease(app, rel)
}

func (r *cutOffRig) mark(app string) string {
	return r.ctl.currentRelease(r.t, app).Env[postgres.EnvHadMore]
}

func (r *cutOffRig) copiesCatchUp() {
	r.onRestart = func(app string, _ *ct.Release) { r.node(app).replay = r.node(r.leader.App).wal }
}

// hadMoreRig is a rig whose primary is lost. r.fol had more than two, and the controller fails
// the next left new releases of r.fol.
func hadMoreRig(t *testing.T, left int) (r *cutOffRig, two *postgres.Instance, ctl *noNewReleaseCtl) {
	r = newCutOffRig(t)
	r.onRestart = nil
	pause := settleAgain
	settleAgain = 0
	t.Cleanup(func() { settleAgain = pause })
	r.ctl.listApps = true
	two, r.fol = r.fol, r.addFollower(r.leader, false)
	r.node(two.App).replay, r.node(r.fol.App).replay = 4000, 4500
	killPrimary(r.promoteRig, r.leader)
	ctl = &noNewReleaseCtl{replaceCtl: r.ctl, app: r.fol.App, left: left}
	r.h.client = ctl
	return r, two, ctl
}

// The release of the follower that had more cannot be written. The comparison stays until it
// can: the primary writes on, and nobody can compare again.
func TestEachTryOfAPromoteKnowsWhoHadMore(t *testing.T) {
	for _, force := range []bool{false, true} {
		for _, left := range []int{1, 2, 5} {
			r, two, ctl := hadMoreRig(t, left)
			_, err := r.h.promoteFollower(two.ID, promoteOptions{Force: true})
			if err == nil {
				t.Errorf("force %v, %d errors: the promote says nothing", force, left)
			}
			r.node(two.App).wal = 4600
			for range left + 1 {
				if _, err = r.h.promoteFollower(two.ID, promoteOptions{Force: force}); err == nil {
					break
				}
			}
			r.h.settleSwitches(newFailoverDowntime()) // With --force the watch does the rest.
			if err != nil || ctl.left != 0 || len(r.marked()) != 0 {
				t.Errorf("force %v, %d errors: %v; %d left; stored %v", force, left, err, ctl.left, r.marked())
			}
			if m, ops := r.mark(r.fol.App), r.opsWith("scale "+r.fol.App); m != "4000 4500" || len(ops) != 0 {
				t.Errorf("force %v, %d errors: its release says %q, started %v", force, left, m, ops)
			}
		}
	}
}

// Nobody runs a failover again. The watch does what is left of it, for as long as it takes.
func TestTheWatchNotesWhoHadMoreAfterAFailover(t *testing.T) {
	for _, left := range []int{1, 12} {
		r, two, ctl := hadMoreRig(t, left)
		if _, err := r.h.promoteFollower(two.ID, promoteOptions{PrimaryDown: true, Target: 4000}); err != nil {
			t.Fatal(err)
		}
		if mustGet(t, r.store, two.ID).Role != postgres.RolePrimary {
			t.Fatal("no failover")
		}
		r.node(two.App).wal = 4600
		down := newFailoverDowntime()
		for range left + 1 {
			r.h.settleSwitches(down)
			r.now = r.now.Add(finishWait / 3)
		}
		if m, ops := r.mark(r.fol.App), r.opsWith("scale "+r.fol.App); m != "4000 4500" || len(ops) != 0 || len(r.marked()) != 0 || ctl.left != 0 {
			t.Errorf("%d errors: its release says %q, started %v, stored %v", left, m, ops, r.marked())
		}
		r.leader, r.fol = mustGet(t, r.store, two.ID), mustGet(t, r.store, r.fol.ID)
		r.h.adoptFailoverTargets(r.h.client)
		r.node(r.leader.App).wal = 9000
		r.copiesCatchUp()
		r.watch(2 * followerCutOff)
		if len(r.ctl.created) != 1 {
			t.Errorf("%d errors: created %v, want one replacement", left, r.ctl.created)
		}
	}
}

// The new primary is lost too before the release of the follower that had more can be written.
func TestALaterFailoverKeepsWhoHadMore(t *testing.T) {
	r, two, _ := hadMoreRig(t, 3)
	three := r.addFollower(r.leader, false)
	r.node(three.App).replay = 4000
	if _, err := r.h.promoteFollower(two.ID, promoteOptions{PrimaryDown: true, Target: 4000}); err != nil {
		t.Fatal(err)
	}
	for _, inst := range []*postgres.Instance{three, r.fol} { // Both follow it by its name.
		r.node(inst.App).replay = 4600
	}
	r.node(two.App).wal = 4600
	// The new primary gets an auto-failover follower again.
	r.ctl.releases[r.ctl.current[three.App]].Env[postgres.EnvAutoFailover] = "true"
	auto := *mustGet(t, r.store, three.ID)
	auto.AutoFailover = true
	r.store.Forget(three.ID)
	r.store.Adopt(&auto)
	next := mustGet(t, r.store, two.ID)
	killPrimary(r.promoteRig, next)
	if _, err := r.h.promoteFollower(three.ID, promoteOptions{PrimaryDown: true, Target: 4600}); err != nil {
		t.Fatal(err)
	}
	down := newFailoverDowntime()
	for range 6 {
		r.h.settleSwitches(down)
	}
	if m := r.mark(r.fol.App); m == "" || len(r.marked()) != 0 {
		t.Errorf("its release says %q, stored %v", m, r.marked())
	}
}

// The new primary has other data than all followers of the old one. One that does not answer
// has them too, and it would follow and count as healthy.
func TestAFollowerWithoutAnAnswerIsReplacedAfterAPromoteOfTheOnlyCopy(t *testing.T) {
	r := notedRig(t)
	other := r.addFollower(r.leader, false)
	r.node(r.leader.App).wal, r.node(other.App).replay = 6000, 6000
	r.node(other.App).unreadable = true
	r.clearOps()
	if _, err := r.h.promoteFollower(r.fol.ID, promoteOptions{Force: true}); err != nil {
		t.Fatal(err)
	}
	if ops := r.opsWith("scale " + other.App); len(ops) != 0 {
		t.Errorf("started again: %v", ops)
	}
	n := r.node(other.App)
	n.unreadable, n.severed = false, false
	r.leader, r.fol = mustGet(t, r.store, r.fol.ID), mustGet(t, r.store, other.ID)
	r.h.adoptFailoverTargets(r.ctl)
	r.node(r.leader.App).wal = 6500
	r.copiesCatchUp()
	r.follows(2 * followerCutOff)
	if len(r.ctl.created) != 1 {
		t.Errorf("created %v, want one replacement", r.ctl.created)
	}
}

// A follower on the lost host of the primary does not answer at the failover. It had more, comes
// back and follows.
func TestAFollowerWithoutAnAnswerIsReplacedAfterAFailover(t *testing.T) {
	r := promotedOver(t, func(r *cutOffRig) { r.node(r.fol.App).unreadable = true })
	if why, err := r.h.ownData(r.fol); err != nil || !strings.Contains(why, "did not answer") || strings.Contains(why, "it had more than") {
		t.Errorf("%q %v", why, err)
	}
	r.node(r.leader.App).wal = 5000
	r.node(r.fol.App).severed = false
	r.follows(followerCutOff - 2*autoFailoverTick)
	r.stays("for less than 10 minutes")
	if r.h.replicaHealthy(r.fol, r.leader) {
		t.Error("it counts as healthy")
	}
	if behind, _ := r.h.failoverTargetBehind(r.fol, r.node(r.leader.App).wal); !behind {
		t.Error("a failover goes to it")
	}
	r.follows(4 * autoFailoverTick)
	if len(r.ctl.created) != 1 {
		t.Errorf("created %v, want one replacement", r.ctl.created)
	}
}

// Postgres knows no received position after a start without the primary. The follower still
// replays what it has on its disk, and that is more than it says.
func TestAFollowerThatReplaysItsDiskIsNotCompared(t *testing.T) {
	for _, waits := range []bool{false, true} {
		r := newCutOffRig(t)
		r.onRestart = nil
		two := r.addFollower(r.leader, false)
		n := r.node(r.fol.App)
		r.node(two.App).replay, n.replay, n.fresh = 4200, 4000, true
		if !waits {
			n.received = 4500
		}
		killPrimary(r.promoteRig, r.leader)
		if _, err := r.h.promoteFollower(two.ID, promoteOptions{Force: true}); err != nil {
			t.Fatal(err)
		}
		if m, ops := r.mark(r.fol.App), r.opsWith("scale "+r.fol.App); (m == "") != waits || (len(ops) != 0) != waits {
			t.Errorf("it waits %v: its release says %q, started %v", waits, m, ops)
		}
	}
}

// The follower to promote has just started: one look at it says that it has replayed all.
func TestAPromoteWaitsForAFollowerThatReplaysItsDisk(t *testing.T) {
	for _, waits := range []bool{false, true} {
		rig, _, fol := newPromoteRig(t, true)
		n := rig.node(fol.App)
		n.replay, n.fresh, n.severed = 4000, true, true
		if !waits {
			n.received = 4400
		}
		looks := 0
		run := runSQL
		runSQL = func(connURL, query string) (string, error) {
			out, err := run(connURL, query)
			if query == sqlReceiveReplay {
				looks++
				if rig.mu.Lock(); n.replay < n.received {
					n.replay += 100
				}
				rig.mu.Unlock()
			}
			return out, err
		}
		at, err := rig.h.waitApplied(fol, 0, false)
		if want := max(n.received, 4000); err != nil || at.replayed != want {
			t.Errorf("it waits %v: %+v %v, want %d", waits, at, err, want)
		}
		if waits && looks != 1 {
			t.Errorf("it waits already: %d looks", looks)
		}
	}
}

// The first look finds the only copy, and nothing is noted yet. The promote fails and leaves the
// follower stopped. Then only the note tells why a second one needs no answer from it.
func TestAForcedPromoteNotesTheOnlyCopyFirst(t *testing.T) {
	r := olderVolume(t)
	r.onRestart = nil
	r.node(r.fol.App).stuck = true
	if _, err := r.h.promoteFollower(r.fol.ID, promoteOptions{Force: true}); err == nil || !strings.Contains(err.Error(), "is stopped") {
		t.Fatalf("%v", err)
	}
	if len(strings.Fields(r.note())) < 2 {
		t.Errorf("note %q", r.note())
	}
	r.node(r.fol.App).stuck = false
	r.watch(3 * followerCutOff)
	r.stays("the only copy of the changes")
	if _, err := r.h.promoteFollower(r.fol.ID, promoteOptions{}); err == nil || !strings.Contains(err.Error(), "--force") {
		t.Errorf("without force: %v", err)
	}
	if _, err := r.h.promoteFollower(r.fol.ID, promoteOptions{Force: true}); err != nil {
		t.Errorf("again: %v", err)
	}

	// Without the note the promote does not start.
	r = olderVolume(t)
	r.onRestart = nil
	r.ctl.failMeta = errors.New("503")
	r.clearOps()
	if _, err := r.h.promoteFollower(r.fol.ID, promoteOptions{Force: true}); err == nil || !strings.Contains(err.Error(), "nothing was changed") {
		t.Errorf("no note: %v", err)
	}
	if ops := r.opsWith("scale "); len(ops) != 0 {
		t.Errorf("no note: %v", ops)
	}
}

// The follower had more than the promoted one and has connected since: a mix of both.
func TestAMixIsNotGivenOutAsACopy(t *testing.T) {
	r := promotedOver(t, nil)
	n := r.node(r.fol.App)
	n.severed, n.starts, n.connects = false, 1, 1
	r.node(r.leader.App).wal = 9000
	r.follows(3 * autoFailoverTick)
	r.clearOps()
	_, err := r.h.unfollowFollower(r.fol.ID)
	if err == nil || !strings.Contains(err.Error(), "it had more than") || !strings.Contains(err.Error(), "othing was changed") {
		t.Errorf("%v", err)
	}
	if ops := r.opsWith("scale "); len(ops) != 0 || mustGet(t, r.store, r.fol.ID).Role != postgres.RoleFollower {
		t.Errorf("%v", ops)
	}
}

// The host of a follower is lost with that of its primary. It starts on another host with an
// empty volume, and must not wait there for the old primary. One that is noted stays.
func TestAFollowerThatIsDownAtAPromoteStartsForTheNewPrimary(t *testing.T) {
	for _, noted := range []bool{false, true} {
		r := promotedOver(t, func(r *cutOffRig) {
			if noted {
				if err := r.h.setAppMeta(r.fol.App, aheadMeta, "1 1 vol"); err != nil {
					t.Fatal(err)
				}
			}
			r.node(r.fol.App).up = false
			r.h.jobs = func(app string) ([]*ct.Job, error) {
				if app == r.fol.App {
					return []*ct.Job{{State: ct.JobStateDown, ReleaseID: r.ctl.current[app], HostID: "lost"}}, nil
				}
				return r.ctl.JobList(app)
			}
		})
		rel := r.ctl.currentRelease(t, r.fol.App)
		started := len(r.opsWith("scale "+r.fol.App+" "+rel.ID+"=1")) != 0
		if started == noted || r.mark(r.fol.App) != "4000 0" || !strings.Contains(rel.Env["FLYNN_POSTGRES_PRIMARY_URL"], r.leader.App) {
			t.Errorf("noted %v: started %v, its release says %q, primary %q", noted, started, r.mark(r.fol.App), rel.Env["FLYNN_POSTGRES_PRIMARY_URL"])
		}
	}
}

// A follower that is still being made has no data that others lack.
func TestAFollowerWithoutItsFirstCopyIsNotMarked(t *testing.T) {
	r := promotedOver(t, func(r *cutOffRig) {
		r.node(r.fol.App).unreadable = true
		r.h.jobs = func(app string) ([]*ct.Job, error) {
			if app == r.fol.App && len(r.opsWith("scale "+app)) == 0 {
				return []*ct.Job{{State: ct.JobStateStarting, ReleaseID: r.ctl.current[app]}}, nil
			}
			return r.ctl.JobList(app)
		}
	})
	if m, ops := r.mark(r.fol.App), r.opsWith("scale "+r.fol.App); m != "" || len(ops) == 0 {
		t.Errorf("its release says %q, started %v", m, ops)
	}
}

// Which followers a switch compares: an upgrade copies all of them again, and the platform
// replica is made again.
func TestWhichFollowersASwitchCompares(t *testing.T) {
	for name, tc := range map[string]struct {
		kind              string
		platform, compare bool
	}{
		"a promote":            {switchPromote, false, true},
		"a failover":           {switchFailover, false, true},
		"an upgrade":           {switchUpgrade, false, false},
		"the platform replica": {switchPromote, true, false},
	} {
		r := newCutOffRig(t)
		two := r.addFollower(r.leader, false)
		r.node(two.App).replay, r.node(r.fol.App).replay = 4000, 4500
		if tc.platform {
			r.asPlatformReplica()
		}
		sw := &dbSwitch{kind: tc.kind, fol: two, leader: r.leader, stopped: true}
		ad, err := r.h.switchAdoption(sw)
		if err == nil {
			err = ad.Stopped()
		}
		if _, noted := sw.note[noteHadMorePrefix+r.fol.App]; err != nil || noted != tc.compare {
			t.Errorf("%s: %v %v", name, sw.note, err)
		}
		r.clearOps()
		if err := r.h.retargetFollowerJobs(r.leader, nil); err != nil {
			t.Fatal(err)
		}
		if ops := r.opsWith("scale " + r.fol.App); tc.platform && len(ops) != 0 {
			t.Errorf("%s: started again %v", name, ops)
		}
	}
}

// The controller does not tell whether the only copy is stopped. It has to answer then.
func TestAnOnlyCopyThatCanRunHasToAnswer(t *testing.T) {
	r := notedRig(t)
	r.node(r.fol.App).unreadable = true
	r.h.formations = func(app string) ([]*ct.Formation, error) {
		if app == r.fol.App {
			return nil, errors.New("503")
		}
		return r.ctl.FormationList(app)
	}
	r.clearOps()
	_, err := r.h.promoteFollower(r.fol.ID, promoteOptions{Force: true})
	if ops := r.opsWith("scale "); err == nil || !strings.Contains(err.Error(), "not answering") || len(ops) != 0 {
		t.Errorf("%v; %v", err, ops)
	}
}

// After a start of its receiver postgres gives the start of the WAL segment as received.
func TestAFollowerHasReceivedWhatItHasReplayed(t *testing.T) {
	run := runSQL
	t.Cleanup(func() { runSQL = run })
	runSQL = func(string, string) (string, error) { return "3000|4000|0", nil }
	if at, all, err := readApplied(""); err != nil || !all || at.received != 4000 {
		t.Errorf("%+v %v %v", at, all, err)
	}
}

// Postgres replays all that it has only when its startup process waits for more, and it can get
// more while a receiver runs. The fake servers do not run this query.
func TestTheQueryForAFollowerThatWaits(t *testing.T) {
	for _, part := range []string{
		"backend_type = 'startup' AND wait_event IN ('RecoveryWalStream', 'RecoveryRetrieveRetryInterval')",
		"AND NOT EXISTS (SELECT 1 FROM pg_stat_wal_receiver)",
	} {
		if !strings.Contains(sqlReceiveReplay, part) {
			t.Errorf("no %q", part)
		}
	}
}

// Only a release without the mark keeps the switch stored. A follower that cannot start does not:
// that would refuse each later change of the new primary.
func TestAFollowerThatCannotStartKeepsNoSwitch(t *testing.T) {
	r, two, _ := hadMoreRig(t, 0)
	same := r.addFollower(r.leader, false)
	r.node(same.App).replay = 4000
	r.h.scaleRelease = func(app, rel string, opts ct.ScaleOptions) error {
		if app == same.App {
			return errors.New("no host has room")
		}
		return r.ctl.ScaleAppRelease(app, rel, opts)
	}
	_, err := r.h.promoteFollower(two.ID, promoteOptions{Force: true})
	if err == nil || !strings.Contains(err.Error(), "no host has room") || errors.Is(err, errNotMarked) || len(r.marked()) != 0 {
		t.Errorf("%v; stored %v", err, r.marked())
	}
}

// A role without pg_monitor never sees that the follower waits. Two equal looks do then.
func TestAPromoteOfAStartedFollowerWithoutPgMonitor(t *testing.T) {
	rig, _, fol := newPromoteRig(t, true)
	n := rig.node(fol.App)
	n.replay, n.fresh, n.severed = 4000, true, true
	run := runSQL
	runSQL = func(connURL, query string) (string, error) {
		out, err := run(connURL, query)
		if query == sqlReceiveReplay {
			out = strings.TrimSuffix(out, "1") + "0"
		}
		return out, err
	}
	if at, err := rig.h.waitApplied(fol, 0, false); err != nil || at.replayed != 4000 {
		t.Errorf("%+v %v", at, err)
	}
}

// The apps use every connection of the new primary for some minutes, or it is away. What is left
// of the promote is given up then, but not who had more.
func TestTheMarkNeedsNoAnswerOfTheNewPrimary(t *testing.T) {
	for _, full := range []bool{false, true} {
		r, two, ctl := hadMoreRig(t, 1)
		if _, err := r.h.promoteFollower(two.ID, promoteOptions{PrimaryDown: true, Target: 4000}); err != nil {
			t.Fatal(err)
		}
		r.node(two.App).full, r.node(two.App).unreadable, r.node(two.App).wal = full, !full, 4600
		down := newFailoverDowntime()
		for range 12 {
			r.h.settleSwitches(down)
			r.now = r.now.Add(finishWait / 6)
		}
		if m, ops := r.mark(r.fol.App), r.opsWith("scale "+r.fol.App); m != "4000 4500" || len(ops) != 0 || ctl.left != 0 {
			t.Errorf("full %v: its release says %q, started %v", full, m, ops)
		}
	}
}

// The new primary can get another release before the rest of its promote is done, and then its
// record does not tell that it stays.
func TestAPromoteWithoutAMarkIsStoredAsKept(t *testing.T) {
	for _, down := range []bool{false, true} {
		r, two, _ := hadMoreRig(t, 1)
		_, _ = r.h.promoteFollower(two.ID, promoteOptions{Force: true, PrimaryDown: down, Target: 4000})
		apps := r.marked()
		if len(apps) != 1 {
			t.Fatalf("stored on %v", apps)
		}
		if s, err := pluginkit.SwitchOf(r.ctl.apps[apps[0]]); err != nil || s.Note[noteKept] != "true" {
			t.Errorf("lost %v: %+v %v", down, s, err)
		}
	}
}

// Once it had more it has data of its own, whatever its next primaries have.
func TestALaterComparisonKeepsTheMark(t *testing.T) {
	r := promotedOver(t, nil)
	if err := r.h.markHadMore(map[string]string{noteHadMorePrefix + r.fol.App: "4600 0", noteKept: "true"}); err != nil {
		t.Fatal(err)
	}
	if m := r.mark(r.fol.App); m != "4000 4500" {
		t.Errorf("its release says %q", m)
	}
}

// Only one that gave no answer at the promote, and surely does not run, has lost its host.
func TestWhichFollowerLostItsHost(t *testing.T) {
	r := newCutOffRig(t)
	for _, tc := range []struct {
		mark, state string
		err         error
		want        bool
	}{
		{"4000 0", "down", nil, true},
		{"4000 0", "up", nil, false},
		{"4000 0", "", errors.New("503"), false},
		{"4000 4500", "down", nil, false},
		{"", "down", nil, false},
	} {
		r.h.jobs = func(string) ([]*ct.Job, error) {
			return []*ct.Job{{State: ct.JobState(tc.state), ReleaseID: "r1", HostID: "h1", Type: "postgres"}}, tc.err
		}
		if got := r.h.lostItsHost(r.fol, tc.mark); got != tc.want {
			t.Errorf("%+v: %v", tc, got)
		}
	}
}

// The release of the follower can never be written. The user learns what to do, and that ends it.
func TestARefusalNamesTheFollowerWithoutItsMark(t *testing.T) {
	r, two, _ := hadMoreRig(t, 1<<30)
	marked := r.addFollower(r.leader, false)
	r.node(marked.App).replay = 4500
	if _, err := r.h.promoteFollower(two.ID, promoteOptions{PrimaryDown: true, Target: 4000}); err != nil {
		t.Fatal(err)
	}
	want := "the release of the follower " + r.fol.App + " that can have more data is not written yet. If that lasts, remove " + r.fol.App + " and add a new follower"
	_, promote := r.h.promoteFollower(two.ID, promoteOptions{})
	_, upgrade := r.h.startUpgrade(two.ID, r.h.upgradeOptions(postgres.ModeLogical, ""))
	for name, err := range map[string]error{"promote": promote, "upgrade": upgrade, "maintenance": r.h.refreshInstanceImage(mustGet(t, r.store, two.ID))} {
		if err == nil || strings.Count(err.Error(), want) != 1 || strings.Contains(err.Error(), marked.App) {
			t.Errorf("%s: %v", name, err)
		}
	}
	w := httptest.NewRecorder()
	r.h.deprovision(w, httptest.NewRequest("DELETE", "/databases?id="+r.fol.ID, nil), nil)
	if w.Code != 200 {
		t.Fatalf("remove it: %d %s", w.Code, w.Body)
	}
	r.h.settleSwitches(newFailoverDowntime())
	if len(r.marked()) != 0 {
		t.Errorf("stored on %v", r.marked())
	}
}

// An API process can end at each controller write of a promote, and another one finishes it. A
// healthy follower whose release already names the new primary was left without a job.
func TestAHealthyFollowerRunsAfterAPromoteThatWasCutShort(t *testing.T) {
	for _, after := range []bool{false, true} {
		for at := 1; at < 60; at++ {
			rig, two, leader, fol := overlapRig(t, false)
			same := rig.addFollower(leader, false)
			rig.ctl.apps[same.App].Meta = map[string]string{"flynn-system-app": "true"}
			rig.node(same.App).replay = rig.node(fol.App).replay
			two.adoptFailoverTargets(rig.ctl)
			ctl := &crashCtl{promoteCtl: rig.ctl, at: at, after: after}
			rig.h.client = ctl
			crashed := crashes(func() { _, _ = rig.h.promoteFollower(fol.ID, promoteOptions{}) })
			rig.h.client = rig.ctl
			two.adoptFailoverTargets(rig.ctl)
			for range 4 {
				two.settleSwitches(newFailoverDowntime())
			}
			if run, cur := rig.ctl.runningRelease(same.App), rig.ctl.current[same.App]; run != cur || len(rig.marked()) != 0 {
				t.Errorf("after %v, write %d %q: the follower runs on %q, its release is %q; stored %v", after, at, ctl.op, run, cur, rig.marked())
			}
			if !crashed {
				break
			}
		}
	}
}

// A follower with 4500 of 4000 gives no answer at the second failover. That says less than
// what is known from the first one, so it is replaced and nobody has to decide.
func TestASilentFollowerKeepsItsOlderMark(t *testing.T) {
	for _, silent := range []bool{true, false} {
		r := newCutOffRig(t)
		r.onRestart = nil
		two, three := r.addFollower(r.leader, false), r.addFollower(r.leader, false)
		r.node(two.App).replay, r.node(three.App).replay, r.node(r.fol.App).replay = 4000, 4000, 4500
		killPrimary(r.promoteRig, r.leader)
		if _, err := r.h.promoteFollower(two.ID, promoteOptions{Force: true}); err != nil {
			t.Fatal(err)
		}
		r.node(two.App).wal, r.node(three.App).replay = 4200, 4200
		r.node(r.fol.App).unreadable = silent
		killPrimary(r.promoteRig, mustGet(t, r.store, two.ID))
		if _, err := r.h.promoteFollower(three.ID, promoteOptions{Force: true}); err != nil {
			t.Fatal(err)
		}
		want := "4200 4500"
		if silent {
			want = "4000 4500"
		}
		if got := r.mark(r.fol.App); got != want {
			t.Errorf("silent %v: mark %q, want %q", silent, got, want)
		}
	}
}
