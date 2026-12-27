package main

import (
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/randy-girard/flynn-plugin-postgres"
	ct "github.com/randy-girard/flynn/controller/types"
)

// promotedWithTheName is a rig after the promote of the auto-failover follower, which takes the
// name of the primary. The other follower, r.fol, had as much, and it connects to that name by
// itself, before the promote is recorded.
func promotedWithTheName(t *testing.T, primaryLost bool) *cutOffRig {
	r := newCutOffRig(t)
	r.onRestart = nil
	auto, other := r.fol, r.addFollower(r.leader, false)
	a, b := r.node(auto.App), r.node(other.App)
	r.node(r.leader.App).wal, a.replay, b.replay = 4500, 4500, 4500
	a.severed = false
	run := runSQL
	runSQL = func(connURL, query string) (string, error) {
		r.mu.Lock()
		if !a.recovery {
			a.wal = max(a.wal, 4700)
			b.replay = max(b.replay, a.wal)
		}
		r.mu.Unlock()
		return run(connURL, query)
	}
	if primaryLost {
		killPrimary(r.promoteRig, r.leader)
	}
	if _, err := r.h.promoteFollower(auto.ID, promoteOptions{Force: primaryLost}); err != nil {
		t.Fatal(err)
	}
	r.leader, r.fol = mustGet(t, r.store, auto.ID), mustGet(t, r.store, other.ID)
	r.h.adoptFailoverTargets(r.ctl)
	return r
}

// follows lets both go on for d.
func (r *cutOffRig) follows(d time.Duration) {
	for end := r.now.Add(d); r.now.Before(end); {
		leader, fol := r.node(r.leader.App), r.node(r.fol.App)
		leader.wal += 100
		fol.replay = leader.wal
		r.watch(autoFailoverTick)
	}
}

func TestAHealthyFollowerStaysHealthyAfterAPromote(t *testing.T) {
	for _, primaryLost := range []bool{false, true} {
		r := promotedWithTheName(t, primaryLost)
		if len(r.opsWith("scale "+r.fol.App)) == 0 {
			t.Errorf("primary lost %v: it did not start again for its new primary", primaryLost)
		}
		r.follows(3 * followerCutOff)
		r.stays("it follows")
		if note := r.note(); note != "" || !r.h.replicaHealthy(r.fol, r.leader) {
			t.Errorf("primary lost %v: note %q, or it does not count as healthy", primaryLost, note)
		}
		r.node(r.fol.App).severed = true
		if behind, why := r.h.failoverTargetBehind(r.fol, r.node(r.leader.App).wal); behind {
			t.Errorf("primary lost %v: no failover to it: %s", primaryLost, why)
		}
	}
}

// The job of a follower that had more than the promoted one starts again, with its host for
// example. It connects then, and has a mix of the data of both.
func TestAFollowerThatMixesTheDataIsReplaced(t *testing.T) {
	r := promotedOver(t, nil)
	fol := r.node(r.fol.App)
	r.watch(autoFailoverTick)
	fol.severed, fol.starts, fol.connects = false, 1, 1
	r.node(r.leader.App).wal = 9000
	r.follows(followerCutOff - 2*autoFailoverTick)
	r.stays("for less than 10 minutes")
	fol.severed = true // It connects and fails in turn.
	r.follows(autoFailoverTick)
	fol.severed = false
	r.follows(3 * autoFailoverTick)
	if len(r.ctl.created) != 1 {
		t.Errorf("created %v, want one replacement", r.ctl.created)
	}
}

// It did not answer at the promote. Nobody knows whether it had more, and it follows. Later its
// primary comes back on an older volume, and it has the only copy of the changes.
func TestAFollowerThatDidNotAnswerAtThePromoteIsNoted(t *testing.T) {
	for _, follows := range []bool{true, false} {
		r := promotedOver(t, func(r *cutOffRig) { r.node(r.fol.App).unreadable = true })
		fol := r.node(r.fol.App)
		if follows {
			fol.severed = false
			r.follows(10 * autoFailoverTick)
			fol.connects++
			r.node(r.leader.App).wal -= 1000
		}
		r.watch(3 * autoFailoverTick)
		if r.note() == "" {
			t.Errorf("follows %v: no note", follows)
		}
		fol.severed = true
		r.node(r.leader.App).wal = fol.replay + 1000
		r.watch(3 * followerCutOff)
		r.stays("the only copy of the changes")
	}
}

// The apps come back to the new primary and use all its connections.
func TestAFollowerThatHadMoreIsNotRestartedWhenItsPrimaryCannotBeRead(t *testing.T) {
	r := promotedOver(t, func(r *cutOffRig) {
		run := runSQL
		runSQL = func(connURL, query string) (string, error) {
			if app := appFromURL(connURL); query == sqlDataOf && app != r.fol.App && !r.node(app).recovery {
				return "", errors.New("FATAL:  too many connections for role")
			}
			return run(connURL, query)
		}
	})
	if ops := r.opsWith("scale " + r.fol.App); len(ops) != 0 {
		t.Errorf("started again: %v", ops)
	}
}

// pg:promote --force of the only copy fails after its server has started as a primary.
func TestAForcedPromoteThatFailsKeepsTheOnlyCopy(t *testing.T) {
	for _, wal := range []int64{4000, 5000} {
		r := notedRig(t)
		r.node(r.leader.App).wal, r.node(r.fol.App).stuck = wal, true
		_, err := r.h.promoteFollower(r.fol.ID, promoteOptions{Force: true})
		if err == nil || !strings.Contains(err.Error(), "is stopped") {
			t.Errorf("WAL %d: %v", wal, err)
		}
		if env := r.ctl.currentRelease(t, r.fol.App).Env; env[envReseed] != "" || r.ctl.runningRelease(r.fol.App) != "" {
			t.Errorf("WAL %d: %s=%q, runs on %q", wal, envReseed, env[envReseed], r.ctl.runningRelease(r.fol.App))
		}
		if r.ctl.runningRelease(r.leader.App) == "" {
			t.Errorf("WAL %d: the old primary does not run", wal)
		}
		r.watch(3 * followerCutOff)
		r.stays("the only copy of the changes")
	}
}

// pg:unfollow restarts it too.
func TestUnfollowOfAFollowerThatHadMoreIsRefused(t *testing.T) {
	r := notedRig(t)
	r.node(r.leader.App).wal = 5000
	r.clearOps()
	if _, err := r.h.unfollowFollower(r.fol.ID); err == nil || !strings.Contains(err.Error(), "pg:dump "+r.fol.App) {
		t.Errorf("unfollow: %v", err)
	}
	if ops := r.opsWith("scale "); len(ops) != 0 {
		t.Errorf("started again: %v", ops)
	}
}

// After such a failure the command works again, although the follower does not run.
func TestTheOnlyCopyThatIsStoppedCanBePromoted(t *testing.T) {
	r := notedRig(t)
	r.node(r.leader.App).wal, r.node(r.fol.App).stuck = 5000, true
	for range 2 {
		_, err := r.h.promoteFollower(r.fol.ID, promoteOptions{Force: true})
		if err == nil || !strings.Contains(err.Error(), "pg:promote --force "+r.fol.App) || r.ctl.runningRelease(r.fol.App) != "" {
			t.Fatalf("%v, runs on %q", err, r.ctl.runningRelease(r.fol.App))
		}
	}
	r.node(r.fol.App).stuck = false
	if _, err := r.h.promoteFollower(r.fol.ID, promoteOptions{}); err == nil {
		t.Error("promoted without --force")
	}
	res, err := r.h.promoteFollower(r.fol.ID, promoteOptions{Force: true})
	if err != nil {
		t.Fatal(err)
	}
	if env := r.ctl.currentRelease(t, r.fol.App).Env; res.Promoted.Role != postgres.RolePrimary || env[envReseed] != "" {
		t.Errorf("%s, %s=%q", res.Promoted.Role, envReseed, env[envReseed])
	}
}

// The primary and the follower that is promoted have different data. So have the other followers
// of the primary, also one that is not further.
func TestTheOtherFollowersOfALostPrimaryGetANewCopy(t *testing.T) {
	r := notedRig(t)
	other := r.addFollower(r.leader, false)
	r.node(r.leader.App).wal, r.node(other.App).replay = 4300, 4300
	if _, err := r.h.promoteFollower(r.fol.ID, promoteOptions{Force: true}); err != nil {
		t.Fatal(err)
	}
	if ops := r.opsWith("scale " + other.App); len(ops) != 0 {
		t.Errorf("started again: %v", ops)
	}
	if got := r.ctl.currentRelease(t, other.App).Env[postgres.EnvHadMore]; got != "4500 4400" {
		t.Errorf("its release says %q", got)
	}
}

// A primary that writes nothing does not pass it, and its position is no proof that it has all.
func TestPromoteOfAFollowerThatHadMoreThanThePromotedOne(t *testing.T) {
	r := promotedOver(t, nil)
	r.node(r.leader.App).wal = 4100
	r.clearOps()
	_, err := r.h.promoteFollower(r.fol.ID, promoteOptions{})
	if err == nil || !strings.Contains(err.Error(), "had more than") || len(r.opsWith("scale ")) != 0 {
		t.Fatalf("without --force: %v, %v", err, r.opsWith("scale "))
	}
	r.node(r.fol.App).stuck = true
	if _, err := r.h.promoteFollower(r.fol.ID, promoteOptions{Force: true}); err == nil {
		t.Fatal("it is stuck")
	}
	r.mustFollowAgain(r.fol)
	if got := r.ctl.currentRelease(t, r.fol.App).Env[postgres.EnvHadMore]; got != "" {
		t.Errorf("it has a new copy, and its release says %q", got)
	}

	r = promotedOver(t, nil)
	res, err := r.h.promoteFollower(r.fol.ID, promoteOptions{Force: true})
	if err != nil {
		t.Fatal(err)
	}
	if got := r.ctl.currentRelease(t, r.fol.App).Env[postgres.EnvHadMore]; got != "" || !strings.Contains(res.Warning, "can lack") {
		t.Errorf("the release of the primary says %q, warning %q", got, res.Warning)
	}
}

// The process that promotes dies before it has recorded the new primary. Another one does the
// rest, and knows from the stored switch who had more.
func TestTheRestOfAPromoteKnowsWhoHadMore(t *testing.T) {
	rig, two, leader, fol := overlapRig(t, false)
	same, more := rig.addFollower(leader, false), rig.addFollower(leader, false)
	for _, inst := range []*postgres.Instance{same, more} {
		rig.ctl.apps[inst.App].Meta = map[string]string{"flynn-system-app": "true"}
	}
	rig.node(same.App).replay, rig.node(more.App).replay = rig.node(fol.App).replay, 9000
	two.adoptFailoverTargets(rig.ctl)
	promoteThenCrash(t, rig, fol)
	// They follow the new primary by now.
	rig.node(fol.App).wal, rig.node(same.App).replay = 9500, 9500
	rig.clearOps()
	two.settleSwitches(newFailoverDowntime())
	if len(rig.marked()) != 0 || len(rig.opsWith("scale "+same.App)) == 0 || len(rig.opsWith("scale "+more.App)) != 0 {
		t.Errorf("stored %v, started again %v", rig.marked(), rig.opsWith("scale "))
	}
	if a, b := rig.ctl.currentRelease(t, same.App).Env[postgres.EnvHadMore], rig.ctl.currentRelease(t, more.App).Env[postgres.EnvHadMore]; a != "" || !strings.HasSuffix(b, " 9000") {
		t.Errorf("their releases say %q and %q", a, b)
	}
}

// The other followers do not hold up a promote: they are asked at the same time, and one that
// takes the connection and answers nothing can have more.
func TestSlowFollowersDoNotHoldUpAPromote(t *testing.T) {
	r := newCutOffRig(t)
	r.onRestart = nil
	two := r.addFollower(r.leader, false)
	r.node(two.App).replay, r.node(r.fol.App).replay = 4000, 4500
	slow := map[string]bool{}
	for range 8 {
		slow[r.addFollower(r.leader, false).App] = true
	}
	othersWait = 300 * time.Millisecond
	release := make(chan struct{})
	var asked sync.WaitGroup
	asked.Add(len(slow))
	run := runSQL
	runSQL = func(connURL, query string) (string, error) {
		if query == sqlReceiveReplay && slow[appFromURL(connURL)] {
			defer asked.Done()
			<-release
			return "", errors.New("timeout")
		}
		return run(connURL, query)
	}
	sw := &dbSwitch{fol: two, leader: r.leader, applied: followerWAL{received: 4000, replayed: 4000}}
	note := map[string]string{}
	begin := time.Now()
	r.h.noteHadMore(sw, note)
	took := time.Since(begin)
	close(release)
	asked.Wait()
	if took > 4*othersWait {
		t.Errorf("it took %s", took)
	}
	if len(note) != 1+len(slow) || note[noteHadMorePrefix+r.fol.App] != "4000 4500" {
		t.Errorf("%v", note)
	}
	for app := range slow {
		if note[noteHadMorePrefix+app] != "4000 0" {
			t.Errorf("%s: %v", app, note)
		}
	}
}

// While the controller does not answer nobody knows whether the follower has data of its own.
// Nothing restarts or promotes it then.
func TestNothingRestartsAFollowerThatTheControllerDoesNotKnow(t *testing.T) {
	r := notedRig(t)
	r.node(r.leader.App).wal = 4500
	r.clearOps()
	r.h.client = &noFollowerCtl{r.ctl, r.fol.App}
	if why, err := r.h.ownData(r.fol); err == nil {
		t.Errorf("%q and no error", why)
	}
	if behind, why := r.h.failoverTargetBehind(r.fol, 4500); !behind || !strings.Contains(why, "does not tell") {
		t.Errorf("a failover goes to it: %v %q", behind, why)
	}
	if r.h.replicaHealthy(r.fol, r.leader) {
		t.Error("it counts as healthy")
	}
	if _, err := r.h.onlyCopy(r.leader, r.fol); err == nil {
		t.Error("it is not known whether it has the only copy")
	}
	r.h.client = r.ctl
	r.ctl.releases[r.ctl.current[r.fol.App]].ArtifactIDs = []string{"img-before"}
	for what, do := range map[string]func() error{
		"a promote":     func() error { _, err := r.h.promoteFollower(r.fol.ID, promoteOptions{}); return err },
		"an unfollow":   func() error { _, err := r.h.unfollowFollower(r.fol.ID); return err },
		"a new primary": func() error { return r.h.retargetFollowerJob(r.fol, "") },
		"maintenance":   func() error { return r.h.refreshInstanceImage(r.fol) },
	} {
		// The first calls get an answer. This ends once all of them do.
		for n := 0; ; n++ {
			ctl := &lateErrorCtl{replaceCtl: r.ctl, app: r.fol.App, left: n}
			r.h.client = ctl
			err := do()
			r.h.client = r.ctl
			if ops := append(r.opsWith("scale "+r.fol.App), r.opsWith("start "+r.fol.App)...); len(ops) != 0 {
				t.Fatalf("%s, no answer to call %d: %v, %v", what, n, err, ops)
			}
			if !ctl.failed {
				break
			}
		}
	}
}

// The primary does not answer either. The promote says that the copy is the only one, or is refused.
func TestAForcedPromoteKnowsTheOnlyCopy(t *testing.T) {
	for n := 0; ; n++ {
		r := notedRig(t)
		r.node(r.leader.App).unreadable = true
		ctl := &lateErrorCtl{replaceCtl: r.ctl, app: r.fol.App, left: n}
		r.h.client = ctl
		res, err := r.h.promoteFollower(r.fol.ID, promoteOptions{Force: true})
		if err == nil && res.Warning == "" {
			t.Errorf("no answer to call %d: promoted without a word", n)
		}
		if !ctl.failed {
			if n < 3 || err != nil {
				t.Errorf("only %d calls: %v", n, err)
			}
			return
		}
	}
}

// Such a follower can have a note too. It goes as soon as the follower follows again.
func TestTheNoteOfAFollowerThatHadMoreThanThePromotedOneGoes(t *testing.T) {
	r := notedRig(t)
	two := r.addFollower(r.leader, false)
	r.node(two.App).replay = 4000
	if _, err := r.h.promoteFollower(two.ID, promoteOptions{}); err != nil {
		t.Fatal(err)
	}
	r.leader = mustGet(t, r.store, two.ID)
	r.h.adoptFailoverTargets(r.ctl)
	if r.h.store.Known(r.fol.ID).HadMore == "" || r.note() == "" {
		t.Fatal("it had more, and has a note")
	}
	r.node(r.leader.App).wal = 6000
	r.node(r.fol.App).severed = false
	r.follows(3 * autoFailoverTick)
	if note := r.note(); note != "" {
		t.Errorf("note %q", note)
	}
}

// lateErrorCtl fails one read of app, after left others.
type lateErrorCtl struct {
	*replaceCtl
	app    string
	left   int
	failed bool
}

func (c *lateErrorCtl) GetApp(id string) (*ct.App, error) {
	if c.key(id) == c.app && !c.failed {
		if c.left--; c.left < 0 {
			c.failed = true
			return nil, errors.New("503")
		}
	}
	return c.replaceCtl.GetApp(id)
}

// The volume of the job that runs counts, and it is asked for once for each connection.
func TestTheVolumeOfANotedFollowerIsReadOnce(t *testing.T) {
	r := olderVolume(t)
	r.onRestart = nil
	asked := 0
	r.h.jobs = func(app string) ([]*ct.Job, error) {
		if app == r.fol.App {
			asked++
		}
		jobs, err := r.ctl.JobList(app)
		for _, j := range jobs {
			j.VolumeIDs = []string{"v1"}
		}
		return append([]*ct.Job{{AppID: app, State: ct.JobStateDown, VolumeIDs: []string{"v0"}}}, jobs...), err
	}
	r.watch(autoFailoverTick)
	if !strings.HasSuffix(r.note(), " v1") {
		t.Fatalf("note %q", r.note())
	}
	leader, fol := r.node(r.leader.App), r.node(r.fol.App)
	fol.starts, fol.connects, fol.severed, leader.wal = 1, 1, false, 5000
	asked = 0
	for range 5 {
		fol.replay = leader.wal
		r.watch(autoFailoverTick)
		leader.wal += 100
	}
	if asked != 1 || r.note() == "" {
		t.Errorf("asked %d times, note %q", asked, r.note())
	}
}
