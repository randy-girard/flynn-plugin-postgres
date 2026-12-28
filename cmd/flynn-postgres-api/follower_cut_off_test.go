package main

import (
	"slices"
	"testing"
	"time"

	"github.com/randy-girard/flynn-plugin-postgres"
)

// cutOffRig is a primary and a follower in recovery that receives nothing from it: the host
// of the follower was away for longer than the primary keeps its WAL (wal_keep_size).
type cutOffRig struct {
	*promoteRig
	ctl         *replaceCtl
	leader, fol *postgres.Instance
	now         time.Time
}

func newCutOffRig(t *testing.T) *cutOffRig {
	rig, ctl, leader, fol := brokenFollowerRig(t)
	ctl.failDeploy = nil
	r := &cutOffRig{promoteRig: rig, ctl: ctl, leader: leader, fol: fol, now: time.Now()}
	n := rig.node(fol.App)
	n.recovery, n.stuck, n.severed, n.replay = true, false, true, 100
	rig.h.clock = func() time.Time { return r.now }
	return r
}

// watch runs the check of the followers for d.
func (r *cutOffRig) watch(d time.Duration) {
	for end := r.now.Add(d); r.now.Before(end); r.now = r.now.Add(autoFailoverTick) {
		r.h.replaceBrokenFollowers()
	}
}

// Postgres does not end such a follower, and it stays in recovery for ever. Nothing else
// makes it a follower again, so it gets a new copy.
func TestAFollowerThatIsCutOffIsReplaced(t *testing.T) {
	r := newCutOffRig(t)
	r.watch(followerCutOff - autoFailoverTick)
	if len(r.ctl.created) != 0 {
		t.Fatalf("replaced too soon: %v", r.ctl.created)
	}
	r.watch(3 * autoFailoverTick)
	if len(r.ctl.created) != 1 {
		t.Fatalf("created %v, want one replacement", r.ctl.created)
	}
	if row := r.ctl.resource("res-fol"); urlApp(row.Env) != r.ctl.created[0] {
		t.Errorf("the resource names %s, want %s", urlApp(row.Env), r.ctl.created[0])
	}
}

// Writes wait for the follower (DATA-151), and each keeps its connection. The new copy is what ends
// that, so none of its steps may need one.
func TestAFollowerIsReplacedWhileTheAppHasEveryConnection(t *testing.T) {
	r := newCutOffRig(t)
	r.answersFollowers()
	r.set(r.leader.App, func(n *pgNode) { n.full = true })
	r.change(r.leader.App, func(rec *postgres.InstanceRecord) {
		rec.SyncState = &postgres.SyncState{On: true, Waits: &r.now}
	})
	if r.fol.ReaderUser == "" {
		t.Fatal("fixture: the follower has no login of its own")
	}
	r.watch(followerCutOff + 2*autoFailoverTick)
	if len(r.ctl.created) != 1 {
		t.Fatalf("created %v, want one replacement", r.ctl.created)
	}
	if row := r.ctl.resource("res-fol"); urlApp(row.Env) != r.ctl.created[0] {
		t.Errorf("the resource names %s, want %s", urlApp(row.Env), r.ctl.created[0])
	}
	if !loginWaits(t, r.h, r.ctl.created[0]) {
		t.Error("nobody knows that its login is not complete")
	}
}

// A follower that had more than the promoted one cannot go on to the new timeline. It keeps its
// connection, and asks for the end of the old one every 5 seconds: a look can see it stream then
// (DATA-112, measured with postgres 16).
func TestAFollowerThatCannotChangeItsTimelineIsReplaced(t *testing.T) {
	for name, streamsAt := range map[string]int{"it waits": -1, "a look sees it stream": 5, "each second look sees it stream": 2} {
		t.Run(name, func(t *testing.T) {
			r := newCutOffRig(t)
			n := r.node(r.fol.App)
			n.severed = false
			watch := func(d time.Duration) {
				for i := 1; time.Duration(i)*autoFailoverTick <= d; i++ {
					n.waits = streamsAt < 0 || i%streamsAt != 0
					r.watch(autoFailoverTick)
				}
			}
			watch(followerCutOff - autoFailoverTick)
			if len(r.ctl.created) != 0 {
				t.Fatalf("replaced too soon: %v", r.ctl.created)
			}
			n.waits = true
			if r.h.followerStreaming(r.fol) || r.h.replicaHealthy(r.fol, r.leader) {
				t.Error("it gets nothing, and counts as a follower that streams")
			}
			watch(3 * autoFailoverTick)
			if len(r.ctl.created) != 1 {
				t.Errorf("created %v, want one replacement", r.ctl.created)
			}
		})
	}
}

// A follower that is well waits too, for a moment at the end of the old timeline. Then it replays
// the first records of the new one.
func TestAFollowerThatChangesItsTimelineStays(t *testing.T) {
	r := newCutOffRig(t)
	n := r.node(r.fol.App)
	n.severed, n.waits = false, true
	for range 3 {
		n.waits = true
		r.watch(autoFailoverTick)
		n.waits = false
		n.replay += 100
		r.watch(followerCutOff + 3*autoFailoverTick)
	}
	if len(r.ctl.created) != 0 {
		t.Errorf("replaced: %v", r.ctl.created)
	}
	if !r.h.followerStreaming(r.fol) {
		t.Error("it follows, and does not count as a follower that streams")
	}
}

// The same, and it goes on between two questions of one look. Then nobody writes for a long time.
func TestAFollowerThatChangesItsTimelineDuringALookStays(t *testing.T) {
	r := newCutOffRig(t)
	n := r.node(r.fol.App)
	n.severed, n.waits = false, true
	run := runSQL
	t.Cleanup(func() { runSQL = run })
	runSQL = func(url, sql string) (string, error) {
		out, err := run(url, sql)
		if sql == sqlFollower && n.waits {
			n.waits = false
			n.replay += 100
		}
		return out, err
	}
	r.watch(autoFailoverTick)
	if n.waits {
		t.Fatal("nobody looked")
	}
	r.watch(2 * followerCutOff)
	if len(r.ctl.created) != 0 {
		t.Errorf("replaced: %v", r.ctl.created)
	}
}

// Only the time counts in which the primary runs and the follower does not connect.
func TestAFollowerThatConnectsAgainStays(t *testing.T) {
	for name, tc := range map[string]struct{ off, on func(r *cutOffRig) }{
		"it connects": {
			func(r *cutOffRig) { r.node(r.fol.App).severed = false },
			func(r *cutOffRig) { r.node(r.fol.App).severed = true },
		},
		"it does not answer": {
			func(r *cutOffRig) { r.node(r.fol.App).up = false },
			func(r *cutOffRig) { r.node(r.fol.App).up = true },
		},
		"the primary does not answer": {
			func(r *cutOffRig) { r.node(r.leader.App).unreadable = true },
			func(r *cutOffRig) { r.node(r.leader.App).unreadable = false },
		},
		"the primary is down": {
			func(r *cutOffRig) { killPrimary(r.promoteRig, r.leader) },
			func(r *cutOffRig) { r.revive() },
		},
	} {
		t.Run(name, func(t *testing.T) {
			r := newCutOffRig(t)
			for _, d := range []time.Duration{followerCutOff + autoFailoverTick, 2 * autoFailoverTick, 2 * autoFailoverTick} {
				r.watch(followerCutOff - 2*autoFailoverTick)
				tc.off(r)
				r.watch(d)
				tc.on(r)
			}
			r.watch(followerCutOff - 2*autoFailoverTick)
			if len(r.ctl.created) != 0 {
				t.Errorf("replaced: %v", r.ctl.created)
			}
		})
	}
}

func (r *cutOffRig) revive() {
	r.node(r.leader.App).up = true
	r.ctl.mu.Lock()
	defer r.ctl.mu.Unlock()
	app := r.ctl.key(r.leader.App)
	for id := range r.ctl.scale[app] {
		r.ctl.scale[app][id] = 1
	}
}

// The follower of a primary that came back on an empty volume has the only copy. It stays,
// and the log says why.
func TestAFollowerOfAnEmptiedPrimaryStays(t *testing.T) {
	r := newCutOffRig(t)
	r.node(r.leader.App).system, r.node(r.leader.App).wal = "-new", 50
	r.node(r.fol.App).replay = 5000
	log := (&outage{promoteRig: r.promoteRig}).logged(r.h)
	r.watch(2 * followerCutOff)
	if len(r.ctl.created) != 0 {
		t.Errorf("replaced: %v", r.ctl.created)
	}
	if n := log("began on another, empty volume"); n == 0 || n > 3 {
		t.Errorf("the log says %d times that %s has the only copy", n, r.fol.App)
	}
	if r.h.replicaHealthy(r.fol, r.leader) {
		t.Error("the page says that the primary is protected")
	}
	if r.h.followerStreaming(r.fol) {
		t.Error("it counts as a follower that streams")
	}
}

// The page says protected only while the replica receives what the primary writes.
func TestAReplicaThatIsCutOffDoesNotProtect(t *testing.T) {
	r := newCutOffRig(t)
	r.node(r.fol.App).replay = 5000
	if r.h.replicaHealthy(r.fol, r.leader) || r.h.followerStreaming(r.fol) {
		t.Error("it is connected to nothing")
	}
	r.node(r.fol.App).severed = false
	if !r.h.replicaHealthy(r.fol, r.leader) || !r.h.followerStreaming(r.fol) {
		t.Error("it streams and has everything")
	}
	r.node(r.fol.App).recovery = false
	if r.h.followerStreaming(r.fol) {
		t.Error("it is no standby")
	}
}

// Another process had the lease for an hour, and the follower was connected then. The time
// before that does not count.
func TestTheTimeThatNobodyLookedDoesNotCount(t *testing.T) {
	r := newCutOffRig(t)
	r.watch(autoFailoverTick)
	r.now = r.now.Add(time.Hour)
	r.watch(followerCutOff - autoFailoverTick)
	r.stays("cut off for less than 10 minutes")
	r.watch(3 * autoFailoverTick)
	if len(r.ctl.created) != 1 {
		t.Errorf("created %v, want one replacement", r.ctl.created)
	}
}

// After a restart it replays the WAL on its own volume, and connects only after that.
func TestAFollowerThatReplaysItsOwnWALStays(t *testing.T) {
	r := newCutOffRig(t)
	n := r.node(r.fol.App)
	for range 6 {
		r.watch(followerCutOff / 2)
		n.replay += 10
	}
	r.stays("it goes on")
	r.watch(followerCutOff + 2*autoFailoverTick)
	if len(r.ctl.created) != 1 {
		t.Errorf("created %v, want one replacement", r.ctl.created)
	}
}

// Each new follower is cut off too, for example because the primary writes more than it keeps
// while one restarts. Each copy reads the whole primary, so they get rarer. The new follower
// is another app.
func TestCopiesOfAFollowerGetRarer(t *testing.T) {
	r := newCutOffRig(t)
	start := r.now
	var at []time.Duration
	look := func(d time.Duration, cut bool) {
		for end := r.now.Add(d); r.now.Before(end); r.now = r.now.Add(time.Minute) {
			n := len(r.ctl.created)
			r.h.replaceBrokenFollowers()
			if len(r.ctl.created) > n {
				at = append(at, r.now.Sub(start))
				r.node(r.ctl.created[n]).severed = cut
			}
		}
	}
	look(24*time.Hour, true)
	var want []time.Duration
	for _, m := range []time.Duration{10, 30, 70, 150, 310, 630, 990, 1350} {
		want = append(want, m*time.Minute)
	}
	if !slices.Equal(at, want) {
		t.Fatalf("copies at %v, want %v", at, want)
	}
	last := r.node(r.ctl.created[len(want)-1])
	last.severed = false
	look(24*time.Hour, false)
	last.severed = true
	start, at = r.now, nil
	look(time.Hour, true)
	if !slices.Equal(at, []time.Duration{10 * time.Minute, 30 * time.Minute}) {
		t.Errorf("after a day that was well: copies at %v", at)
	}
}

// While the controller does not say how many copies there were, no other one is made.
func TestTheCountOfTheCopiesIsNotLost(t *testing.T) {
	r := newCutOffRig(t)
	r.h.client = &noFollowerCtl{r.ctl, r.fol.App}
	r.watch(2 * followerCutOff)
	r.stays("no answer of the controller")
	if err := r.h.takePlace(r.leader, r.fol); err == nil {
		t.Error("the copy gets its place without a count")
	}
}

// One answer fails, and that is the one with the count.
func TestACopyWaitsForTheCountOfTheLastOnes(t *testing.T) {
	r := newCutOffRig(t)
	if err := r.h.setAppMeta(r.fol.App, copiesMeta, "9 "+r.now.Format(time.RFC3339)); err != nil {
		t.Fatal(err)
	}
	r.watch(followerCutOff)
	ctl := &metaCtl{replaceCtl: r.ctl, app: r.fol.App, fails: 1}
	r.h.client = ctl
	r.watch(3 * autoFailoverTick)
	if ctl.fails != 0 {
		t.Fatal("nobody asked for the count")
	}
	r.stays("the count was not read")
}
