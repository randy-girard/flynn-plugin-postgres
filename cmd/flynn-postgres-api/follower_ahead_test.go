package main

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/randy-girard/flynn-plugin-postgres"
	ct "github.com/randy-girard/flynn/controller/types"
)

// olderVolume is a primary that came back on an older volume of the same database, a snapshot
// of its host for example. Its follower has changes that it lacks, and cannot go on.
func olderVolume(t *testing.T) *cutOffRig {
	r := newCutOffRig(t)
	r.node(r.leader.App).wal, r.node(r.fol.App).replay = 4000, 4500
	return r
}

func (r *cutOffRig) note() string {
	app, err := r.h.client.GetApp(r.fol.App)
	if err != nil {
		r.t.Fatal(err)
	}
	return app.Meta[aheadMeta]
}

func (r *cutOffRig) stays(what string) {
	r.t.Helper()
	if len(r.ctl.created) != 0 || len(r.ctl.deleted) != 0 {
		r.t.Fatalf("%s: created %v, deleted %v", what, r.ctl.created, r.ctl.deleted)
	}
}

// The primary writes on, and its position passes that of the follower. It still lacks the
// changes.
func TestAFollowerThatHadMoreStaysWhenThePrimaryPassesIt(t *testing.T) {
	r := olderVolume(t)
	r.watch(autoFailoverTick)
	r.node(r.leader.App).wal = 5000
	r.watch(3 * followerCutOff)
	r.stays("the only copy of the changes")
	for name, h := range map[string]*handler{"this process": r.h, "the other process": r.otherProcess()} {
		if err := h.lostData(r.leader, r.fol); !errors.Is(err, errLastCopy) {
			t.Errorf("%s: %v", name, err)
		}
		if err := h.refuseUpgradeOfLostData(r.leader); !errors.Is(err, errLastCopy) {
			t.Errorf("%s upgrades: %v", name, err)
		}
	}
}

// While the primary is behind in the same WAL segment, postgres sends that segment, and the
// follower is connected. It is cut off only when the primary has passed it.
func TestAConnectedFollowerThatHadMoreIsNoted(t *testing.T) {
	for name, comesBack := range map[string]func(r *cutOffRig, fol *pgNode){
		"a look saw no connection": func(r *cutOffRig, fol *pgNode) {
			fol.severed = true
			r.watch(autoFailoverTick)
			fol.severed = false
		},
		"no look saw that": func(_ *cutOffRig, fol *pgNode) { fol.connects++ },
		"the primary does not start yet": func(r *cutOffRig, fol *pgNode) {
			fol.connects++
			r.node(r.leader.App).recovers = true
			r.watch(3 * autoFailoverTick)
			r.node(r.leader.App).recovers = false
		},
	} {
		t.Run(name, func(t *testing.T) {
			r := newCutOffRig(t)
			leader, fol := r.node(r.leader.App), r.node(r.fol.App)
			leader.wal, fol.replay, fol.severed = 4500, 4500, false
			r.watch(3 * autoFailoverTick)
			comesBack(r, fol)
			leader.wal = 4000
			r.watch(autoFailoverTick)
			leader.wal, fol.severed = 5000, true
			r.watch(3 * followerCutOff)
			r.stays("the only copy of the changes")
		})
	}
}

// Both start again after an outage. The follower is not replaced in its first minutes, or
// after a try that failed, and the primary can pass it then.
func TestAFollowerThatHadMoreIsNotedBeforeItCanBeReplaced(t *testing.T) {
	r := olderVolume(t)
	r.h.replaceRetries.note(r.fol.App, r.now, errors.New("no host"))
	r.watch(autoFailoverTick)
	r.node(r.leader.App).wal = 5000
	r.watch(replaceRetryMin + 2*followerCutOff)
	r.stays("the only copy of the changes")
}

// The note goes when the follower follows again, for example because the primary got its own
// volume back. A connection that ends at once is not enough.
func TestTheNoteOfAFollowerThatHadMoreGoesWhenItFollows(t *testing.T) {
	r := olderVolume(t)
	fol := r.node(r.fol.App)
	r.watch(autoFailoverTick)
	r.node(r.leader.App).wal = 5000
	for range 3 { // Connected for a moment.
		fol.severed = false
		r.watch(2 * autoFailoverTick)
		fol.severed = true
		r.watch(autoFailoverTick)
		fol.replay += 100 // the rest of its own WAL, after a restart
	}
	if r.note() == "" {
		t.Fatal("it does not follow, and the note is gone")
	}
	fol.severed = false
	r.watch(autoFailoverTick)
	r.now = r.now.Add(time.Hour) // Another process looked, and it can have started again.
	fol.replay += 50
	r.watch(autoFailoverTick)
	if r.note() == "" {
		t.Fatal("one look in an hour, and the note is gone")
	}
	fol.replay = 5000
	r.watch(autoFailoverTick)
	if note := r.note(); note != "" {
		t.Fatalf("it follows, note %q", note)
	}
	fol.severed = true
	r.watch(followerCutOff - autoFailoverTick)
	r.stays("cut off for less than 10 minutes")
	r.watch(3 * autoFailoverTick)
	if len(r.ctl.created) != 1 {
		t.Errorf("cut off later: created %v", r.ctl.created)
	}
}

// promotedOver is a rig after the promote of two in the place of the primary. r.fol had more
// than two, and follows it now: two is on an image from before DATA-112, which begins no new timeline.
func promotedOver(t *testing.T, breaks func(r *cutOffRig)) *cutOffRig {
	r := newCutOffRig(t)
	r.onRestart = nil
	two := r.addFollower(r.leader, false)
	r.node(two.App).replay, r.node(r.fol.App).replay = 4000, 4500
	killPrimary(r.promoteRig, r.leader)
	if breaks != nil {
		breaks(r)
	}
	if _, err := r.h.promoteFollower(two.ID, promoteOptions{Force: true}); err != nil {
		t.Fatal(err)
	}
	r.node(r.fol.App).unreadable = false
	r.leader = mustGet(t, r.store, two.ID)
	r.h.adoptFailoverTargets(r.ctl) // Each tick of the watch does this.
	r.onRestart = func(app string, _ *ct.Release) { r.node(app).replay = r.node(r.leader.App).wal }
	return r
}

// A follower that had more than the one that was promoted lost it with the failover. It is
// replaced, also when the primary writes nothing and does not pass it.
func TestAFollowerThatHadMoreThanThePromotedOneIsReplaced(t *testing.T) {
	for _, connected := range []bool{false, true} {
		r := promotedOver(t, nil)
		r.node(r.fol.App).severed = !connected
		r.watch(followerCutOff - autoFailoverTick)
		r.stays("cut off for less than 10 minutes")
		if note := r.note(); note != "" {
			t.Errorf("connected %v: note %q", connected, note)
		}
		r.watch(3 * autoFailoverTick)
		if len(r.ctl.created) != 1 {
			t.Errorf("connected %v: created %v, want one replacement", connected, r.ctl.created)
		}
	}
}

// Only what the failover gave up does not count. Here the new primary lost more later.
func TestAFollowerThatHadMoreCanGetTheOnlyCopyLater(t *testing.T) {
	for name, tc := range map[string]struct {
		system      string
		wal, replay int64
	}{
		"the primary is on an older volume":                       {"", 3000, 4500},
		"the primary is on an empty volume":                       {"-new", 9000, 4500},
		"the follower followed, and the primary is on an old one": {"", 5000, 6000},
	} {
		r := promotedOver(t, nil)
		leader := r.node(r.leader.App)
		leader.system, leader.wal, r.node(r.fol.App).replay = tc.system, tc.wal, tc.replay
		if err := r.h.lostData(r.leader, r.fol); !errors.Is(err, errLastCopy) {
			t.Errorf("%s: %v", name, err)
		}
		r.watch(3 * followerCutOff)
		r.stays(name)
	}
	r := promotedOver(t, nil)
	r.h.getRelease = func(string) (*ct.Release, error) { return nil, errors.New("503") }
	if err := r.h.lostData(r.leader, r.fol); !errors.Is(err, errDataUnknown) {
		t.Errorf("its release cannot be read: %v", err)
	}
}

// A start would mix its data with those of the promoted one: postgres replays the WAL of that
// one over its own, and it counts as healthy then.
func TestAFollowerThatHadMoreThanThePromotedOneIsNotRestarted(t *testing.T) {
	for name, tc := range map[string]struct {
		breaks func(r *cutOffRig)
		starts bool
	}{
		"it had more": {},
		"a query holds up its replay": {breaks: func(r *cutOffRig) {
			r.node(r.fol.App).replay, r.node(r.fol.App).received = 3900, 4100
		}},
		"it answers a moment later": {breaks: func(r *cutOffRig) {
			run, n := runSQL, 0
			runSQL = func(connURL, query string) (string, error) {
				if query == sqlReceiveReplay && appFromURL(connURL) == r.fol.App {
					if n++; n < 3 {
						return "", errors.New("FATAL:  too many connections for role")
					}
				}
				return run(connURL, query)
			}
		}},
		"it has the same": {starts: true, breaks: func(r *cutOffRig) { r.node(r.fol.App).replay = 4000 }},
		"it has less":     {starts: true, breaks: func(r *cutOffRig) { r.node(r.fol.App).replay = 3000 }},
	} {
		t.Run(name, func(t *testing.T) {
			r := promotedOver(t, tc.breaks)
			started := func() bool { return len(r.opsWith("scale "+r.fol.App)) != 0 }
			if started() != tc.starts {
				t.Fatalf("started again: %v, want %v", started(), tc.starts)
			}
			if tc.starts {
				return
			}
			// The rest of a promote, and maintenance.
			if _, err := r.h.promoteFollower(r.leader.ID, promoteOptions{}); err != nil {
				t.Fatal(err)
			}
			r.ctl.releases[r.ctl.current[r.fol.App]].ArtifactIDs = []string{"img-before"}
			r.now = r.now.Add(time.Hour)
			done := r.h.refreshIsolatedImagesOnly(map[string]struct{}{r.fol.App: {}})
			if said := strings.Join(done.Skipped(nil), "\n"); started() || !strings.Contains(said, "new copy") {
				t.Errorf("started again: %v, maintenance says %q", started(), said)
			}
			r.node(r.leader.App).wal = 5000
			r.watch(followerCutOff + 2*autoFailoverTick)
			if len(r.ctl.created) != 1 {
				t.Errorf("created %v, want one replacement", r.ctl.created)
			}
		})
	}
}

// It is still there at the next promote. That primary has written more, and still never had the
// data of the follower.
func TestAFollowerThatHadMoreIsNotRestartedAtTheNextPromote(t *testing.T) {
	r := promotedOver(t, nil)
	if behind, why := r.h.failoverTargetBehind(r.fol, 4500); !behind || !strings.Contains(why, "had more than the follower that was promoted") {
		t.Errorf("a failover goes to it: %v %q", behind, why)
	}
	three := r.addFollower(r.leader, false)
	r.node(r.leader.App).wal, r.node(three.App).replay = 9000, 9000
	if _, err := r.h.promoteFollower(three.ID, promoteOptions{}); err != nil {
		t.Fatal(err)
	}
	if ops := r.opsWith("scale " + r.fol.App); len(ops) != 0 {
		t.Errorf("started again: %v", ops)
	}
	if env := r.ctl.currentRelease(t, r.fol.App).Env; env["FLYNN_POSTGRES_LEADER"] != three.App || env[postgres.EnvHadMore] != "4000 4500" {
		t.Errorf("its release: leader %s, %q", env["FLYNN_POSTGRES_LEADER"], env[postgres.EnvHadMore])
	}
}

// It followed the promoted one, and that one came back on an older volume later.
func TestAFollowerOfAPromotedOneIsNotedLater(t *testing.T) {
	r := promotedOver(t, nil)
	fol := r.node(r.fol.App)
	fol.severed, fol.replay, r.node(r.leader.App).wal = false, 6000, 6000
	r.watch(3 * autoFailoverTick)
	fol.connects, r.node(r.leader.App).wal = 1, 5000
	r.watch(autoFailoverTick)
	if r.note() == "" {
		t.Error("no note")
	}
}

// Nearly every follower is connected and has no note. The two are compared once for each
// connection (NEW-210). And a primary whose host is lost would hold up the look for a minute.
func TestNobodyIsAskedForDataWithoutAReason(t *testing.T) {
	run := runSQL
	defer func() { runSQL = run }()
	for name, tc := range map[string]struct {
		breaks func(r *cutOffRig)
		want   int
	}{
		"the follower streams":        {func(r *cutOffRig) { r.node(r.fol.App).severed = false }, 2},
		"the primary does not answer": {func(r *cutOffRig) { r.node(r.leader.App).unreadable = true }, 0},
	} {
		r := newCutOffRig(t)
		tc.breaks(r)
		asks, n := runSQL, 0
		runSQL = func(connURL, query string) (string, error) {
			if query == sqlDataOf {
				n++
			}
			return asks(connURL, query)
		}
		r.watch(5 * autoFailoverTick)
		if n != tc.want {
			t.Errorf("%s: asked %d times for data, want %d", name, n, tc.want)
		}
	}
}

// Its followers are copies of it once it is the primary, and it can be put aside later.
func TestANoteDoesNotCountAfterAPromote(t *testing.T) {
	r := olderVolume(t)
	r.watch(autoFailoverTick)
	r.node(r.leader.App).wal = 5000
	old := *r.fol
	old.Role = postgres.RoleDeposed
	if err := r.h.lostData(r.leader, &old); err != nil || r.note() == "" {
		t.Errorf("note %q: %v", r.note(), err)
	}
}

// The failover target is looked at with its primary.
func TestAFailoverTargetThatHadMoreIsNoted(t *testing.T) {
	r := olderVolume(t)
	down := newFailoverDowntime()
	tick := func() {
		r.h.failoverTick(down, true)
		r.now = r.now.Add(autoFailoverTick)
	}
	tick()
	if r.note() == "" {
		t.Fatal("no note")
	}
	r.node(r.fol.App).severed, r.node(r.leader.App).wal = false, 5000
	tick()
	r.node(r.fol.App).replay = 5000
	tick()
	if note := r.note(); note != "" {
		t.Errorf("it follows, note %q", note)
	}
}

// A note is about the data that the follower had then, not about those of another volume.
func TestANoteOfOtherDataDoesNotCount(t *testing.T) {
	r := olderVolume(t)
	r.watch(autoFailoverTick)
	r.node(r.leader.App).system, r.node(r.leader.App).wal, r.node(r.fol.App).system = "-new", 5000, "-new"
	if err := r.h.lostData(r.leader, r.fol); err != nil {
		t.Error(err)
	}
}

// noFollowerCtl fails to read one app.
type noFollowerCtl struct {
	*replaceCtl
	app string
}

func (c *noFollowerCtl) GetApp(id string) (*ct.App, error) {
	if id == c.app {
		return nil, errors.New("503")
	}
	return c.replaceCtl.GetApp(id)
}

// Another change has the lock of the follower: a note writes all metadata of the app. The next
// look writes it. While the note cannot be read, nobody knows.
func TestTheNoteOfAFollowerThatHadMoreNeedsItsLock(t *testing.T) {
	for _, connected := range []bool{false, true} {
		r := olderVolume(t)
		r.node(r.fol.App).severed = !connected
		_, release, err := r.otherProcess().claim(r.fol.App)
		if err != nil {
			t.Fatal(err)
		}
		r.watch(2 * autoFailoverTick)
		if note := r.note(); note != "" {
			t.Errorf("connected %v: note %q without the lock", connected, note)
		}
		release()
		r.watch(autoFailoverTick)
		if r.note() == "" {
			t.Errorf("connected %v: no note", connected)
		}
		r.node(r.leader.App).wal = 5000
		r.h.client = &noFollowerCtl{r.ctl, r.fol.App}
		if err := r.h.lostData(r.leader, r.fol); !errors.Is(err, errDataUnknown) {
			t.Errorf("connected %v, no answer of the controller: %v", connected, err)
		}
	}
}

// Another process had the lease for an hour. The follower started again meanwhile, and its new
// connection has the same process number.
func TestAConnectionWithTheSameNumberIsComparedAgain(t *testing.T) {
	r := newCutOffRig(t)
	leader, fol := r.node(r.leader.App), r.node(r.fol.App)
	leader.wal, fol.replay, fol.severed = 4500, 4500, false
	r.watch(3 * autoFailoverTick)
	r.now = r.now.Add(time.Hour)
	leader.wal = 4000
	r.watch(autoFailoverTick)
	if r.note() == "" {
		t.Error("no note")
	}
}

// metaCtl counts what is written to the metadata of app, and fails its next reads.
type metaCtl struct {
	*replaceCtl
	app          string
	wrote, fails int
}

func (c *metaCtl) GetApp(id string) (*ct.App, error) {
	if id == c.app && c.fails > 0 {
		c.fails--
		return nil, errors.New("503")
	}
	return c.replaceCtl.GetApp(id)
}

func (c *metaCtl) UpdateAppMeta(app *ct.App) error {
	if app.Name == c.app {
		c.wrote++
	}
	return c.replaceCtl.UpdateAppMeta(app)
}

// The note is written once. While it cannot be read it can be there, so it is not written over.
func TestTheNoteIsWrittenOnce(t *testing.T) {
	r := olderVolume(t)
	ctl := &metaCtl{replaceCtl: r.ctl, app: r.fol.App, fails: 1}
	r.h.client = ctl
	r.watch(autoFailoverTick)
	if ctl.wrote != 0 {
		t.Errorf("written %d times without knowing the old one", ctl.wrote)
	}
	r.watch(5 * autoFailoverTick)
	if ctl.wrote != 1 || r.note() == "" {
		t.Errorf("written %d times: %q", ctl.wrote, r.note())
	}
}

// Between two looks that belong together the follower did not answer. It can have started again.
func TestAReadErrorBetweenTwoLooksKeepsTheNote(t *testing.T) {
	r := olderVolume(t)
	fol := r.node(r.fol.App)
	r.watch(autoFailoverTick)
	fol.severed, r.node(r.leader.App).wal = false, 6000
	r.watch(autoFailoverTick)
	run := runSQL
	defer func() { runSQL = run }()
	runSQL = func(connURL, query string) (string, error) {
		if query == sqlDataOf {
			return "", errors.New("the server starts")
		}
		return run(connURL, query)
	}
	r.watch(autoFailoverTick)
	runSQL, fol.replay = run, 4600
	r.watch(autoFailoverTick)
	if r.note() == "" {
		t.Error("the note is gone after one look")
	}
}
