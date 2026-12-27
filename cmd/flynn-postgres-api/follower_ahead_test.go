package main

import (
	"errors"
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

// A follower that had more than the one that was promoted lost it with the failover.
func TestAFollowerThatHadMoreThanThePromotedOneIsReplaced(t *testing.T) {
	r := olderVolume(t)
	r.node(r.leader.App).promoted = 1
	r.watch(followerCutOff + 2*autoFailoverTick)
	r.stays("the primary did not pass it yet")
	if note := r.note(); note != "" {
		t.Errorf("note %q", note)
	}
	r.node(r.leader.App).wal = 5000
	r.watch(3 * followerCutOff)
	if len(r.ctl.created) != 1 {
		t.Errorf("created %v, want one replacement", r.ctl.created)
	}
}

// Nearly every follower is connected and has no note. It is asked nothing more (NEW-210). And
// a primary whose host is lost would hold up the look for a minute.
func TestNobodyIsAskedForDataWithoutAReason(t *testing.T) {
	run := runSQL
	defer func() { runSQL = run }()
	for name, breaks := range map[string]func(r *cutOffRig){
		"the follower streams":        func(r *cutOffRig) { r.node(r.fol.App).severed = false },
		"the primary does not answer": func(r *cutOffRig) { r.node(r.leader.App).unreadable = true },
	} {
		r := newCutOffRig(t)
		breaks(r)
		asks := runSQL
		runSQL = func(connURL, query string) (string, error) {
			if query == sqlDataOf {
				t.Errorf("%s: %s", name, connURL)
			}
			return asks(connURL, query)
		}
		r.watch(3 * autoFailoverTick)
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
	r := olderVolume(t)
	_, release, err := r.otherProcess().claim(r.fol.App)
	if err != nil {
		t.Fatal(err)
	}
	r.watch(autoFailoverTick)
	if note := r.note(); note != "" {
		t.Errorf("note %q without the lock", note)
	}
	release()
	r.watch(autoFailoverTick)
	if r.note() == "" {
		t.Error("no note")
	}
	r.node(r.leader.App).wal = 5000
	r.h.client = &noFollowerCtl{r.ctl, r.fol.App}
	if err := r.h.lostData(r.leader, r.fol); !errors.Is(err, errDataUnknown) {
		t.Errorf("no answer of the controller: %v", err)
	}
}
