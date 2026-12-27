package main

import (
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/randy-girard/flynn-plugin-postgres"
	ct "github.com/randy-girard/flynn/controller/types"
)

// jobHistory is the controller's list of the jobs of one app: the ones that
// ended too, and after its host is lost one that waits for that.
type jobHistory struct {
	mu   sync.Mutex
	jobs []*ct.Job
	// unplaced is what the controller calls the job that waits for a lost host: an older
	// one does not take "blocked", and keeps it as pending.
	unplaced ct.JobState
}

// list is what the controller answers. When the app was scaled to 0, the scheduler has
// ended the job that waits for a host.
func (l *jobHistory) list(scaled bool, now time.Time) (out []*ct.Job) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, j := range l.jobs {
		if scaled && j.HostID == "" && (j.State == ct.JobStatePending || j.State == ct.JobStateBlocked) {
			j.State, j.UpdatedAt = ct.JobStateDown, &now
		}
		job := *j
		out = append(out, &job)
	}
	return out
}

// wait adds the job that waits for a host. Its time is a bit ahead.
func (l *jobHistory) wait(now time.Time) {
	last, at, n := l.jobs[len(l.jobs)-1], now.Add(time.Second), int32(1)
	l.jobs = append(l.jobs, &ct.Job{UUID: "unplaced", ReleaseID: last.ReleaseID, State: l.unplaced, UpdatedAt: &at, Restarts: &n})
}

func (l *jobHistory) start(id, release string) {
	l.jobs = append(l.jobs, &ct.Job{UUID: id, HostID: "h", ReleaseID: release, State: ct.JobStateUp})
}

// end is an end of the last job that the controller saw, and lose one that it did not
// see: it gave up the host.
func (l *jobHistory) end(at time.Time) {
	status := int32(1)
	l.lose(at)
	l.jobs[len(l.jobs)-1].ExitStatus = &status
}

func (l *jobHistory) lose(at time.Time) {
	last := l.jobs[len(l.jobs)-1]
	last.State, last.UpdatedAt = ct.JobStateDown, &at
}

// outage is a pair of which the primary died. The API process that watched it is
// gone, and another one starts with nothing in memory.
type outage struct {
	*promoteRig
	leader, fol *postgres.Instance
	now         time.Time
	primary     jobHistory
}

func newOutage(t *testing.T) *outage {
	rig, leader, fol := newPromoteRig(t, true)
	rig.ctl.listApps = true
	o := &outage{promoteRig: rig, leader: leader, fol: fol, now: time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)}
	for _, inst := range []*postgres.Instance{leader, fol} { // what loadLivePostgres needs
		env := rig.ctl.currentRelease(t, inst.App).Env
		env["FLYNN_POSTGRES_USER"], env["FLYNN_POSTGRES_PASSWORD"], env["FLYNN_POSTGRES_ID"] = inst.AppUser, inst.AppPassword, inst.ID
	}
	o.primary.unplaced = ct.JobStatePending
	o.primary.start("job-1", rig.ctl.currentRelease(t, leader.App).ID)
	o.watch(rig.h)
	return o
}

// watch gives h the clock and the job list of the outage.
func (o *outage) watch(h *handler) *handler {
	h.clock = func() time.Time { return o.now }
	h.jobs = func(app string) ([]*ct.Job, error) {
		if app == o.leader.App {
			return o.primary.list(len(o.opsWith("scale "+app+" ")) > 0, o.now), nil
		}
		return o.ctl.JobList(app)
	}
	return h
}

// ticks runs the watch of h for d, as the lease holder or not.
func (o *outage) ticks(h *handler, holder bool, d time.Duration) {
	down := newFailoverDowntime()
	for end := o.now.Add(d); o.now.Before(end); o.now = o.now.Add(autoFailoverTick) {
		h.failoverTick(down, holder)
	}
}

func (o *outage) kill() {
	killPrimary(o.promoteRig, o.leader)
	o.primary.end(o.now)
	o.primary.wait(o.now)
}

func (o *outage) restart() *handler { return o.watch(o.otherProcess()) }

func (o *outage) promoted() bool {
	return o.ctl.currentRelease(o.t, o.fol.App).Env["FLYNN_POSTGRES_ROLE"] == "primary"
}

// Both API processes ended while the primary was down, so no process has seen it
// run. The last ones that did had stored what they saw (NEW-62).
func TestFailoverUsesPersistedSightingAfterRestart(t *testing.T) {
	for name, holder := range map[string]bool{"the lease holder saw it": true, "a process without the lease saw it": false} {
		t.Run(name, func(t *testing.T) {
			o := newOutage(t)
			o.ticks(o.h, holder, 3*autoFailoverTick)
			o.kill()
			o.ticks(o.h, holder, autoFailoverTick)
			o.now = o.now.Add(time.Hour)
			h := o.restart()
			o.ticks(h, true, autoFailoverGrace)
			if o.promoted() {
				t.Fatal("promoted before the new process saw the primary down for the grace period")
			}
			o.ticks(h, true, autoFailoverGrace+2*autoFailoverTick)
			if !o.promoted() {
				t.Fatalf("not promoted; ops %v", o.ops)
			}
			if env := o.ctl.currentRelease(t, o.leader.App).Env; env["FLYNN_POSTGRES_ROLE"] != "deposed" {
				t.Errorf("the old primary is %q", env["FLYNN_POSTGRES_ROLE"])
			}
		})
	}
}

// The controller lists the job of a lost host as up for a while. The API can go
// in that time too.
func TestSightingIsStoredWhilePrimaryDoesNotAnswer(t *testing.T) {
	o := newOutage(t)
	o.ticks(o.h, true, 2*autoFailoverTick)
	killPrimary(o.promoteRig, o.leader)
	o.ticks(o.h, true, autoFailoverTick)
	h := o.restart()
	o.now = o.now.Add(autoFailoverTick)
	o.primary.end(o.now)
	o.ticks(h, true, autoFailoverGrace+2*autoFailoverTick)
	if !o.promoted() {
		t.Fatalf("not promoted; ops %v", o.ops)
	}
}

// What was stored does not count when the primary can have taken writes that
// nobody saw, or when the follower does not have it.
func TestFailoverRefusesOldPersistedSighting(t *testing.T) {
	stored := func(o *outage) { o.ticks(o.h, true, autoFailoverTick) }
	for name, then := range map[string]func(o *outage){
		"the follower is behind it": func(o *outage) {
			o.node(o.leader.App).wal = 6000
			o.ticks(o.h, true, 2*autoFailoverTick)
			o.kill()
			stored(o)
		},
		"the primary ran on for longer than a sighting counts": func(o *outage) {
			o.now = o.now.Add(failoverSampleMaxAge + time.Second)
			o.kill()
			stored(o)
		},
		"the primary ran again": func(o *outage) {
			o.kill()
			stored(o)
			o.primary.start("job-2", "")
			o.now = o.now.Add(10 * time.Second)
			o.primary.end(o.now)
		},
		"an upgrade gave the name to another instance": func(o *outage) {
			o.kill()
			stored(o)
			o.primary.jobs = nil
			o.primary.start("job-of-the-copy", "")
			o.primary.end(o.now)
		},
	} {
		t.Run(name, func(t *testing.T) {
			o := newOutage(t)
			o.ticks(o.h, true, 3*autoFailoverTick)
			then(o)
			if o.discoverd.MetaWrites() == 0 {
				t.Fatal("nothing is stored")
			}
			o.ticks(o.restart(), true, 3*autoFailoverGrace)
			if o.promoted() {
				t.Fatalf("promoted; ops %v", o.ops)
			}
		})
	}
}

// The processes share the writes while the primary runs, and each writes at most once
// in an outage.
func TestSightingsAreStoredRarely(t *testing.T) {
	o := newOutage(t)
	two := o.restart()
	both := func(d time.Duration, least, most int) {
		t.Helper()
		before := o.discoverd.MetaWrites()
		for end := o.now.Add(d); o.now.Before(end); {
			o.ticks(two, false, time.Nanosecond) // at the same time
			o.now = o.now.Add(-autoFailoverTick)
			o.ticks(o.h, false, autoFailoverTick)
		}
		if n := o.discoverd.MetaWrites() - before; n < least || n > most {
			t.Errorf("%d writes, want %d to %d", n, least, most)
		}
	}
	both(2*time.Minute, 4, 6)
	o.kill()
	both(20*time.Second, 1, 2)
	both(10*time.Minute, 0, 0)
}

// Without the store the sightings of a process end with it, and without the addresses a
// primary that discoverd lost counts as gone.
func TestProcessesShareTheSightings(t *testing.T) {
	h := newHandler(postgres.NewStore())
	h.useDiscoverd(postgres.NewDiscoverdClient())
	if h.sightings.Store == nil || h.sightings.Resolve == nil || h.sightings.Later == nil || h.locks == nil || h.records == nil {
		t.Errorf("sightings %+v, locks %v, records %v", &h.sightings, h.locks, h.records)
	}
}

// The clock of the controller's database is ahead. The primary cannot have stopped
// later than the watch saw it down.
func TestFailoverWhenTheDatabaseClockIsAhead(t *testing.T) {
	for _, ahead := range []time.Duration{28 * time.Second, time.Minute} {
		o := newOutage(t)
		o.ticks(o.h, true, 3*autoFailoverTick)
		killPrimary(o.promoteRig, o.leader)
		o.primary.end(o.now.Add(ahead))
		o.ticks(o.h, true, autoFailoverGrace+2*autoFailoverTick)
		if !o.promoted() {
			t.Errorf("%s ahead: not promoted; ops %v", ahead, o.ops)
		}
	}
}

// The host of the primary ran the database of the controller too, so nobody lists the
// jobs for a while. The follower has every write, and has to take over after that.
func TestFailoverAfterTheControllerWasAwayToo(t *testing.T) {
	for _, away := range []time.Duration{20 * time.Second, 40 * time.Second, 60 * time.Second} {
		t.Run(away.String(), func(t *testing.T) {
			o := newOutage(t)
			two := o.restart()
			o.ticks(two, false, time.Minute)
			o.ticks(o.h, true, time.Minute)
			killPrimary(o.promoteRig, o.leader)
			lists := o.h.jobs
			fail := func(string) ([]*ct.Job, error) { return nil, errors.New("503") }
			o.h.jobs, two.jobs = fail, fail
			o.ticks(o.h, true, away)
			o.now = o.now.Add(-away)
			o.ticks(two, false, away)
			o.h.jobs, two.jobs = lists, lists
			o.giveUp()
			o.ticks(two, false, autoFailoverTick)
			o.ticks(o.h, true, 3*autoFailoverGrace)
			if !o.promoted() {
				t.Error("not promoted")
			}
		})
	}
}

// The clocks of two hosts differ, so the WAL position decides which sighting is later.
func TestLaterWAL(t *testing.T) {
	for _, tc := range []struct {
		a, b string
		want bool
	}{{"200", "100", true}, {"100", "200", false}, {"1000", "999", true}, {"100", "100", false}, {"x", "100", false}, {"100", "x", false}} {
		if got := laterWAL(tc.a, tc.b); got != tc.want {
			t.Errorf("%s after %s: %v", tc.a, tc.b, got)
		}
	}
}
