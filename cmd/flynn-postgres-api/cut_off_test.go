package main

import (
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/randy-girard/flynn-plugin-postgres"
	ct "github.com/randy-girard/flynn/controller/types"
	"github.com/randy-girard/flynn/pkg/pluginkit"
)

// cutOffHost is a primary on an image that stops itself after a second, whose host is lost.
func cutOffHost(t *testing.T) *outage {
	margin := cutOffMargin
	t.Cleanup(func() { cutOffMargin = margin })
	cutOffMargin = 200 * time.Millisecond
	o := newOutage(t)
	o.change(o.leader.App, func(rec *postgres.InstanceRecord) { rec.CutOffAfter, rec.Knows = 1, []string{o.fol.App} })
	o.ticks(o.h, true, 3*autoFailoverTick)
	killPrimary(o.promoteRig, o.leader)
	o.ticks(o.h, true, 43*time.Second)
	o.giveUp()
	return o
}

// The controller gave the host of the primary up, so nobody knows whether it still runs. Its
// follower must not open before the primary has stopped itself (DATA-138).
func TestFailoverWaitsUntilALostPrimaryHasStoppedItself(t *testing.T) {
	o := cutOffHost(t)
	running := o.primary.jobs[0].ReleaseID
	var marked, opened time.Time
	seen := o.onYield(func() { marked = time.Now() })
	o.onRestart = func(app string, _ *ct.Release) {
		if app == o.fol.App {
			opened = time.Now()
		}
	}
	o.ticks(o.h, true, 3*autoFailoverGrace)
	if !o.promoted() {
		t.Fatalf("not promoted; ops %v", o.ops)
	}
	<-seen
	if marked.IsZero() || opened.Sub(marked) < time.Second+cutOffMargin/2 {
		t.Errorf("marked %s, opened %s: %s later", marked, opened, opened.Sub(marked))
	}
	// Its host comes back: the old primary finds the mark, also after the switch.
	o.ticks(o.h, true, 3*autoFailoverTick)
	if rec, _, _ := o.records.Get(o.leader.App); rec.Yield != running {
		t.Errorf("yield %q, want %q", rec.Yield, running)
	}
}

// onYield calls f when the primary has to stop, as its job sees it, and closes seen.
func (o *outage) onYield(f func()) (seen chan struct{}) {
	done, seen := make(chan struct{}), make(chan struct{})
	o.t.Cleanup(func() { close(done) })
	go func() {
		defer close(seen)
		for {
			if rec, _, _ := o.records.Get(o.leader.App); rec.Yield != "" {
				f()
				return
			}
			select {
			case <-done:
				return
			case <-time.After(time.Millisecond):
			}
		}
	}()
	return seen
}

// The controller does not reach the host, but the primary reaches discoverd. It stops, and
// says how far it was.
func TestFailoverUsesTheStopOfALostPrimary(t *testing.T) {
	for name, more := range map[string]int64{"the follower has all": 0, "the primary took more writes": 900} {
		t.Run(name, func(t *testing.T) {
			o := cutOffHost(t)
			o.change(o.leader.App, func(rec *postgres.InstanceRecord) { rec.CutOffAfter = 60 })
			o.onYield(func() {
				o.change(o.leader.App, func(rec *postgres.InstanceRecord) {
					rec.Stopped, rec.WAL = true, o.node(o.fol.App).replay-1+more
				})
			})
			began := time.Now()
			o.ticks(o.h, true, 2*autoFailoverGrace)
			if took := time.Since(began); took > 30*time.Second {
				t.Errorf("waited %s after the stop", took)
			}
			if o.promoted() != (more == 0) {
				t.Fatalf("promoted %v; ops %v", o.promoted(), o.ops)
			}
			if more == 0 {
				return
			}
			// Nothing was promoted, so it may start again.
			o.ticks(o.h, true, 2*autoFailoverTick)
			if rec, _, _ := o.records.Get(o.leader.App); rec.Yield != "" {
				t.Errorf("the primary stays stopped: %+v", rec)
			}
		})
	}
}

func TestFailoverDoesNotWaitForAPrimaryThatEnded(t *testing.T) {
	for name, tc := range map[string]struct {
		reported bool
		change   func(*postgres.InstanceRecord)
	}{
		"its host reported the end": {true, func(rec *postgres.InstanceRecord) { rec.CutOffAfter = 15 }},
		"it stopped cleanly": {false, func(rec *postgres.InstanceRecord) {
			rec.CutOffAfter, rec.Stopped, rec.WAL, rec.Knows = 15, true, 1, nil
		}},
		"an old image does not stop itself": {false, func(rec *postgres.InstanceRecord) { rec.CutOffAfter, rec.Knows = 0, nil }},
	} {
		t.Run(name, func(t *testing.T) {
			o := cutOffHost(t)
			if tc.reported {
				o = newOutage(t)
				o.ticks(o.h, true, 3*autoFailoverTick)
				o.kill()
			}
			o.change(o.leader.App, tc.change)
			began := time.Now()
			o.ticks(o.h, true, 3*autoFailoverGrace)
			if took := time.Since(began); took > 10*time.Second {
				t.Errorf("waited %s", took)
			}
			if rec, _, _ := o.records.Get(o.leader.App); !o.promoted() || rec.Yield != "" {
				t.Fatalf("promoted %v, record %+v; ops %v", o.promoted(), rec, o.ops)
			}
		})
	}
}

// The network heals between the primary and the follower, but not to discoverd: then the
// primary has a contact, and goes on.
func TestFailoverStopsWhenTheFollowerHearsThePrimaryAgain(t *testing.T) {
	o := cutOffHost(t)
	o.onYield(func() {
		o.ctl.mu.Lock()
		o.ctl.scale[o.ctl.key(o.leader.App)][o.primary.jobs[0].ReleaseID] = 1
		o.ctl.mu.Unlock()
		leader, fol := o.node(o.leader.App), o.node(o.fol.App)
		o.mu.Lock()
		leader.up, fol.severed = true, false
		o.mu.Unlock()
	})
	sw := &dbSwitch{kind: switchFailover, leader: o.leader, fol: o.fol}
	if err := o.h.waitCutOff(sw); err == nil || !strings.Contains(err.Error(), "still runs") {
		t.Errorf("err: %v", err)
	}
}

// The follower is newer than what the primary has read, so the primary goes on when its host is
// cut off, however long the failover waits.
func TestFailoverRefusesWhenThePrimaryDoesNotKnowItsFollower(t *testing.T) {
	for name, knows := range map[string][]string{"none": nil, "another one": {"postgresql-other-1"}} {
		t.Run(name, func(t *testing.T) {
			o := cutOffHost(t)
			o.change(o.leader.App, func(rec *postgres.InstanceRecord) { rec.Knows = knows })
			said := o.logged(o.h)
			o.ops = nil
			o.ticks(o.h, true, 3*autoFailoverGrace)
			if rec, _, _ := o.records.Get(o.leader.App); o.promoted() || len(o.opsWith("scale ")) != 0 || rec.Yield != "" || !slices.Contains(rec.Followers, o.fol.App) {
				t.Fatalf("promoted %v, record %+v; ops %v", o.promoted(), rec, o.ops)
			}
			if n := said("has not read yet that " + o.fol.App + " follows it"); n != 1 {
				t.Errorf("said %d times", n)
			}
			want := "goes on: it has not read yet that " + o.fol.App + " follows it, so no failover is made when its host is lost"
			if knows != nil {
				want = "stops after 1 seconds without discoverd and its followers; it has not read yet that " + o.fol.App + " follows it, so that one does not take its place when its host is lost"
			}
			o.h.store.Adopt(&postgres.Instance{ID: "other", App: "postgresql-other-1", Role: postgres.RoleFollower, LeaderID: o.leader.ID})
			followers := []string{o.fol.ID}
			if knows != nil {
				followers = append(followers, "other")
			}
			if got := o.h.cutOffState(o.leader, followers); got != want {
				t.Errorf("pg:info says %q, want %q", got, want)
			}
			// The record can change after the look of the watch.
			if err := o.h.waitCutOff(&dbSwitch{kind: switchFailover, leader: o.leader, fol: o.fol}); err == nil || !strings.Contains(err.Error(), "has not read yet") {
				t.Errorf("the switch: %v", err)
			}
			sw := &dbSwitch{kind: switchPromote, force: true, leader: o.leader, fol: o.fol}
			if err := o.h.waitCutOff(sw); err != nil {
				t.Fatal(err)
			}
			if got := o.h.missing(sw); !strings.Contains(got, o.leader.App+" can still run") || !strings.Contains(got, "has not read yet") {
				t.Errorf("a forced promote says %q", got)
			}
		})
	}
}

// A follower that does not answer can still receive from the primary, which then goes on.
func TestFailoverNeedsAFollowerThatReceivesNothing(t *testing.T) {
	inner := runSQL
	t.Cleanup(func() { runSQL = inner })
	for name, tc := range map[string]struct {
		answers func(since time.Duration) bool
		force   bool
		least   time.Duration
		refused bool
	}{
		"it never answers":              {func(time.Duration) bool { return false }, false, 2 * time.Second, true},
		"it answers after a while":      {func(d time.Duration) bool { return d > 900*time.Millisecond }, false, 2 * time.Second, false},
		"it does not answer in between": {func(d time.Duration) bool { return d < 300*time.Millisecond || d > 700*time.Millisecond }, false, 1800 * time.Millisecond, false},
		"it never answers, by force":    {func(time.Duration) bool { return false }, true, time.Second, false},
	} {
		t.Run(name, func(t *testing.T) {
			runSQL = inner
			o := cutOffHost(t)
			rig, began := runSQL, time.Now()
			runSQL = func(url, query string) (string, error) {
				if query == sqlReceivers && !tc.answers(time.Since(began)) {
					return "", errors.New("connection refused")
				}
				return rig(url, query)
			}
			sw := &dbSwitch{kind: switchFailover, force: tc.force, leader: o.leader, fol: o.fol}
			err := o.h.waitCutOff(sw)
			if (err != nil) != tc.refused {
				t.Errorf("err %v", err)
			}
			if took := time.Since(began); took < tc.least {
				t.Errorf("only waited %s", took)
			}
			if tc.force && !strings.Contains(o.h.missing(sw), "can still run") {
				t.Errorf("it says %q", o.h.missing(sw))
			}
		})
	}
}

func TestForcedPromoteWaitsForALostPrimaryToo(t *testing.T) {
	o := cutOffHost(t)
	marked := false
	seen := o.onYield(func() { marked = true })
	began := time.Now()
	if err := o.h.waitCutOff(&dbSwitch{kind: switchPromote, force: true, leader: o.leader, fol: o.fol}); err != nil {
		t.Fatal(err)
	}
	took := time.Since(began)
	if <-seen; took < time.Second || !marked {
		t.Errorf("waited %s, marked %v", took, marked)
	}
	// A promote that needs the proof of a clean stop refuses without one.
	o = cutOffHost(t)
	began = time.Now()
	if err := o.h.waitCutOff(&dbSwitch{kind: switchPromote, leader: o.leader, fol: o.fol}); err != nil || time.Since(began) > time.Second/2 {
		t.Errorf("%v after %s", err, time.Since(began))
	}
}

func TestPrimaryKnowsItsFollowers(t *testing.T) {
	o := newOutage(t)
	followers := func() []string {
		t.Helper()
		o.ticks(o.h, true, 2*autoFailoverTick)
		rec, _, err := o.records.Get(o.leader.App)
		if err != nil {
			t.Fatal(err)
		}
		return rec.Followers
	}
	if got := followers(); len(got) != 0 {
		t.Errorf("an old image got %v", got)
	}
	o.change(o.leader.App, func(rec *postgres.InstanceRecord) { rec.CutOffAfter = 20 })
	if got := followers(); !slices.Equal(got, []string{o.fol.App}) {
		t.Fatalf("followers %v", got)
	}
	// The app of one is there, and its release cannot be read: it can still be promoted.
	o.change(o.leader.App, func(rec *postgres.InstanceRecord) { rec.Followers = []string{"postgresql-gone-1", o.fol.App} })
	if got := followers(); !slices.Equal(got, []string{o.fol.App}) {
		t.Errorf("one that is gone stays: %v", got)
	}
	apps, err := o.ctl.AppList()
	if err != nil {
		t.Fatal(err)
	}
	if got := followersAfter([]string{o.fol.App}, nil, apps, func(string) bool { return false }); !slices.Equal(got, []string{o.fol.App}) {
		t.Errorf("one that the store does not know was dropped: %v", got)
	}
	if got := followersAfter([]string{o.fol.App}, nil, apps, func(string) bool { return true }); len(got) != 0 {
		t.Errorf("one that follows no more stays: %v", got)
	}
}

// While a switch of the primary is stored, or after it, the old primary stays stopped.
func TestTheMarkStaysDuringASwitch(t *testing.T) {
	o := newOutage(t)
	release := o.ctl.currentRelease(t, o.leader.App).ID
	yield := func() string {
		o.ticks(o.h, true, autoFailoverTick)
		rec, _, _ := o.records.Get(o.leader.App)
		return rec.Yield
	}
	o.change(o.leader.App, func(rec *postgres.InstanceRecord) { rec.CutOffAfter, rec.Yield = 20, release })
	app, err := o.ctl.GetApp(o.leader.App)
	if err != nil {
		t.Fatal(err)
	}
	stored := &pluginkit.Switch{Original: o.leader.App, Temp: o.fol.App}
	if o.h.mayRunAgain(app.ID, release, func(string) (*pluginkit.Switch, error) { return stored, nil }) {
		t.Error("it may run again during a switch")
	}
	if o.h.mayRunAgain(app.ID, "rel-of-another-start", o.h.switchOn) {
		t.Error("the mark is for another release than the current one")
	}
	if got := yield(); got != "" {
		t.Errorf("the mark %q stays without a switch", got)
	}
	o.ctl.mu.Lock()
	o.ctl.releases[release].Env["FLYNN_POSTGRES_ROLE"] = "deposed"
	o.ctl.mu.Unlock()
	o.change(o.leader.App, func(rec *postgres.InstanceRecord) { rec.Yield = release })
	if got := yield(); got != release {
		t.Error("a deposed primary may run again")
	}
}

func TestInfoSaysWhatAPrimaryDoesWhenItIsCutOff(t *testing.T) {
	o := newOutage(t)
	at := time.Date(2026, 12, 27, 4, 12, 53, 0, time.UTC)
	for _, tc := range []struct {
		rec  postgres.InstanceRecord
		want string
	}{
		{postgres.InstanceRecord{}, "goes on, until pg:maintenance"},
		{postgres.InstanceRecord{CutOffAfter: 20, Knows: []string{o.fol.App}}, "stops after 20 seconds without discoverd and its followers"},
		{postgres.InstanceRecord{CutOffAfter: 20, CutOffAt: &at, Knows: []string{o.fol.App}}, "stops after 20 seconds without discoverd and its followers; it did so on 2026-12-27 04:12 UTC, and came back"},
		{postgres.InstanceRecord{CutOffAfter: 20, Release: "r", Yield: "r"}, "stopped, because a follower takes its place"},
	} {
		o.change(o.leader.App, func(rec *postgres.InstanceRecord) { *rec = tc.rec })
		if got := o.h.cutOffState(o.leader, []string{o.fol.App}); got != tc.want {
			t.Errorf("%+v: %q, want %q", tc.rec, got, tc.want)
		}
	}
	if got := o.h.cutOffState(o.leader, nil); got != "" {
		t.Errorf("without a follower: %q", got)
	}
	if got := o.h.cutOffState(o.fol, []string{"x"}); got != "" {
		t.Errorf("a follower: %q", got)
	}
}
