package main

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/inconshreveable/log15"
	ct "github.com/randy-girard/flynn/controller/types"
	"github.com/randy-girard/flynn/pkg/pluginkit"
)

// logged collects the log of h.
func (o *outage) logged(h *handler) (count func(string) int) {
	var lines []string
	h.log = log15.New()
	h.log.SetHandler(log15.FuncHandler(func(r *log15.Record) error {
		o.mu.Lock()
		defer o.mu.Unlock()
		lines = append(lines, fmt.Sprint(append([]any{r.Msg}, r.Ctx...)...))
		return nil
	}))
	return func(text string) int {
		o.mu.Lock()
		defer o.mu.Unlock()
		return strings.Count(strings.Join(lines, "\n"), text)
	}
}

// run runs the watch for d in the term of down.
func (o *outage) run(down *failoverDowntime, d time.Duration) {
	for end := o.now.Add(d); o.now.Before(end); o.now = o.now.Add(autoFailoverTick) {
		o.h.failoverTick(down, true)
	}
}

// The host of the primary lost its power. The scheduler makes a new job, which needs the
// volume there, and the list has it as pending or as blocked for as long as the host is
// away. Nothing was promoted in seven minutes (NEW-220).
func TestAJobThatWaitsForALostHostDoesNotStopTheFailover(t *testing.T) {
	for _, state := range []ct.JobState{ct.JobStatePending, ct.JobStateBlocked} {
		t.Run(string(state), func(t *testing.T) {
			o, down := newOutage(t), newFailoverDowntime()
			o.primary.unplaced = state
			o.run(down, 3*autoFailoverTick)
			killPrimary(o.promoteRig, o.leader)
			o.run(down, 80*time.Second)
			o.giveUp()
			o.run(down, autoFailoverGrace)
			if o.promoted() {
				t.Fatal("promoted before the grace period was over")
			}
			o.run(down, 2*autoFailoverGrace)
			if !o.promoted() {
				t.Fatalf("not promoted; ops %v", o.ops)
			}
			for _, j := range o.primary.jobs {
				if pluginkit.JobCanRun(j) {
					t.Errorf("the old primary starts when its host is back: %+v", j)
				}
			}
		})
	}
}

// restartJob ends the job of the primary and makes the next one, which gets a host after
// wait. The watch runs meanwhile.
func (o *outage) restartJob(down *failoverDowntime, wait time.Duration) {
	o.node(o.leader.App).up = false
	o.primary.end(o.now)
	o.primary.wait(o.now)
	o.run(down, wait)
	last := o.primary.jobs[len(o.primary.jobs)-1]
	last.State, last.HostID = ct.JobStateUp, "h"
	o.node(o.leader.App).up = true
}

// A restart and a deploy have a pending job without a host too, for a short time. Five of
// them do not add up.
func TestAShortPendingPhaseIsNoOutage(t *testing.T) {
	o, down := newOutage(t), newFailoverDowntime()
	said := o.logged(o.h)
	o.run(down, 3*autoFailoverTick)
	for range 5 {
		o.restartJob(down, autoFailoverGrace-autoFailoverTick)
		o.run(down, autoFailoverTick)
	}
	o.run(down, 2*autoFailoverGrace)
	if o.promoted() || said("failover") > 0 {
		t.Errorf("promoted %v; ops %v; %d lines about a failover", o.promoted(), o.ops, said("failover"))
	}
}

// Somebody restarts or upgrades the primary, and its next job waits for a host for long.
func TestNoFailoverWhileAChangeHoldsThePrimary(t *testing.T) {
	const why = "an upgrade, a promote or a restart of the primary is not complete"
	o, down := newOutage(t), newFailoverDowntime()
	said := o.logged(o.h)
	o.run(down, 3*autoFailoverTick)
	app, err := o.ctl.GetApp(o.leader.App)
	if err != nil {
		t.Fatal(err)
	}
	app.Meta[pluginkit.MetaSwitch] = `{"kind":"restart"}`
	if err := o.ctl.UpdateAppMeta(app); err != nil {
		t.Fatal(err)
	}
	o.restartJob(down, 4*autoFailoverGrace)
	if o.promoted() || said(why) != 1 {
		t.Errorf("promoted %v; the log says %d times why it waits; ops %v", o.promoted(), said(why), o.ops)
	}
}

// The scheduler says a moment after the scale to 0 that the job without a host has ended.
func TestTheFenceWaitsForAJobWithoutAHost(t *testing.T) {
	wait, poll := unplacedStopWait, unplacedStopPoll
	t.Cleanup(func() { unplacedStopWait, unplacedStopPoll = wait, poll })
	unplacedStopPoll = time.Millisecond
	for name, tc := range map[string]struct {
		state ct.JobState
		host  string
		ends  bool
		want  string
	}{
		"pending, and it ends":  {ct.JobStatePending, "", true, ""},
		"blocked, and it ends":  {ct.JobStateBlocked, "", true, ""},
		"pending for ever":      {ct.JobStatePending, "", false, "did not stop"},
		"blocked for ever":      {ct.JobStateBlocked, "", false, "did not stop"},
		"it runs, and does not": {ct.JobStateUp, "h", false, "did not stop"},
	} {
		t.Run(name, func(t *testing.T) {
			if unplacedStopWait = 20 * time.Millisecond; tc.ends {
				unplacedStopWait = time.Minute
			}
			o := newOutage(t)
			job, lists := &ct.Job{UUID: "x", HostID: tc.host, ReleaseID: "rel-older", State: tc.state}, 0
			o.h.jobs = func(string) ([]*ct.Job, error) {
				if lists++; tc.ends && lists > 4 {
					job.State = ct.JobStateDown
				}
				return []*ct.Job{job}, nil
			}
			var scaled []string
			o.h.scaleRelease = func(_, release string, _ ct.ScaleOptions) error { scaled = append(scaled, release); return nil }
			err := o.h.fenceIsolatedApp(o.leader.App)
			if (err == nil) != (tc.want == "") || err != nil && !strings.Contains(err.Error(), tc.want) {
				t.Errorf("%v, want %q", err, tc.want)
			}
			if tc.host != "" && lists > 2 {
				t.Errorf("%d lists: the job runs, so it does not end by waiting", lists)
			}
			if !slices.Contains(scaled, "rel-older") {
				t.Errorf("scaled %v: the release that the job is of still asks for it", scaled)
			}
		})
	}
}

// A target that waits says so once for each reason, whatever that is.
func TestATargetThatWaitsIsLogged(t *testing.T) {
	const line = "for over a minute"
	one := func(state ct.JobState) func(o *outage) {
		return func(o *outage) {
			o.h.jobs = func(string) ([]*ct.Job, error) { return []*ct.Job{{UUID: "x", HostID: "h", State: state}}, nil }
		}
	}
	for name, tc := range map[string]struct {
		stop func(o *outage)
		want string
	}{
		"the controller does not answer": {func(o *outage) {
			o.h.jobs = func(string) ([]*ct.Job, error) { return nil, errors.New("no answer") }
		}, "the controller does not list the jobs of the primary"},
		"the job does not start": {one(ct.JobStateStarting), "the job of the primary is starting"},
		"the job does not end":   {one(ct.JobStateStopping), "the job of the primary is stopping"},
		"the availability mode is unknown": {func(o *outage) {
			o.h.availability = func() (string, error) { return "", errors.New("no answer") }
		}, "the availability mode cannot be read"},
	} {
		t.Run(name, func(t *testing.T) {
			o, down := newOutage(t), newFailoverDowntime()
			said := o.logged(o.h)
			o.run(down, 2*time.Minute)
			tc.stop(o)
			o.run(down, time.Minute)
			if said(line) != 0 {
				t.Fatal("too soon, or the primary runs")
			}
			o.run(down, 5*time.Minute)
			if said(line) != 1 || said(tc.want) != 1 {
				t.Errorf("%d lines, %d with %q", said(line), said(tc.want), tc.want)
			}
		})
	}
}

// The next wait is said again: after an answer in between, and in the next term.
func TestANewWaitIsLoggedAgain(t *testing.T) {
	o, down := newOutage(t), newFailoverDowntime()
	said, mode := o.logged(o.h), o.h.availability
	lines := func() int { return said("for over a minute") }
	for n := 1; n < 3; n++ {
		o.h.availability = func() (string, error) { return "", errors.New("no answer") }
		o.run(down, 2*time.Minute)
		if lines() != n {
			t.Errorf("%d lines, want %d", lines(), n)
		}
		o.h.availability = mode
		o.run(down, autoFailoverTick)
	}
	o.h.jobs = func(string) ([]*ct.Job, error) { return nil, errors.New("no answer") }
	o.run(down, 2*time.Minute)
	down.reset()
	o.run(down, 50*time.Second)
	if lines() != 3 {
		t.Errorf("%d lines, want 3: the new term has not waited for a minute", lines())
	}
	o.run(down, time.Minute)
	if lines() != 4 {
		t.Errorf("%d lines, want 4", lines())
	}
}
