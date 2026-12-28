package main

import (
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/randy-girard/flynn-plugin-postgres"
	"github.com/randy-girard/flynn/pkg/pluginkit/pluginkittest"
)

// says is the log of the follower.
type says struct{ log []string }

func (o *outage) listen() *says {
	s := &says{}
	inner := writeResourceLog
	o.t.Cleanup(func() { writeResourceLog = inner })
	writeResourceLog = func(_ *handler, app, line string) {
		if app == o.fol.App {
			s.log = append(s.log, line)
		}
	}
	return s
}

// infoOf is what pg:info of app says about failovers when the API process h answers.
func (o *outage) infoOf(h *handler, app string) (lines []string) {
	o.t.Helper()
	api := httptest.NewServer(h)
	defer api.Close()
	o.t.Setenv("POSTGRES_PLUGIN_URL", api.URL)
	out := pluginkittest.Stdout(o.t, func() error { return runInfoTask(app) })
	for _, line := range strings.Split(out, "\n") {
		if text, ok := strings.CutPrefix(line, "failover\t"); ok {
			lines = append(lines, text)
		}
	}
	return lines
}

func (s *says) logged(text string) bool {
	return slices.ContainsFunc(s.log, func(line string) bool { return strings.Contains(line, text) })
}

// The primary of a lost host can have acknowledged writes that its follower never got. Only the
// failover knows since when, and the user has to hear of it (DATA-152).
func TestFailoverSaysWhatCanBeLost(t *testing.T) {
	for name, tc := range map[string]struct{ volume, keeps string }{
		"its volume is known":     {"vol-1", "Its volume vol-1 keeps them"},
		"its volume is not known": {"", "Its volume keeps them"},
	} {
		t.Run(name, func(t *testing.T) {
			o := cutOffHost(t)
			if tc.volume != "" {
				o.primary.jobs[0].VolumeIDs = []string{tc.volume}
			}
			said := o.listen()
			if got := o.infoOf(o.h, o.leader.App); len(got) != 0 {
				t.Errorf("before the failover: %q", got)
			}
			o.ticks(o.h, true, 3*autoFailoverGrace)
			if !o.promoted() {
				t.Fatalf("not promoted; ops %v", o.ops)
			}
			// The watch read the position at 12:00:10 last. 5000 is 0/1388.
			want := "writes that " + o.leader.App + " acknowledged after 2026-12-26 12:00:10 UTC (WAL position 0/1388) can be missing. " + tc.keeps
			for process, h := range map[string]*handler{"this process": o.h, "another one": o.restart()} {
				if got := o.infoOf(h, o.fol.App); len(got) != 1 || got[0] != want {
					t.Errorf("pg:info in %s: %q, want %q", process, got, want)
				}
			}
			if !said.logged(want) {
				t.Errorf("the log of the new primary: %q", said.log)
			}
		})
	}
}

// A primary that shut down cleanly said how far it was, and the follower has all of that.
func TestFailoverSaysNothingWhenNothingIsLost(t *testing.T) {
	for name, stop := range map[string]func(o *outage){
		"it had stopped before": func(o *outage) {
			o.change(o.leader.App, func(rec *postgres.InstanceRecord) { rec.Stopped, rec.WAL = true, 4999 })
		},
		"it stops for the failover": func(o *outage) {
			o.onYield(func() {
				o.change(o.leader.App, func(rec *postgres.InstanceRecord) { rec.Stopped, rec.WAL = true, 4999 })
			})
		},
	} {
		t.Run(name, func(t *testing.T) {
			o := cutOffHost(t)
			o.change(o.leader.App, func(rec *postgres.InstanceRecord) { rec.CutOffAfter = 60 })
			said := o.listen()
			stop(o)
			o.ticks(o.h, true, 3*autoFailoverGrace)
			if !o.promoted() {
				t.Fatalf("not promoted; ops %v", o.ops)
			}
			if got := o.infoOf(o.h, o.fol.App); len(got) != 0 || said.logged("can be missing") {
				t.Errorf("pg:info %q, the log %q", got, said.log)
			}
		})
	}
}

// A primary in a crash loop runs between the samples too.
func TestFailoverFromACrashLoopSaysWhatCanBeLost(t *testing.T) {
	c := newCrashing(t)
	c.primary.jobs[0].VolumeIDs = []string{"vol-1"}
	said := c.listen()
	c.loop()
	c.both(2 * time.Minute)
	if !c.promoted() {
		t.Fatalf("not promoted; ops %v; log %v", c.ops, c.said)
	}
	want := "writes that " + c.leader.App + " acknowledged after 2026-12-26 12:00:25 UTC (WAL position 0/1388) can be missing. Its volume vol-1 keeps them"
	if got := c.infoOf(c.h, c.fol.App); len(got) != 1 || got[0] != want || !said.logged(want) {
		t.Errorf("pg:info %q, the log %q, want %q", got, said.log, want)
	}
}

// The API process ends in the failover. Another one finishes it, and what it knew is not gone.
func TestTheOtherProcessSaysWhatCanBeLost(t *testing.T) {
	finished := 0
	for at := 1; ; at++ {
		rig, leader, fol := newPromoteRig(t, true)
		o := &outage{promoteRig: rig, leader: leader, fol: fol, now: time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)}
		rig.ctl.listApps = true
		for _, app := range []string{leader.App, fol.App} {
			rig.ctl.apps[app].Meta = map[string]string{"flynn-system-app": "true"}
		}
		other := rig.otherProcess()
		for _, app := range []string{leader.App, fol.App} { // It has them since it started.
			if _, err := other.store.Get(app); err != nil {
				t.Fatal(err)
			}
		}
		killPrimary(rig, leader)
		ctl := &crashCtl{promoteCtl: rig.ctl, at: at, after: true}
		rig.h.client = ctl
		read := time.Date(2026, 12, 26, 11, 59, 58, 0, time.UTC)
		crashed := crashes(func() {
			if _, err := rig.h.promoteFollower(fol.ID, promoteOptions{PrimaryDown: true, Target: 4000, ReadAt: read}); err != nil {
				t.Fatal(err)
			}
		})
		rig.h.client = rig.ctl
		rig.ctl.rig.h = other
		said := o.listen()
		other.settleSwitches(newFailoverDowntime())
		want := "writes that " + leader.App + " acknowledged after 2026-12-26 11:59:58 UTC (WAL position 0/FA0) can be missing. Its volume keeps them"
		if role := rig.ctl.currentRelease(t, fol.App).Env["FLYNN_POSTGRES_ROLE"]; role == "primary" {
			finished++
			if got := o.infoOf(other, fol.App); len(got) != 1 || got[0] != want {
				t.Errorf("crash at %q: pg:info %q, want %q", ctl.op, got, want)
			}
			if crashed && !said.logged(want) && !strings.HasPrefix(ctl.op, "update") {
				t.Errorf("crash at %q: the log says %q", ctl.op, said.log)
			}
		} else if got := o.infoOf(other, leader.App); len(got) != 0 {
			t.Errorf("crash at %q, undone: pg:info of the primary %q", ctl.op, got)
		}
		if !crashed {
			break
		}
	}
	if finished < 3 {
		t.Errorf("only %d crashes ended in a failover", finished)
	}
}

// Only the release of a retired primary has it: a primary that is retired again, by a promote, has
// lost nothing.
func TestLostWritesBelongToARetiredPrimary(t *testing.T) {
	old := map[string]string{postgres.EnvLostAfter: "0/1388 2026-12-26T12:00:10Z vol-1"}
	for role, want := range map[postgres.Role]string{postgres.RoleDeposed: old[postgres.EnvLostAfter], postgres.RolePrimary: "", postgres.RoleFollower: ""} {
		env := isolatedRoleEnv(&postgres.Instance{App: "postgresql-a-1", Role: role}, old, nil)
		if env[postgres.EnvLostAfter] != want {
			t.Errorf("%s: %q, want %q", role, env[postgres.EnvLostAfter], want)
		}
	}
	for _, bad := range []string{"", "0/1388", "0/1388 yesterday vol-1"} {
		if got := postgres.LostWrites("postgresql-a-1", bad); got != "" {
			t.Errorf("%q: %q", bad, got)
		}
	}
	if got := postgres.LostAfter(3<<32+0xAB, time.Date(2026, 12, 26, 13, 0, 0, 0, time.FixedZone("", 3600)), ""); got != "3/AB 2026-12-26T12:00:00Z" {
		t.Errorf("got %q", got)
	}
}

// What the first primary did not send is still only on its volume after a second failover.
func TestInfoKeepsWhatEarlierFailoversLost(t *testing.T) {
	o := newOutage(t)
	next := o.addFollower(o.leader, false)
	o.primary.jobs[0].VolumeIDs = []string{"vol-1"}
	o.ticks(o.h, true, 3*autoFailoverTick)
	o.kill()
	o.ticks(o.h, true, 3*autoFailoverGrace)
	if !o.promoted() {
		t.Fatalf("not promoted; ops %v", o.ops)
	}
	first := o.infoOf(o.h, o.fol.App)
	if len(first) != 1 || !strings.Contains(first[0], o.leader.App) {
		t.Fatalf("after the first failover: %q", first)
	}
	if _, err := o.h.promoteFollower(o.fol.ID, promoteOptions{}); err != nil { // to finish it
		t.Fatal(err)
	}
	if got := o.infoOf(o.h, o.fol.App); !slices.Equal(got, first) {
		t.Errorf("after a promote again: %q, want %q", got, first)
	}
	if _, err := o.h.promoteFollower(next.ID, promoteOptions{}); err != nil {
		t.Fatal(err)
	}
	if got := o.infoOf(o.h, next.App); !slices.Equal(got, first) {
		t.Errorf("after a promote: %q, want %q", got, first)
	}
	if got := o.infoOf(o.h, o.fol.App); len(got) != 0 {
		t.Errorf("one that is no primary any more: %q", got)
	}
	// Nothing is left to look at when the old primary is gone.
	if _, err := o.ctl.DeleteApp(o.leader.App); err != nil {
		t.Fatal(err)
	}
	if got := o.infoOf(o.h, next.App); len(got) != 0 {
		t.Errorf("its volume is gone: %q", got)
	}
}
