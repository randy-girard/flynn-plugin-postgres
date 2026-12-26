package main

import (
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/inconshreveable/log15"
	"github.com/randy-girard/flynn-plugin-postgres"
	ct "github.com/randy-girard/flynn/controller/types"
)

// giveUp is what the scheduler does with the primary of a host that it cannot
// reach: the job counts as down, and its replacement waits for the volume.
func (o *outage) giveUp() {
	o.primary.lose(o.now)
	o.primary.jobs = append(o.primary.jobs, &ct.Job{UUID: "blocked", State: ct.JobStateBlocked, UpdatedAt: &o.now})
}

// The scheduler lists the job of a host that it cannot reach as down, for example
// after flynn-host died there. The primary runs on and takes writes, so a second
// one must not start. One thing that shows it is enough.
func TestNoFailoverWhilePrimaryRunsOn(t *testing.T) {
	for name, cut := range map[string]func(primary, follower *pgNode){
		"everything reaches it":            func(_, _ *pgNode) {},
		"the API reaches it by its name":   func(_, f *pgNode) { f.severed = true },
		"it lost discoverd":                func(p, f *pgNode) { p.unnamed, f.severed = true, true },
		"only its follower is connected":   func(p, _ *pgNode) { p.unreadable = true },
		"its tenants use every connection": func(p, f *pgNode) { p.full, f.severed = true, true },
	} {
		t.Run(name, func(t *testing.T) {
			o := newOutage(t)
			var said sync.Map
			o.h.log = log15.New()
			o.h.log.SetHandler(log15.FuncHandler(func(r *log15.Record) error { said.Store(r.Msg, true); return nil }))
			two := o.restart()
			o.ticks(two, false, 3*autoFailoverTick)
			o.ticks(o.h, true, 3*autoFailoverTick)
			cut(o.node(o.leader.App), o.node(o.fol.App))
			o.ticks(o.h, true, 3*autoFailoverTick)
			o.giveUp()
			o.ticks(o.h, true, 3*autoFailoverGrace)
			if o.promoted() {
				t.Fatalf("promoted; ops %v", o.ops)
			}
			said.Range(func(msg, _ any) bool {
				if strings.Contains(msg.(string), "--force") {
					t.Errorf("a forced promote would make a second primary: %s", msg)
				}
				return true
			})
			if _, ok := said.Load("failover target not promoted: " + primaryRunsOn); !ok && name != "only its follower is connected" {
				t.Error("the log does not say that the primary runs")
			}
		})
	}
}

// Only the process that does not have the lease reaches the primary. The other one
// waits as long as that is so, and a while longer when it hears nothing more.
func TestTheOtherProcessSeesThePrimaryRun(t *testing.T) {
	o := newOutage(t)
	two := o.restart()
	primary, down := o.node(o.leader.App), newFailoverDowntime()
	both := func(d time.Duration, reached bool) {
		for end := o.now.Add(d); o.now.Before(end); o.now = o.now.Add(autoFailoverTick) {
			if primary.unreadable = !reached; reached {
				two.failoverTick(newFailoverDowntime(), false)
			}
			primary.unreadable = true
			o.h.failoverTick(down, true)
		}
	}
	o.ticks(o.h, true, 3*autoFailoverTick)
	o.node(o.fol.App).severed = true
	both(3*autoFailoverTick, true)
	o.giveUp()
	both(10*time.Minute, true)
	if o.promoted() {
		t.Fatalf("promoted; ops %v", o.ops)
	}
	killPrimary(o.promoteRig, o.leader)
	both(time.Minute, false)
	if o.promoted() {
		t.Fatalf("promoted a minute after the other process was last heard of; ops %v", o.ops)
	}
	both(3*time.Minute, false)
	if !o.promoted() {
		t.Fatalf("not promoted; ops %v", o.ops)
	}
}

// givenUpAfter is how long after a host lost its power the scheduler lists its jobs
// as down: discoverd drops it after 10 s, and each of 10 checks fails at once, when
// ARP gets no answer, or after a timeout. A new raft leader of discoverd takes 20 s
// more.
var givenUpAfter = []time.Duration{15 * time.Second, 20 * time.Second, 35 * time.Second, 43 * time.Second, 45 * time.Second, 63 * time.Second, 111 * time.Second, 131 * time.Second}

func TestPoweredOffHostFailsOver(t *testing.T) {
	for _, givenUp := range givenUpAfter {
		for name, tc := range map[string]struct{ behind, restarted bool }{
			"the follower has all":                     {},
			"the follower is behind":                   {behind: true},
			"the API restarted after the host was off": {restarted: true},
		} {
			t.Run(givenUp.String()+" "+name, func(t *testing.T) {
				o := newOutage(t)
				o.ticks(o.h, true, 3*autoFailoverTick)
				if tc.behind {
					o.node(o.leader.App).wal++
				}
				o.ticks(o.h, true, 3*autoFailoverTick)
				killPrimary(o.promoteRig, o.leader)
				h, off := o.h, o.now
				o.ticks(h, true, 2*autoFailoverTick)
				if tc.restarted {
					h = o.restart()
				}
				o.ticks(h, true, givenUp-2*autoFailoverTick)
				o.now = off.Add(givenUp)
				o.giveUp()
				o.ticks(h, true, autoFailoverGrace)
				if o.promoted() {
					t.Fatal("promoted before the grace period was over")
				}
				o.ticks(h, true, autoFailoverGrace+autoFailoverTick)
				if o.promoted() == tc.behind {
					t.Fatalf("promoted: %v; ops %v", o.promoted(), o.ops)
				}
			})
		}
	}
}

// The host took every API process with it, and nothing was stored about its end. The
// scheduler starts a new process elsewhere after it gave the host up. A process that
// starts much later cannot tell how long the primary ran on.
func TestHostTakesPrimaryAndEveryAPIProcess(t *testing.T) {
	for _, givenUp := range givenUpAfter {
		for start, want := range map[time.Duration]bool{20 * time.Second: true, time.Hour: false} {
			t.Run(givenUp.String()+" "+start.String(), func(t *testing.T) {
				o := newOutage(t)
				o.ticks(o.h, true, time.Minute)
				killPrimary(o.promoteRig, o.leader)
				o.now = o.now.Add(givenUp)
				o.giveUp()
				o.now = o.now.Add(start)
				o.ticks(o.restart(), true, 2*autoFailoverGrace)
				if o.promoted() != want {
					t.Fatalf("promoted: %v; ops %v", o.promoted(), o.ops)
				}
			})
		}
	}
}

// flynn-host died and the primary ran on for an hour. Then the primary ends too. What
// counts is where it was when it stopped to answer, not when its job was listed as down.
func TestPrimaryEndsLongAfterItsJob(t *testing.T) {
	for name, behind := range map[string]bool{"the follower has all": false, "the follower is behind": true} {
		t.Run(name, func(t *testing.T) {
			o := newOutage(t)
			o.ticks(o.h, true, 3*autoFailoverTick)
			o.giveUp()
			o.ticks(o.h, true, time.Hour)
			if o.promoted() {
				t.Fatalf("promoted while the primary ran; ops %v", o.ops)
			}
			wal := o.node(o.leader.App).wal + 1000
			o.node(o.leader.App).wal = wal
			if !behind {
				o.node(o.fol.App).replay = wal
			}
			o.ticks(o.h, true, autoFailoverTick)
			killPrimary(o.promoteRig, o.leader)
			o.ticks(o.h, true, autoFailoverGrace)
			if o.promoted() {
				t.Fatal("promoted before the grace period was over")
			}
			o.ticks(o.h, true, autoFailoverGrace+autoFailoverTick)
			if o.promoted() == behind {
				t.Fatalf("promoted: %v; ops %v", o.promoted(), o.ops)
			}
		})
	}
}

// The API cannot read a primary that serves its tenants, and later its host is lost.
// The position is from long before the end.
func TestNoFailoverOnAPositionFromLongBefore(t *testing.T) {
	for name, silent := range map[string]func(*pgNode){
		"its tenants use every connection": func(n *pgNode) { n.full = true },
		"the API does not reach it":        func(n *pgNode) { n.unreadable = true },
	} {
		t.Run(name, func(t *testing.T) {
			o := newOutage(t)
			o.ticks(o.h, true, 3*autoFailoverTick)
			silent(o.node(o.leader.App))
			o.ticks(o.h, true, 5*time.Minute)
			killPrimary(o.promoteRig, o.leader)
			o.ticks(o.h, true, 43*time.Second)
			o.giveUp()
			o.ticks(o.h, true, 3*autoFailoverGrace)
			if o.promoted() {
				t.Fatalf("promoted; ops %v", o.ops)
			}
		})
	}
}

// The primary answers again after the last look of the watch.
func TestFailoverAsksThePrimaryBeforeTheFence(t *testing.T) {
	o := newOutage(t)
	o.ticks(o.h, true, 3*autoFailoverTick)
	o.giveUp()
	o.node(o.fol.App).severed = true
	o.ops = nil
	_, err := o.h.promoteFollower(o.fol.ID, promoteOptions{PrimaryDown: true, Target: 1})
	if err == nil || o.promoted() || len(o.opsWith("scale ")) != 0 {
		t.Fatalf("%v; ops %v", err, o.ops)
	}
}

// A failover took the primary of a host that was cut off for dead, and the host is
// back with it. The scheduler stops a job that no formation asks for, and starts
// none. The watch stops it too.
func TestOldPrimaryIsStoppedWhenItsHostIsBack(t *testing.T) {
	o := newOutage(t)
	o.ticks(o.h, true, 3*autoFailoverTick)
	o.node(o.leader.App).unreadable, o.node(o.fol.App).severed = true, true
	o.ticks(o.h, true, 4*autoFailoverTick)
	o.giveUp()
	o.ticks(o.h, true, autoFailoverGrace+2*autoFailoverTick)
	if !o.promoted() {
		t.Fatalf("setup: not promoted; ops %v", o.ops)
	}
	formations, err := o.ctl.FormationList(o.leader.App)
	if err != nil || len(formations) == 0 {
		t.Fatal("setup: no formation", err)
	}
	for _, f := range formations {
		if f.Processes[postgres.ProcessName] != 0 {
			t.Errorf("release %s still asks for a job", f.ReleaseID)
		}
	}

	o.node(o.leader.App).unreadable = false
	o.primary.jobs = o.primary.jobs[:1]
	o.primary.jobs[0].State = ct.JobStateUp
	o.ops = nil
	o.ticks(o.h, true, reapEvery+2*autoFailoverTick)
	if len(o.opsWith("scale "+o.leader.App+" "+o.primary.jobs[0].ReleaseID+"=0")) == 0 {
		t.Errorf("the old primary was not stopped; ops %v", o.ops)
	}
	if env := o.ctl.currentRelease(t, o.leader.App).Env; env["FLYNN_POSTGRES_ROLE"] != "deposed" || !o.promoted() {
		t.Errorf("the old primary is %q", env["FLYNN_POSTGRES_ROLE"])
	}
}
