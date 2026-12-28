package main

import (
	"context"
	"errors"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/inconshreveable/log15"
	"github.com/randy-girard/flynn-plugin-postgres"
	"github.com/randy-girard/flynn-plugin-postgres/internal/fakerecords"
	ct "github.com/randy-girard/flynn/controller/types"
	discoverd "github.com/randy-girard/flynn/discoverd/client"
	"github.com/randy-girard/flynn/pkg/pluginkit"
)

// giveUp is what the scheduler does with the primary of a host that it cannot
// reach: the job counts as down, and its replacement waits for the volume.
func (o *outage) giveUp() {
	o.primary.lose(o.now)
	o.primary.wait(o.now)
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

// Who runs pg:promote in that state reads that the primary still runs, because a
// promote would make a second one, but not while the controller reaches its host.
func TestPromoteSaysThatThePrimaryStillRuns(t *testing.T) {
	o := newOutage(t)
	o.ticks(o.h, true, 3*autoFailoverTick)
	refused := func(when string, want bool) {
		err := o.h.refuseRunsOn(o.leader, o.fol)
		if got := err != nil && strings.Contains(err.Error(), "still runs") && strings.Contains(err.Error(), "flynn-host"); got != want || err != nil && !want {
			t.Errorf("%s: %v", when, err)
		}
	}
	o.node(o.leader.App).full = true
	refused("with its job up", false)
	o.giveUp()
	o.ticks(o.h, true, 2*autoFailoverTick)
	refused("listed as down", true)
	o.primary.jobs[0].State = ct.JobStateUp
	refused("with its job up again", false)
	o.primary.jobs[0].State = ct.JobStateDown
	o.node(o.leader.App).up = false
	o.ticks(o.h, true, autoFailoverGrace)
	refused("without power", false)
	o.h.jobs = func(string) ([]*ct.Job, error) { return nil, errors.New("503") }
	if err := o.h.refuseRunsOn(o.leader, o.fol); err == nil || !strings.Contains(err.Error(), "503") {
		t.Errorf("without a list of its jobs: %v", err)
	}
}

// Nothing can stop a primary whose host does not obey, so another instance does not take
// its place: not when the user forces it, and not at the end of an upgrade.
func TestForceIsRefusedWhileThePrimaryRunsOn(t *testing.T) {
	for how, change := range map[string]func(*outage) error{
		"promote": func(o *outage) error {
			_, err := o.h.promoteFollower(o.fol.ID, promoteOptions{})
			return err
		},
		"forced promote": func(o *outage) error {
			_, err := o.h.promoteFollower(o.fol.ID, promoteOptions{Force: true})
			return err
		},
		"upgrade": func(o *outage) error {
			fol, leader := *o.fol, *o.leader
			return o.h.upgradeSwitch(&fol, &leader)
		},
	} {
		for name, reach := range map[string]func(primary, fol *pgNode){
			"by its name":     func(_, fol *pgNode) { fol.severed = true },
			"by its address":  func(primary, fol *pgNode) { primary.unnamed, fol.severed = true, true },
			"by the follower": func(primary, _ *pgNode) { primary.unreadable = true },
		} {
			t.Run(how+", "+name, func(t *testing.T) {
				o := newOutage(t)
				o.ticks(o.h, true, 3*autoFailoverTick)
				primary, fol := o.node(o.leader.App), o.node(o.fol.App)
				reach(primary, fol)
				o.giveUp()
				release := o.ctl.runningRelease(o.leader.App)
				for range 2 { // before a look of the watch and after it
					o.clearOps()
					err := change(o)
					if err == nil || !strings.Contains(err.Error(), "still runs") || strings.Contains(err.Error(), "--force") {
						t.Errorf("%v", err)
					}
					if ops := append(o.opsWith("scale "), o.opsWith("open ")...); len(ops) > 0 || o.ctl.runningRelease(o.leader.App) != release || len(o.marked()) > 0 {
						t.Errorf("the switch began: %v", o.ops)
					}
					o.ticks(o.h, true, autoFailoverTick)
				}
				if how != "forced promote" {
					return
				}
				primary.up, fol.severed = false, true
				o.h.sightings = pluginkit.Sightings{} // the watch would do it itself
				if err := change(o); err != nil {
					t.Errorf("after its host was switched off: %v", err)
				}
			})
		}
	}
}

// libpq gives up on a server that takes the connection and then says nothing, and so
// does the plugin on psql. Both mean that the host of the primary runs.
func TestATimeoutOfPsqlIsATimeout(t *testing.T) {
	old := runSQL
	t.Cleanup(func() { runSQL = old })
	for text, want := range map[string]bool{
		`psql: exit status 2: psql: error: connection to server at "10.1.0.7", port 5432 failed: timeout expired`:    true,
		`psql: exit status 2: psql: error: connection to server at "10.1.0.7", port 5432 failed: Connection refused`: false,
	} {
		runSQL = func(string, string) (string, error) { return "", errors.New(text) }
		_, err := readPosition("postgres://10.1.0.7")
		if got := errors.Is(err, os.ErrDeadlineExceeded); got != want {
			t.Errorf("%s: %v", text, got)
		}
	}
}

type brokenStore struct{ pluginkit.SightingStore }

func (brokenStore) GetMeta() (*discoverd.ServiceMeta, error) { return nil, errors.New("503") }

// The last question before the fence: a job that is back, or a sighting that nobody can
// read, stops the failover.
func TestTheLastQuestionBeforeTheFence(t *testing.T) {
	for name, tc := range map[string]struct {
		then    func(o *outage)
		refused bool
	}{
		"nothing answers":                  {func(o *outage) { killPrimary(o.promoteRig, o.leader) }, false},
		"its job is back":                  {func(o *outage) { killPrimary(o.promoteRig, o.leader); o.primary.jobs[0].State = ct.JobStateUp }, true},
		"the sightings cannot be read":     {func(o *outage) { killPrimary(o.promoteRig, o.leader); o.h.sightings.Store = brokenStore{} }, true},
		"the primary answers":              {func(*outage) {}, true},
		"its tenants use every connection": {func(o *outage) { o.node(o.leader.App).full = true }, true},
	} {
		t.Run(name, func(t *testing.T) {
			o := newOutage(t)
			o.ticks(o.h, true, 3*autoFailoverTick)
			o.giveUp()
			tc.then(o)
			if err := o.h.refuseRunning(o.leader); (err != nil) != tc.refused {
				t.Errorf("%v", err)
			}
		})
	}
}

// All of these are answers of a server that runs.
func TestAPrimaryThatAnswersWithoutAPosition(t *testing.T) {
	old := runSQL
	t.Cleanup(func() { runSQL = old })
	for text, want := range map[string]bool{
		`FATAL:  too many connections for role "app"`:                                                   true,
		`FATAL:  sorry, too many clients already`:                                                       true,
		`FATAL:  remaining connection slots are reserved for roles with the SUPERUSER attribute`:        true,
		`FATAL:  the database system is starting up`:                                                    true,
		`FATAL:  the database system is shutting down`:                                                  true,
		`FATAL:  password authentication failed for user "flynn"`:                                       false,
		`could not translate host name "leader.x.discoverd" to address: nodename nor servname provided`: false,
	} {
		runSQL = func(string, string) (string, error) {
			return "", errors.New("psql: exit status 2: psql: error: " + text)
		}
		if _, err := readPosition("postgres://x"); errors.Is(err, pluginkit.ErrNoPosition) != want {
			t.Errorf("%s: %v", text, err)
		}
	}
}

// The follower does not tell whether it is connected to the primary. It can be.
func TestAFollowerWhoseConnectionIsUnknownIsNotPromoted(t *testing.T) {
	o := newOutage(t)
	killPrimary(o.promoteRig, o.leader)
	if behind, why := o.h.failoverTargetBehind(o.fol, 1); behind {
		t.Fatalf("setup: %s", why)
	}
	ask := runSQL
	runSQL = func(url, query string) (string, error) {
		if query == sqlReceivers {
			return "", errors.New("canceling statement due to statement timeout")
		}
		return ask(url, query)
	}
	t.Cleanup(func() { runSQL = ask })
	if behind, _ := o.h.failoverTargetBehind(o.fol, 1); !behind {
		t.Error("promotable")
	}
}

// The clean stop of an older release says nothing about what a later one wrote.
func TestACleanStopCountsForItsReleaseOnly(t *testing.T) {
	o := newOutage(t)
	_, index, err := o.h.records.Get(o.leader.App)
	if err != nil {
		t.Fatal(err)
	}
	if err := o.h.records.Put(o.leader.App, postgres.InstanceRecord{Release: "rel-1", Role: "primary", Stopped: true, WAL: 7}, index); err != nil {
		t.Fatal(err)
	}
	if wal, ok := o.h.stoppedTarget(o.leader.App, "rel-1"); !ok || wal != (primaryEnd{wal: 8}) {
		t.Errorf("rel-1: %+v %v", wal, ok)
	}
	if _, ok := o.h.stoppedTarget(o.leader.App, "rel-2"); ok {
		t.Error("rel-2 never stopped cleanly")
	}
}

// A follower whose leader is no primary, for example during a switch, gives nothing to
// watch.
func TestOnlyPrimariesAreWatched(t *testing.T) {
	o := newOutage(t)
	if got := o.h.failoverPrimaries(); len(got) != 1 {
		t.Fatalf("setup: %d", len(got))
	}
	o.h.store.SyncLiveRole(o.leader.ID, postgres.RoleDeposed, o.fol.ID)
	if got := o.h.failoverPrimaries(); len(got) != 0 {
		t.Errorf("%s is watched", got[0].App)
	}
}

// A follower can turn out to be behind only when the promote has the lock.
func TestAFailoverChecksTheFollowerUnderTheLock(t *testing.T) {
	o := newOutage(t)
	o.ticks(o.h, true, 3*autoFailoverTick)
	o.kill()
	o.ops = nil
	_, err := o.h.promoteFollower(o.fol.ID, promoteOptions{PrimaryDown: true, Target: 1 << 60})
	if err == nil || !strings.Contains(err.Error(), "behind") || o.promoted() || len(o.opsWith("scale ")) != 0 {
		t.Errorf("%v; ops %v", err, o.ops)
	}
}

// both runs the watch of the lease holder and the one of two for d. When cut is set only
// two reaches the primary, not the lease holder nor the follower.
func (o *outage) both(two *handler, down *failoverDowntime, d time.Duration, cut bool) {
	p := o.node(o.leader.App)
	for end := o.now.Add(d); o.now.Before(end); o.now = o.now.Add(autoFailoverTick) {
		two.failoverTick(newFailoverDowntime(), false)
		p.unreadable = cut
		o.h.failoverTick(down, true)
		p.unreadable = false
	}
}

// The other API process still gets answers from the primary, and nobody else does. No
// second primary starts, also when the controller does not list the jobs for that
// process, and whatever its clock says.
func TestNoFailoverWhileTheOtherProcessReadsThePrimary(t *testing.T) {
	for name, tc := range map[string]struct {
		unlisted bool
		ahead    time.Duration
	}{
		"nothing else is wrong":                  {},
		"the controller does not list for it":    {unlisted: true},
		"its clock is ahead":                     {ahead: 30 * time.Second},
		"its clock is behind":                    {ahead: -time.Minute},
		"its clock is ahead, and it is unlisted": {unlisted: true, ahead: time.Minute},
	} {
		t.Run(name, func(t *testing.T) {
			o := newOutage(t)
			two, down := o.restart(), newFailoverDowntime()
			two.clock = func() time.Time { return o.now.Add(tc.ahead) }
			o.both(two, down, time.Minute, false)
			o.node(o.fol.App).severed = true
			o.node(o.fol.App).replay = o.node(o.leader.App).wal
			if tc.unlisted {
				two.jobs = func(string) ([]*ct.Job, error) { return nil, errors.New("too late") }
			}
			o.both(two, down, 20*time.Second, true)
			o.giveUp()
			o.node(o.leader.App).wal += 5000
			o.both(two, down, 5*time.Minute, true)
			if o.promoted() {
				t.Errorf("promoted; ops %v", o.ops)
			}
		})
	}
}

// Three processes. The primary runs again as another job while one of them gets no list of
// the jobs, and that one loses the primary later than the lease holder. The answers that
// the last one gets count all the time.
func TestNoFailoverWhileOneOfThreeReadsThePrimary(t *testing.T) {
	for name, unlisted := range map[string]bool{"all get the jobs": false, "one gets no jobs": true} {
		t.Run(name, func(t *testing.T) {
			o := newOutage(t)
			two, three, down := o.restart(), o.restart(), newFailoverDowntime()
			p := o.node(o.leader.App)
			run := func(d time.Duration, cut, threeCut bool) {
				for end := o.now.Add(d); o.now.Before(end) && !o.promoted(); o.now = o.now.Add(autoFailoverTick) {
					if p.wal += 1000; !cut {
						o.node(o.fol.App).replay = p.wal
					}
					p.unreadable = threeCut
					three.failoverTick(newFailoverDowntime(), false)
					p.unreadable = false
					two.failoverTick(newFailoverDowntime(), false)
					p.unreadable = cut
					o.h.failoverTick(down, true)
					p.unreadable = false
				}
			}
			run(30*time.Second, false, false)
			if unlisted {
				three.jobs = func(string) ([]*ct.Job, error) { return nil, errors.New("too late") }
			}
			o.primary.end(o.now)
			o.now = o.now.Add(time.Second)
			o.primary.start("job-2", o.ctl.currentRelease(t, o.leader.App).ID)
			run(30*time.Second, false, false)
			o.node(o.fol.App).severed = true
			run(20*time.Second, true, false)
			o.giveUp()
			run(80*time.Second, true, false)
			run(5*time.Minute, true, true)
			if o.promoted() {
				t.Errorf("promoted; ops %v", o.ops)
			}
		})
	}
}

// Nobody but its apps reaches the primary, and minutes later the controller sees it end.
// The last position is too old then, also when the controller was slow at that answer.
func TestNoFailoverOnAPositionLongBeforeAnEndThatWasSeen(t *testing.T) {
	for name, unlisted := range map[string]bool{"the controller listed its job": false, "the controller was slow": true} {
		t.Run(name, func(t *testing.T) {
			o := newOutage(t)
			down, p := newFailoverDowntime(), o.node(o.leader.App)
			run := func(d time.Duration, cut bool) {
				for end := o.now.Add(d); o.now.Before(end) && !o.promoted(); o.now = o.now.Add(autoFailoverTick) {
					p.unreadable = cut
					o.h.failoverTick(down, true)
					p.unreadable = !p.up
				}
			}
			run(30*time.Second, false)
			jobs := o.h.jobs
			if unlisted {
				o.h.jobs = func(string) ([]*ct.Job, error) { return nil, errors.New("too late") }
			}
			run(autoFailoverTick, false)
			o.h.jobs = jobs
			o.node(o.fol.App).severed = true
			o.node(o.fol.App).replay = p.wal
			run(200*time.Second, true)
			p.wal += 100000
			o.kill()
			run(2*time.Minute, true)
			if o.promoted() {
				t.Errorf("promoted without the last 100000 bytes; ops %v", o.ops)
			}
		})
	}
}

// The host dies in the part of a tick after the samples, and the controller hangs with
// it for as long as a position may be old. The samples go on, so the failover comes.
func TestAFailoverAfterATickThatHung(t *testing.T) {
	o := newOutage(t)
	two, down := o.restart(), newFailoverDowntime()
	o.both(two, down, time.Minute, false)
	jobs, other, availability := o.h.jobs, two.jobs, o.h.availability
	hung := false
	o.h.availability = func() (string, error) {
		if hung {
			return availability()
		}
		hung = true
		killPrimary(o.promoteRig, o.leader)
		o.h.jobs = func(string) ([]*ct.Job, error) { return nil, errors.New("timeout") }
		two.jobs = o.h.jobs
		for range int(autoFailoverGrace / autoFailoverTick) {
			o.now = o.now.Add(autoFailoverTick)
			o.h.sampleFailoverPrimaries() // it does not wait for this tick
			two.failoverTick(newFailoverDowntime(), false)
		}
		return "", errors.New("timeout")
	}
	o.both(two, down, autoFailoverTick, false)
	o.h.jobs, two.jobs = jobs, other
	o.giveUp()
	o.both(two, down, 3*time.Minute, false)
	if !hung || !o.promoted() {
		seen, _ := o.h.sightings.Own(o.leader.App)
		t.Errorf("hung %v, not promoted; %+v", hung, seen)
	}
}

// The samples need no tick of the watch and no controller.
func TestSamplesDoNotWaitForTheWatch(t *testing.T) {
	o := newOutage(t)
	o.h.sightings = pluginkit.Sightings{}
	ctx, stop := context.WithCancel(context.Background())
	ended := make(chan struct{})
	go func() { defer close(ended); o.h.samplePrimaries(ctx, time.Millisecond) }()
	defer func() { stop(); <-ended }()
	for end := time.Now().Add(5 * time.Second); ; time.Sleep(time.Millisecond) {
		if seen, _ := o.h.sightings.Own(o.leader.App); seen.Position != "" {
			return
		}
		if time.Now().After(end) {
			t.Fatal("nobody read the primary")
		}
	}
}

// pg:promote says that the primary runs, and not to pass --force, also when it has no
// record of its start.
func TestPromoteSaysThatThePrimaryRunsOn(t *testing.T) {
	for _, records := range []bool{true, false} {
		o := newOutage(t)
		o.ticks(o.h, true, time.Minute)
		if !records {
			o.h.records = &fakerecords.Records{}
		}
		o.node(o.leader.App).unnamed, o.node(o.fol.App).severed = true, true
		o.giveUp()
		o.ticks(o.h, true, autoFailoverGrace)
		_, err := o.h.promoteFollower(o.fol.ID, promoteOptions{})
		if err == nil || !strings.Contains(err.Error(), "still runs") || strings.Contains(err.Error(), "Pass --force") {
			t.Errorf("records %v: %v", records, err)
		}
	}
}

// beforeScale is a controller that calls before with each scale of an app.
type beforeScale struct {
	*promoteCtl
	before func(app string, processes int)
}

func (c *beforeScale) ScaleAppRelease(app, release string, opts ct.ScaleOptions) error {
	c.before(app, opts.Processes[postgres.ProcessName])
	return c.promoteCtl.ScaleAppRelease(app, release, opts)
}

// The host of the primary is back between the last look and the scale to 0: its job runs for
// a moment and takes writes, or it ran on all the time. The follower does not have them, so
// the primary starts again (NEW-241).
func TestTheHostIsBackDuringTheFence(t *testing.T) {
	for name, next := range map[string]bool{"the next job ran": true, "the last one ran on": false} {
		for _, state := range []ct.JobState{ct.JobStatePending, ct.JobStateBlocked} {
			o := newOutage(t)
			o.primary.unplaced = state
			count := o.logged(o.h)
			o.ticks(o.h, true, 3*autoFailoverTick)
			ran := 0
			o.h.client = &beforeScale{o.ctl, func(app string, processes int) {
				if o.ctl.key(app) == o.ctl.key(o.leader.App) && ran == 0 && processes == 0 {
					at, status := o.now, int32(0)
					o.primary.mu.Lock()
					for _, j := range o.primary.jobs {
						if (j.UUID == "unplaced") == next {
							ran++
							j.HostID, j.State, j.UpdatedAt, j.ExitStatus = "h", ct.JobStateDown, &at, &status
						}
					}
					o.primary.mu.Unlock()
				}
			}}
			killPrimary(o.promoteRig, o.leader)
			o.giveUp()
			o.ticks(o.h, true, 3*autoFailoverGrace)
			if ran != 1 {
				t.Fatalf("%s: setup: %d jobs ran", name, ran)
			}
			if o.promoted() {
				t.Errorf("%s, %s: promoted without the writes of the last run", name, state)
			}
			if got := o.ctl.currentRelease(t, o.leader.App).Env["FLYNN_POSTGRES_ROLE"]; got != "primary" {
				t.Errorf("%s, %s: the primary is %q", name, state, got)
			}
			if count("ran again") == 0 {
				t.Errorf("%s, %s: the log does not say why", name, state)
			}
		}
	}
}
