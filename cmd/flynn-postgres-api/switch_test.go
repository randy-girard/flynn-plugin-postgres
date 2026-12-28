package main

import (
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/randy-girard/flynn-plugin-postgres"
	ct "github.com/randy-girard/flynn/controller/types"
	"github.com/randy-girard/flynn/pkg/pluginkit"
)

// primaries are the apps that run as a primary.
func (r *promoteRig) primaries() (out []string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for app, n := range r.nodes {
		if n.up && !n.recovery {
			out = append(out, app)
		}
	}
	return out
}

// S1, S5: upgrade, promote, unfollow, failover and the restart in place have
// one lock per database, in both API processes, and need discoverd.
func TestSwitchesOfOneDatabaseExcludeEachOther(t *testing.T) {
	run := map[string]func(h *handler, leader, fol *postgres.Instance) error{
		"promote": func(h *handler, _, fol *postgres.Instance) error {
			_, err := h.promoteFollower(fol.ID, promoteOptions{})
			return err
		},
		"unfollow": func(h *handler, _, fol *postgres.Instance) error { _, err := h.unfollowFollower(fol.ID); return err },
		"failover": func(h *handler, leader, fol *postgres.Instance) error {
			killPrimary(&promoteRig{ctl: h.client.(*promoteCtl), nodes: map[string]*pgNode{}}, leader)
			_, err := h.promoteFollower(fol.ID, promoteOptions{PrimaryDown: true, Target: 5000})
			return err
		},
		"upgrade": func(h *handler, leader, fol *postgres.Instance) error { return h.upgradeSwitch(fol, leader) },
		"restart": func(h *handler, leader, _ *postgres.Instance) error {
			h.client.(*promoteCtl).releases[h.client.(*promoteCtl).current[leader.App]].ArtifactIDs = []string{"img-before"}
			return h.refreshPrimaryInPlace(leader)
		},
	}
	for name, do := range run {
		t.Run(name, func(t *testing.T) {
			rig, leader, fol := newPromoteRig(t, true)
			other := rig.otherProcess()
			_, release, err := other.claim(leader.App)
			if err != nil {
				t.Fatal(err)
			}
			if err := do(rig.h, leader, fol); !errors.Is(err, pluginkit.ErrLocked) {
				t.Fatalf("err %v", err)
			}
			release()
			rig.discoverd.SetDown(true)
			if err := do(rig.h, leader, fol); err == nil {
				t.Fatal("ran without the lock")
			}
			if ops := append(rig.opsWith("scale "), rig.opsWith("release ")...); len(ops) != 0 {
				t.Fatalf("a refused %s did %v", name, ops)
			}
			rig.discoverd.SetDown(false)
			held := 0
			rig.onRestart = func(string, *ct.Release) {
				for what, try := range run {
					if what == "restart" || what == "failover" {
						continue
					}
					l, f := *leader, *fol
					if err := try(rig.h, &l, &f); !errors.Is(err, pluginkit.ErrLocked) {
						t.Errorf("%s during %s: %v", what, name, err)
					}
				}
				if _, _, err := other.claim(leader.App); !errors.Is(err, pluginkit.ErrLocked) {
					t.Errorf("the other process got the lock: %v", err)
				}
				held++
			}
			if err := do(rig.h, leader, fol); err != nil || held == 0 {
				t.Fatalf("err %v, %d restarts", err, held)
			}
			if _, release, err = other.claim(leader.App, fol.App); err != nil {
				t.Fatalf("the lock stays: %v", err)
			}
			release()
		})
	}
}

func TestUpgradeRunsOnceInBothProcesses(t *testing.T) {
	rig, leader, _ := newPromoteRig(t, false)
	other := rig.otherProcess()
	lock, err := other.locks.Acquire("upgrade/" + leader.App)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rig.h.startUpgrade(leader.ID, postgres.UpgradeOptions{}); !errors.Is(err, postgres.ErrUpgradeInProgress) {
		t.Fatalf("err %v", err)
	}
	lock.Release()
	running := make(chan error, 1)
	if _, err := rig.h.startUpgrade(leader.ID, postgres.UpgradeOptions{AfterFollow: func(*postgres.Instance) error {
		_, err := other.locks.Acquire("upgrade/" + leader.App)
		running <- err
		return errors.New("no host")
	}}); err != nil {
		t.Fatal(err)
	}
	if err := <-running; !errors.Is(err, pluginkit.ErrLocked) {
		t.Fatalf("a second upgrade during the first: %v", err)
	}
	for deadline := time.Now().Add(2 * time.Second); ; time.Sleep(time.Millisecond) {
		if lock, err = other.locks.Acquire("upgrade/" + leader.App); err == nil {
			lock.Release()
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("the lock of a finished upgrade stays: %v", err)
		}
	}
}

// S1: the other process finished a promote just before this one got the lock.
func TestSwitchReadsTheRolesUnderTheLock(t *testing.T) {
	rig, leader, fol := newPromoteRig(t, true)
	third, _, err := rig.store.Provision(postgres.ProvisionRequest{App: "shop-a", Follow: leader.App})
	if err != nil {
		t.Fatal(err)
	}
	rig.ctl.addApp(third.App, map[string]string{"FLYNN_POSTGRES": third.App, "FLYNN_POSTGRES_ROLE": "follower", "FLYNN_POSTGRES_LEADER": leader.App})
	*rig.node(third.App) = pgNode{up: true, recovery: true, replay: 5000}
	other := rig.otherProcess()
	l, f := *leader, *fol
	other.store.Adopt(&l)
	other.store.Adopt(&f)
	if _, err := other.promoteFollower(fol.App, promoteOptions{}); err != nil {
		t.Fatal(err)
	}
	rig.clearOps()
	_, perr := rig.h.promoteFollower(third.ID, promoteOptions{Force: true})
	uerr := rig.h.upgradeSwitch(third, leader)
	for _, err := range []error{perr, uerr} {
		if err == nil || !strings.Contains(err.Error(), "is not the primary any more") {
			t.Fatalf("err %v", err)
		}
	}
	if ops := rig.opsWith("scale "); len(ops) != 0 {
		t.Fatalf("%v", ops)
	}
}

// B4: a killed primary has writes that nobody else has.
func TestPromoteNeedsTheProofOfEveryWrite(t *testing.T) {
	for name, broken := range map[string]func(*promoteRig, *postgres.Instance, *postgres.Instance){
		"killed":  func(r *promoteRig, leader, _ *postgres.Instance) { r.node(leader.App).killed = true },
		"severed": func(r *promoteRig, _, fol *postgres.Instance) { r.node(fol.App).severed = true },
	} {
		rig, leader, fol := newPromoteRig(t, false)
		broken(rig, leader, fol)
		before := rig.ctl.runningRelease(leader.App)
		_, err := rig.h.promoteFollower(fol.ID, promoteOptions{})
		if err == nil || !strings.Contains(err.Error(), "rolled back") {
			t.Fatalf("%s: err %v", name, err)
		}
		if rig.ctl.runningRelease(leader.App) != before || !rig.node(fol.App).recovery || len(rig.marked()) != 0 {
			t.Fatalf("%s: %v", name, rig.ops)
		}
		if name == "severed" {
			// The primary answers, so --force does not help. Now it does not.
			if _, err := rig.h.promoteFollower(fol.ID, promoteOptions{Force: true}); err == nil {
				t.Fatal("--force lost writes that the primary could still send")
			}
			rig.node(leader.App).unreadable = true
		}
		if _, err := rig.h.promoteFollower(fol.ID, promoteOptions{Force: true}); err != nil {
			t.Fatalf("%s: --force: %v", name, err)
		}
		if got := rig.primaries(); len(got) != 1 || got[0] != fol.App {
			t.Fatalf("%s: primaries %v", name, got)
		}
	}
}

// S3, S4, S5: the watch promotes nothing while a switch is stored, however old
// it is, and nothing when it cannot read that.
func TestFailoverWaitsForASwitch(t *testing.T) {
	rig, leader, fol := newPromoteRig(t, true)
	start := time.Now()
	rig.h.sightings.Record(leader.App, pluginkit.Sighting{Position: "5000", At: start.Add(-time.Second)})
	killPrimary(rig, leader)
	mark := func(v string) {
		rig.ctl.apps[leader.App].Meta = map[string]string{"flynn-system-app": "true", pluginkit.MetaSwitch: v}
	}
	for _, v := range []string{`{"original":"x"}`, "not a switch"} {
		mark(v)
		down := runOutage(rig, fol, start, time.Hour)
		// The primary gets its grace again when the switch is over.
		mark("")
		rig.h.considerFailover(nil, down, fol)
		if got := mustGet(t, rig.store, fol.ID); got.Role != postgres.RoleFollower {
			t.Fatalf("promoted during a switch %q", v)
		}
	}
	runOutage(rig, fol, start, autoFailoverGrace+autoFailoverTick)
	if got := mustGet(t, rig.store, fol.ID); got.Role != postgres.RolePrimary {
		t.Fatalf("not promoted after the switch; ops %v", rig.ops)
	}
}

// S4: both API processes restarted, so nobody has seen the primary run. Its
// clean shutdown says where it ended.
func TestAutoFailoverUsesTheRecordOfACleanStop(t *testing.T) {
	for wal, want := range map[int64]postgres.Role{4900: postgres.RolePrimary, 5000: postgres.RoleFollower} {
		rig, leader, fol := newPromoteRig(t, true)
		release := rig.ctl.runningRelease(leader.App)
		rig.change(leader.App, func(rec *postgres.InstanceRecord) { rec.Stopped, rec.WAL = true, wal })
		killPrimary(rig, leader)
		stopped := time.Now()
		rig.h.jobs = func(string) ([]*ct.Job, error) {
			return []*ct.Job{{HostID: "h", State: ct.JobStateDown, ReleaseID: release, UpdatedAt: &stopped}}, nil
		}
		runOutage(rig, fol, stopped, autoFailoverGrace+autoFailoverTick)
		if got := mustGet(t, rig.store, fol.ID); got.Role != want {
			t.Fatalf("stopped at %d: %s, want %s; ops %v", wal, got.Role, want, rig.ops)
		}
	}
}

// crashCtl ends the API process at one write to the controller: before it, or
// after it and before the answer.
type crashCtl struct {
	*promoteCtl
	at    int
	after bool
	n     int
	op    string
}

type crash struct{}

func (c *crashCtl) write(op string, do func() error) error {
	c.n++
	if c.n != c.at {
		return do()
	}
	c.op = op
	if c.after {
		_ = do()
	}
	panic(crash{})
}

// crashes runs do and tells whether the process ended in it.
func crashes(do func()) (crashed bool) {
	defer func() {
		if r := recover(); r != nil {
			if r != (crash{}) {
				panic(r)
			}
			crashed = true
		}
	}()
	do()
	return false
}

func (c *crashCtl) CreateApp(a *ct.App) error {
	return c.write("create "+a.Name, func() error { return c.promoteCtl.CreateApp(a) })
}
func (c *crashCtl) UpdateAppMeta(a *ct.App) error {
	return c.write("mark "+a.Name, func() error { return c.promoteCtl.UpdateAppMeta(a) })
}
func (c *crashCtl) DeployAppRelease(app, r string, stop <-chan struct{}) error {
	return c.write("deploy "+app, func() error { return c.promoteCtl.DeployAppRelease(app, r, stop) })
}
func (c *crashCtl) UpdateApp(a *ct.App) error {
	return c.write("update "+a.Name, func() error { return c.promoteCtl.UpdateApp(a) })
}
func (c *crashCtl) CreateRelease(app string, r *ct.Release) error {
	return c.write("release "+app, func() error { return c.promoteCtl.CreateRelease(app, r) })
}
func (c *crashCtl) SetAppRelease(app, r string) error {
	return c.write("set release "+app, func() error { return c.promoteCtl.SetAppRelease(app, r) })
}
func (c *crashCtl) ScaleAppRelease(app, r string, o ct.ScaleOptions) error {
	return c.write(fmt.Sprintf("scale %s to %d", app, o.Processes[postgres.ProcessName]), func() error { return c.promoteCtl.ScaleAppRelease(app, r, o) })
}
func (c *crashCtl) PutResource(r *ct.Resource) error {
	return c.write("put resource", func() error { return c.promoteCtl.PutResource(r) })
}

// S2, S3, S4, B3: the API process dies at every step of every switch. The other
// one ends the switch on its next tick: one primary runs, it has every write,
// and nothing is left to settle.
func TestOtherProcessSettlesACrashedSwitch(t *testing.T) {
	for _, kind := range []string{switchPromote, switchFailover, switchUnfollow, switchUpgrade} {
		for at := 1; ; at++ {
			finished := false
			for _, after := range []bool{false, true} {
				var rig *promoteRig
				var leader, fol *postgres.Instance
				var do func() error
				if kind == switchUpgrade {
					rig, leader = upgradeRig(t)
					rig.afterFailover(leader)
				} else {
					rig, leader, fol = newPromoteRig(t, kind == switchFailover)
					rig.ctl.listApps = true
					for _, app := range []string{leader.App, fol.App} {
						rig.ctl.apps[app].Meta = map[string]string{"flynn-system-app": "true"}
					}
				}
				ctl := &crashCtl{promoteCtl: rig.ctl, at: at, after: after}
				rig.h.client = ctl
				switch kind {
				case switchUpgrade:
					do = func() error {
						_, _, err := rig.runUpgrade(leader, rig.h.upgradeOptions(postgres.ModeLogical, ""))
						return err
					}
				case switchPromote:
					do = func() error { _, err := rig.h.promoteFollower(fol.ID, promoteOptions{}); return err }
				case switchUnfollow:
					do = func() error { _, err := rig.h.unfollowFollower(fol.ID); return err }
				case switchFailover:
					killPrimary(rig, leader)
					do = func() error {
						_, err := rig.h.promoteFollower(fol.ID, promoteOptions{PrimaryDown: true, Target: 5000})
						return err
					}
				}
				crashed := crashes(func() {
					if err := do(); err != nil {
						t.Fatalf("%s: %v", kind, err)
					}
				})
				if !crashed {
					finished = true
					continue
				}
				name := fmt.Sprintf("%s, crash at %q, written=%v", kind, ctl.op, after)
				state := fmt.Sprintf("primaries %d, stored switch %v", len(rig.primaries()), len(rig.marked()) > 0)
				rig.h.client = rig.ctl
				down := newFailoverDowntime()
				other := rig.otherProcess()
				rig.ctl.rig.h = other
				now := time.Now()
				other.clock = func() time.Time { return now }
				other.settleSwitches(down)
				if kind == switchUnfollow && len(rig.marked()) != 0 {
					// This rig has no login for the copy, so the rest always fails.
					now = now.Add(finishWait)
					other.settleSwitches(down)
				}
				if len(rig.marked()) != 0 {
					t.Errorf("%s: not settled: %v", name, down.logged)
				}
				got, want := rig.primaries(), 1
				switch {
				case kind == switchUnfollow && !rig.node(fol.App).recovery:
					want = 2
				case kind == switchFailover && at == 1 && !after:
					// It died before it did anything, and the primary is dead.
					want = 0
				}
				if len(got) != want {
					t.Errorf("%s: primaries %v", name, got)
				}
				for _, app := range got {
					if wal := rig.node(app).wal; wal < 5000 {
						t.Errorf("%s: %s is at %d", name, app, wal)
					}
					if role := rig.ctl.currentRelease(t, "id-"+app).Env["FLYNN_POSTGRES_ROLE"]; role != "primary" {
						t.Errorf("%s: %s runs as the primary and restarts as %s", name, app, role)
					}
				}
				if now, err := rig.ctl.GetApp(leader.App); err != nil || kind == switchUpgrade && rig.ctl.runningRelease(now.ID) == "" {
					t.Errorf("%s: nobody runs as %s: %v", name, leader.App, err)
				}
				if kind == switchUpgrade {
					rig.appStaysOnFirstName(name)
				}
				t.Logf("%s: %s -> primaries %v", name, state, got)
			}
			if finished {
				break
			}
		}
	}
}

// B3: which app may the reaper delete a retired primary for?
func TestRetiredPrimaryGoesOnlyForAWritablePrimary(t *testing.T) {
	for name, tc := range map[string]struct {
		setup func(*promoteRig, string)
		want  bool
	}{
		"writable":    {func(*promoteRig, string) {}, true},
		"read-only":   {func(r *promoteRig, app string) { r.node(app).recovery = true }, false},
		"unreachable": {func(r *promoteRig, app string) { r.node(app).unreadable = true }, false},
		"a follower": {func(r *promoteRig, app string) {
			r.ctl.releases[r.ctl.current[app]].Env["FLYNN_POSTGRES_ROLE"] = "follower"
		}, false},
		"no role":      {func(r *promoteRig, app string) { delete(r.ctl.releases[r.ctl.current[app]].Env, "FLYNN_POSTGRES_ROLE") }, false},
		"no job at it": {func(r *promoteRig, app string) { r.ctl.scale[app] = nil }, false},
	} {
		rig, leader := upgradeRig(t)
		if _, _, err := rig.runUpgrade(leader, rig.h.upgradeOptions(postgres.ModeLogical, "")); err != nil {
			t.Fatal(err)
		}
		current, _ := rig.ctl.GetApp(leader.App)
		tc.setup(rig, strings.TrimPrefix(current.ID, "id-"))
		old := rig.ctl.apps[leader.App]
		old.Meta[pluginkit.MetaRetiredAt] = time.Now().Add(-pluginkit.RetiredGrace - time.Hour).Format(time.RFC3339)
		rig.h.reapOrphanInstances(nil)
		if _, err := rig.ctl.GetApp(old.ID); (err != nil) != tc.want {
			t.Errorf("%s: deleted %v, want %v", name, err != nil, tc.want)
		}
	}
}

// B3 (b): the copy of an unsettled upgrade is a follower that no resource names.
func TestOrphanReaperKeepsACopyThatMayBeTheLast(t *testing.T) {
	const leader, copied = "postgresql-basin-73690", "postgresql-copy-00002"
	mark := func(v string) map[string]string {
		return map[string]string{"flynn-system-app": "true", pluginkit.MetaSwitch: v}
	}
	for name, tc := range map[string]struct {
		meta map[string]string
		down bool
		want int
	}{
		"finished":        {want: 1},
		"unsettled":       {meta: mark(`{"original":"` + leader + `","temp":"` + copied + `","old":{"app":"a-leader"},"new":{"app":"a-copy"}}`)},
		"unreadable":      {meta: mark("?")},
		"primary is down": {down: true},
	} {
		c := &fakeOrphanReaper{
			apps:      []*ct.App{{ID: "a-leader", Name: leader, Meta: tc.meta}, {ID: "a-copy", Name: copied, Meta: metaOf(copied)}},
			resources: []*ct.Resource{{ID: "r", Env: map[string]string{"FLYNN_POSTGRES": leader}}},
			releases: map[string]*ct.Release{
				"a-leader": {Env: map[string]string{"FLYNN_POSTGRES": leader, "FLYNN_POSTGRES_ROLE": "primary"}},
				"a-copy":   {Env: map[string]string{"FLYNN_POSTGRES": copied, "FLYNN_POSTGRES_ROLE": "follower", "FLYNN_POSTGRES_LEADER": leader}},
			},
			down: map[string]bool{leader: tc.down},
		}
		if deleted, _ := reapOrphanPostgresApps(c); len(deleted) != tc.want {
			t.Errorf("%s: deleted %v", name, deleted)
		}
	}
}
