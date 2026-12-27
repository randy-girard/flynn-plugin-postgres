package main

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/randy-girard/flynn-plugin-postgres"
	ct "github.com/randy-girard/flynn/controller/types"
	"github.com/randy-girard/flynn/pkg/dbruntime"
)

// replaceCtl also creates and deletes instance apps.
type replaceCtl struct {
	*promoteCtl
	created, deleted []string
	failScale        error
	failPut          error
	onPut            func(*ct.Resource)
	failMeta         error
}

func (c *replaceCtl) newApps() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]string(nil), c.created...)
}

func (c *replaceCtl) UpdateAppMeta(app *ct.App) error {
	if c.failMeta != nil {
		return c.failMeta
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if have := c.apps[app.Name]; have != nil {
		have.Meta = app.Meta
	}
	return nil
}

func (c *replaceCtl) PutResource(r *ct.Resource) error {
	if c.onPut != nil {
		c.onPut(r)
	}
	if c.failPut != nil {
		return c.failPut
	}
	return c.promoteCtl.PutResource(r)
}

func (c *replaceCtl) ScaleAppRelease(app, id string, opts ct.ScaleOptions) error {
	if c.failScale != nil {
		return c.failScale
	}
	return c.promoteCtl.ScaleAppRelease(app, id, opts)
}

func (c *replaceCtl) ListDBRuntimes() (*dbruntime.Catalog, error) {
	return &dbruntime.Catalog{}, nil
}

func (c *replaceCtl) CreateApp(app *ct.App) error {
	app.ID = app.Name
	c.mu.Lock()
	c.created = append(c.created, app.Name)
	c.apps[app.Name] = copyApp(app)
	c.mu.Unlock()
	if c.onCreateApp != nil {
		c.onCreateApp(app)
	}
	return nil
}

func (c *replaceCtl) DeleteApp(ref string) (*ct.AppDeletion, error) {
	c.mu.Lock()
	name := c.key(ref)
	c.deleted = append(c.deleted, name)
	delete(c.apps, name)
	delete(c.current, name)
	c.mu.Unlock()
	return &ct.AppDeletion{AppID: name}, nil
}

// brokenFollowerRig has a follower that left recovery, attached to shop-a
// and shop-b. shop-b's deploys fail.
func brokenFollowerRig(t *testing.T) (*promoteRig, *replaceCtl, *postgres.Instance, *postgres.Instance) {
	t.Helper()
	rig, leader, fol := newPromoteRig(t, true)
	rig.node(fol.App).recovery = false
	rig.node(fol.App).stuck = true
	ctl := &replaceCtl{promoteCtl: rig.ctl}
	ctl.listApps = true
	rig.h.client = ctl
	for _, app := range []string{"shop-a", "shop-b"} {
		ctl.addApp(app, map[string]string{"REPLICA_URL": fol.ConnectionURL()})
	}
	ctl.resources = []*ct.Resource{{
		ID:         "res-fol",
		ExternalID: fol.ID,
		Env:        map[string]string{"FLYNN_POSTGRES": fol.App, "REPLICA_URL": fol.ConnectionURL()},
		Apps:       []string{"shop-a", "shop-b"},
	}}
	ctl.failDeploy = map[string]error{"shop-b": errors.New("web did not start")}
	// A new replica has the leader's data as soon as it runs.
	rig.onRestart = func(app string, _ *ct.Release) {
		n := rig.node(app)
		rig.mu.Lock()
		n.replay = 5000
		rig.mu.Unlock()
	}
	return rig, ctl, leader, fol
}

// urlApp is the instance app in a value like postgres://…@leader.<app>.discoverd.
func urlApp(env map[string]string) string { return appFromURL(env["REPLICA_URL"]) }

// DATA-22: a tenant whose deploy fails must not leave the resource naming a
// replacement that is deleted (or forgotten) right after.
func TestRecreateFollowerKeepsReplacementWhenTenantDeployFails(t *testing.T) {
	rig, ctl, leader, fol := brokenFollowerRig(t)
	now := time.Now()
	rig.h.clock = func() time.Time { return now }

	rig.h.replaceBrokenFollowers()
	if len(ctl.created) != 1 {
		t.Fatalf("created %v, want one replacement", ctl.created)
	}
	nf := ctl.created[0]
	row := ctl.resource("res-fol")
	if urlApp(row.Env) != nf || row.Env["FLYNN_POSTGRES"] != nf {
		t.Fatalf("resource env %v, want %s", row.Env, nf)
	}
	if len(ctl.deleted) != 0 {
		t.Fatalf("deleted %v while an app or the resource names it", ctl.deleted)
	}
	if got, err := rig.store.Get(nf); err != nil || !got.AutoFailover || got.LeaderID != leader.ID {
		t.Fatalf("replacement in the store: %+v %v", got, err)
	}
	if _, err := rig.store.Get(fol.ID); err != nil {
		t.Fatalf("the old follower still serves shop-b: %v", err)
	}
	if a, b := urlApp(ctl.currentRelease(t, "shop-a").Env), urlApp(ctl.currentRelease(t, "shop-b").Env); a != nf || b != fol.App {
		t.Fatalf("shop-a on %s, shop-b on %s", a, b)
	}

	// No new copy and no new deploy on every tick.
	rig.h.replaceBrokenFollowers()
	if got := rig.opsWith("deploy shop-b"); len(got) != 1 || len(ctl.created) != 1 {
		t.Fatalf("retried at once: %v, created %v", got, ctl.created)
	}

	// Later the same replacement is finished.
	ctl.failDeploy = nil
	now = now.Add(replaceRetryMax)
	rig.h.replaceBrokenFollowers()
	if len(ctl.created) != 1 {
		t.Fatalf("created %v, want the first replacement to be used", ctl.created)
	}
	if got := urlApp(ctl.currentRelease(t, "shop-b").Env); got != nf {
		t.Fatalf("shop-b on %s, want %s", got, nf)
	}
	if strings.Join(ctl.deleted, ",") != fol.App {
		t.Fatalf("deleted %v, want the old follower", ctl.deleted)
	}
	if _, err := rig.store.Get(fol.ID); err == nil {
		t.Fatal("the old follower is still in the store")
	}
}

// The replacement is found from the resource, not from this process's memory.
func TestRecreateFollowerFinishesAfterRestart(t *testing.T) {
	rig, ctl, _, fol := brokenFollowerRig(t)
	rig.h.replaceBrokenFollowers()
	ctl.failDeploy = nil
	h := newHandler(rig.store)
	rig.connect(h, "10.0.0.2:3000")
	h.client, h.imageID, h.availability, h.hostFits = rig.h.client, rig.h.imageID, rig.h.availability, rig.h.hostFits
	h.replaceBrokenFollowers()
	if len(ctl.created) != 1 || strings.Join(ctl.deleted, ",") != fol.App {
		t.Fatalf("created %v, deleted %v", ctl.created, ctl.deleted)
	}
}

// The first replacement breaks before shop-b moved to it, and the API restarts:
// both followers have auto-failover in their release then. A primary has only
// one such follower, so no other replacement could start.
func TestReplacementThatBreaksIsReplacedAfterRestart(t *testing.T) {
	rig, ctl, _, _ := brokenFollowerRig(t)
	now := time.Now()
	rig.h.replaceBrokenFollowers()
	first := ctl.created[0]
	rig.node(first).recovery = false
	rig.node(first).stuck = true

	h := newHandler(postgres.NewStore())
	rig.connect(h, "10.0.0.2:3000")
	h.client, h.imageID, h.availability, h.hostFits = rig.h.client, rig.h.imageID, rig.h.availability, rig.h.hostFits
	h.store.LoadMissing = func(name string) *postgres.Instance { return loadLivePostgres(h.client, name) }
	h.clock = func() time.Time { return now }
	ctl.failDeploy = nil
	for range 4 {
		now = now.Add(replaceRetryMax)
		h.failoverTick(newFailoverDowntime(), true)
	}
	if len(ctl.created) != 2 {
		t.Fatalf("created %v, want a replacement of %s", ctl.created, first)
	}
	for _, app := range []string{"shop-a", "shop-b"} {
		if got := urlApp(ctl.currentRelease(t, app).Env); got != ctl.created[1] {
			t.Errorf("%s on %s, want %s", app, got, ctl.created[1])
		}
	}
	if len(ctl.deleted) != 2 {
		t.Errorf("deleted %v, want both broken followers", ctl.deleted)
	}
}

// DATA-78: an app stays on the old follower when its deploy fails, or when the API ends before.
// The old one can follow again by then: a start of its job gives it its standby.signal back. It
// was left as a second follower that no resource names.
func TestStartedReplacementOfAPlainFollowerFinishesAtBoot(t *testing.T) {
	for _, name := range []string{"the old one is broken", "the old one follows again", "the new one is a primary now"} {
		rig, ctl, _, fol := brokenFollowerRig(t)
		delete(ctl.releases[ctl.current[fol.App]].Env, postgres.EnvAutoFailover)
		plain := *fol
		plain.AutoFailover = false
		rig.store.Forget(fol.ID)
		rig.store.Adopt(&plain)
		rig.h.replaceBrokenFollowers()
		if len(ctl.created) != 1 || urlApp(ctl.currentRelease(t, "shop-b").Env) != fol.App {
			t.Fatalf("%s: not the state to test: created %v", name, ctl.created)
		}
		if n := rig.node(fol.App); name != "the old one is broken" {
			n.recovery, n.stuck, n.replay = true, false, 5000
		}
		promoted := name == "the new one is a primary now"
		if promoted {
			env := ctl.releases[ctl.current[ctl.created[0]]].Env
			env["FLYNN_POSTGRES_ROLE"] = "primary"
			delete(env, "FLYNN_POSTGRES_LEADER")
		}

		now := time.Now()
		h := newHandler(postgres.NewStore())
		rig.connect(h, "10.0.0.2:3000")
		h.client, h.imageID, h.availability, h.hostFits = rig.h.client, rig.h.imageID, rig.h.availability, rig.h.hostFits
		h.store.LoadMissing = func(name string) *postgres.Instance { return loadLivePostgres(h.client, name) }
		h.clock = func() time.Time { return now }
		tick := func() {
			now = now.Add(autoFailoverTick)
			h.failoverTick(newFailoverDowntime(), true)
			waitForWork(h)
		}
		tick()
		tick()
		if promoted {
			if len(ctl.created) != 1 || len(ctl.deleted) != 0 {
				t.Errorf("%s: a follower that works is replaced: created %v, deleted %v", name, ctl.created, ctl.deleted)
			}
			continue
		}
		if got := rig.opsWith("deploy shop-b"); len(got) != 2 {
			t.Errorf("%s: it was not tried once after the start: %v", name, got)
		}
		ctl.failDeploy = nil
		now = now.Add(replaceRetryMax)
		tick()
		if got := urlApp(ctl.currentRelease(t, "shop-b").Env); got != ctl.created[0] || len(ctl.created) != 1 {
			t.Errorf("%s: shop-b is on %s, created %v", name, got, ctl.created)
		}
		if strings.Join(ctl.deleted, ",") != fol.App {
			t.Errorf("%s: deleted %v, want %s", name, ctl.deleted, fol.App)
		}
	}
}

// A replacement that was promoted since, or follows another primary, cannot
// take over from the old follower.
func TestStartedReplacementMustFollowThePrimary(t *testing.T) {
	rig, ctl, leader, fol := brokenFollowerRig(t)
	rig.h.replaceBrokenFollowers()
	nf, err := rig.store.Get(ctl.created[0])
	if err != nil {
		t.Fatal(err)
	}
	if got, err := rig.h.startedReplacement(fol, leader); err != nil || got == nil || got.ID != nf.ID {
		t.Fatalf("%+v %v", got, err)
	}
	if got, _ := rig.h.startedReplacement(fol, &postgres.Instance{ID: "other", App: "other"}); got != nil {
		t.Fatalf("%s follows another primary", got.App)
	}
}

// The resource's ExternalID stays the first follower's ID for ever, so a
// follower that was itself a replacement is found by the record on its app.
func TestRecreateFollowerFinishesASecondReplacement(t *testing.T) {
	for _, apps := range [][]string{{"shop-a", "shop-b"}, {"shop-b"}} {
		rig, ctl, _, _ := brokenFollowerRig(t)
		now := time.Now()
		rig.h.clock = func() time.Time { return now }
		ctl.resources[0].Apps = apps
		ctl.failDeploy = nil
		rig.h.replaceBrokenFollowers()
		first := ctl.created[0]
		if got := urlApp(ctl.currentRelease(t, "shop-b").Env); got != first {
			t.Fatalf("shop-b on %s, want %s", got, first)
		}

		rig.node(first).recovery = false
		rig.node(first).stuck = true
		ctl.failDeploy = map[string]error{"shop-b": errors.New("web did not start")}
		for range 3 {
			rig.h.replaceBrokenFollowers()
			now = now.Add(replaceRetryMax)
		}
		if len(ctl.created) != 2 {
			t.Fatalf("created %v, want one more replacement", ctl.created)
		}
		second := ctl.created[1]
		if got := ctl.resource("res-fol").Env["FLYNN_POSTGRES"]; got != second {
			t.Fatalf("the resource names %s, want %s", got, second)
		}
		if got := urlApp(ctl.currentRelease(t, "shop-b").Env); got != first {
			t.Fatalf("shop-b on %s, want %s", got, first)
		}
		if _, err := ctl.GetApp(first); err != nil {
			t.Fatalf("%s is deleted while shop-b uses it", first)
		}

		ctl.failDeploy = nil
		rig.h.replaceBrokenFollowers()
		if got := urlApp(ctl.currentRelease(t, "shop-b").Env); got != second || len(ctl.created) != 2 {
			t.Fatalf("shop-b on %s, created %v", got, ctl.created)
		}
		if ctl.deleted[len(ctl.deleted)-1] != first {
			t.Fatalf("deleted %v, want %s last", ctl.deleted, first)
		}
	}
}

// Without the record a later try could not find the replacement again.
func TestRecreateFollowerMovesNothingItCannotRecord(t *testing.T) {
	rig, ctl, _, fol := brokenFollowerRig(t)
	ctl.failMeta = errors.New("controller is down")
	rig.h.replaceBrokenFollowers()
	if got := ctl.resource("res-fol").Env["FLYNN_POSTGRES"]; got != fol.App || len(ctl.created) != 0 {
		t.Fatalf("the resource names %s, want %s; created %v", got, fol.App, ctl.created)
	}
}

// A replacement that stopped streaming must not take over the other apps.
func TestRecreateFollowerWaitsForABrokenReplacement(t *testing.T) {
	rig, ctl, _, fol := brokenFollowerRig(t)
	now := time.Now()
	rig.h.clock = func() time.Time { return now }
	rig.h.replaceBrokenFollowers()
	ctl.failDeploy = nil
	rig.node(ctl.created[0]).stuck = true
	rig.node(ctl.created[0]).recovery = false
	leader, err := rig.store.Get(fol.LeaderID)
	if err != nil {
		t.Fatal(err)
	}
	if err := rig.h.recreateFollower(nil, fol, leader); err == nil || !strings.Contains(err.Error(), "not streaming") {
		t.Fatalf("err %v", err)
	}
	if got := urlApp(ctl.currentRelease(t, "shop-b").Env); got != fol.App || len(ctl.deleted) != 0 {
		t.Fatalf("shop-b on %s, deleted %v", got, ctl.deleted)
	}
}

// After a success the next failure of the same app starts at the short wait.
func TestReplaceRetriesForgetSuccess(t *testing.T) {
	var r replaceRetries
	now := time.Now()
	r.note("a", now, errors.New("x"))
	r.note("a", now, errors.New("x"))
	r.note("a", now, nil)
	if r.waiting("a", now) {
		t.Fatal("waits after a success")
	}
	r.note("a", now, errors.New("x"))
	if r.waiting("a", now.Add(replaceRetryMin)) {
		t.Fatal("the wait did not start again")
	}
}

// A resource update that fails moves nothing: the replacement goes again.
func TestRecreateFollowerDropsAReplacementNothingNames(t *testing.T) {
	rig, ctl, _, fol := brokenFollowerRig(t)
	ctl.failPut = errors.New("controller is down")
	rig.h.replaceBrokenFollowers()
	if len(ctl.created) != 1 || strings.Join(ctl.deleted, ",") != ctl.created[0] {
		t.Fatalf("created %v, deleted %v", ctl.created, ctl.deleted)
	}
	if got, err := rig.store.Get(fol.ID); err != nil || !got.AutoFailover {
		t.Fatalf("old follower %+v %v", got, err)
	}
}

// A replacement that cannot start is dropped, and the next try waits longer
// each time.
func TestReplaceBrokenFollowersBacksOff(t *testing.T) {
	rig, ctl, _, fol := brokenFollowerRig(t)
	now := time.Now()
	rig.h.clock = func() time.Time { return now }
	ctl.failScale = errors.New("no room")
	tries := func() int { rig.h.replaceBrokenFollowers(); return len(ctl.created) }
	if tries() != 1 || len(ctl.deleted) == 0 || ctl.deleted[0] != ctl.created[0] {
		t.Fatalf("created %v, deleted %v", ctl.created, ctl.deleted)
	}
	if got := urlApp(ctl.resource("res-fol").Env); got != fol.App {
		t.Fatalf("the resource names %s, want %s", got, fol.App)
	}
	now = now.Add(replaceRetryMin)
	if n := tries(); n != 2 {
		t.Fatalf("%d tries after the first wait", n)
	}
	now = now.Add(replaceRetryMin)
	if n := tries(); n != 2 {
		t.Fatalf("%d tries: the second wait is no longer than the first", n)
	}
	now = now.Add(replaceRetryMin)
	if n := tries(); n != 3 {
		t.Fatalf("%d tries after the second wait", n)
	}
}

// The primary is lost while the new follower copies it, or right after. The old follower
// is not held for the half hour that a copy may take, and the new one stays: it can have
// the better copy. The next try goes on with it, also in another process.
func TestAReplacementWhosePrimaryIsLost(t *testing.T) {
	was, every := primaryAway, copyLook
	primaryAway, copyLook = 100*time.Millisecond, 5*time.Millisecond
	t.Cleanup(func() { primaryAway, copyLook = was, every })
	for name, tc := range map[string]struct{ lost, fails, restart, failsAgain bool }{
		"the primary is lost":                     {lost: true},
		"and the process restarts":                {lost: true, restart: true},
		"and the copy does not end the next time": {lost: true, failsAgain: true},
		"and so the copy fails":                   {lost: true, fails: true},
		"the copy fails, and the primary runs":    {fails: true},
	} {
		t.Run(name, func(t *testing.T) {
			rig, ctl, leader, old := brokenFollowerRig(t)
			ctl.failDeploy = nil
			phase := postgres.PhaseStarting
			if tc.fails {
				phase = postgres.PhaseFailed
			}
			progress := func(inst *postgres.Instance) (*postgres.ReplicaProgress, error) {
				if tc.lost && inst.App != leader.App {
					rig.node(leader.App).up = phase == ""
				}
				return &postgres.ReplicaProgress{Phase: phase, Error: "the copy failed", Ready: phase == ""}, nil
			}
			rig.store.SetLiveProgress(progress)
			done := make(chan error, 1)
			go func() { done <- rig.h.recreateFollower(nil, old, leader) }()
			select {
			case err := <-done:
				if err == nil {
					t.Fatal("no error")
				}
				t.Log(err)
			case <-time.After(10 * time.Second):
				t.Fatal("it still waits, and the old follower is claimed")
			}
			if len(ctl.created) != 1 {
				t.Fatalf("setup: created %v", ctl.created)
			}
			nf := ctl.created[0]
			if kept := len(ctl.deleted) == 0; kept != tc.lost {
				t.Fatalf("deleted %v", ctl.deleted)
			}
			if _, release, err := rig.otherProcess().claim(old.App); err != nil {
				t.Errorf("the old follower cannot be promoted: %v", err)
			} else {
				release()
			}
			if !tc.lost {
				return
			}

			rig.node(leader.App).up = true
			h := rig.h
			if tc.restart {
				h = newHandler(postgres.NewStore())
				rig.connect(h, "10.0.0.3:3000")
				h.client, h.imageID, h.availability, h.hostFits = rig.h.client, rig.h.imageID, rig.h.availability, rig.h.hostFits
				h.store.LoadMissing = func(name string) *postgres.Instance { return loadLivePostgres(h.client, name) }
				h.store.SetLiveProgress(progress)
				h.adoptFailoverTargets(ctl)
			}
			if phase = ""; tc.failsAgain {
				phase = postgres.PhaseFailed
				rig.store.SetLiveProgress(func(*postgres.Instance) (*postgres.ReplicaProgress, error) {
					return &postgres.ReplicaProgress{Phase: phase, Error: "the copy failed"}, nil
				})
			}
			primary, err := h.store.Get(leader.App)
			if err != nil {
				t.Fatal(err)
			}
			broken, err := h.store.Get(old.App)
			if err != nil {
				t.Fatal(err)
			}
			err = h.recreateFollower(nil, broken, primary)
			want := old.App
			if tc.failsAgain {
				want = nf
			} else if err != nil {
				t.Fatal(err)
			}
			if len(ctl.created) != 1 || strings.Join(ctl.deleted, ",") != want {
				t.Errorf("created %v, deleted %v: %v", ctl.created, ctl.deleted, err)
			}
		})
	}
}

// A primary whose connections are all in use runs, and one that restarts is back soon.
func TestAReplacementWaitsForAPrimaryThatIsSlow(t *testing.T) {
	was, every := primaryAway, copyLook
	primaryAway, copyLook = 200*time.Millisecond, 5*time.Millisecond
	t.Cleanup(func() { primaryAway, copyLook = was, every })
	for name, tc := range map[string]struct {
		text        string
		from, takes time.Duration // the primary does not answer then
	}{
		"all connections are in use": {"FATAL:  sorry, too many clients already", 0, 500 * time.Millisecond},
		"it restarts":                {"connection refused", 0, 50 * time.Millisecond},
		"it restarts in a long copy": {"connection refused", 300 * time.Millisecond, 350 * time.Millisecond},
	} {
		rig, ctl, leader, old := brokenFollowerRig(t)
		ctl.failDeploy = nil
		var began time.Time
		run := runSQL
		runSQL = func(connURL, query string) (string, error) {
			if d := time.Since(began); !began.IsZero() && d >= tc.from && d < tc.takes && strings.Contains(connURL, leader.App) {
				return "", errors.New(tc.text)
			}
			return run(connURL, query)
		}
		rig.store.SetLiveProgress(func(inst *postgres.Instance) (*postgres.ReplicaProgress, error) {
			if began.IsZero() {
				began = time.Now()
			}
			return &postgres.ReplicaProgress{Phase: postgres.PhaseStarting, Ready: time.Since(began) > tc.takes}, nil
		})
		err := rig.h.recreateFollower(nil, old, leader)
		runSQL = run
		if err != nil || strings.Join(ctl.deleted, ",") != old.App {
			t.Errorf("%s: deleted %v: %v", name, ctl.deleted, err)
		}
	}
}
