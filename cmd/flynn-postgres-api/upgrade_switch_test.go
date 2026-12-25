package main

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/randy-girard/flynn-plugin-postgres"
	ct "github.com/randy-girard/flynn/controller/types"
	"github.com/randy-girard/flynn/pkg/pluginkit"
)

// upgradeRig is a primary with a tenant resource. runUpgrade starts the copy
// as a job of the fake controller.
func upgradeRig(t *testing.T) (*promoteRig, *postgres.Instance) {
	t.Helper()
	rig, leader, fol := newPromoteRig(t, false)
	rig.store.SetLiveProgress(nil)
	rig.store.Forget(fol.ID)
	_, _ = rig.ctl.DeleteApp(fol.App)
	rig.ctl.listApps = true
	rig.ctl.apps[leader.App].Meta = map[string]string{"flynn-system-app": "true"}
	rig.ctl.apps["shop-a"] = &ct.App{ID: "shop-a", Name: "shop-a"}
	rig.ctl.releases["rel-shop"] = &ct.Release{ID: "rel-shop", Env: map[string]string{"DATABASE_URL": leader.ReplicationURL()}}
	rig.ctl.current["shop-a"] = "rel-shop"
	rig.ctl.resources = []*ct.Resource{{ID: "res-1", ExternalID: "/databases/" + leader.ID, Apps: []string{"shop-a"}, Env: map[string]string{"FLYNN_POSTGRES": leader.App, postgres.ResourceIDEnv: leader.ID}}}
	return rig, leader
}

func (r *promoteRig) runUpgrade(leader *postgres.Instance, opts postgres.UpgradeOptions) (copyApp string, res *postgres.UpgradeResult, err error) {
	opts.AfterFollow = func(fol *postgres.Instance) error {
		copyApp = fol.App
		r.ctl.addApp(fol.App, map[string]string{"FLYNN_POSTGRES": fol.App, "FLYNN_POSTGRES_ROLE": "follower", "FLYNN_POSTGRES_LEADER": leader.App, "FLYNN_POSTGRES_PRIMARY_URL": leader.ReplicationURL(), "HOST": fol.ServiceHost})
		r.ctl.apps[fol.App].Meta = map[string]string{"flynn-system-app": "true"}
		*r.node(fol.App) = pgNode{up: true, recovery: true, replay: 5000}
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	res, err = r.store.Upgrade(ctx, leader.ID, opts)
	return copyApp, res, err
}

func (r *promoteRig) clearOps() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.ops = nil
}

func TestUpgradeSwitchesToTheCopyInOneVerifiedRestart(t *testing.T) {
	rig, leader := upgradeRig(t)
	rig.onRestart = func(app string, rel *ct.Release) {
		if app != leader.App && rel.Env["FLYNN_POSTGRES_ROLE"] == "primary" {
			if !rig.h.switchRunning(leader.App) {
				t.Error("the watch can take the stopped primary for a dead one")
			}
			// The switch renames the copy, so a watch tick drops it.
			rig.h.pruneStoreGoneIsolated()
		}
	}
	copyApp, res, err := rig.runUpgrade(leader, rig.h.upgradeOptions(postgres.ModeLogical, ""))
	if err != nil {
		t.Fatalf("%v; ops %v", err, rig.ops)
	}
	stopOld, applied, stopCopy := rig.index("scale "+leader.App), rig.index("sql "+copyApp+" receive"), rig.index("scale "+copyApp)
	if stopOld < 0 || stopOld > applied || applied > stopCopy {
		t.Fatalf("want stop primary < last writes applied < restart the copy; ops %v", rig.ops)
	}
	starts := 0
	for _, op := range rig.opsWith("scale " + copyApp) {
		if strings.HasSuffix(op, "=1") {
			starts++
		}
	}
	if starts != 1 {
		t.Fatalf("the copy started %d times; ops %v", starts, rig.ops)
	}
	now, _ := rig.ctl.GetApp(leader.App)
	rel := rig.ctl.currentRelease(t, leader.App)
	if now.ID != "id-"+copyApp || rel.Env["FLYNN_POSTGRES_ROLE"] != "primary" || rel.Env["FLYNN_POSTGRES"] != leader.App || rel.Env["FLYNN_POSTGRES_PRIMARY_URL"] != "" || rel.Env["HOST"] != leader.ServiceHost {
		t.Fatalf("app %+v env %v", now, rel.Env)
	}
	old, err := rig.ctl.GetApp(leader.App + "-retired1")
	if err != nil || old.ID != "id-"+leader.App || old.Meta[pluginkit.MetaRetiredAt] == "" || rig.ctl.runningRelease(old.ID) != "" {
		t.Fatalf("old primary %+v %v", old, err)
	}
	if now.Meta[switchingMeta] != "" || old.Meta[switchingMeta] != "" {
		t.Fatal("the switch mark stays")
	}
	cur, err := rig.store.Get(leader.App)
	if err != nil || cur.ID != res.Promoted.ID || cur.Role != postgres.RolePrimary || cur.ServiceHost != leader.ServiceHost || len(rig.store.All()) != 1 {
		t.Fatalf("store %+v %v", cur, err)
	}
}

func TestUpgradeSwitchFailureKeepsTheOldPrimary(t *testing.T) {
	for name, tc := range map[string]struct {
		setup func(*promoteRig, *postgres.UpgradeOptions)
		want  string
	}{
		"the copy lags": {func(r *promoteRig, o *postgres.UpgradeOptions) {
			old := upgradeCatchupTimeout
			upgradeCatchupTimeout = 50 * time.Millisecond
			r.t.Cleanup(func() { upgradeCatchupTimeout = old })
			r.node(r.store.Primaries()[0].App).wal = 9000
		}, "bytes behind"},
		"a write arrives while the primary stops": {func(r *promoteRig, o *postgres.UpgradeOptions) {
			sw := o.Switch
			o.Switch = func(fol, leader *postgres.Instance) error {
				orig := runSQL
				defer func() { readerDrops.Wait(); runSQL = orig }()
				runSQL = func(u, q string) (string, error) {
					if q == sqlReceiveReplay {
						return "6000|5000", nil
					}
					return orig(u, q)
				}
				return sw(fol, leader)
			}
		}, "replayed 5000 of 6000"},
		"the copy stays in recovery": {func(r *promoteRig, o *postgres.UpgradeOptions) {
			sw := o.Switch
			o.Switch = func(fol, leader *postgres.Instance) error {
				r.node(fol.App).stuck = true
				return sw(fol, leader)
			}
		}, "still in recovery"},
		"no release": {func(r *promoteRig, o *postgres.UpgradeOptions) {
			sw := o.Switch
			o.Switch = func(fol, leader *postgres.Instance) error {
				r.ctl.failRelease = map[string]error{fol.App: errors.New("controller down")}
				return sw(fol, leader)
			}
		}, "controller down"},
	} {
		t.Run(name, func(t *testing.T) {
			rig, leader := upgradeRig(t)
			opts := rig.h.upgradeOptions(postgres.ModeLogical, "")
			tc.setup(rig, &opts)
			before := rig.ctl.runningRelease(leader.App)
			copyApp, _, err := rig.runUpgrade(leader, opts)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("err %v", err)
			}
			if strings.Contains(err.Error(), "not back") {
				t.Fatalf("err %v", err)
			}
			app, gerr := rig.ctl.GetApp(leader.App)
			if gerr != nil || app.ID != "id-"+leader.App || app.Meta[pluginkit.MetaRetiredAt] != "" || app.Meta[switchingMeta] != "" || rig.ctl.runningRelease(leader.App) != before {
				t.Fatalf("old primary %+v runs %q, want %q; ops %v", app, rig.ctl.runningRelease(leader.App), before, rig.ops)
			}
			if _, gerr := rig.ctl.GetApp(copyApp); gerr == nil {
				t.Fatalf("the copy %s stays", copyApp)
			}
			cur, gerr := rig.store.Get(leader.ID)
			if gerr != nil || cur.Role != postgres.RolePrimary || cur.ReadOnly || cur.App != leader.App || len(rig.store.All()) != 1 {
				t.Fatalf("store %+v %v", cur, gerr)
			}
		})
	}
}

// A stamp gives the app a new current release that nothing runs on. The
// primary's job is on the one before.
func TestUpgradeStopsThePrimaryOnItsRunningRelease(t *testing.T) {
	rig, leader := upgradeRig(t)
	running := rig.ctl.runningRelease(leader.App)
	rel := rig.ctl.currentRelease(t, leader.App)
	rel.Env["STAMP"] = "1"
	if err := rig.ctl.CreateRelease(leader.App, rel); err != nil {
		t.Fatal(err)
	}
	_ = rig.ctl.SetAppRelease(leader.App, rel.ID)
	if _, _, err := rig.runUpgrade(leader, rig.h.upgradeOptions(postgres.ModeLogical, "")); err != nil {
		t.Fatal(err)
	}
	if got := rig.ctl.runningRelease(leader.App + "-retired1"); got != "" {
		t.Fatalf("the old primary still runs on %s (%s)", got, running)
	}
}

func TestDeprovisionAfterUpgradeDeletesLiveInstance(t *testing.T) {
	gone := httptest.NewServer(http.NotFoundHandler())
	t.Cleanup(gone.Close)
	t.Setenv("CONTROLLER_URL", gone.URL)
	t.Setenv("BLOBSTORE_URL", gone.URL)
	rig, leader := upgradeRig(t)
	rig.h.store.LoadMissing = func(ref string) *postgres.Instance { return loadLivePostgres(rig.ctl, ref) }
	copyApp, _, err := rig.runUpgrade(leader, rig.h.upgradeOptions(postgres.ModeLogical, ""))
	if err != nil {
		t.Fatal(err)
	}
	rec := httptest.NewRecorder()
	rig.h.ServeHTTP(rec, httptest.NewRequest(http.MethodDelete, "/databases?id=/databases/"+leader.ID, nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("%d %s", rec.Code, rec.Body)
	}
	deadline := time.Now().Add(2 * time.Second)
	for len(rig.opsWith("delete ")) < 3 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if _, err := rig.ctl.GetApp(copyApp); err == nil {
		t.Fatalf("the live primary stays; ops %v", rig.opsWith("delete "))
	}
	if _, err := rig.ctl.GetApp(leader.App + "-retired1"); err == nil {
		t.Fatalf("the retired primary stays; ops %v", rig.opsWith("delete "))
	}
}

// An upgrade or a promote in the other API process stops the primary.
func TestFailoverWaitsForASwitch(t *testing.T) {
	rig, leader, fol := newPromoteRig(t, true)
	now := time.Now()
	rig.h.clock = func() time.Time { return now }
	down := newFailoverDowntime()
	rig.h.sampleFailoverPrimaries()
	unmark := rig.h.markSwitch(leader.App)
	if err := rig.h.fenceIsolatedApp(leader.App); err != nil {
		t.Fatal(err)
	}
	stopped := now
	rig.h.jobs = func(string) ([]*ct.Job, error) {
		return []*ct.Job{{State: ct.JobStateDown, UpdatedAt: &stopped}}, nil
	}
	outage := func() {
		for range 12 {
			now = now.Add(autoFailoverTick)
			rig.h.considerFailover(down, fol)
		}
	}
	outage()
	if got, _ := rig.store.Get(fol.ID); got.Role != postgres.RoleFollower {
		t.Fatalf("promoted %+v during a switch", got)
	}
	// The process that switched died: its mark gets old.
	now = now.Add(switchingMax)
	outage()
	if got, _ := rig.store.Get(fol.ID); got.Role != postgres.RolePrimary {
		t.Fatalf("not promoted when the mark is old; ops %v", rig.ops)
	}
	unmark()
	if rig.h.switchRunning(leader.App) {
		t.Fatal("mark stays")
	}
}
