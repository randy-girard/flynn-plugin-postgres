package main

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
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
		r.ctl.addApp(fol.App, map[string]string{"FLYNN_POSTGRES": fol.App, "FLYNN_POSTGRES_ROLE": "follower", "FLYNN_POSTGRES_LEADER": leader.App, "FLYNN_POSTGRES_PRIMARY_URL": leader.ReplicationURL(), "HOST": fol.ServiceHost, postgres.EnvAutoFailover: strconv.FormatBool(fol.AutoFailover)})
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

func (r *promoteRig) marked() (apps []string) {
	r.ctl.mu.Lock()
	defer r.ctl.mu.Unlock()
	for _, app := range r.ctl.apps {
		if app.Meta[pluginkit.MetaSwitch] != "" {
			apps = append(apps, app.Name)
		}
	}
	return apps
}

func TestUpgradeSwitchesToTheCopyInOneVerifiedRestart(t *testing.T) {
	rig, leader := upgradeRig(t)
	rig.onRestart = func(app string, rel *ct.Release) {
		if app != leader.App && rel.Env["FLYNN_POSTGRES_ROLE"] == "primary" {
			if len(rig.marked()) != 1 {
				t.Error("the watch can take the stopped primary for a dead one")
			}
			// The switch renames the copy, so a watch tick drops it.
			rig.ctl.listApps = true
			rig.h.adoptFailoverTargets(rig.ctl)
			// The tenants reconnect faster than the plugin (B1).
			rig.node(app).full = true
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
	if role := rig.ctl.currentRelease(t, old.ID).Env["FLYNN_POSTGRES_ROLE"]; role != "deposed" {
		t.Fatalf("the old primary would start as %q", role)
	}
	if m := rig.marked(); len(m) != 0 {
		t.Fatalf("the switch of %v stays unsettled", m)
	}
	cur, err := rig.store.Get(leader.App)
	if err != nil || cur.ID != res.Promoted.ID || cur.Role != postgres.RolePrimary || cur.ServiceHost != leader.ServiceHost || len(rig.store.All()) != 1 {
		t.Fatalf("store %+v %v", cur, err)
	}
}

func TestUpgradeSwitchFailureKeepsTheOldPrimary(t *testing.T) {
	inSwitch := func(o *postgres.UpgradeOptions, do func(fol, leader *postgres.Instance)) {
		sw := o.Switch
		o.Switch = func(fol, leader *postgres.Instance) error {
			do(fol, leader)
			return sw(fol, leader)
		}
	}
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
		// B4: only the primary knows what it had not sent yet.
		"the primary is killed": {func(r *promoteRig, o *postgres.UpgradeOptions) {
			inSwitch(o, func(_, leader *postgres.Instance) { r.node(leader.App).killed = true })
		}, "did not shut down cleanly"},
		"the copy misses the last writes": {func(r *promoteRig, o *postgres.UpgradeOptions) {
			inSwitch(o, func(fol, _ *postgres.Instance) { r.node(fol.App).severed = true })
		}, "replayed 5000 of the primary's 5001"},
		"the copy stays in recovery": {func(r *promoteRig, o *postgres.UpgradeOptions) {
			inSwitch(o, func(fol, _ *postgres.Instance) { r.node(fol.App).stuck = true })
		}, "did not accept a write"},
		"no release": {func(r *promoteRig, o *postgres.UpgradeOptions) {
			inSwitch(o, func(fol, _ *postgres.Instance) {
				r.ctl.failRelease = map[string]error{fol.App: errors.New("controller down")}
			})
		}, "controller down"},
		// S5: without its record nobody could settle the switch after a crash.
		"the switch cannot be stored": {func(r *promoteRig, o *postgres.UpgradeOptions) {
			inSwitch(o, func(_, _ *postgres.Instance) {
				r.ctl.failUpdate = func(app *ct.App) error {
					if app.Meta[pluginkit.MetaSwitch] == "" {
						return nil
					}
					return errors.New("controller read-only")
				}
			})
		}, "nothing was changed"},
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
			if !strings.Contains(err.Error(), "the old primary serves again") {
				t.Fatalf("err %v", err)
			}
			app, gerr := rig.ctl.GetApp(leader.App)
			if gerr != nil || app.ID != "id-"+leader.App || app.Meta[pluginkit.MetaRetiredAt] != "" || len(rig.marked()) != 0 || rig.ctl.runningRelease(leader.App) != before {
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

// B2: the controller stopped the primary, but its answer was lost.
func TestUpgradeGoesOnWhenTheAnswerOfTheStopIsLost(t *testing.T) {
	rig, leader := upgradeRig(t)
	rig.ctl.failScale = map[string]error{leader.App: errors.New("event stream closed unexpectedly")}
	copyApp, _, err := rig.runUpgrade(leader, rig.h.upgradeOptions(postgres.ModeLogical, ""))
	if now, _ := rig.ctl.GetApp(leader.App); err != nil || now.ID != "id-"+copyApp || rig.ctl.runningRelease(now.ID) == "" {
		t.Fatalf("%v; %s runs %q; ops %v", err, now.ID, rig.ctl.runningRelease(now.ID), rig.ops)
	}
}

// B1: the copy serves, and the plugin does not know. It must not go back, and
// it must not throw the copy away.
func TestUpgradeKeepsACopyThatMayServe(t *testing.T) {
	rig, leader := upgradeRig(t)
	rig.onRestart = func(app string, rel *ct.Release) {
		if app != leader.App && rel.Env["FLYNN_POSTGRES_ROLE"] == "primary" {
			rig.records.SetDown(true)
		}
	}
	copyApp, _, err := rig.runUpgrade(leader, rig.h.upgradeOptions(postgres.ModeLogical, ""))
	if !errors.Is(err, pluginkit.ErrUnsettled) || !errors.Is(err, postgres.ErrKeepCopy) {
		t.Fatalf("err %v", err)
	}
	if rig.ctl.runningRelease("id-"+leader.App) != "" || rig.ctl.runningRelease("id-"+copyApp) == "" {
		t.Fatalf("the old primary runs again, or the copy does not; ops %v", rig.ops)
	}
	down := newFailoverDowntime()
	rig.h.settleSwitches(down)
	if len(rig.marked()) != 1 || rig.ctl.runningRelease("id-"+copyApp) == "" {
		t.Fatal("settled without discoverd")
	}
	rig.h.reapOrphanInstances(nil)
	if gone := rig.opsWith("delete " + leader.App); len(gone) != 0 {
		t.Fatalf("%v", gone)
	}
	rig.records.SetDown(false)
	other := rig.otherProcess()
	other.settleSwitches(down)
	now, _ := rig.ctl.GetApp(leader.App)
	if len(rig.marked()) != 0 || now.ID != "id-"+copyApp || rig.ctl.runningRelease(now.ID) == "" || rig.ctl.runningRelease("id-"+leader.App) != "" {
		t.Fatalf("%+v; ops %v", now, rig.ops)
	}
}

// The old primary does not come back, for example because its host died. Then
// the copy can be all there is.
func TestUpgradeKeepsTheCopyWhenTheOldPrimaryIsNotBack(t *testing.T) {
	rig, leader := upgradeRig(t)
	opts := rig.h.upgradeOptions(postgres.ModeLogical, "")
	sw := opts.Switch
	opts.Switch = func(fol, leader *postgres.Instance) error {
		rig.node(leader.App).killed = true
		rig.onRestart = func(app string, _ *ct.Release) {
			if app == leader.App {
				rig.node(app).up = false
				rig.records.Forget(app)
			}
		}
		return sw(fol, leader)
	}
	copyApp, _, err := rig.runUpgrade(leader, opts)
	if err == nil || !strings.Contains(err.Error(), "the old primary is not back") {
		t.Fatalf("err %v", err)
	}
	if _, err := rig.ctl.GetApp(copyApp); err != nil || !rig.node(copyApp).up {
		t.Fatalf("the copy is gone: %v", err)
	}
}

// A primary on an older image does not record its stop. It gets the current
// image first.
func TestSwitchRestartsAPrimaryWithoutRecords(t *testing.T) {
	rig, leader, fol := newPromoteRig(t, false)
	rel := rig.ctl.releases[rig.ctl.current[leader.App]]
	rel.ArtifactIDs = []string{oldImage}
	rel.Env["ENGINE_VERSION"] = "16.9"
	rig.records.Forget(leader.App)
	if _, err := rig.h.promoteFollower(fol.ID, promoteOptions{}); err != nil {
		t.Fatalf("%v; ops %v", err, rig.ops)
	}
	if n := len(rig.opsWith("open " + leader.App)); n != 1 {
		t.Fatalf("the old primary restarted %d times; ops %v", n, rig.ops)
	}
	if got := rig.ctl.currentRelease(t, leader.App); got.ArtifactIDs[0] != rig.h.imageID || got.Env["FLYNN_POSTGRES_ROLE"] != "deposed" {
		t.Fatalf("%v %v", got.ArtifactIDs, got.Env)
	}
	// It runs the PostgreSQL of the current image now (DATA-42).
	if got := rig.ctl.currentRelease(t, leader.App).Env["ENGINE_VERSION"]; got != postgres.EngineVersion() {
		t.Fatalf("the release says it runs %s", got)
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

const firstName = "postgresql-first-00001"

// afterFailover is a leader that serves the name of a primary before it, and shop-a uses that.
func (r *promoteRig) afterFailover(leader *postgres.Instance) {
	leader.ServiceAlias = firstName
	r.store.Refresh(leader)
	r.ctl.releases[r.ctl.current[leader.App]].Env[postgres.EnvServiceAlias] = firstName
	url := "postgres://u:p@leader." + firstName + ".discoverd:5432/db"
	r.ctl.releases["rel-shop"].Env["DATABASE_URL"] = url
	r.ctl.resources[0].Env["DATABASE_URL"] = url
}

// DATA-165: the apps moved to the name of the primary itself, which the next failover does not
// hand on, and moved back after it.
func (r *promoteRig) appStaysOnFirstName(name string) {
	r.t.Helper()
	for what, got := range map[string]string{"app": r.ctl.currentRelease(r.t, "shop-a").Env["DATABASE_URL"], "resource": r.ctl.resources[0].Env["DATABASE_URL"]} {
		if !strings.Contains(got, "@leader."+firstName+".discoverd:") {
			r.t.Errorf("%s: the %s is on %s", name, what, got)
		}
	}
	if d := r.opsWith("deploy shop-a"); len(d) != 0 {
		r.t.Errorf("%s: %v, but nothing changed for the app", name, d)
	}
}

// S6: apps and followers dial the name of the primary before a failover.
func TestUpgradeKeepsTheServiceAlias(t *testing.T) {
	rig, leader := upgradeRig(t)
	const alias = firstName
	rig.afterFailover(leader)
	_ = rig.store.SetReplicaPending(leader.ID, true)
	if _, _, err := rig.runUpgrade(leader, rig.h.upgradeOptions(postgres.ModeLogical, "")); err != nil {
		t.Fatal(err)
	}
	rig.appStaysOnFirstName("an upgrade")
	if got := rig.ctl.currentRelease(t, leader.App).Env[postgres.EnvServiceAlias]; got != alias {
		t.Fatalf("release alias %q", got)
	}
	if got := mustGet(t, rig.store, leader.App); got.ServiceAlias != alias {
		t.Fatalf("store alias %q", got.ServiceAlias)
	}
	// The other API process learns only from the release that a replica is due.
	if env := rig.ctl.currentRelease(t, leader.App).Env; env["FLYNN_POSTGRES_REPLICA_PENDING"] != "true" {
		t.Fatal("the new primary forgot that it waits for a replica")
	}
}

// S7: the other API process still had the CA from before the upgrade, so it
// could not connect to the new primary.
func TestOtherProcessTakesTheCAOfAnUpgrade(t *testing.T) {
	rig, leader := upgradeRig(t)
	other := rig.otherProcess()
	before := *leader
	before.TLSCA = "old CA"
	other.store.Adopt(&before)
	opts := rig.h.upgradeOptions(postgres.ModeLogical, "")
	sw := opts.Switch
	opts.Switch = func(fol, leader *postgres.Instance) error {
		env := rig.ctl.releases[rig.ctl.current[fol.App]].Env
		env[postgres.EnvTLSCACert], env[postgres.EnvTLSServerCert], env[postgres.EnvTLSServerKey] = "copy CA", "cert", "key"
		return sw(fol, leader)
	}
	rig.onRestart = func(string, *ct.Release) { other.adoptFailoverTargets(rig.ctl) }
	if _, _, err := rig.runUpgrade(leader, opts); err != nil {
		t.Fatal(err)
	}
	other.adoptFailoverTargets(rig.ctl)
	want := strings.TrimSpace(rig.ctl.currentRelease(t, leader.App).Env[postgres.EnvTLSCACert])
	if got := mustGet(t, other.store, leader.App).TLSCA; got != want || got == "copy CA" {
		t.Fatalf("CA %.40q, want %.40q", got, want)
	}
	if got := mustGet(t, rig.store, leader.App).TLSCA; strings.TrimSpace(got) != want {
		t.Fatalf("own CA %.40q", got)
	}
}

// NEW-91: an image refresh gave the copy a CA, and another one with its new name.
// Follows on the new primary then failed with "certificate verify failed" in both
// processes: one had the first CA of the copy, the other one that of the old
// primary. Neither may depend on a tick of the watch.
func TestFollowAfterAnUpgradeVerifiesTheNewCertificate(t *testing.T) {
	rig, leader := upgradeRig(t)
	other := rig.otherProcess()
	before := *leader
	before.TLSCA = "CA of the old primary"
	other.store.Adopt(&before)
	opts := rig.h.upgradeOptions(postgres.ModeLogical, "")
	sw := opts.Switch
	opts.Switch = func(fol, leader *postgres.Instance) error {
		env := rig.ctl.releases[rig.ctl.current[fol.App]].Env
		env[postgres.EnvTLSCACert], env[postgres.EnvTLSServerCert], env[postgres.EnvTLSServerKey] = "CA of the copy", "cert", "key"
		return sw(fol, leader)
	}
	if _, _, err := rig.runUpgrade(leader, opts); err != nil {
		t.Fatal(err)
	}
	want := strings.TrimSpace(rig.ctl.currentRelease(t, leader.App).Env[postgres.EnvTLSCACert])
	if !strings.HasPrefix(want, "-----BEGIN CERTIFICATE") {
		t.Fatalf("setup: the new primary has the CA %q", want)
	}
	sql := runSQL
	t.Cleanup(func() { readerDrops.Wait(); runSQL = sql })
	for name, h := range map[string]*handler{"the process of the upgrade": rig.h, "the other process": other} {
		var mu sync.Mutex
		var used []string
		runSQL = func(connURL, query string) (string, error) {
			if u, err := url.Parse(connURL); err == nil && u.Hostname() == "leader."+leader.App+".discoverd" {
				ca, _ := os.ReadFile(u.Query().Get("sslrootcert"))
				mu.Lock()
				defer mu.Unlock()
				used = append(used, strings.TrimSpace(string(ca)))
			}
			return "", errors.New("stop here")
		}
		call(h, http.MethodPost, "/databases", `{"app":"shop-a","follow":"`+leader.App+`"}`)
		readerDrops.Wait() // the failed follow removes its login in the background
		if len(used) == 0 || used[0] != want {
			t.Errorf("%s verifies the new primary with %.60q", name, used)
		}
	}
}

// The copy gets another certificate with its new name. Its check for writes has to
// verify that one, on a copy that has no record of its start.
func TestUpgradeChecksTheNewCertificateOfTheCopy(t *testing.T) {
	rig, leader := upgradeRig(t)
	opts := rig.h.upgradeOptions(postgres.ModeLogical, "")
	sw := opts.Switch
	opts.Switch = func(fol, leader *postgres.Instance) error {
		env := rig.ctl.releases[rig.ctl.current[fol.App]].Env
		env[postgres.EnvTLSCACert], env[postgres.EnvTLSServerCert], env[postgres.EnvTLSServerKey] = "CA of the copy", "cert", "key"
		rig.change(fol.App, func(rec *postgres.InstanceRecord) { *rec = postgres.InstanceRecord{} })
		return sw(fol, leader)
	}
	var mu sync.Mutex
	var used []string
	sql := runSQL
	runSQL = func(connURL, query string) (string, error) {
		if u, err := url.Parse(connURL); err == nil && query == sqlWriteProbe {
			ca, _ := os.ReadFile(u.Query().Get("sslrootcert"))
			mu.Lock()
			used = append(used, strings.TrimSpace(string(ca)))
			mu.Unlock()
		}
		return sql(connURL, query)
	}
	if _, _, err := rig.runUpgrade(leader, opts); err != nil {
		t.Fatal(err)
	}
	want := strings.TrimSpace(rig.ctl.currentRelease(t, leader.App).Env[postgres.EnvTLSCACert])
	mu.Lock()
	defer mu.Unlock()
	if len(used) == 0 || used[0] != want {
		t.Errorf("verified with %.60q, want %.60q", used, want)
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
