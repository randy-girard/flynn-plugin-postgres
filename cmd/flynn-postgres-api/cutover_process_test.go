package main

import (
	"errors"
	"sort"
	"strings"
	"testing"
	"time"

	postgres "github.com/randy-girard/flynn-plugin-postgres"
	ct "github.com/randy-girard/flynn/controller/types"
)

// Each API process has its own store, and a restart empties it. What another
// process did, or this one before a restart, is only in the releases.

const gonePostgres = "postgresql-gone-22222"

var errCtl = errors.New("controller did not answer")

// flakyCtl lists the instance apps, or fails to, and fails the release reads
// of one app.
type flakyCtl struct {
	*promoteCtl
	list    bool
	release string
}

func (c *flakyCtl) AppList() ([]*ct.App, error) {
	if c.list {
		return nil, errCtl
	}
	c.promoteCtl.listApps = true
	apps, err := c.promoteCtl.AppList()
	// The decoys first.
	sort.Slice(apps, func(i, j int) bool {
		return strings.Contains(apps[i].Name, "decoy") && !strings.Contains(apps[j].Name, "decoy")
	})
	return apps, err
}

func (c *flakyCtl) GetAppRelease(app string) (*ct.Release, error) {
	if app == c.release {
		return nil, errCtl
	}
	return c.promoteCtl.GetAppRelease(app)
}

// procRig is a primary and its follower, with an app on the instance named on.
type procRig struct {
	*promoteRig
	flaky       *flakyCtl
	leader, fol *postgres.Instance
	url         string
}

func newProcRig(t *testing.T, on string, autoFailover bool) *procRig {
	t.Helper()
	rig, leader, fol := newPromoteRig(t, autoFailover)
	r := &procRig{promoteRig: rig, flaky: &flakyCtl{promoteCtl: rig.ctl}, leader: leader, fol: fol}
	rig.h.client = r.flaky
	if on == "" {
		on = leader.App
	} else {
		r.stamp(t, leader.App, map[string]string{postgres.EnvServiceAlias: on})
	}
	r.url = strings.ReplaceAll(leader.ConnectionURL(), leader.App, on)
	rig.ctl.addApp("shop", map[string]string{"DATABASE_URL": r.url})
	rig.ctl.resources = []*ct.Resource{{ID: "res-1", ExternalID: "/clusters/1", Apps: []string{"shop"}, Env: map[string]string{"DATABASE_URL": r.url, "FLYNN_POSTGRES": on}}}
	return r
}

// stamp changes the env of app's current release.
func (r *procRig) stamp(t *testing.T, app string, env map[string]string) {
	t.Helper()
	next := cloneEnv(r.ctl.currentRelease(t, app).Env)
	for k, v := range env {
		next[k] = v
	}
	r.ctl.addApp(app, next)
}

// decoys adds the apps the search for a retired primary must pass over: one
// retired by another primary, a follower of the promoted one, and an app that
// is no instance.
func (r *procRig) decoys() {
	for name, env := range map[string]map[string]string{
		"postgresql-decoy-44444": {"FLYNN_POSTGRES_ROLE": "deposed", "FLYNN_POSTGRES_LEADER": "postgresql-other-55555"},
		"postgresql-decoy-66666": {"FLYNN_POSTGRES_ROLE": "follower", "FLYNN_POSTGRES_LEADER": r.fol.App},
		"blog-decoy":             {"FLYNN_POSTGRES_ROLE": "deposed", "FLYNN_POSTGRES_LEADER": r.fol.App},
	} {
		env["FLYNN_POSTGRES"] = name
		r.ctl.addApp(name, env)
	}
}

// otherProcess gives the API the store of a process that knows only insts.
func (r *procRig) otherProcess(insts ...*postgres.Instance) {
	r.h.store = postgres.NewStore()
	for _, inst := range insts {
		cp := *inst
		r.h.store.Adopt(&cp)
	}
}

func (r *procRig) appURL(t *testing.T) string {
	t.Helper()
	return r.ctl.currentRelease(t, "shop").Env["DATABASE_URL"]
}

func (r *procRig) promote() (int, string) {
	rec := r.post("/databases/"+r.fol.App+"/promote", "{}")
	return rec.Code, rec.Body.String()
}

// The deploy of an app fails after the promote, which then says to run it
// again. The second run finishes the move in whichever process it lands.
func TestPromoteAgainFinishesTheMoveInAnyProcess(t *testing.T) {
	for _, served := range []string{"", gonePostgres} {
		for _, where := range []string{"same process", "other process", "after a restart", "other process, follower of another"} {
			t.Run(where+" "+served, func(t *testing.T) {
				r := newProcRig(t, served, false)
				r.decoys()
				before, folBefore := *r.leader, *r.fol
				r.ctl.failDeploy = map[string]error{"shop": errors.New("deploy timed out")}
				if code, body := r.promote(); code == 200 || !strings.Contains(body, "again to finish") {
					t.Fatalf("first promote %d %s", code, body)
				}
				switch where {
				case "other process":
					r.otherProcess(&before, &folBefore)
				case "other process, follower of another":
					// It missed an earlier switch too.
					folBefore.LeaderID = "postgresql-older-33333"
					r.otherProcess(&postgres.Instance{ID: "older", App: "postgresql-older-33333", Role: postgres.RolePrimary}, &folBefore)
				case "after a restart":
					r.otherProcess(postgres.InstanceFromEnv(r.fol.App, r.fol.App, r.ctl.currentRelease(t, r.fol.App).Env))
				}
				// The app cannot be moved without the releases.
				if where != "same process" {
					r.flaky.list = true
					if code, body := r.promote(); code == 200 {
						t.Errorf("answered 200 without knowing which primary it replaced: %s", body)
					}
					r.flaky.list = false
				}
				r.ctl.failDeploy = nil
				code, body := r.promote()
				if code != 200 || !strings.Contains(r.appURL(t), "@"+r.fol.ServiceHost+":") {
					t.Fatalf("second promote %d %s; the app is on %s", code, body, r.appURL(t))
				}
				got := storeGet(t, r.h.store, r.fol.App)
				if got.Role != postgres.RolePrimary {
					t.Errorf("the store has the promoted instance as %s", got.Role)
				}
				if old := storeGet(t, r.h.store, r.leader.App); old.Role != postgres.RoleDeposed || old.LeaderID != got.ID {
					t.Errorf("the store has the old primary as %s of %s", old.Role, old.LeaderID)
				}
			})
		}
	}
}

// Another process promoted an auto-failover follower, which then serves the
// name the old primary had taken over. No app moves, and this process learns
// the name.
func TestPromoteAgainOfAFailoverFollower(t *testing.T) {
	r := newProcRig(t, gonePostgres, true)
	before, folBefore := *r.leader, *r.fol
	if code, body := r.promote(); code != 200 {
		t.Fatalf("first promote %d %s", code, body)
	}
	r.otherProcess(&before, &folBefore)
	for i := 0; i < 2; i++ {
		if code, body := r.promote(); code != 200 {
			t.Fatalf("promote %d %s", code, body)
		}
		if got := storeGet(t, r.h.store, r.fol.App); got.Role != postgres.RolePrimary || got.StableService() != gonePostgres {
			t.Fatalf("the store has %s serving %s", got.Role, got.StableService())
		}
	}
	if got := r.appURL(t); got != r.url {
		t.Fatalf("the app moved to %s", got)
	}
}

// Another process made the follower a standalone copy. Its old primary still
// serves its apps.
func TestPromoteOfAnUnfollowedInstanceMovesNothing(t *testing.T) {
	r := newProcRig(t, "", false)
	before, folBefore := *r.leader, *r.fol
	if rec := r.post("/databases/"+r.fol.ID+"/unfollow", "{}"); rec.Code != 200 {
		t.Fatalf("unfollow %d %s", rec.Code, rec.Body.String())
	}
	r.otherProcess(&before, &folBefore)
	code, body := r.promote()
	if got := r.appURL(t); code != 200 || got != r.url {
		t.Fatalf("promote %d %s; the app of the live primary is on %s", code, body, got)
	}
	for _, inst := range []*postgres.Instance{r.leader, r.fol} {
		if got := storeGet(t, r.h.store, inst.App); got.Role != postgres.RolePrimary {
			t.Errorf("the store has %s as %s", got.App, got.Role)
		}
	}
}

// This process knows an earlier state: another one has replaced its primary
// since.
func TestPromoteWhenThePrimaryWasReplaced(t *testing.T) {
	r := newProcRig(t, "", false)
	r.stamp(t, r.leader.App, map[string]string{"FLYNN_POSTGRES_ROLE": "deposed", "FLYNN_POSTGRES_LEADER": "postgresql-next-33333"})
	r.ops = nil
	code, body := r.promote()
	if code == 200 || !strings.Contains(body, "nothing was changed") || r.appURL(t) != r.url {
		t.Errorf("promote %d %s; the app is on %s", code, body, r.appURL(t))
	}
	if got := r.opsWith("scale "); len(got) != 0 {
		t.Errorf("a job was touched: %v", got)
	}
}

// A promote stops and marks the old primary before it restarts the follower.
// When its process dies in between, the next promote goes on from there.
func TestPromoteGoesOnAfterItsProcessDied(t *testing.T) {
	r := newProcRig(t, "", false)
	r.stamp(t, r.leader.App, map[string]string{"FLYNN_POSTGRES_ROLE": "deposed", "FLYNN_POSTGRES_LEADER": r.fol.App})
	if code, body := r.promote(); code != 200 || !strings.Contains(r.appURL(t), "@"+r.fol.ServiceHost+":") {
		t.Fatalf("promote %d %s; the app is on %s", code, body, r.appURL(t))
	}
}

// A replacement that already has the name its primary serves gets none of its
// apps either.
func TestReplacementUnderTheServedName(t *testing.T) {
	r := newProcRig(t, gonePostgres, false)
	old := &postgres.Instance{ID: "a", App: gonePostgres + "-retired1", Role: postgres.RoleFollower, LeaderID: r.leader.ID}
	nf := &postgres.Instance{ID: "n", App: gonePostgres, Role: postgres.RoleFollower, LeaderID: r.leader.ID}
	if err := r.h.cutoverAttachedApps(old, nf); err != nil {
		t.Fatal(err)
	}
	if got := r.ctl.resources[0].Env; got["DATABASE_URL"] != r.url || got["FLYNN_POSTGRES_ROLE"] != "" {
		t.Errorf("the primary's resource changed: %v", got)
	}
}

// upgradeEnds waits until an upgrade is over, so that nothing of it runs on
// in the next test.
func upgradeEnds(t *testing.T, store *postgres.Store, id string) {
	t.Helper()
	for end := time.Now().Add(10 * time.Second); ; time.Sleep(time.Millisecond) {
		task, err := store.GetTask(id)
		if err != nil {
			t.Fatal(err)
		}
		if task.Status == postgres.TaskFailed || task.Status == postgres.TaskDone {
			return
		}
		if time.Now().After(end) {
			t.Fatalf("the upgrade is still %s", task.Status)
		}
	}
}

// The next process to fail over must hand on the name the apps use.
func TestTheServedNameIsLearned(t *testing.T) {
	for _, via := range []string{"watch", "upgrade"} {
		r := newProcRig(t, gonePostgres, true)
		if via == "watch" {
			r.h.adoptFailoverTargets(r.flaky)
		} else {
			// Its time is over at once.
			task, err := r.h.startUpgrade(r.leader.ID, postgres.UpgradeOptions{Timeout: time.Nanosecond})
			if err != nil {
				t.Fatal(err)
			}
			upgradeEnds(t, r.h.store, task.ID)
		}
		if got := storeGet(t, r.h.store, r.leader.App).StableService(); got != gonePostgres {
			t.Errorf("%s: the primary serves %s", via, got)
		}
	}
}

// The watch learns names from primaries only, and neither an upgrade nor a
// promote starts without the primary's release.
func TestServedNameNeedsAPrimaryRelease(t *testing.T) {
	r := newProcRig(t, gonePostgres, false)
	r.stamp(t, r.leader.App, map[string]string{"FLYNN_POSTGRES_ROLE": "deposed"})
	r.h.adoptFailoverTargets(r.flaky)
	if got := storeGet(t, r.h.store, r.leader.App); got.StableService() != got.App {
		t.Errorf("the watch says a deposed instance serves %s", got.StableService())
	}
	r.flaky.release = r.leader.App
	if _, err := r.h.startUpgrade(r.leader.ID, postgres.UpgradeOptions{}); !errors.Is(err, errCtl) {
		t.Errorf("upgrade without the release: %v", err)
	}
	if code, body := r.promote(); code == 200 || !strings.Contains(body, "nothing was changed") {
		t.Errorf("promote without the primary's release: %d %s", code, body)
	}
}

// A replacement must not get apps while the plugin cannot tell whose they
// are.
func TestReplacementNeedsItsPrimary(t *testing.T) {
	for _, tc := range []struct {
		name string
		prep func(t *testing.T, r *procRig)
	}{
		{"unknown", func(t *testing.T, r *procRig) { r.otherProcess() }},
		{"unreadable", func(t *testing.T, r *procRig) { r.flaky.release = r.leader.App }},
		{"no longer a primary", func(t *testing.T, r *procRig) {
			r.stamp(t, r.leader.App, map[string]string{"FLYNN_POSTGRES_ROLE": "deposed"})
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newProcRig(t, gonePostgres, false)
			tc.prep(t, r)
			old := &postgres.Instance{ID: "a", App: gonePostgres, Role: postgres.RoleFollower, LeaderID: r.leader.ID}
			nf := &postgres.Instance{ID: "n", App: "postgresql-next-33333", Role: postgres.RoleFollower, LeaderID: r.leader.ID}
			if err := r.h.cutoverAttachedApps(old, nf); err == nil {
				t.Error("no error")
			}
			if got := r.appURL(t); got != r.url {
				t.Errorf("the app moved to %s", got)
			}
		})
	}
}
