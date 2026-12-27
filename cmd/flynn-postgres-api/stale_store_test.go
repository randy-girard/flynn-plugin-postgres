package main

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/randy-girard/flynn-plugin-postgres"
	ct "github.com/randy-girard/flynn/controller/types"
)

// DATA-55: web runs two API processes, each with its own store. What one does
// to an instance must be seen by the next request on the other one.

// process is a second API process that has already served the leader and the
// follower.
func (r *loginRig) process(t *testing.T) *handler {
	t.Helper()
	s := postgres.NewStore()
	s.LoadMissing = func(ref string) *postgres.Instance { return loadLivePostgres(r.ctl, ref) }
	s.TenantOwns = func(*postgres.Instance, string) bool { return true }
	h := newHandler(s)
	h.client, h.imageID, h.availability, h.hostFits = r.h.client, r.h.imageID, r.h.availability, r.h.hostFits
	h.backupResources = r.h.backupResources
	r.connect(h, "10.0.0.2:3000")
	for _, inst := range []*postgres.Instance{r.leader, r.fol} {
		got, err := s.Get(inst.App)
		if err != nil {
			t.Fatal(err)
		}
		s.Adopt(got)
	}
	return h
}

func call(h *handler, method, path, body string) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(method, path, strings.NewReader(body)))
	return rec
}

func getInfo(t *testing.T, h *handler, id string) postgres.Info {
	t.Helper()
	rec := call(h, http.MethodGet, "/databases/"+id, "")
	if rec.Code != 200 {
		t.Fatalf("info %d %s", rec.Code, rec.Body.String())
	}
	var info postgres.Info
	if err := json.Unmarshal(rec.Body.Bytes(), &info); err != nil {
		t.Fatal(err)
	}
	return info
}

func TestInfoReadsRoleFromRelease(t *testing.T) {
	for _, tc := range []struct {
		name, action string
		auto         bool
		leaderRole   postgres.Role
	}{
		{"promote", "promote", false, postgres.RoleDeposed},
		{"promote keeps the name", "promote", true, postgres.RoleDeposed},
		{"unfollow", "unfollow", false, postgres.RolePrimary},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newLoginRig(t, tc.auto)
			r.ctl.listApps = true
			b := r.process(t)
			if rec := r.post("/databases/"+r.fol.ID+"/"+tc.action, "{}"); rec.Code != 200 {
				t.Fatalf("%s %d %s", tc.action, rec.Code, rec.Body.String())
			}
			info := getInfo(t, b, r.fol.App)
			if info.Role != postgres.RolePrimary || info.ReadOnly || info.LeaderID != "" || info.Follows != "" || info.AutoFailover {
				t.Fatalf("the other process says role %s, read-only %v, leader %q, auto-failover %v", info.Role, info.ReadOnly, info.LeaderID, info.AutoFailover)
			}
			if info.ID != r.fol.ID {
				t.Fatalf("id %s, want %s", info.ID, r.fol.ID)
			}
			info = getInfo(t, b, r.leader.App)
			if info.Role != tc.leaderRole || len(info.Followers) != 0 {
				t.Fatalf("the other process says the former leader is %s with followers %v", info.Role, info.Followers)
			}
			// The process that did it keeps its own, more exact word.
			want := postgres.RolePrimary
			if tc.action == "unfollow" {
				want = postgres.RoleStandalone
			}
			if info := getInfo(t, r.h, r.fol.ID); info.Role != want {
				t.Fatalf("the process that ran it says %s", info.Role)
			}
		})
	}
}

// A follower that the other process made is a follower, and one that it
// deleted is not.
func TestInfoListsTheFollowersThatExist(t *testing.T) {
	r := newLoginRig(t, false)
	r.ctl.listApps = true
	b := r.process(t)
	made, _, err := r.store.Provision(postgres.ProvisionRequest{App: "shop-a", Follow: r.leader.App})
	if err != nil {
		t.Fatal(err)
	}
	r.ctl.addApp(made.App, map[string]string{"FLYNN_POSTGRES": made.App, "FLYNN_POSTGRES_ROLE": "follower", "FLYNN_POSTGRES_LEADER": r.leader.App, postgres.ResourceIDEnv: made.ID})
	if _, err := r.ctl.DeleteApp(r.fol.App); err != nil {
		t.Fatal(err)
	}
	if got := getInfo(t, b, r.leader.App).Followers; len(got) != 1 || got[0] != made.ID {
		t.Fatalf("followers %v, want %s", got, made.ID)
	}
	if rec := call(b, http.MethodGet, "/databases/"+r.fol.App, ""); rec.Code == 200 {
		t.Fatal("info still describes a deleted instance")
	}
}

func TestFollowOfPromotedInstanceOnStaleProcess(t *testing.T) {
	for _, action := range []string{"promote", "unfollow"} {
		t.Run(action, func(t *testing.T) {
			r := newLoginRig(t, false)
			r.ctl.listApps = true
			b := r.process(t)
			if rec := r.post("/databases/"+r.fol.ID+"/"+action, "{}"); rec.Code != 200 {
				t.Fatalf("%s %d %s", action, rec.Code, rec.Body.String())
			}
			// The controller provisions through either process.
			rec := call(b, http.MethodPost, "/databases", `{"app":"shop-a","follow":"`+r.fol.App+`"}`)
			if rec.Code != 200 {
				t.Fatalf("follow of the new primary %d %s", rec.Code, rec.Body.String())
			}
			var res struct{ ID string }
			if err := json.Unmarshal(rec.Body.Bytes(), &res); err != nil {
				t.Fatal(err)
			}
			nf, err := b.store.Get(res.ID)
			if err != nil {
				t.Fatal(err)
			}
			// It copies the new primary with the login that this one has now.
			user, pass, host := urlParts(t, r.ctl.currentRelease(t, nf.App).Env["FLYNN_POSTGRES_PRIMARY_URL"])
			if host != r.fol.ServiceHost || r.passwords[r.fol.App][user] != pass {
				t.Fatalf("the new follower cannot log in to %s", host)
			}
		})
	}
}

// Auto-failover allows one follower. One that the other process deleted does
// not count, and one that it made does.
func TestFollowCountsTheAutoFailoverFollowersThatExist(t *testing.T) {
	body := func(r *loginRig) string {
		return `{"app":"shop-a","follow":"` + r.leader.App + `","auto_failover":true}`
	}
	t.Run("deleted", func(t *testing.T) {
		r := newLoginRig(t, true)
		r.ctl.listApps = true
		b := r.process(t)
		if _, err := r.ctl.DeleteApp(r.fol.App); err != nil {
			t.Fatal(err)
		}
		if rec := call(b, http.MethodPost, "/databases", body(r)); rec.Code != 200 {
			t.Fatalf("follow %d %s", rec.Code, rec.Body.String())
		}
	})
	t.Run("made", func(t *testing.T) {
		r := newLoginRig(t, true)
		r.ctl.listApps = true
		b := r.process(t)
		b.store.Forget(r.fol.ID)
		if rec := call(b, http.MethodPost, "/databases", body(r)); rec.Code == 200 {
			t.Fatal("made a second auto-failover follower")
		}
	})
}

func TestDeprovisionIgnoresDeletedFollowerOnStaleProcess(t *testing.T) {
	r := newLoginRig(t, false)
	r.ctl.listApps = true
	r.h.backupResources = r.ctl.ResourceListAll
	t.Setenv("CONTROLLER_URL", "http://127.0.0.1:1") // Without a look-up of its name.
	b := r.process(t)
	// The controller deletes an app in the background: it is still listed.
	r.ctl.slowDelete = true
	if rec := call(r.h, http.MethodDelete, "/databases?id="+r.fol.ID, ""); rec.Code != 200 {
		t.Fatalf("delete the follower %d %s", rec.Code, rec.Body.String())
	}
	if rec := call(b, http.MethodDelete, "/databases?id="+r.leader.ID, ""); rec.Code != 200 {
		t.Fatalf("the deleted follower still blocks its leader: %d %s", rec.Code, rec.Body.String())
	}
}

// The controller's client waits for the teardown of an app, up to a minute.
func TestDeprovisionDoesNotWaitForAppDeletion(t *testing.T) {
	r := newLoginRig(t, false)
	r.ctl.listApps = true
	r.h.backupResources = r.ctl.ResourceListAll
	t.Setenv("CONTROLLER_URL", "http://127.0.0.1:1") // Without a look-up of its name.
	gone := make(chan struct{})
	r.ctl.onDeleteApp = func(string) { <-gone }
	defer close(gone)
	done := make(chan int, 1)
	go func() { done <- call(r.h, http.MethodDelete, "/databases?id="+r.fol.ID, "").Code }()
	select {
	case code := <-done:
		if code != 200 {
			t.Fatalf("delete %d", code)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("addons:destroy waits until the app is gone")
	}
}

// The store of the other process still says follower, and a follower may
// always be deleted.
func TestDeprovisionKeepsAPromotedPrimaryWithFollowersOnStaleProcess(t *testing.T) {
	r := newLoginRig(t, false)
	r.ctl.listApps = true
	b := r.process(t)
	if rec := r.post("/databases/"+r.fol.ID+"/promote", "{}"); rec.Code != 200 {
		t.Fatalf("promote %d %s", rec.Code, rec.Body.String())
	}
	if rec := call(r.h, http.MethodPost, "/databases", `{"app":"shop-a","follow":"`+r.fol.App+`"}`); rec.Code != 200 {
		t.Fatalf("follow %d %s", rec.Code, rec.Body.String())
	}
	rec := call(b, http.MethodDelete, "/databases?id="+r.fol.ID, "")
	if rec.Code == 200 || !strings.Contains(rec.Body.String(), "followers") {
		t.Fatalf("deleted a primary that has a follower: %d %s", rec.Code, rec.Body.String())
	}
	if n := r.opsWith("delete " + r.fol.App); len(n) != 0 {
		t.Fatalf("deleted the primary's app: %v", n)
	}
}

// Without the controller nobody knows whether the instance has followers.
func TestDeprovisionWaitsForTheController(t *testing.T) {
	r := newLoginRig(t, false)
	r.ctl.listApps = true
	b := r.process(t)
	for name, fail := range map[string]func(error){
		"release": func(err error) { r.ctl.failGetRelease = err },
		"list":    func(err error) { r.ctl.failList = err },
	} {
		fail(errors.New("connection refused"))
		rec := call(b, http.MethodDelete, "/databases?id="+r.leader.ID, "")
		if rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("%s: %d %s, want a retryable 503", name, rec.Code, rec.Body.String())
		}
		fail(nil)
	}
	if n := r.opsWith("delete "); len(n) != 0 {
		t.Fatalf("deleted %v", n)
	}
}

// pg:promote of a copy that the other process unfollowed must not treat the
// former leader, which still runs, as retired.
func TestPromoteOfAnUnfollowedCopyOnStaleProcessLeavesTheLeader(t *testing.T) {
	r := newLoginRig(t, false)
	r.ctl.listApps = true
	b := r.process(t)
	if rec := r.post("/databases/"+r.fol.ID+"/unfollow", "{}"); rec.Code != 200 {
		t.Fatalf("unfollow %d %s", rec.Code, rec.Body.String())
	}
	lead := r.ctl.resource("res-leader").Env["DATABASE_URL"]
	if rec := call(b, http.MethodPost, "/databases/"+r.fol.App+"/promote", "{}"); rec.Code != 200 {
		t.Fatalf("promote %d %s", rec.Code, rec.Body.String())
	}
	if r.ctl.resource("res-leader").Env["DATABASE_URL"] != lead {
		t.Fatal("the running leader's apps were moved to the unfollowed copy")
	}
	if got, err := b.store.Get(r.leader.App); err != nil || got.Role != postgres.RolePrimary {
		t.Fatalf("the running leader is %v in the store", got)
	}
	r.h = b
	r.wantCopyLogin(t)
}

// The watch must not fail over to an instance that is no longer a follower,
// and it sees the change without a request.
func TestWatchSeesWhatTheOtherProcessDid(t *testing.T) {
	r := newLoginRig(t, true)
	r.ctl.listApps = true
	b := r.process(t)
	down := newFailoverDowntime()
	b.failoverTick(down, false)
	if len(b.store.AutoFailoverFollowers()) != 1 {
		t.Fatal("fixture: the second process does not know the follower")
	}
	if rec := r.post("/databases/"+r.fol.ID+"/unfollow", "{}"); rec.Code != 200 {
		t.Fatalf("unfollow %d %s", rec.Code, rec.Body.String())
	}
	b.failoverTick(down, false)
	if got := b.store.AutoFailoverFollowers(); len(got) != 0 {
		t.Fatalf("the watch would still promote %s", got[0].App)
	}
	if _, err := r.ctl.DeleteApp(r.fol.App); err != nil {
		t.Fatal(err)
	}
	b.failoverTick(down, false)
	for _, inst := range b.store.All() {
		if inst.App == r.fol.App {
			t.Fatal("the watch keeps a deleted instance")
		}
	}
}

// While this process changes an instance, its store runs ahead of the release
// or behind it on purpose.
func TestRequestsDuringASwitchDoNotChangeTheStore(t *testing.T) {
	r := newLoginRig(t, false)
	r.ctl.listApps = true
	seen := 0
	r.onRestart = func(app string, _ *ct.Release) {
		if app != r.fol.App {
			return
		}
		seen++
		// The release says primary already, the server is not verified.
		if info := getInfo(t, r.h, r.fol.App); info.Role != postgres.RoleFollower {
			t.Errorf("info changed the role to %s in the middle of a promote", info.Role)
		}
		if info := getInfo(t, r.h, r.leader.App); info.Role != postgres.RolePrimary {
			t.Errorf("info changed the leader to %s in the middle of a promote", info.Role)
		}
	}
	if rec := r.post("/databases/"+r.fol.ID+"/promote", "{}"); rec.Code != 200 {
		t.Fatalf("promote %d %s", rec.Code, rec.Body.String())
	}
	if seen == 0 {
		t.Fatal("fixture: the follower was not restarted")
	}
	if got, _ := r.store.Get(r.leader.ID); got.Role != postgres.RoleDeposed {
		t.Fatalf("leader %s", got.Role)
	}
}

// A follower has no app until its login is on the leader.
func TestRequestsKeepAFollowerThatIsStarting(t *testing.T) {
	r := newLoginRig(t, false)
	r.ctl.listApps = true
	r.ctl.onCreateApp = func(app *ct.App) {
		if got := getInfo(t, r.h, r.leader.App).Followers; len(got) != 2 {
			t.Errorf("info dropped the follower that is starting: %v", got)
		}
		r.h.adoptFailoverTargets(r.ctl)
		if _, err := r.store.Get(app.Name); err != nil {
			t.Error("the watch dropped the follower that is starting")
		}
		if rec := call(r.h, http.MethodDelete, "/databases?id="+r.leader.ID, ""); rec.Code == 200 {
			t.Error("deleted a leader while a follower of it starts")
		}
	}
	if rec := call(r.h, http.MethodPost, "/databases", `{"app":"shop-a","follow":"`+r.leader.App+`"}`); rec.Code != 200 {
		t.Fatalf("follow %d %s", rec.Code, rec.Body.String())
	}
}

// A release never changes, so the list of followers costs one app list and the
// releases that are new.
func TestFollowerListReadsAReleaseOnce(t *testing.T) {
	r := newLoginRig(t, false)
	r.ctl.listApps = true
	for i := range 20 {
		name := "postgresql-many-" + string(rune('0'+i/10)) + string(rune('0'+i%10)) + "000"
		r.ctl.addApp(name, map[string]string{"FLYNN_POSTGRES": name, "FLYNN_POSTGRES_ROLE": "primary", "POSTGRES_USER": "app_x"})
	}
	getInfo(t, r.h, r.leader.App)
	before := r.ctl.releaseReads.Load()
	getInfo(t, r.h, r.leader.App)
	if n := r.ctl.releaseReads.Load() - before; n > 4 {
		t.Fatalf("a second pg:info read %d releases", n)
	}
}

// Until its replacement has its place a follower stays the auto-failover
// follower. The image refresh and the watch may both want to replace it.
func TestRequestsDuringAReplacementDoNotChangeTheStore(t *testing.T) {
	rig, ctl, leader, fol := brokenFollowerRig(t)
	ctl.failDeploy = nil
	next, seen := rig.onRestart, 0
	rig.onRestart = func(app string, rel *ct.Release) {
		next(app, rel)
		if seen++; seen > 1 {
			return
		}
		if !getInfo(t, rig.h, fol.App).AutoFailover {
			t.Error("the follower that is being replaced is no failover target any more")
		}
		if err := rig.h.recreateFollower(nil, fol, leader); err != nil {
			t.Error(err)
		}
	}
	if err := rig.h.recreateFollower(nil, fol, leader); err != nil {
		t.Fatal(err)
	}
	if len(ctl.created) != 1 {
		t.Fatalf("created %v, want one replacement", ctl.created)
	}
	if got := rig.store.AutoFailoverFollowers(); len(got) != 1 || got[0].App != ctl.created[0] {
		t.Fatalf("auto-failover followers %v", got)
	}
}
