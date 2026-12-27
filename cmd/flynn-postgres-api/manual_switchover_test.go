package main

import (
	"encoding/json"
	"errors"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/randy-girard/flynn-plugin-postgres"
	ct "github.com/randy-girard/flynn/controller/types"
)

// NEW-51 / DATA-54: a manual promote is a switchover. The leader's apps
// move to the promoted host with the leader's login, the old primary is
// stopped and deposed (never a second writable primary), and the API
// result lists exactly the attachments the controller now has.

// withTenant adds the tenant app shop-a with DATABASE_URL on the leader and
// a follower attachment, and the two controller resource rows.
func withTenant(t *testing.T, rig *promoteRig, leader, fol *postgres.Instance) {
	t.Helper()
	leaderURL := leader.ConnectionURL()
	folURL := fol.ConnectionURL()
	if u, _ := url.Parse(folURL); u == nil || u.User.Username() == leader.AppUser {
		t.Fatalf("fixture: follower URL %q should use the follower's own login", folURL)
	}
	rig.ctl.addApp("shop-a", map[string]string{
		"DATABASE_URL":            leaderURL,
		"FLYNN_POSTGRES":          leader.App,
		"FLYNN_POSTGRES_ROSE_URL": folURL,
		"APP_SETTING":             "kept",
	})
	rig.ctl.resources = []*ct.Resource{
		{ID: "res-leader", ProviderID: "pg", ExternalID: leader.ID, Apps: []string{"shop-a"}, Env: map[string]string{
			"DATABASE_URL": leaderURL, "FLYNN_POSTGRES": leader.App, "FLYNN_POSTGRES_ROLE": "primary",
		}},
		{ID: "res-follower", ProviderID: "pg", ExternalID: fol.ID, Apps: []string{"shop-a"}, Env: map[string]string{
			"FLYNN_POSTGRES_ROSE_URL": folURL, "FLYNN_POSTGRES": fol.App, "FLYNN_POSTGRES_ROLE": "follower", "FLYNN_POSTGRES_LEADER": leader.App,
		}},
	}
}

func urlParts(t *testing.T, raw string) (user, pass, host string) {
	t.Helper()
	u, err := url.Parse(raw)
	if err != nil || u.User == nil {
		t.Fatalf("bad URL %q: %v", raw, err)
	}
	p, _ := u.User.Password()
	return u.User.Username(), p, u.Hostname()
}

func TestManualPromoteIsASwitchover(t *testing.T) {
	rig, leader, fol := newPromoteRig(t, false)
	withTenant(t, rig, leader, fol)
	rec := rig.post("/databases/"+fol.ID+"/promote", "{}")
	if rec.Code != 200 {
		t.Fatalf("promote %d %s", rec.Code, rec.Body.String())
	}
	// The primary stops before the follower restarts writable, so no write
	// can land on it after the follower's catch-up point.
	fence := rig.index("scale " + leader.App)
	restart := rig.index("release " + fol.App + " role=primary")
	probe := rig.index("open " + fol.App)
	deploy := rig.index("deploy shop-a")
	if fence < 0 || restart < 0 || fence > restart {
		t.Fatalf("want the old primary stopped before the follower restarts; ops %v", rig.ops)
	}
	if probe < 0 || deploy < 0 || probe > deploy {
		t.Fatalf("want the promoted job verified before the tenant deploy; ops %v", rig.ops)
	}
	if rig.node(leader.App).up {
		t.Fatal("old primary still running: two writable primaries")
	}
	if lrel := rig.ctl.currentRelease(t, leader.App); lrel.Env["FLYNN_POSTGRES_ROLE"] != "deposed" {
		t.Fatalf("old primary release role %q, want deposed", lrel.Env["FLYNN_POSTGRES_ROLE"])
	}
	if got, _ := rig.store.Get(leader.ID); got.Role != postgres.RoleDeposed {
		t.Fatalf("store old primary role %s, want deposed", got.Role)
	}
	if rel := rig.ctl.currentRelease(t, fol.App); rel.Env[postgres.EnvServiceAlias] != "" {
		t.Fatalf("a switchover rewrites URLs, it does not claim the old name: %v", rel.Env)
	}

	// The tenant's running release now points at the promoted host with
	// the leader's login; its own settings are kept.
	tenant := rig.ctl.currentRelease(t, "shop-a")
	user, pass, host := urlParts(t, tenant.Env["DATABASE_URL"])
	if host != fol.ServiceHost || user != leader.AppUser || pass != leader.AppPassword {
		t.Fatalf("tenant DATABASE_URL %s@%s, want %s@%s", user, host, leader.AppUser, fol.ServiceHost)
	}
	if tenant.Env["APP_SETTING"] != "kept" {
		t.Fatalf("tenant env lost its own key: %v", tenant.Env)
	}
	// The follower's own attachment gets the writable login too (DATA-53).
	user, _, host = urlParts(t, tenant.Env["FLYNN_POSTGRES_ROSE_URL"])
	if host != fol.ServiceHost || user != leader.AppUser {
		t.Fatalf("tenant FLYNN_POSTGRES_ROSE_URL %s@%s, want the writable login on %s", user, host, fol.ServiceHost)
	}
	if strings.Contains(tenant.Env["DATABASE_URL"], leader.ServiceHost) {
		t.Fatalf("tenant still on the old primary: %s", tenant.Env["DATABASE_URL"])
	}
	// The controller rows say the same thing.
	r := rig.ctl.resource("res-leader")
	if _, _, host := urlParts(t, r.Env["DATABASE_URL"]); host != fol.ServiceHost || r.Env["FLYNN_POSTGRES"] != fol.App || r.Env["FLYNN_POSTGRES_ROLE"] != "primary" {
		t.Fatalf("leader resource row %v", r.Env)
	}

	// The result lists what was moved, and only that.
	var res struct {
		Rewritten []struct {
			App string
			Env map[string]string
		}
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &res); err != nil {
		t.Fatal(err)
	}
	if len(res.Rewritten) == 0 {
		t.Fatalf("result lists no rewritten attachment: %s", rec.Body.String())
	}
	for _, a := range res.Rewritten {
		if a.App != "shop-a" {
			t.Fatalf("rewritten app %q", a.App)
		}
		for k, v := range a.Env {
			if v != tenant.Env[k] {
				t.Fatalf("result says %s=%s, controller has %s", k, v, tenant.Env[k])
			}
		}
	}
}

// DATA-103: a resource offers more keys than an app has, for example DATABASE_URL to an app that
// has another database there. The result lists what changed in the release of the app, once.
func TestAPromoteListsTheKeysThatChanged(t *testing.T) {
	rig, leader, fol := newPromoteRig(t, false)
	withTenant(t, rig, leader, fol)
	const other = "postgres://u:p@leader.postgresql-other-10001.discoverd:5432/db"
	env := rig.ctl.releases[rig.ctl.current["shop-a"]].Env
	delete(env, "FLYNN_POSTGRES")
	env["DATABASE_URL"], env["FLYNN_POSTGRES_GREEN_URL"] = other, leader.ConnectionURL()
	rig.ctl.releases[rig.ctl.current["shop-a"]].Processes = map[string]ct.ProcessType{"web": {Env: map[string]string{"WORKER_URL": leader.ConnectionURL()}}}
	rig.ctl.resources[0].Env["FLYNN_POSTGRES_GREEN_URL"] = leader.ConnectionURL()
	rig.ctl.resources[1].Env["DATABASE_URL"] = fol.ConnectionURL()
	list := func(when string, want ...string) {
		t.Helper()
		rec := rig.post("/databases/"+fol.ID+"/promote", "{}")
		var res struct {
			Rewritten []struct {
				App string
				Env map[string]string
			}
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &res); rec.Code != 200 || err != nil {
			t.Fatalf("%s: %d %s", when, rec.Code, rec.Body)
		}
		var got []string
		for _, at := range res.Rewritten {
			if len(at.Env) == 0 {
				got = append(got, at.App)
			}
			for k := range at.Env {
				got = append(got, at.App+" "+k)
			}
		}
		slices.Sort(got)
		if !slices.Equal(got, want) {
			t.Errorf("%s: lists %q, want %q", when, got, want)
		}
	}
	// The follower's own URL gets the writable login (DATA-53).
	list("the promote", "shop-a FLYNN_POSTGRES_GREEN_URL", "shop-a FLYNN_POSTGRES_ROSE_URL", "shop-a WORKER_URL")
	list("the same again")
	if got := rig.ctl.currentRelease(t, "shop-a").Env["DATABASE_URL"]; got != other {
		t.Error("the other database of the app was moved")
	}
}

func TestManualSwitchoverRetriesTheTenantCutover(t *testing.T) {
	rig, leader, fol := newPromoteRig(t, false)
	rig.ctl.listApps = true
	withTenant(t, rig, leader, fol)
	rig.ctl.failDeploy = map[string]error{"shop-a": errors.New("deploy timed out")}
	rec := rig.post("/databases/"+fol.ID+"/promote", "{}")
	if rec.Code == 200 || !strings.Contains(rec.Body.String(), "pg:promote") || !strings.Contains(rec.Body.String(), "shop-a") {
		t.Fatalf("a failed tenant cutover must say which app and how to retry: %d %s", rec.Code, rec.Body.String())
	}
	if rig.node(leader.App).up {
		t.Fatal("old primary restarted after the follower was promoted")
	}
	rig.ctl.failDeploy = nil
	rec = rig.post("/databases/"+fol.ID+"/promote", "{}")
	if rec.Code != 200 || !strings.Contains(rec.Body.String(), `"Rewritten":[{`) {
		t.Fatalf("the retry does not say that it moved the app: %d %.200s", rec.Code, rec.Body.String())
	}
	tenant := rig.ctl.currentRelease(t, "shop-a")
	if _, _, host := urlParts(t, tenant.Env["DATABASE_URL"]); host != fol.ServiceHost {
		t.Fatalf("retry did not move the tenant: %s", tenant.Env["DATABASE_URL"])
	}
}

// Other followers of the old primary replicate from the promoted one.
func TestManualSwitchoverRetargetsOtherFollowers(t *testing.T) {
	rig, leader, fol := newPromoteRig(t, false)
	rig.ctl.listApps = true
	other, _, err := rig.store.Provision(postgres.ProvisionRequest{App: "shop-a", Follow: leader.App})
	if err != nil {
		t.Fatal(err)
	}
	rig.ctl.addApp(other.App, map[string]string{"FLYNN_POSTGRES": other.App, "FLYNN_POSTGRES_ROLE": "follower", "FLYNN_POSTGRES_LEADER": leader.App, "FLYNN_POSTGRES_PRIMARY_URL": leader.ReplicationURL()})
	*rig.node(other.App) = pgNode{up: true, recovery: true, replay: 5000}
	if rec := rig.post("/databases/"+fol.ID+"/promote", "{}"); rec.Code != 200 {
		t.Fatalf("promote %d %s", rec.Code, rec.Body.String())
	}
	got, _ := rig.store.Get(other.ID)
	if got.LeaderID != fol.ID {
		t.Fatalf("other follower leader %q, want %q", got.LeaderID, fol.ID)
	}
	rel := rig.ctl.currentRelease(t, other.App)
	if _, _, host := urlParts(t, rel.Env["FLYNN_POSTGRES_PRIMARY_URL"]); host != fol.ServiceHost || rel.Env["FLYNN_POSTGRES_LEADER"] != fol.App {
		t.Fatalf("other follower release %v", rel.Env)
	}
}

// pg:promote prints which apps moved and which keys, never the URLs.
func TestPromoteTaskPrintsMovedAppsWithoutSecrets(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, `{"Promoted":{"App":"postgresql-reef-55266"},"Rewritten":[{"App":"shop-a","Env":{"DATABASE_URL":"postgres://app_x:secretpw@leader.postgresql-reef-55266.discoverd:5432/db"}}]}`)
	}))
	t.Cleanup(ts.Close)
	t.Setenv("POSTGRES_PLUGIN_URL", ts.URL)
	r, w, _ := os.Pipe()
	orig := os.Stdout
	os.Stdout = w
	err := runPluginTask([]string{"promote", "postgresql-reef-55266"})
	os.Stdout = orig
	_ = w.Close()
	out, _ := io.ReadAll(r)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(out), "shop-a") || !strings.Contains(string(out), "DATABASE_URL") || strings.Contains(string(out), "secretpw") {
		t.Fatalf("output %q", out)
	}
}

// The list of the moved apps lacked one that has only a host, and one whose deploy ended after
// the promote had given up: the next promote had nothing to do for it.
func TestThePromoteListsEveryAppThatItMoved(t *testing.T) {
	rig, leader, fol := newPromoteRig(t, false)
	withTenant(t, rig, leader, fol)
	rig.ctl.listApps = true
	rig.ctl.addApp("split", map[string]string{"PGHOST": leader.ServiceHost, "POSTGRES_HOST": leader.ServiceHost, "FLYNN_POSTGRES": leader.App, "PGUSER": "u"})
	// Its owner moved this one.
	rig.ctl.releases["rel-own"] = &ct.Release{ID: "rel-own", Env: map[string]string{"DATABASE_URL": leader.ConnectionURL()}}
	rig.ctl.addApp("moved-before", map[string]string{"DATABASE_URL": strings.Replace(leader.ConnectionURL(), leader.ServiceHost, fol.ServiceHost, 1)})
	rig.ctl.resources[0].Apps = append(rig.ctl.resources[0].Apps, "split", "moved-before")
	was, split := rig.ctl.current["shop-a"], rig.ctl.current["split"]
	rig.ctl.failDeploy = map[string]error{"shop-a": errors.New("deploy timed out")}
	if rec := rig.post("/databases/"+fol.ID+"/promote", "{}"); rec.Code == 200 || !strings.Contains(rec.Body.String(), "deploy timed out") {
		t.Fatalf("not the state to test: %d %s", rec.Code, rec.Body)
	}
	rig.ctl.failDeploy = nil
	for id, r := range rig.ctl.releases { // the deployment ends by itself
		if strings.Contains(r.Env["DATABASE_URL"], fol.ServiceHost) && r.Env["APP_SETTING"] != "" {
			rig.ctl.current["shop-a"] = id
			done := time.Now()
			rig.ctl.deployments = []*ct.Deployment{
				{ID: "d3", OldReleaseID: "rel-own", NewReleaseID: rig.ctl.current["moved-before"], FinishedAt: &done},
				{ID: "d2", OldReleaseID: was, NewReleaseID: id, FinishedAt: &done},
				{ID: "d1", OldReleaseID: split, NewReleaseID: rig.ctl.current["split"], FinishedAt: &done},
			}
		}
	}
	made := rig.ctl.current["shop-a"]
	rig.ctl.deployments = append([]*ct.Deployment{{ID: "d4", OldReleaseID: rig.ctl.current["moved-before"], NewReleaseID: "rel-other", FinishedAt: rig.ctl.deployments[0].FinishedAt}}, rig.ctl.deployments...)
	rec := rig.post("/databases/"+fol.ID+"/promote", "{}")
	var res postgres.PromoteResult
	if err := json.Unmarshal(rec.Body.Bytes(), &res); err != nil || rec.Code != 200 || made == was || rig.ctl.current["shop-a"] != made {
		t.Fatalf("%d %s", rec.Code, rec.Body)
	}
	got := map[string]string{}
	for _, a := range res.Rewritten {
		got[a.App] = strings.Join(slices.Sorted(maps.Keys(a.Env)), " ")
	}
	if !strings.Contains(got["shop-a"], "DATABASE_URL") || got["split"] != "PGHOST POSTGRES_HOST" || got["moved-before"] != "" {
		t.Errorf("listed %v", got)
	}
}
