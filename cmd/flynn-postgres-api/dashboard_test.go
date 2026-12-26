package main

import (
	"encoding/json"
	"errors"
	"html"
	"net/http"
	"net/http/httptest"
	"os"
	"regexp"
	"strings"
	"testing"

	"github.com/randy-girard/flynn-plugin-postgres"
	ct "github.com/randy-girard/flynn/controller/types"
	"github.com/randy-girard/flynn/pkg/pluginui/pluginuitest"
)

func TestPruneGoneIsolatedDropsFollowerOfDeletedPrimary(t *testing.T) {
	s := postgres.NewStore()
	upland := s.Adopt(&postgres.Instance{
		ID:       "postgresql-upland-22935",
		App:      "postgresql-upland-22935",
		Role:     postgres.RoleFollower,
		LeaderID: "postgresql-basin-73690",
		Tenant:   "app-one",
		ReadOnly: true,
	})
	if upland == nil {
		t.Fatal("adopt")
	}
	concave := s.Adopt(&postgres.Instance{
		ID:     "postgresql-concave-78237",
		App:    "postgresql-concave-78237",
		Role:   postgres.RolePrimary,
		Tenant: "app-one",
	})
	forgotten := []string{}
	got := pruneGoneIsolated(func(inst *postgres.Instance) {
		forgotten = append(forgotten, inst.App)
		s.Forget(inst.ID)
	}, func(name string) error {
		if name == "postgresql-upland-22935" || name == "postgresql-basin-73690" {
			return errors.New("controller: not found")
		}
		return nil
	}, []*postgres.Instance{upland, concave})
	if len(got) != 1 || got[0].App != "postgresql-concave-78237" {
		t.Fatalf("kept %+v", got)
	}
	if len(forgotten) != 1 || forgotten[0] != "postgresql-upland-22935" {
		t.Fatalf("forgotten %v", forgotten)
	}
	if _, err := s.Get("postgresql-upland-22935"); !errors.Is(err, postgres.ErrNotFound) {
		t.Fatalf("ghost still in store: %v", err)
	}
}

func TestDashboardHidesOtherTenants(t *testing.T) {
	t.Setenv("DASHBOARD_SSO_OPTIONAL", "1")
	store := postgres.NewStore()
	a, _, err := store.Provision(postgres.ProvisionRequest{App: "shop-a", Tenant: "shop-a"})
	if err != nil {
		t.Fatal(err)
	}
	if err := store.AddDatabase(a.ID, "tenant_a_only"); err != nil {
		t.Fatal(err)
	}
	if err := store.AddUser(a.ID, "ada", "pw-a", ""); err != nil {
		t.Fatal(err)
	}
	b, _, err := store.Provision(postgres.ProvisionRequest{App: "shop-b", Tenant: "shop-b"})
	if err != nil {
		t.Fatal(err)
	}
	if err := store.AddDatabase(b.ID, "tenant_b_secret"); err != nil {
		t.Fatal(err)
	}
	if err := store.AddUser(b.ID, "bea", "pw-b", ""); err != nil {
		t.Fatal(err)
	}
	h := newHandler(store)
	for _, path := range []string{"/dashboard/", "/dashboard/databases", "/dashboard/users", "/dashboard/backup", "/dashboard/replication", "/dashboard/settings"} {
		req := httptest.NewRequest(http.MethodGet, path, nil)
		req.Header.Set("X-Flynn-Dashboard-App", "shop-a")
		req.Header.Set("X-Flynn-Dashboard-Permissions", "app:resources:write")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != 200 {
			t.Fatalf("%s status %d %s", path, rec.Code, rec.Body.String())
		}
		body := rec.Body.String()
		if strings.Contains(body, "tenant_b_secret") || strings.Contains(body, "bea") || strings.Contains(body, b.App) {
			t.Fatalf("%s leaked tenant b: %s", path, body)
		}
		if path == "/dashboard/databases" && !strings.Contains(body, "tenant_a_only") {
			t.Fatalf("missing tenant a database: %s", body)
		}
		if path == "/dashboard/databases" && !strings.Contains(body, "Create database") {
			t.Fatalf("missing create database: %s", body)
		}
		if path == "/dashboard/backup" && (!strings.Contains(body, "Back up now") || strings.Contains(body, "Download dump") || strings.Contains(body, "flynn-host")) {
			t.Fatalf("missing blobstore backup: %s", body)
		}
		if path == "/dashboard/replication" && strings.Contains(body, `name="replication"`) {
			t.Fatalf("follower form still has replication mode: %s", body)
		}
		if path == "/dashboard/settings" && !strings.Contains(body, "Destroy resource") {
			t.Fatalf("missing delete resource: %s", body)
		}
	}
}

func TestDashCardCountsAttachedPostgres(t *testing.T) {
	t.Setenv("DASHBOARD_SSO_OPTIONAL", "1")
	store := postgres.NewStore()
	inst, _, err := store.Provision(postgres.ProvisionRequest{App: "shop-a", Tenant: "shop-a"})
	if err != nil {
		t.Fatal(err)
	}
	h := newHandler(store)
	req := httptest.NewRequest(http.MethodGet, "/dashboard/card", nil)
	req.Header.Set("X-Flynn-Dashboard-App", "shop-a")
	req.Header.Set("X-Flynn-Dashboard-Permissions", "app:resources:write")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 200 {
		t.Fatalf("status %d %s", rec.Code, rec.Body.String())
	}
	body := rec.Body.String()
	if !strings.Contains(body, `"attached":true`) {
		t.Fatalf("attached: %s", body)
	}
	if strings.Contains(body, `"summary":"0 postgres instance(s)"`) {
		t.Fatalf("zero count: %s", body)
	}
	if !strings.Contains(body, inst.App) {
		t.Fatalf("missing instance name %q: %s", inst.App, body)
	}
}

func TestOverviewListsAttachedAppsByName(t *testing.T) {
	t.Setenv("DASHBOARD_SSO_OPTIONAL", "1")
	store := postgres.NewStore()
	inst, _, err := store.Provision(postgres.ProvisionRequest{App: "shop-a", Tenant: "shop-a"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Attach(inst.ID, "shop-b", "analytics"); err != nil {
		t.Fatal(err)
	}
	h := newHandler(store)
	req := httptest.NewRequest(http.MethodGet, "/dashboard/", nil)
	req.Header.Set("X-Flynn-Dashboard-App", "shop-a")
	req.Header.Set("X-Flynn-Dashboard-Permissions", "app:resources:write")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 200 {
		t.Fatalf("status %d %s", rec.Code, rec.Body.String())
	}
	body := rec.Body.String()
	if !strings.Contains(body, "shop-b") {
		t.Fatalf("missing attached app: %s", body)
	}
	if !strings.Contains(body, "ANALYTICS_URL") {
		t.Fatalf("missing attachment name: %s", body)
	}
	if !strings.Contains(body, "flynn pg:info") {
		t.Fatalf("missing cli hint: %s", body)
	}
}

func TestDashReplicationListsControllerFollower(t *testing.T) {
	t.Setenv("DASHBOARD_SSO_OPTIONAL", "1")
	h := newHandler(postgres.NewStore())
	h.listResources = func(app string) ([]*ct.Resource, error) {
		if app != "shop-a" {
			t.Fatalf("app %q", app)
		}
		return []*ct.Resource{
			{
				ID:         "res-leader",
				ProviderID: "prov-pg",
				Env: map[string]string{
					"FLYNN_POSTGRES":      "pg-orchid-xkhthp",
					"PGDATABASE":          "db_a803c7ba",
					"FLYNN_POSTGRES_ROLE": "primary",
				},
			},
			{
				ID:         "res-fol",
				ProviderID: "prov-pg",
				Env: map[string]string{
					"FLYNN_POSTGRES":        "pg-willow-abcdef",
					"PGDATABASE":            "db_a803c7ba",
					"FLYNN_POSTGRES_ROLE":   "follower",
					"FLYNN_POSTGRES_LEADER": "pg-orchid-xkhthp",
				},
			},
		}, nil
	}
	req := httptest.NewRequest(http.MethodGet, "/dashboard/replication", nil)
	req.Header.Set("X-Flynn-Dashboard-App", "shop-a")
	req.Header.Set("X-Flynn-Dashboard-Permissions", "app:resources:write")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 200 {
		t.Fatalf("status %d %s", rec.Code, rec.Body.String())
	}
	body := rec.Body.String()
	if !strings.Contains(body, "pg-willow-abcdef") || !strings.Contains(body, "follower") {
		t.Fatalf("replication: %s", body)
	}
	if !strings.Contains(body, "pg-orchid-xkhthp") {
		t.Fatalf("leader missing: %s", body)
	}
	req = httptest.NewRequest(http.MethodGet, "/dashboard/databases", nil)
	req.Header.Set("X-Flynn-Dashboard-App", "shop-a")
	req.Header.Set("X-Flynn-Dashboard-Permissions", "app:resources:write")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 200 {
		t.Fatalf("databases status %d %s", rec.Code, rec.Body.String())
	}
	body = rec.Body.String()
	if !strings.Contains(body, "pg-willow-abcdef") || !strings.Contains(body, "db_a803c7ba") {
		t.Fatalf("databases: %s", body)
	}
}

func TestDashCardCountsControllerResourceWhenStoreEmpty(t *testing.T) {
	t.Setenv("DASHBOARD_SSO_OPTIONAL", "1")
	h := newHandler(postgres.NewStore())
	h.listResources = func(app string) ([]*ct.Resource, error) {
		if app != "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee" {
			t.Fatalf("app %q", app)
		}
		return []*ct.Resource{{
			ID:         "res-1",
			ProviderID: "prov-pg",
			Env: map[string]string{
				"FLYNN_POSTGRES": "pg-harbor-kxmnpq",
				"PGDATABASE":     "db_pg_harbor_kxmnpq",
			},
		}}, nil
	}
	req := httptest.NewRequest(http.MethodGet, "/dashboard/card", nil)
	req.Header.Set("X-Flynn-Dashboard-App", "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee")
	req.Header.Set("X-Flynn-Dashboard-Permissions", "app:resources:write")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 200 {
		t.Fatalf("status %d %s", rec.Code, rec.Body.String())
	}
	body := rec.Body.String()
	if !strings.Contains(body, `"attached":true`) || !strings.Contains(body, "pg-harbor-kxmnpq") {
		t.Fatalf("card: %s", body)
	}
}

func TestDashReplicationUpgradeButton(t *testing.T) {
	t.Setenv("DASHBOARD_SSO_OPTIONAL", "1")
	store := postgres.NewStore()
	inst, _, err := store.Provision(postgres.ProvisionRequest{App: "shop-a", Tenant: "shop-a"})
	if err != nil {
		t.Fatal(err)
	}
	h := newHandler(store)
	req := httptest.NewRequest(http.MethodGet, "/dashboard/replication", nil)
	req.Header.Set("X-Flynn-Dashboard-App", "shop-a")
	req.Header.Set("X-Flynn-Dashboard-Permissions", "app:resources:write")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 200 {
		t.Fatalf("status %d %s", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "Upgrade") || !strings.Contains(rec.Body.String(), "pg:upgrade") {
		t.Fatalf("missing upgrade: %s", rec.Body.String())
	}
	if strings.Contains(rec.Body.String(), "Logical (major upgrade)") {
		t.Fatalf("add follower must not offer logical: %s", rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "Add follower") {
		t.Fatalf("missing add follower: %s", rec.Body.String())
	}
	post := func(form string) string {
		req := httptest.NewRequest(http.MethodPost, "/dashboard/replication", strings.NewReader(form))
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		req.Header.Set("X-Flynn-Dashboard-App", "shop-a")
		req.Header.Set("X-Flynn-Dashboard-Permissions", "app:resources:write")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec.Body.String()
	}
	// DATA-38: an upgrade swaps the primary. It is not what a form without an
	// action, or with a mistyped one, gets.
	for _, form := range []string{"", "action=", "action=promte", "action=Upgrade"} {
		if body := post(form + "&instance=" + inst.ID); strings.Contains(body, "Upgrade started") || !strings.Contains(body, "unknown replication action") {
			t.Fatalf("%q: %s", form, body)
		}
	}
	if task := store.LatestUpgrade(inst.ID); task != nil {
		t.Fatalf("task %+v", task)
	}
	if body := post("action=upgrade&instance=" + inst.ID); !strings.Contains(body, "Upgrade started") {
		t.Fatalf("post body: %s", body)
	}
}

// pg_hba.conf has host rules, not hostssl, so the pages must not say that TLS
// is required (DATA-36).
func TestOverviewDoesNotSayTLSIsRequired(t *testing.T) {
	script, err := os.ReadFile("../../start.sh")
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(script), "hostssl") {
		t.Fatal("start.sh refuses plaintext now: change the texts")
	}
	page := overviewHTML([]*postgres.Instance{{App: "postgres-a", Nodes: 1}})
	if !strings.Contains(page, "accepts a client that asks for a connection without TLS") || strings.Contains(page, "<code>required</code>") {
		t.Fatal(page)
	}
}

func TestCardDoesNotSayTLSIsRequired(t *testing.T) {
	t.Setenv("DASHBOARD_SSO_OPTIONAL", "1")
	req := httptest.NewRequest(http.MethodGet, "/dashboard/card", nil)
	req.Header.Set("X-Flynn-Dashboard-App", "shop-a")
	rec := httptest.NewRecorder()
	newHandler(postgres.NewStore()).ServeHTTP(rec, req)
	var card struct{ Details map[string]string }
	if err := json.Unmarshal(rec.Body.Bytes(), &card); err != nil || card.Details["tls"] != "on" {
		t.Fatalf("%d %s (%v)", rec.Code, rec.Body, err)
	}
}

func TestProgressScriptKeepsTheAppIDInItsString(t *testing.T) {
	if s := dashProgressScript(`x"</script><script>pwned()</script>`); strings.Count(s, "</script>") != 1 || strings.Contains(s, `x"`) {
		t.Fatal(s)
	}
}

// DATA-35: a name in a handler attribute is script once the browser has decoded
// the attribute.
func TestDashFormsAskWithoutInlineScript(t *testing.T) {
	name := `x');alert(1);('`
	store := postgres.NewStore()
	for form, question := range map[string]string{
		primaryActionForms(name, store):  "Upgrade " + name + "?",
		followerActionForms(name, false): "Promote this follower to primary?",
		followerActionForms(name, true):  "Promote this auto-failover follower to primary?",
		settingsDetachForm(name):         "Detach Postgres resource " + name + " from this app?",
		settingsDestroyForm(name):        "Destroy Postgres resource " + name + " and all of its data",
	} {
		if regexp.MustCompile(`\son[a-z]+=`).MatchString(form) {
			t.Errorf("inline script: %s", form)
		}
		if !strings.Contains(form, `data-confirm="`+html.EscapeString(question)) {
			t.Errorf("no question %q: %s", question, form)
		}
		if n := strings.Count(form, "data-confirm="); n != strings.Count(form, "<form") {
			t.Errorf("%d questions: %s", n, form)
		}
	}
}

func TestDashFollowAdoptsLeaderMissingFromStore(t *testing.T) {
	t.Setenv("DASHBOARD_SSO_OPTIONAL", "1")
	store := postgres.NewStore()
	leader, _, err := store.Provision(postgres.ProvisionRequest{App: "shop-a", Tenant: "shop-a"})
	if err != nil {
		t.Fatal(err)
	}
	app, id, role := leader.App, leader.ID, leader.Role
	store.Forget(leader.ID)
	store.LoadMissing = func(idOrApp string) *postgres.Instance {
		if idOrApp == app || idOrApp == id {
			return &postgres.Instance{ID: id, App: app, Role: role, Tenant: "shop-a"}
		}
		return nil
	}
	h := newHandler(store)
	// The leader is only reachable through the session app's own controller
	// resources, never through a bare store lookup of someone else's ref.
	h.listResources = func(string) ([]*ct.Resource, error) {
		return []*ct.Resource{{ID: "res-1", ProviderID: "postgres", Env: map[string]string{"FLYNN_POSTGRES": app, "FLYNN_POSTGRES_ROLE": "primary"}}}, nil
	}
	form := strings.NewReader("action=follow&instance=" + app)
	req := httptest.NewRequest(http.MethodPost, "/dashboard/replication", form)
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Accept", "application/json")
	req.Header.Set("X-Flynn-Dashboard-App", "shop-a")
	req.Header.Set("X-Flynn-Dashboard-Permissions", "app:resources:write")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 200 {
		t.Fatalf("post %d %s", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "Follower started") {
		t.Fatalf("json: %s", rec.Body.String())
	}
}

func TestDashFollowResolvesControllerResourceID(t *testing.T) {
	t.Setenv("DASHBOARD_SSO_OPTIONAL", "1")
	store := postgres.NewStore()
	leader, _, err := store.Provision(postgres.ProvisionRequest{App: "shop-a", Tenant: "shop-a"})
	if err != nil {
		t.Fatal(err)
	}
	h := newHandler(store)
	h.listResources = func(app string) ([]*ct.Resource, error) {
		return []*ct.Resource{{
			ID:         "controller-res-uuid",
			ProviderID: "postgres",
			Env: map[string]string{
				"FLYNN_POSTGRES":      leader.App,
				"FLYNN_POSTGRES_ROLE": "primary",
			},
		}}, nil
	}
	form := strings.NewReader("action=follow&instance=controller-res-uuid")
	req := httptest.NewRequest(http.MethodPost, "/dashboard/replication/new", form)
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Accept", "application/json")
	req.Header.Set("X-Flynn-Dashboard-App", "shop-a")
	req.Header.Set("X-Flynn-Dashboard-Permissions", "app:resources:write")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 200 {
		t.Fatalf("post %d %s", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "Follower started") {
		t.Fatalf("json: %s", rec.Body.String())
	}
	followers := 0
	for _, inst := range store.ForApp("shop-a") {
		if inst.Role != postgres.RoleFollower {
			continue
		}
		followers++
		if inst.LeaderID != leader.ID && inst.LeaderID != leader.App {
			t.Fatalf("follower leader %q want %q or %q", inst.LeaderID, leader.ID, leader.App)
		}
	}
	if followers != 1 {
		t.Fatalf("followers %d", followers)
	}
}

func TestDashFollowRejectsDeposedPrimary(t *testing.T) {
	t.Setenv("DASHBOARD_SSO_OPTIONAL", "1")
	store := postgres.NewStore()
	deposed := store.Adopt(&postgres.Instance{
		ID:       "postgresql-basin-11111",
		App:      "postgresql-basin-11111",
		Role:     postgres.RoleDeposed,
		Tenant:   "shop-a",
		ReadOnly: true,
	})
	if deposed == nil {
		t.Fatal("adopt")
	}
	h := newHandler(store)
	form := strings.NewReader("action=follow&instance=" + deposed.App)
	req := httptest.NewRequest(http.MethodPost, "/dashboard/replication", form)
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Accept", "application/json")
	req.Header.Set("X-Flynn-Dashboard-App", "shop-a")
	req.Header.Set("X-Flynn-Dashboard-Permissions", "app:resources:write")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code == 200 || !strings.Contains(rec.Body.String(), "deposed") {
		t.Fatalf("status %d %s", rec.Code, rec.Body.String())
	}
}

func TestDashReplicationJSONFollow(t *testing.T) {
	t.Setenv("DASHBOARD_SSO_OPTIONAL", "1")
	store := postgres.NewStore()
	inst, _, err := store.Provision(postgres.ProvisionRequest{App: "shop-a", Tenant: "shop-a"})
	if err != nil {
		t.Fatal(err)
	}
	h := newHandler(store)
	form := strings.NewReader("action=follow&instance=" + inst.App + "&replication=streaming")
	req := httptest.NewRequest(http.MethodPost, "/dashboard/replication", form)
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Accept", "application/json")
	req.Header.Set("X-Flynn-Dashboard-App", "shop-a")
	req.Header.Set("X-Flynn-Dashboard-Permissions", "app:resources:write")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 200 {
		t.Fatalf("post %d %s", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), `"status":"ok"`) || !strings.Contains(rec.Body.String(), "Follower started") {
		t.Fatalf("json: %s", rec.Body.String())
	}
	if strings.Contains(rec.Body.String(), "<html") {
		t.Fatal("json POST must not return HTML")
	}
}

func TestDashReplicationAddFollower(t *testing.T) {
	t.Setenv("DASHBOARD_SSO_OPTIONAL", "1")
	store := postgres.NewStore()
	inst, _, err := store.Provision(postgres.ProvisionRequest{App: "shop-a", Tenant: "shop-a"})
	if err != nil {
		t.Fatal(err)
	}
	h := newHandler(store)
	form := strings.NewReader("action=follow&instance=" + inst.App + "&replication=streaming")
	req := httptest.NewRequest(http.MethodPost, "/dashboard/replication", form)
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("X-Flynn-Dashboard-App", "shop-a")
	req.Header.Set("X-Flynn-Dashboard-Permissions", "app:resources:write")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 200 {
		t.Fatalf("post %d %s", rec.Code, rec.Body.String())
	}
	body := rec.Body.String()
	if !strings.Contains(body, "Follower started") {
		t.Fatalf("post body: %s", body)
	}
	if !strings.Contains(body, "Promote") || !strings.Contains(body, "Unfollow") {
		t.Fatalf("missing follower actions: %s", body)
	}
	if strings.Contains(body, ">Wait<") {
		t.Fatalf("wait belongs on the CLI, not the followers table: %s", body)
	}
	if !strings.Contains(body, ">Status<") {
		t.Fatalf("followers table should show copy status: %s", body)
	}
	if !strings.Contains(body, "api/progress") {
		t.Fatalf("followers page should poll live progress: %s", body)
	}
}

func TestDashReplicationPromote(t *testing.T) {
	t.Setenv("DASHBOARD_SSO_OPTIONAL", "1")
	store := postgres.NewStore()
	leader, _, err := store.Provision(postgres.ProvisionRequest{App: "shop-a", Tenant: "shop-a"})
	if err != nil {
		t.Fatal(err)
	}
	fol, _, err := store.Provision(postgres.ProvisionRequest{App: "shop-a", Follow: leader.App})
	if err != nil {
		t.Fatal(err)
	}
	h := newHandler(store)
	form := strings.NewReader("action=promote&instance=" + fol.App)
	req := httptest.NewRequest(http.MethodPost, "/dashboard/replication", form)
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("X-Flynn-Dashboard-App", "shop-a")
	req.Header.Set("X-Flynn-Dashboard-Permissions", "app:resources:write")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 200 {
		t.Fatalf("post %d %s", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "Follower promoted") {
		t.Fatalf("post body: %s", rec.Body.String())
	}
	got, err := store.Get(fol.ID)
	if err != nil || got.Role != postgres.RolePrimary {
		t.Fatalf("role %+v %v", got, err)
	}
}

func TestDashReplicationUnfollow(t *testing.T) {
	t.Setenv("DASHBOARD_SSO_OPTIONAL", "1")
	store := postgres.NewStore()
	leader, _, err := store.Provision(postgres.ProvisionRequest{App: "shop-a", Tenant: "shop-a"})
	if err != nil {
		t.Fatal(err)
	}
	fol, _, err := store.Provision(postgres.ProvisionRequest{App: "shop-a", Follow: leader.App})
	if err != nil {
		t.Fatal(err)
	}
	h := newHandler(store)
	form := strings.NewReader("action=unfollow&instance=" + fol.App)
	req := httptest.NewRequest(http.MethodPost, "/dashboard/replication", form)
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("X-Flynn-Dashboard-App", "shop-a")
	req.Header.Set("X-Flynn-Dashboard-Permissions", "app:resources:write")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 200 {
		t.Fatalf("post %d %s", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "Replication stopped") {
		t.Fatalf("post body: %s", rec.Body.String())
	}
	got, err := store.Get(fol.ID)
	if err != nil || got.Role != postgres.RoleStandalone {
		t.Fatalf("role %+v %v", got, err)
	}
}

func TestDashReplicationRemoveFollowerWithoutUnfollow(t *testing.T) {
	t.Setenv("DASHBOARD_SSO_OPTIONAL", "1")
	store := postgres.NewStore()
	leader, _, err := store.Provision(postgres.ProvisionRequest{App: "shop-a", Tenant: "shop-a"})
	if err != nil {
		t.Fatal(err)
	}
	fol, _, err := store.Provision(postgres.ProvisionRequest{App: "shop-a", Follow: leader.App})
	if err != nil {
		t.Fatal(err)
	}
	if fol.Role != postgres.RoleFollower {
		t.Fatalf("role %s", fol.Role)
	}
	h := newHandler(store)
	form := strings.NewReader("action=remove&instance=" + leader.App)
	req := httptest.NewRequest(http.MethodPost, "/dashboard/replication", form)
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("X-Flynn-Dashboard-App", "shop-a")
	req.Header.Set("X-Flynn-Dashboard-Permissions", "app:resources:write")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if strings.Contains(rec.Body.String(), "Follower removed") {
		t.Fatalf("removed a primary: %s", rec.Body.String())
	}
	if _, err := store.Get(leader.ID); err != nil {
		t.Fatalf("primary removed: %v", err)
	}
	if _, err := store.Get(fol.ID); err != nil {
		t.Fatalf("follower removed with the primary: %v", err)
	}

	form = strings.NewReader("action=remove&instance=" + fol.App + "&confirm=" + fol.App)
	req = httptest.NewRequest(http.MethodPost, "/dashboard/replication", form)
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("X-Flynn-Dashboard-App", "shop-a")
	req.Header.Set("X-Flynn-Dashboard-Permissions", "app:admin")
	req.Header.Set("X-Flynn-Access-Token", "user-token")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 200 || !strings.Contains(rec.Body.String(), "Follower removed") {
		t.Fatalf("remove %d %s", rec.Code, rec.Body.String())
	}
	if _, err := store.Get(fol.ID); !errors.Is(err, postgres.ErrNotFound) {
		t.Fatalf("follower still present: %v", err)
	}
	if names := store.FollowerApps(leader.ID); len(names) != 0 {
		t.Fatalf("leader still lists followers: %v", names)
	}
	got, err := store.Get(leader.ID)
	if err != nil || got.Role != postgres.RolePrimary {
		t.Fatalf("leader %+v %v", got, err)
	}
}

func TestDashCreateLogicalDatabase(t *testing.T) {
	t.Setenv("DASHBOARD_SSO_OPTIONAL", "1")
	store := postgres.NewStore()
	inst, _, err := store.Provision(postgres.ProvisionRequest{App: "shop-a", Tenant: "shop-a"})
	if err != nil {
		t.Fatal(err)
	}
	h := newHandler(store)
	form := strings.NewReader("name=shop_analytics&instance=" + inst.App)
	req := httptest.NewRequest(http.MethodPost, "/dashboard/databases", form)
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("X-Flynn-Dashboard-App", "shop-a")
	req.Header.Set("X-Flynn-Dashboard-Permissions", "app:resources:write")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 200 {
		t.Fatalf("post %d %s", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "shop_analytics") || !strings.Contains(rec.Body.String(), "Created database") {
		t.Fatalf("post body: %s", rec.Body.String())
	}
	req = httptest.NewRequest(http.MethodGet, "/dashboard/api/databases", nil)
	req.Header.Set("X-Flynn-Dashboard-App", "shop-a")
	req.Header.Set("X-Flynn-Dashboard-Permissions", "app:resources:write")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 200 || !strings.Contains(rec.Body.String(), `"name":"shop_analytics"`) {
		t.Fatalf("list %d %s", rec.Code, rec.Body.String())
	}
	req = httptest.NewRequest(http.MethodPost, "/dashboard/api/databases", strings.NewReader(`{"name":"shop_json"}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Flynn-Dashboard-App", "shop-a")
	req.Header.Set("X-Flynn-Dashboard-Permissions", "app:resources:write")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 200 || !strings.Contains(rec.Body.String(), `"status":"ok"`) {
		t.Fatalf("json post without Accept %d %s", rec.Code, rec.Body.String())
	}

	req = httptest.NewRequest(http.MethodPost, "/dashboard/api/databases", strings.NewReader(`{"name":"bad-name"}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	req.Header.Set("X-Flynn-Dashboard-App", "shop-a")
	req.Header.Set("X-Flynn-Dashboard-Permissions", "app:resources:write")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code == 200 {
		t.Fatalf("accepted invalid name: %s", rec.Body.String())
	}
}

func TestDashDatabasesCreateButtonLivesInToolbar(t *testing.T) {
	t.Setenv("DASHBOARD_SSO_OPTIONAL", "1")
	store := postgres.NewStore()
	if _, _, err := store.Provision(postgres.ProvisionRequest{App: "shop-a", Tenant: "shop-a"}); err != nil {
		t.Fatal(err)
	}
	h := newHandler(store)
	req := httptest.NewRequest(http.MethodGet, "/dashboard/databases", nil)
	req.Header.Set("X-Flynn-Dashboard-App", "shop-a")
	req.Header.Set("X-Flynn-Dashboard-Permissions", "app:resources:write")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 200 {
		t.Fatalf("status %d %s", rec.Code, rec.Body.String())
	}
	body := rec.Body.String()
	if !strings.Contains(body, `class="tab-toolbar is-spread"`) || !strings.Contains(body, `href="databases/new"`) {
		t.Fatalf("create database should live in the tab toolbar: %s", body)
	}
	if !strings.Contains(body, `class="card table-card"`) || !strings.Contains(body, "<th>Database</th>") {
		t.Fatalf("databases should list in a table card: %s", body)
	}
	if strings.Contains(body, `id="postgres-db-panel"`) {
		t.Fatalf("create panel should stay closed until /databases/new: %s", body)
	}
	idxToolbar := strings.Index(body, `class="tab-toolbar is-spread"`)
	idxTable := strings.Index(body, `class="card table-card"`)
	idxCreate := strings.Index(body, "Create database")
	if idxToolbar < 0 || idxTable < 0 || idxCreate < 0 || idxCreate > idxTable {
		t.Fatalf("Create database must appear in the toolbar, not the table card: %s", body)
	}

	req = httptest.NewRequest(http.MethodGet, "/dashboard/databases/new", nil)
	req.Header.Set("X-Flynn-Dashboard-App", "shop-a")
	req.Header.Set("X-Flynn-Dashboard-Permissions", "app:resources:write")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 200 {
		t.Fatalf("panel status %d %s", rec.Code, rec.Body.String())
	}
	panel := rec.Body.String()
	if !strings.Contains(panel, `id="postgres-db-panel"`) || !strings.Contains(panel, `role="dialog"`) || !strings.Contains(panel, `id="logical-db-name"`) {
		t.Fatalf("create panel: %s", panel)
	}

	req = httptest.NewRequest(http.MethodGet, "/dashboard/databases?new=1", nil)
	req.Header.Set("X-Flynn-Dashboard-App", "shop-a")
	req.Header.Set("X-Flynn-Dashboard-Permissions", "app:resources:write")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusFound || rec.Header().Get("Location") != "/dashboard/databases/new" {
		t.Fatalf("query new should redirect to /databases/new: %d %s", rec.Code, rec.Header().Get("Location"))
	}
}

func TestDashFollowersListIsTable(t *testing.T) {
	t.Setenv("DASHBOARD_SSO_OPTIONAL", "1")
	store := postgres.NewStore()
	if _, _, err := store.Provision(postgres.ProvisionRequest{App: "shop-a", Tenant: "shop-a"}); err != nil {
		t.Fatal(err)
	}
	h := newHandler(store)
	req := httptest.NewRequest(http.MethodGet, "/dashboard/replication", nil)
	req.Header.Set("X-Flynn-Dashboard-App", "shop-a")
	req.Header.Set("X-Flynn-Dashboard-Permissions", "app:resources:write")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 200 {
		t.Fatalf("status %d %s", rec.Code, rec.Body.String())
	}
	body := rec.Body.String()
	if !strings.Contains(body, `class="tab-toolbar is-spread"`) || !strings.Contains(body, `href="replication/new"`) {
		t.Fatalf("add follower should live in the tab toolbar: %s", body)
	}
	if strings.Contains(body, `name="auto_failover"`) || strings.Contains(body, `id="postgres-follow-panel"`) {
		t.Fatalf("follower options should stay in the side panel until /replication/new: %s", body)
	}
	if !strings.Contains(body, `class="card table-card"`) {
		t.Fatalf("followers should list in a table card: %s", body)
	}
	for _, col := range []string{"<th>Instance</th>", "<th>Role</th>", "<th>Follows</th>", "<th>Auto-failover</th>", "<th>Host</th>"} {
		if !strings.Contains(body, col) {
			t.Fatalf("missing %s in %s", col, body)
		}
	}
	if !strings.Contains(body, ">primary<") {
		t.Fatalf("primary row: %s", body)
	}
	idxToolbar := strings.Index(body, "Add follower")
	idxTable := strings.Index(body, `class="card table-card"`)
	if idxToolbar < 0 || idxTable < 0 || idxToolbar > idxTable {
		t.Fatalf("Add follower must appear in the toolbar, not the table card: %s", body)
	}

	req = httptest.NewRequest(http.MethodGet, "/dashboard/replication/new", nil)
	req.Header.Set("X-Flynn-Dashboard-App", "shop-a")
	req.Header.Set("X-Flynn-Dashboard-Permissions", "app:resources:write")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 200 {
		t.Fatalf("panel status %d %s", rec.Code, rec.Body.String())
	}
	panel := rec.Body.String()
	if !strings.Contains(panel, `id="postgres-follow-panel"`) || !strings.Contains(panel, `role="dialog"`) || !strings.Contains(panel, `name="auto_failover"`) {
		t.Fatalf("add follower panel: %s", panel)
	}
	if !strings.Contains(panel, `action=".."`) {
		t.Fatalf("panel on /replication/new must POST to the parent /replication route: %s", panel)
	}

	req = httptest.NewRequest(http.MethodGet, "/dashboard/replication?new=1", nil)
	req.Header.Set("X-Flynn-Dashboard-App", "shop-a")
	req.Header.Set("X-Flynn-Dashboard-Permissions", "app:resources:write")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusFound || rec.Header().Get("Location") != "/dashboard/replication/new" {
		t.Fatalf("query new should redirect to /replication/new: %d %s", rec.Code, rec.Header().Get("Location"))
	}
}

func TestDashBackupCommandOmitsRepeatedApp(t *testing.T) {
	t.Setenv("DASHBOARD_SSO_OPTIONAL", "1")
	store := postgres.NewStore()
	const name = "postgresql-cedar-55684"
	if store.Adopt(&postgres.Instance{
		ID:     name,
		App:    name,
		Tenant: name,
		Role:   postgres.RolePrimary,
	}) == nil {
		t.Fatal("adopt")
	}
	h := newHandler(store)
	req := httptest.NewRequest(http.MethodGet, "/dashboard/backup", nil)
	req.Header.Set("X-Flynn-Dashboard-App", name)
	req.Header.Set("X-Flynn-Dashboard-Permissions", "app:resources:write")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 200 {
		t.Fatalf("backup %d %s", rec.Code, rec.Body.String())
	}
	body := rec.Body.String()
	for _, verb := range []string{"dump", "backups", "restore"} {
		want := "flynn pg " + verb + " " + name
		if !strings.Contains(body, want) {
			t.Fatalf("missing %s\n%s", want, body)
		}
	}
	if strings.Contains(body, "-a "+name) {
		t.Fatalf("app flag repeats the resource: %s", body)
	}
}

func TestDashBackupDumpEndpoint(t *testing.T) {
	t.Setenv("DASHBOARD_SSO_OPTIONAL", "1")
	store := postgres.NewStore()
	inst, _, err := store.Provision(postgres.ProvisionRequest{App: "shop-a", Tenant: "shop-a"})
	if err != nil {
		t.Fatal(err)
	}
	h := newHandler(store)
	req := httptest.NewRequest(http.MethodGet, "/dashboard/backup", nil)
	req.Header.Set("X-Flynn-Dashboard-App", "shop-a")
	req.Header.Set("X-Flynn-Dashboard-Permissions", "app:resources:write")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 200 {
		t.Fatalf("backup %d %s", rec.Code, rec.Body.String())
	}
	body := rec.Body.String()
	for _, want := range []string{
		"if(!selected){ out.textContent='Choose a listed backup.'; return; }",
		"if(!confirm('Restore '+selected+'? This replaces those databases.')) return;",
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("the restore button misses %q", want)
		}
	}
	if !strings.Contains(body, "Back up now") || !strings.Contains(body, "Restore selected") || strings.Contains(body, "Download dump") || strings.Contains(body, "<textarea") || strings.Contains(body, `type="file"`) {
		t.Fatalf("backup page: %s", body)
	}
	if !strings.Contains(body, "flynn -a shop-a pg dump "+inst.App) {
		t.Fatalf("user app command: %s", body)
	}
	if strings.Contains(body, "flynn -a "+inst.App+" pg dump "+inst.App) {
		t.Fatalf("resource repeated as the app: %s", body)
	}
	req = httptest.NewRequest(http.MethodGet, "/dashboard/api/dump", nil)
	req.Header.Set("X-Flynn-Dashboard-App", "shop-a")
	req.Header.Set("X-Flynn-Dashboard-Permissions", "app:resources:write")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code == 200 || strings.Contains(rec.Body.String(), "flynn postgres dump") || rec.Header().Get("Content-Disposition") != "" {
		t.Fatalf("dump %d %s", rec.Code, rec.Body.String())
	}
}

func TestDashCreateUserAPI(t *testing.T) {
	t.Setenv("DASHBOARD_SSO_OPTIONAL", "1")
	store := postgres.NewStore()
	inst, _, err := store.Provision(postgres.ProvisionRequest{App: "shop-a", Tenant: "shop-a"})
	if err != nil {
		t.Fatal(err)
	}
	if err := store.AddDatabase(inst.ID, "appdb"); err != nil {
		t.Fatal(err)
	}
	h := newHandler(store)
	req := httptest.NewRequest(http.MethodPost, "/dashboard/api/users", strings.NewReader(`{"name":"alice","password":"secret","database":"appdb","instance":"`+inst.App+`"}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	req.Header.Set("X-Flynn-Dashboard-App", "shop-a")
	req.Header.Set("X-Flynn-Dashboard-Permissions", "app:resources:write")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 200 || !strings.Contains(rec.Body.String(), `"status":"ok"`) {
		t.Fatalf("create %d %s", rec.Code, rec.Body.String())
	}
	req = httptest.NewRequest(http.MethodGet, "/dashboard/api/users", nil)
	req.Header.Set("X-Flynn-Dashboard-App", "shop-a")
	req.Header.Set("X-Flynn-Dashboard-Permissions", "app:resources:write")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 200 || !strings.Contains(rec.Body.String(), `"name":"alice"`) {
		t.Fatalf("list %d %s", rec.Code, rec.Body.String())
	}
	req = httptest.NewRequest(http.MethodGet, "/dashboard/users", nil)
	req.Header.Set("X-Flynn-Dashboard-App", "shop-a")
	req.Header.Set("X-Flynn-Dashboard-Permissions", "app:resources:write")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 200 || !strings.Contains(rec.Body.String(), "Create user") || !strings.Contains(rec.Body.String(), "alice") {
		t.Fatalf("users page %d %s", rec.Code, rec.Body.String())
	}
	req = httptest.NewRequest(http.MethodPost, "/dashboard/api/users/drop", strings.NewReader(`{"name":"alice","instance":"`+inst.App+`"}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	req.Header.Set("X-Flynn-Dashboard-App", "shop-a")
	req.Header.Set("X-Flynn-Dashboard-Permissions", "app:resources:write")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 200 {
		t.Fatalf("drop %d %s", rec.Code, rec.Body.String())
	}
	users, err := store.Users(inst.ID)
	if err != nil || len(users) != 0 {
		t.Fatalf("store users %+v %v", users, err)
	}
}

func TestDashListUsersIncludesStoreUserWhenSessionIsAppUUID(t *testing.T) {
	t.Setenv("DASHBOARD_SSO_OPTIONAL", "1")
	store := postgres.NewStore()
	inst, _, err := store.Provision(postgres.ProvisionRequest{App: "shop-a", Tenant: "shop-a"})
	if err != nil {
		t.Fatal(err)
	}
	if err := store.AddUser(inst.ID, "alice", "secret", inst.Databases[0].Name); err != nil {
		t.Fatal(err)
	}
	h := newHandler(store)
	h.listResources = func(app string) ([]*ct.Resource, error) {
		if app != "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee" {
			t.Fatalf("app %q", app)
		}
		return []*ct.Resource{{
			ID:         "res-1",
			ProviderID: "postgres",
			Env: map[string]string{
				"FLYNN_POSTGRES": inst.App,
				"PGDATABASE":     inst.Databases[0].Name,
				"PGUSER":         inst.AppUser,
				"POSTGRES_URL":   inst.ConnectionURL(),
			},
		}}, nil
	}
	req := httptest.NewRequest(http.MethodGet, "/dashboard/api/users", nil)
	req.Header.Set("X-Flynn-Dashboard-App", "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee")
	req.Header.Set("X-Flynn-Dashboard-Permissions", "app:resources:write")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 200 || !strings.Contains(rec.Body.String(), `"name":"alice"`) {
		t.Fatalf("list %d %s", rec.Code, rec.Body.String())
	}
}

func TestDashListUsersOnceAcrossFollowers(t *testing.T) {
	t.Setenv("DASHBOARD_SSO_OPTIONAL", "1")
	store := postgres.NewStore()
	leader, _, err := store.Provision(postgres.ProvisionRequest{App: "shop-a", Tenant: "shop-a"})
	if err != nil {
		t.Fatal(err)
	}
	db := leader.Databases[0].Name
	if err := store.AddUser(leader.ID, "alice", "secret", db); err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.Provision(postgres.ProvisionRequest{App: "shop-a", Follow: leader.App}); err != nil {
		t.Fatal(err)
	}
	h := newHandler(store)
	req := httptest.NewRequest(http.MethodGet, "/dashboard/api/users", nil)
	req.Header.Set("X-Flynn-Dashboard-App", "shop-a")
	req.Header.Set("X-Flynn-Dashboard-Permissions", "app:resources:write")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 200 {
		t.Fatalf("list %d %s", rec.Code, rec.Body.String())
	}
	var users []userView
	if err := json.Unmarshal(rec.Body.Bytes(), &users); err != nil {
		t.Fatalf("json %v %s", err, rec.Body.String())
	}
	counts := map[string]int{}
	for _, u := range users {
		counts[u.Name]++
	}
	if counts["alice"] != 1 {
		t.Fatalf("alice should appear once after follow, got %#v", users)
	}
	if counts[leader.AppUser] != 1 {
		t.Fatalf("primary PGUSER should appear once, got %#v", users)
	}

	h.listResources = func(app string) ([]*ct.Resource, error) {
		if app != "shop-b" {
			t.Fatalf("app %q", app)
		}
		return []*ct.Resource{
			{
				ID:         "res-leader",
				ProviderID: "postgres",
				Env: map[string]string{
					"FLYNN_POSTGRES":      "pg-orchid-xkhthp",
					"PGDATABASE":          "appdb",
					"PGUSER":              "app_leader",
					"FLYNN_POSTGRES_ROLE": "primary",
				},
			},
			{
				ID:         "res-fol",
				ProviderID: "postgres",
				Env: map[string]string{
					"FLYNN_POSTGRES":        "pg-willow-abcdef",
					"PGDATABASE":            "appdb",
					"PGUSER":                "app_follower_login",
					"FLYNN_POSTGRES_ROLE":   "follower",
					"FLYNN_POSTGRES_LEADER": "pg-orchid-xkhthp",
				},
			},
		}, nil
	}
	req = httptest.NewRequest(http.MethodGet, "/dashboard/api/users", nil)
	req.Header.Set("X-Flynn-Dashboard-App", "shop-b")
	req.Header.Set("X-Flynn-Dashboard-Permissions", "app:resources:write")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 200 {
		t.Fatalf("controller list %d %s", rec.Code, rec.Body.String())
	}
	users = nil
	if err := json.Unmarshal(rec.Body.Bytes(), &users); err != nil {
		t.Fatalf("json %v %s", err, rec.Body.String())
	}
	counts = map[string]int{}
	for _, u := range users {
		counts[u.Name]++
	}
	if counts["app_leader"] != 1 || counts["app_follower_login"] != 0 {
		t.Fatalf("follower connection user should not be listed, got %#v", users)
	}
}

func TestCollectUsersListsCreatedUserOnceWithTwoDatabases(t *testing.T) {
	t.Setenv("DASHBOARD_SSO_OPTIONAL", "1")
	store := postgres.NewStore()
	leader, _, err := store.Provision(postgres.ProvisionRequest{App: "shop-a", Tenant: "shop-a"})
	if err != nil {
		t.Fatal(err)
	}
	if err := store.AddDatabase(leader.ID, "shop_analytics"); err != nil {
		t.Fatal(err)
	}
	if err := store.AddUser(leader.ID, "alice", "secret", "shop_analytics"); err != nil {
		t.Fatal(err)
	}
	h := newHandler(store)
	req := httptest.NewRequest(http.MethodGet, "/dashboard/api/users", nil)
	req.Header.Set("X-Flynn-Dashboard-App", "shop-a")
	req.Header.Set("X-Flynn-Dashboard-Permissions", "app:resources:write")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 200 {
		t.Fatalf("list %d %s", rec.Code, rec.Body.String())
	}
	var users []userView
	if err := json.Unmarshal(rec.Body.Bytes(), &users); err != nil {
		t.Fatalf("json %v %s", err, rec.Body.String())
	}
	var alice []userView
	for _, u := range users {
		if u.Name == "alice" {
			alice = append(alice, u)
		}
	}
	if len(alice) != 1 || alice[0].Database != "shop_analytics" {
		t.Fatalf("alice should appear once on the granted database, got %#v", users)
	}
}

func TestDashSettingsDeletesFollowerNotLeaderWithFollowers(t *testing.T) {
	t.Setenv("DASHBOARD_SSO_OPTIONAL", "1")
	store := postgres.NewStore()
	leader, _, err := store.Provision(postgres.ProvisionRequest{App: "shop-a", Tenant: "shop-a"})
	if err != nil {
		t.Fatal(err)
	}
	fol, _, err := store.Provision(postgres.ProvisionRequest{App: "shop-a", Follow: leader.App})
	if err != nil {
		t.Fatal(err)
	}
	h := newHandler(store)
	useUserClient(t, &fakeUserCtl{})
	req := httptest.NewRequest(http.MethodGet, "/dashboard/settings", nil)
	req.Header.Set("X-Flynn-Dashboard-App", "shop-a")
	req.Header.Set("X-Flynn-Dashboard-Permissions", "app:resources:write")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 200 {
		t.Fatalf("get %d %s", rec.Code, rec.Body.String())
	}
	body := rec.Body.String()
	if !strings.Contains(body, "Destroy resource") || !strings.Contains(body, leader.App) || !strings.Contains(body, fol.App) {
		t.Fatalf("settings page: %s", body)
	}
	if !strings.Contains(body, "disabled") {
		t.Fatal("primary with followers must disable delete")
	}
	form := strings.NewReader("action=delete&instance=" + leader.App + "&confirm=" + leader.App)
	req = httptest.NewRequest(http.MethodPost, "/dashboard/settings", form)
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("X-Flynn-Dashboard-App", "shop-a")
	req.Header.Set("X-Flynn-Dashboard-Permissions", "app:admin")
	req.Header.Set("X-Flynn-Access-Token", "user-token")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code == 200 && strings.Contains(rec.Body.String(), "Destroyed resource "+leader.App) {
		t.Fatalf("deleted primary while follower exists: %s", rec.Body.String())
	}
	if rec.Code == 200 && !strings.Contains(rec.Body.String(), "followers") {
		t.Fatalf("expected followers error, got %d %s", rec.Code, rec.Body.String())
	}
	form = strings.NewReader("action=delete&instance=" + fol.App + "&confirm=" + fol.App)
	req = httptest.NewRequest(http.MethodPost, "/dashboard/settings", form)
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("X-Flynn-Dashboard-App", "shop-a")
	req.Header.Set("X-Flynn-Dashboard-Permissions", "app:admin")
	req.Header.Set("X-Flynn-Access-Token", "user-token")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 200 || !strings.Contains(rec.Body.String(), "Destroyed resource "+fol.App) {
		t.Fatalf("follower delete %d %s", rec.Code, rec.Body.String())
	}
	if _, err := store.Get(fol.ID); err == nil {
		t.Fatal("follower still in store")
	}
	form = strings.NewReader("action=delete&instance=" + leader.App + "&confirm=" + leader.App)
	req = httptest.NewRequest(http.MethodPost, "/dashboard/settings", form)
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("X-Flynn-Dashboard-App", "shop-a")
	req.Header.Set("X-Flynn-Dashboard-Permissions", "app:admin")
	req.Header.Set("X-Flynn-Access-Token", "user-token")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 200 || !strings.Contains(rec.Body.String(), "Destroyed resource "+leader.App) {
		t.Fatalf("leader delete %d %s", rec.Code, rec.Body.String())
	}
}

// Every mutating dashboard route, and the dump (a full copy of the tenant's
// data), needs app:resources:write. Postgres used to read no permissions.
func TestDumpRequiresResourcesWrite(t *testing.T) {
	t.Setenv("DASHBOARD_SSO_OPTIONAL", "1")
	routes := []struct{ method, path string }{
		{http.MethodPost, "/dashboard/databases"},
		{http.MethodPost, "/dashboard/users"},
		{http.MethodPost, "/dashboard/replication"},
		{http.MethodPost, "/dashboard/replication/new"},
		{http.MethodPost, "/dashboard/settings"},
		{http.MethodPost, "/dashboard/api/databases"},
		{http.MethodPost, "/dashboard/api/users"},
		{http.MethodPost, "/dashboard/api/users/drop"},
		{http.MethodPost, "/dashboard/api/dump"},
		{http.MethodPost, "/dashboard/api/restore"},
		{http.MethodPost, "/dashboard/api/backups"},
		{http.MethodPost, "/dashboard/api/backups/restore"},
	}
	for _, perms := range []string{"app:resources:read", "app:logs:read", "-"} {
		for _, rt := range routes {
			store := postgres.NewStore()
			if _, _, err := store.Provision(postgres.ProvisionRequest{App: "shop-a", Tenant: "shop-a"}); err != nil {
				t.Fatal(err)
			}
			req := httptest.NewRequest(rt.method, rt.path, strings.NewReader("name=x&action=delete"))
			req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
			req.Header.Set("X-Flynn-Dashboard-App", "shop-a")
			if perms != "-" {
				req.Header.Set("X-Flynn-Dashboard-Permissions", perms)
			}
			rec := httptest.NewRecorder()
			newHandler(store).ServeHTTP(rec, req)
			if rec.Code != http.StatusForbidden {
				t.Errorf("%s %s with perms %q: code %d, want 403", rt.method, rt.path, perms, rec.Code)
			}
		}
	}
}

func TestDashboardMutatingRoutesUseWrapWrite(t *testing.T) {
	src, err := os.ReadFile("dashboard.go")
	if err != nil {
		t.Fatal(err)
	}
	for _, line := range strings.Split(string(src), "\n") {
		l := strings.TrimSpace(line)
		if strings.HasPrefix(l, `h.router.GET("/dashboard/api/dump"`) {
			if !strings.Contains(l, "refuseDumpGET") {
				t.Errorf("GET dump must be refused: %s", l)
			}
			continue
		}
		isMutating := strings.Contains(l, `"/dashboard/api/dump"`)
		for _, m := range []string{"POST", "PUT", "DELETE", "PATCH"} {
			isMutating = isMutating || strings.HasPrefix(l, "h.router."+m+"(")
		}
		if isMutating && !strings.Contains(l, "wrapWrite(") {
			t.Errorf("mutating route is not wrapped by wrapWrite: %s", l)
		}
	}
}

// NEW-15: what adds or saves something looks the same in every plugin.
func TestDashboardButtons(t *testing.T) {
	t.Setenv("DASHBOARD_SSO_OPTIONAL", "1")
	store := postgres.NewStore()
	leader, _, err := store.Provision(postgres.ProvisionRequest{App: "shop-a", Tenant: "shop-a"})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.Provision(postgres.ProvisionRequest{App: "shop-a", Follow: leader.App}); err != nil {
		t.Fatal(err)
	}
	h := newHandler(store)
	useUserClient(t, &fakeUserCtl{})
	for path, labels := range map[string][]string{
		"databases": {"Create database"}, "databases/new": {"Create database"}, "users": {"Create user"},
		"replication": {"Add follower"}, "replication/new": {"Add follower"}, "backup": nil, "settings": nil,
	} {
		req := httptest.NewRequest(http.MethodGet, "/dashboard/"+path, nil)
		req.Header.Set("X-Flynn-Dashboard-App", "shop-a")
		req.Header.Set("X-Flynn-Dashboard-Permissions", "app:resources:write")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		pluginuitest.CheckButtons(t, rec.Body.String(), labels...)
	}
	pluginuitest.CheckButtons(t, settingsDetachForm(leader.App))
}
