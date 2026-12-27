package main

import (
	"errors"
	"strings"
	"testing"

	"github.com/randy-girard/flynn-plugin-postgres"
	ct "github.com/randy-girard/flynn/controller/types"
)

type fakeTenantDeploy struct {
	apps      []*ct.App
	releases  map[string]*ct.Release
	created   []string
	deployed  []string
	deployErr error
}

func (f *fakeTenantDeploy) GetApp(id string) (*ct.App, error) {
	for _, a := range f.apps {
		if a != nil && (a.ID == id || a.Name == id) {
			return a, nil
		}
	}
	return nil, errors.New("not found")
}

func (f *fakeTenantDeploy) GetAppRelease(id string) (*ct.Release, error) {
	if f.releases == nil {
		return nil, errors.New("not found")
	}
	if rel := f.releases[id]; rel != nil {
		return rel, nil
	}
	return nil, errors.New("not found")
}

func (f *fakeTenantDeploy) CreateRelease(appID string, release *ct.Release) error {
	if release.ID == "" {
		release.ID = "rel-new"
	}
	f.created = append(f.created, appID)
	if f.releases == nil {
		f.releases = map[string]*ct.Release{}
	}
	f.releases[appID] = release
	return nil
}

func (f *fakeTenantDeploy) DeployAppRelease(appID, releaseID string, _ <-chan struct{}) error {
	if f.deployErr != nil {
		return f.deployErr
	}
	f.deployed = append(f.deployed, appID+"/"+releaseID)
	return nil
}

func TestDeployTenantPostgresEnvCreatesDeployment(t *testing.T) {
	prev := &postgres.Instance{App: "postgresql-basin-73690", ServiceHost: "leader.postgresql-basin-73690.discoverd"}
	next := &postgres.Instance{App: "postgresql-orchid-80127", ServiceHost: "leader.postgresql-orchid-80127.discoverd", Role: postgres.RolePrimary}
	orig := &ct.Release{
		ID: "live",
		Env: map[string]string{
			"DATABASE_URL":   "postgres://u:p@leader.postgresql-basin-73690.discoverd:5432/db?sslmode=require",
			"FLYNN_POSTGRES": prev.App,
		},
		Meta: map[string]string{"git": "true", "git.commit": "deadbeef"},
	}
	ctrl := &fakeTenantDeploy{
		apps:     []*ct.App{{ID: "shop", Name: "shop"}},
		releases: map[string]*ct.Release{"shop": orig},
	}
	if _, err := deployTenantPostgresEnv(ctrl, "shop", prev, next); err != nil {
		t.Fatal(err)
	}
	if len(ctrl.created) != 1 || len(ctrl.deployed) != 1 {
		t.Fatalf("created=%v deployed=%v", ctrl.created, ctrl.deployed)
	}
	rel := ctrl.releases["shop"]
	if rel.Env["DATABASE_URL"] != "postgres://u:p@leader.postgresql-orchid-80127.discoverd:5432/db?sslmode=require" {
		t.Fatalf("DATABASE_URL=%s", rel.Env["DATABASE_URL"])
	}
	if rel.Env["FLYNN_POSTGRES"] != next.App {
		t.Fatalf("FLYNN_POSTGRES=%s", rel.Env["FLYNN_POSTGRES"])
	}
	if rel.Meta[metaSystemDeploy] != "true" {
		t.Fatalf("system deploy meta: %#v", rel.Meta)
	}
	note := rel.Meta[metaSystemDeployNote]
	if !strings.Contains(note, "System deployment") || !strings.Contains(note, "not a git push") {
		t.Fatalf("note=%q", note)
	}
	if !strings.Contains(note, prev.App) || !strings.Contains(note, next.App) {
		t.Fatalf("note missing instance names: %q", note)
	}
	if orig.Meta[metaSystemDeploy] != "" {
		t.Fatal("must not stamp system-deploy on the previous release")
	}
}

func TestDeployTenantPostgresEnvSkipsIsolatedApp(t *testing.T) {
	ctrl := &fakeTenantDeploy{
		apps: []*ct.App{{ID: "a1", Name: "postgresql-orchid-80127", Meta: metaOf("postgresql-orchid-80127")}},
		releases: map[string]*ct.Release{
			"a1": {ID: "live", Env: map[string]string{"DATABASE_URL": "postgres://old"}},
		},
	}
	next := &postgres.Instance{App: "postgresql-orchid-80127"}
	if _, err := deployTenantPostgresEnv(ctrl, "a1", nil, next); err != nil {
		t.Fatal(err)
	}
	if len(ctrl.deployed) != 0 {
		t.Fatalf("must not deploy isolated instance: %v", ctrl.deployed)
	}
}

func TestDeployTenantPostgresEnvKeepsOldPrimaryOnFailure(t *testing.T) {
	prev := &postgres.Instance{App: "postgresql-basin-73690", ServiceHost: "leader.postgresql-basin-73690.discoverd"}
	next := &postgres.Instance{App: "postgresql-orchid-80127", ServiceHost: "leader.postgresql-orchid-80127.discoverd"}
	ctrl := &fakeTenantDeploy{
		apps: []*ct.App{{ID: "shop", Name: "shop"}},
		releases: map[string]*ct.Release{
			"shop": {ID: "live", Env: map[string]string{
				"DATABASE_URL": "postgres://u:p@leader.postgresql-basin-73690.discoverd:5432/db",
			}},
		},
		deployErr: errors.New("deploy failed"),
	}
	if _, err := deployTenantPostgresEnv(ctrl, "shop", prev, next); err == nil {
		t.Fatal("deploy failure must abort so the old primary is not dropped")
	}
}

// DATA-09: a cutover deleted PG* and POSTGRES_* variables the tenant set
// itself, for example for a database outside Flynn.
func TestDeployTenantPostgresEnvKeepsUserPGVars(t *testing.T) {
	prev := &postgres.Instance{App: "postgresql-basin-73690", ServiceHost: "leader.postgresql-basin-73690.discoverd"}
	next := &postgres.Instance{App: "postgresql-orchid-80127", ServiceHost: "leader.postgresql-orchid-80127.discoverd", Role: postgres.RolePrimary}
	own := map[string]string{
		"PGHOST": "db.example.com", "PGPORT": "6432", "PGUSER": "me", "PGPASSWORD": "mine", "PGDATABASE": "legacy", "PGSSLMODE": "verify-full",
		"POSTGRES_USER": "me", "POSTGRES_PASSWORD": "mine", "POSTGRES_DB": "legacy", "POSTGRES_HOST": "db.example.com", "POSTGRES_PORT": "6432",
		"POSTGRES_URL":         "postgres://me:mine@db.example.com:6432/legacy",
		"POSTGRES_PRIMARY_URL": "postgres://me:mine@db.example.com:6432/legacy",
	}
	env := map[string]string{
		"DATABASE_URL":        "postgres://u:p@leader.postgresql-basin-73690.discoverd:5432/db",
		"FLYNN_POSTGRES":      prev.App,
		"FLYNN_POSTGRES_ROLE": "primary",
	}
	for k, v := range own {
		env[k] = v
	}
	worker := map[string]string{"PGHOST": "worker.example.com", "WORKER_URL": "postgres://u:p@leader.postgresql-basin-73690.discoverd:5432/db"}
	ctrl := &fakeTenantDeploy{
		apps: []*ct.App{{ID: "shop", Name: "shop"}},
		releases: map[string]*ct.Release{"shop": {
			ID: "live", Env: env, Processes: map[string]ct.ProcessType{"worker": {Env: worker}},
		}},
	}
	if _, err := deployTenantPostgresEnv(ctrl, "shop", prev, next); err != nil {
		t.Fatal(err)
	}
	got := ctrl.releases["shop"]
	for k, v := range own {
		if got.Env[k] != v {
			t.Errorf("tenant variable %s is now %q", k, got.Env[k])
		}
	}
	if got.Env["FLYNN_POSTGRES"] != next.App || got.Env["DATABASE_URL"] != "postgres://u:p@leader.postgresql-orchid-80127.discoverd:5432/db" {
		t.Errorf("attachment not moved: %v", got.Env)
	}
	w := got.Processes["worker"].Env
	if len(w) != 2 || w["PGHOST"] != "worker.example.com" || w["WORKER_URL"] != "postgres://u:p@leader.postgresql-orchid-80127.discoverd:5432/db" {
		t.Errorf("worker env %v", w)
	}
}

// Apps attached before the split variables were dropped still carry them.
// They follow the database instead of pointing at the stopped primary.
func TestDeployTenantPostgresEnvMovesSplitHosts(t *testing.T) {
	prev := &postgres.Instance{App: "postgresql-basin-73690", ServiceHost: "leader.postgresql-basin-73690.discoverd"}
	next := &postgres.Instance{App: "postgresql-orchid-80127", ServiceHost: "leader.postgresql-orchid-80127.discoverd", Role: postgres.RolePrimary}
	ctrl := &fakeTenantDeploy{
		apps: []*ct.App{{ID: "shop", Name: "shop"}},
		releases: map[string]*ct.Release{"shop": {ID: "live", Env: map[string]string{
			"PGHOST": "leader.postgresql-basin-73690.discoverd", "PGUSER": "u", "PGPASSWORD": "p",
			"POSTGRES_HOST": "leader.postgresql-basin-73690.discoverd",
		}}},
	}
	if _, err := deployTenantPostgresEnv(ctrl, "shop", prev, next); err != nil {
		t.Fatal(err)
	}
	env := ctrl.releases["shop"].Env
	if env["PGHOST"] != next.ServiceHost || env["POSTGRES_HOST"] != next.ServiceHost || env["PGUSER"] != "u" || env["PGPASSWORD"] != "p" {
		t.Fatalf("env %v", env)
	}
}

// An app with a second Postgres keeps that one's name and role.
func TestDeployTenantPostgresEnvLeavesAnotherInstance(t *testing.T) {
	prev := &postgres.Instance{App: "postgresql-basin-73690", ServiceHost: "leader.postgresql-basin-73690.discoverd"}
	next := &postgres.Instance{App: "postgresql-orchid-80127", ServiceHost: "leader.postgresql-orchid-80127.discoverd", Role: postgres.RolePrimary}
	ctrl := &fakeTenantDeploy{
		apps: []*ct.App{{ID: "shop", Name: "shop"}},
		releases: map[string]*ct.Release{"shop": {ID: "live", Env: map[string]string{
			"FLYNN_POSTGRES":         "postgresql-other-11111",
			"FLYNN_POSTGRES_ROLE":    "follower",
			"FLYNN_POSTGRES_LEADER":  "postgresql-other-00000",
			"DATABASE_URL":           "postgres://u:p@leader.postgresql-other-11111.discoverd:5432/db",
			"FLYNN_POSTGRES_RED_URL": "postgres://u:p@leader.postgresql-basin-73690.discoverd:5432/db",
		}}},
	}
	if _, err := deployTenantPostgresEnv(ctrl, "shop", prev, next); err != nil {
		t.Fatal(err)
	}
	env := ctrl.releases["shop"].Env
	if env["FLYNN_POSTGRES"] != "postgresql-other-11111" || env["FLYNN_POSTGRES_ROLE"] != "follower" || env["FLYNN_POSTGRES_LEADER"] != "postgresql-other-00000" ||
		env["DATABASE_URL"] != "postgres://u:p@leader.postgresql-other-11111.discoverd:5432/db" {
		t.Fatalf("the other instance's variables changed: %v", env)
	}
	if env["FLYNN_POSTGRES_RED_URL"] != "postgres://u:p@leader.postgresql-orchid-80127.discoverd:5432/db" {
		t.Fatalf("red URL %s", env["FLYNN_POSTGRES_RED_URL"])
	}
}

// An app attached to the follower that was promoted loses the follower
// markers, and the plugin's own replication and reader variables.
func TestDeployTenantPostgresEnvUpdatesTheRole(t *testing.T) {
	prev := &postgres.Instance{App: "postgresql-basin-73690", ServiceHost: "leader.postgresql-basin-73690.discoverd"}
	next := &postgres.Instance{App: "postgresql-orchid-80127", ServiceHost: "leader.postgresql-orchid-80127.discoverd", Role: postgres.RolePrimary}
	ctrl := &fakeTenantDeploy{
		apps: []*ct.App{{ID: "shop", Name: "shop"}},
		releases: map[string]*ct.Release{"shop": {ID: "live", Env: map[string]string{
			"FLYNN_POSTGRES": next.App, "FLYNN_POSTGRES_ROLE": "follower", "FLYNN_POSTGRES_LEADER": prev.App,
			"FLYNN_POSTGRES_PRIMARY_URL": "postgres://u:p@leader.postgresql-basin-73690.discoverd:5432/db",
			postgres.EnvReaderUser:       "ro", postgres.EnvReaderPassword: "ropw",
		}}},
	}
	if _, err := deployTenantPostgresEnv(ctrl, "shop", prev, next); err != nil {
		t.Fatal(err)
	}
	env := ctrl.releases["shop"].Env
	if len(env) != 2 || env["FLYNN_POSTGRES"] != next.App || env["FLYNN_POSTGRES_ROLE"] != "primary" {
		t.Fatalf("env %v", env)
	}
}

// An automatic failover keeps the service name, so the apps' env still has the
// first instance's name when the next cutover comes.
func TestDeployTenantPostgresEnvMovesTheStableName(t *testing.T) {
	previous := &postgres.Instance{App: "postgresql-aaa-11111", ServiceHost: "leader.postgresql-aaa-11111.discoverd", ServiceAlias: "postgresql-stable-00000", Role: postgres.RoleDeposed}
	promoted := &postgres.Instance{App: "postgresql-bbb-22222", ServiceHost: "leader.postgresql-bbb-22222.discoverd", Role: postgres.RolePrimary}
	ctrl := &fakeTenantDeploy{
		apps: []*ct.App{{ID: "shop", Name: "shop"}},
		releases: map[string]*ct.Release{"shop": {ID: "live", Env: map[string]string{
			"FLYNN_POSTGRES": "postgresql-stable-00000",
			"DATABASE_URL":   "postgres://u:p@leader.postgresql-stable-00000.discoverd:5432/db",
			"PGHOST":         "leader.postgresql-stable-00000.discoverd",
		}}},
	}
	if _, err := deployTenantPostgresEnv(ctrl, "shop", previous, promoted); err != nil {
		t.Fatal(err)
	}
	env := ctrl.releases["shop"].Env
	if env["FLYNN_POSTGRES"] != promoted.App || env["PGHOST"] != promoted.ServiceHost || !strings.Contains(env["DATABASE_URL"], promoted.ServiceHost) {
		t.Fatalf("env %v", env)
	}
}

// An app release holds its URLs and names no main postgres (pkg/resname).
// Moving its second postgres must not name one.
func TestCutoverNamesNoMainPostgres(t *testing.T) {
	prev := &postgres.Instance{ID: "a", App: "postgresql-a-10001", ServiceHost: "leader.postgresql-a-10001.discoverd"}
	next := &postgres.Instance{ID: "c", App: "postgresql-c-10003", ServiceHost: "leader.postgresql-c-10003.discoverd", Role: postgres.RolePrimary}
	const other = "postgres://u:p@leader.postgresql-x-10009.discoverd:5432/db"
	rel := &ct.Release{Env: map[string]string{
		"DATABASE_URL":            other,
		"FLYNN_POSTGRES_BLUE_URL": "postgres://u:p@leader.postgresql-a-10001.discoverd:5432/db",
	}}
	rewriteReleasePostgresURLs(rel, prev, next)
	if len(rel.Env) != 2 || rel.Env["DATABASE_URL"] != other || rel.Env["FLYNN_POSTGRES_BLUE_URL"] != "postgres://u:p@leader.postgresql-c-10003.discoverd:5432/db" {
		t.Errorf("env %v", rel.Env)
	}
}

// A URL can end in the host: it names no port, database or option.
func TestCutoverRewritesAURLThatEndsInTheHost(t *testing.T) {
	prev := &postgres.Instance{App: "postgresql-a-10001"}
	next := &postgres.Instance{App: "postgresql-c-10003"}
	env := map[string]string{"DATABASE_URL": "postgres://u:p@leader.postgresql-a-10001.discoverd"}
	postgres.RewriteAttachmentEnv(env, prev, next)
	if got := env["DATABASE_URL"]; got != "postgres://u:p@leader.postgresql-c-10003.discoverd" {
		t.Errorf("DATABASE_URL %s", got)
	}
}
