package main

import (
	"testing"

	"github.com/randy-girard/flynn-plugin-postgres"
	ct "github.com/randy-girard/flynn/controller/types"
)

// NEW-113: the old primary is a replica that took over postgresql-a-10001 in
// a failover, so the resource and its app still use that name. Promoting its
// follower moves them, and leaves the app's other postgres alone.
func TestCutoverMovesAppsOfAFailedOverPrimary(t *testing.T) {
	prev := &postgres.Instance{ID: "b", App: "postgresql-b-10002", ServiceHost: "leader.postgresql-b-10002.discoverd", ServiceAlias: "postgresql-a-10001"}
	next := &postgres.Instance{ID: "c", App: "postgresql-c-10003", ServiceHost: "leader.postgresql-c-10003.discoverd", Role: postgres.RolePrimary}
	const goneURL, other = "postgres://u:p@leader.postgresql-a-10001.discoverd:5432/db", "postgres://u:x@leader.postgresql-x-10009.discoverd:5432/db"
	const want = "postgres://u:p@leader.postgresql-c-10003.discoverd:5432/db"
	rows := []*ct.Resource{
		{ID: "res-a", ExternalID: "/clusters/a", Env: map[string]string{"DATABASE_URL": goneURL, "FLYNN_POSTGRES": "postgresql-a-10001"}},
		{ID: "res-x", ExternalID: "/clusters/x", Env: map[string]string{"DATABASE_URL": other, "FLYNN_POSTGRES": "postgresql-x-10009"}},
	}
	h := newHandler(postgres.NewStore())
	h.listAllResources = func() ([]*ct.Resource, error) { return rows, nil }
	if err := h.cutoverAttachedApps(prev, next); err != nil {
		t.Fatal(err)
	}
	if rows[0].Env["DATABASE_URL"] != want || rows[0].Env["FLYNN_POSTGRES"] != next.App {
		t.Errorf("the resource did not move: %v", rows[0].Env)
	}
	if rows[1].Env["DATABASE_URL"] != other || rows[1].Env["FLYNN_POSTGRES"] != "postgresql-x-10009" {
		t.Errorf("the other resource changed: %v", rows[1].Env)
	}

	ctl := &fakeTenantDeploy{apps: []*ct.App{{ID: "shop", Name: "shop"}, {ID: "blog", Name: "blog"}}, releases: map[string]*ct.Release{
		"shop": {ID: "live", Env: map[string]string{"DATABASE_URL": goneURL, "FLYNN_POSTGRES": "postgresql-a-10001", "OTHER_URL": other}},
		"blog": {ID: "live2", Env: map[string]string{"DATABASE_URL": other, "FLYNN_POSTGRES": "postgresql-x-10009", "FLYNN_POSTGRES_ROLE": "follower", "AMBER_URL": goneURL}},
	}}
	for _, app := range []string{"shop", "blog"} {
		if _, err := deployTenantPostgresEnv(ctl, app, prev, next); err != nil {
			t.Fatal(err)
		}
	}
	if shop := ctl.releases["shop"].Env; shop["DATABASE_URL"] != want || shop["FLYNN_POSTGRES"] != next.App || shop["OTHER_URL"] != other {
		t.Errorf("shop %v", shop)
	}
	if blog := ctl.releases["blog"].Env; blog["AMBER_URL"] != want || blog["DATABASE_URL"] != other || blog["FLYNN_POSTGRES"] != "postgresql-x-10009" || blog["FLYNN_POSTGRES_ROLE"] != "follower" {
		t.Errorf("blog's main postgres is another instance: %v", blog)
	}
}

// Another API process may have run the failover that gave an instance its
// service name.
func TestAdoptLearnsTheServedName(t *testing.T) {
	s := postgres.NewStore()
	s.Adopt(&postgres.Instance{ID: "b", App: "postgresql-b-10002", Role: postgres.RolePrimary})
	s.Adopt(&postgres.Instance{ID: "b", App: "postgresql-b-10002", Role: postgres.RolePrimary, ServiceAlias: "postgresql-a-10001"})
	if got, err := s.Get("b"); err != nil || got.StableService() != "postgresql-a-10001" {
		t.Fatalf("serves %q, %v", got.StableService(), err)
	}
}
