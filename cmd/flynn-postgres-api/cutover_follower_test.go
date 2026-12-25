package main

import (
	"strings"
	"testing"

	"github.com/randy-girard/flynn-plugin-postgres"
	ct "github.com/randy-girard/flynn/controller/types"
)

// A replaced follower can be an old primary that rejoined after a failover.
// The apps on the name its primary serves are the primary's. Its replacement
// is read-only and must not get them, however many failovers there were and
// whichever API process ran them.
func TestReplacingAFollowerLeavesThePrimarysApps(t *testing.T) {
	for _, tc := range []struct {
		name  string
		chain func(t *testing.T, s *postgres.Store, a, b *postgres.Instance) (old, primary string)
	}{
		{"one failover", func(t *testing.T, s *postgres.Store, a, b *postgres.Instance) (string, string) {
			failOver(t, s, a.ID, b.ID)
			return a.ID, b.ID
		}},
		{"failed back", func(t *testing.T, s *postgres.Store, a, b *postgres.Instance) (string, string) {
			failOver(t, s, a.ID, b.ID)
			failOver(t, s, b.ID, a.ID)
			return b.ID, a.ID
		}},
		{"on to a third", func(t *testing.T, s *postgres.Store, a, b *postgres.Instance) (string, string) {
			if _, err := s.PromoteKeepingService(b.ID); err != nil {
				t.Fatal(err)
			}
			c, _, err := s.Provision(postgres.ProvisionRequest{Tenant: "shop", Follow: b.ID, AutoFailover: true})
			if err != nil {
				t.Fatal(err)
			}
			failOver(t, s, b.ID, c.ID)
			return b.ID, c.ID
		}},
	} {
		for _, stale := range []bool{false, true} {
			name := tc.name
			if stale {
				name += ", run by the other process"
			}
			t.Run(name, func(t *testing.T) {
				s := postgres.NewStore()
				a, _, err := s.Provision(postgres.ProvisionRequest{App: "shop"})
				if err != nil {
					t.Fatal(err)
				}
				b, _, err := s.Provision(postgres.ProvisionRequest{Tenant: "shop", Follow: a.ID, AutoFailover: true})
				if err != nil {
					t.Fatal(err)
				}
				oldID, primaryID := tc.chain(t, s, a, b)
				nf, _, err := s.ProvisionTrusted(postgres.ProvisionRequest{Follow: primaryID, Tenant: "shop"})
				if err != nil {
					t.Fatal(err)
				}
				old, primary := storeGet(t, s, oldID), storeGet(t, s, primaryID)
				url := "postgres://u:p@leader." + a.App + ".discoverd:5432/db"
				rig := followerRig(t, s, url, a.App)
				rig.ctl.addApp(primary.App, map[string]string{"FLYNN_POSTGRES_ROLE": "primary", postgres.EnvServiceAlias: primary.ServiceAlias})
				if stale {
					// This process knows neither the name the primary took
					// over nor that old no longer serves it.
					s.SetServiceAlias(primaryID, "")
					old.ServiceAlias = a.App
				}
				if err := rig.h.cutoverAttachedApps(old, nf); err != nil {
					t.Fatal(err)
				}
				if got := rig.ctl.currentRelease(t, "shop").Env["DATABASE_URL"]; got != url || rig.ctl.resources[0].Env["DATABASE_URL"] != url {
					t.Fatalf("the app moved from the primary to %s", got)
				}
			})
		}
	}
}

// An app attached to the follower itself does move to the replacement.
func TestReplacingAFollowerMovesItsOwnApps(t *testing.T) {
	s := postgres.NewStore()
	a, _, err := s.Provision(postgres.ProvisionRequest{App: "shop"})
	if err != nil {
		t.Fatal(err)
	}
	old, _, err := s.Provision(postgres.ProvisionRequest{Tenant: "shop", Follow: a.ID})
	if err != nil {
		t.Fatal(err)
	}
	nf, _, err := s.ProvisionTrusted(postgres.ProvisionRequest{Follow: a.ID, Tenant: "shop"})
	if err != nil {
		t.Fatal(err)
	}
	rig := followerRig(t, s, "postgres://u:p@leader."+old.App+".discoverd:5432/db", old.App)
	rig.ctl.addApp(a.App, map[string]string{"FLYNN_POSTGRES_ROLE": "primary"})
	if err := rig.h.cutoverAttachedApps(old, nf); err != nil {
		t.Fatal(err)
	}
	if got, want := rig.ctl.currentRelease(t, "shop").Env["DATABASE_URL"], "postgres://u:p@leader."+nf.App+".discoverd:5432/db"; got != want {
		t.Fatalf("the follower's app is on %s, want %s", got, want)
	}
}

// Each API process has its own store. This one knew the primary only as a
// follower; the other one ran the failover that gave it its served name.
func TestManualPromoteAfterTheOtherProcessFailedOver(t *testing.T) {
	rig, leader, fol := newPromoteRig(t, false)
	const gone = "postgresql-gone-22222"
	goneURL := strings.ReplaceAll(leader.ConnectionURL(), leader.App, gone)
	rig.ctl.addApp(leader.App, map[string]string{"FLYNN_POSTGRES": leader.App, "FLYNN_POSTGRES_ROLE": "primary", postgres.EnvServiceAlias: gone})
	env := func() map[string]string { return map[string]string{"DATABASE_URL": goneURL, "FLYNN_POSTGRES": gone} }
	rig.ctl.addApp("shop", env())
	rig.ctl.resources = []*ct.Resource{{ID: "res-gone", ExternalID: "/clusters/gone", Apps: []string{"shop"}, Env: env()}}
	if rec := rig.post("/databases/"+fol.ID+"/promote", "{}"); rec.Code != 200 {
		t.Fatalf("promote %d %s", rec.Code, rec.Body.String())
	}
	if got := rig.ctl.currentRelease(t, "shop").Env["DATABASE_URL"]; !strings.Contains(got, "@"+fol.ServiceHost+":") {
		t.Fatalf("the app is not on %s: %s", fol.ServiceHost, got)
	}
}

// A process type's own environment that names no postgres inherits the app's. It
// must not get the name of an instance that is not the app's main one.
func TestCutoverAddsNoPostgresToAProcessEnv(t *testing.T) {
	prev := &postgres.Instance{ID: "a", App: "postgresql-a-10001", ServiceHost: "leader.postgresql-a-10001.discoverd"}
	next := &postgres.Instance{ID: "c", App: "postgresql-c-10003", ServiceHost: "leader.postgresql-c-10003.discoverd", Role: postgres.RolePrimary}
	rel := &ct.Release{Env: map[string]string{"FLYNN_POSTGRES": "postgresql-x-10009"}, Processes: map[string]ct.ProcessType{
		"web":    {Env: map[string]string{"WEB_CONCURRENCY": "2"}},
		"worker": {Env: map[string]string{"FLYNN_POSTGRES": "postgresql-a-10001"}},
	}}
	rewriteReleasePostgresURLs(rel, prev, next)
	if _, ok := rel.Processes["web"].Env["FLYNN_POSTGRES"]; ok {
		t.Errorf("web %v", rel.Processes["web"].Env)
	}
	if got := rel.Processes["worker"].Env["FLYNN_POSTGRES"]; got != next.App || rel.Env["FLYNN_POSTGRES"] != "postgresql-x-10009" {
		t.Errorf("worker names %s, the app %s", got, rel.Env["FLYNN_POSTGRES"])
	}
}

// The process that holds the failover lease now may not have run the last
// failover. The next one must hand on the name the apps use.
func TestFailoverWatchLearnsTheServedName(t *testing.T) {
	s := postgres.NewStore()
	s.Adopt(&postgres.Instance{ID: "b", App: "postgresql-b-10002", Role: postgres.RolePrimary})
	rig := followerRig(t, s, "", "")
	rig.ctl.listApps = true
	rig.ctl.addApp("postgresql-b-10002", map[string]string{"FLYNN_POSTGRES": "postgresql-b-10002", "FLYNN_POSTGRES_ROLE": "primary", postgres.EnvServiceAlias: "postgresql-a-10001"})
	rig.h.adoptFailoverTargets(rig.ctl)
	if got := storeGet(t, s, "b").StableService(); got != "postgresql-a-10001" {
		t.Fatalf("the primary serves %s", got)
	}
}

func followerRig(t *testing.T, s *postgres.Store, url, instance string) *promoteRig {
	t.Helper()
	rig, _, _ := newPromoteRig(t, false)
	env := func() map[string]string { return map[string]string{"DATABASE_URL": url, "FLYNN_POSTGRES": instance} }
	rig.h.store = s
	rig.ctl.addApp("shop", env())
	rig.ctl.resources = []*ct.Resource{{ID: "res-a", ExternalID: "/clusters/a", Apps: []string{"shop"}, Env: env()}}
	return rig
}

func failOver(t *testing.T, s *postgres.Store, from, to string) {
	t.Helper()
	if _, err := s.PromoteKeepingService(to); err != nil {
		t.Fatal(err)
	}
	if _, err := s.ConvertDeposedToFollower(from, to); err != nil {
		t.Fatal(err)
	}
	if got := storeGet(t, s, from); got.ServiceAlias != "" {
		t.Errorf("follower %s still says it serves %s", got.App, got.ServiceAlias)
	}
}

func storeGet(t *testing.T, s *postgres.Store, id string) *postgres.Instance {
	t.Helper()
	inst, err := s.Get(id)
	if err != nil {
		t.Fatal(err)
	}
	return inst
}
