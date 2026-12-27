package main

import (
	"testing"
	"time"

	"github.com/randy-girard/flynn-plugin-postgres"
	controller "github.com/randy-girard/flynn/controller/client"
	ct "github.com/randy-girard/flynn/controller/types"
)

// dropCtl is the controller as the upgrade after-drop hook sees it.
type dropCtl struct {
	controller.Client
	apps      []*ct.App
	rel       map[string]*ct.Release
	resources []*ct.Resource
	deleted   []string
}

func (f *dropCtl) AppList() ([]*ct.App, error)              { return f.apps, nil }
func (f *dropCtl) ResourceListAll() ([]*ct.Resource, error) { return f.resources, nil }
func (f *dropCtl) GetApp(ref string) (*ct.App, error) {
	for _, app := range f.apps {
		if app.ID == ref || app.Name == ref {
			return app, nil
		}
	}
	return nil, controller.ErrNotFound
}
func (f *dropCtl) GetAppRelease(id string) (*ct.Release, error) {
	if r := f.rel[id]; r != nil {
		return r, nil
	}
	return nil, controller.ErrNotFound
}
func (f *dropCtl) DeleteApp(id string) (*ct.AppDeletion, error) {
	f.deleted = append(f.deleted, id)
	return &ct.AppDeletion{}, nil
}

const oldPrimary = "postgresql-harbor-48291"

// The old primary after an upgrade replaced it. Tenant B (another account)
// set X=<old primary> on its own app; nothing attaches it to the resource.
func upgradedCluster() *dropCtl {
	return &dropCtl{
		apps: []*ct.App{
			{ID: "old-id", Name: oldPrimary, Meta: metaOf(oldPrimary)},
			{ID: "b-id", Name: "b-web", OwnerAccount: "user:b"},
		},
		rel: map[string]*ct.Release{
			"old-id": {Env: map[string]string{"FLYNN_POSTGRES": oldPrimary, "FLYNN_POSTGRES_ROLE": "deposed"}},
			"b-id":   {Env: map[string]string{"X": oldPrimary}},
		},
	}
}

// CORE-37-F1: the plugin's copy of the guard counted any tenant's env, so
// tenant B kept the old primary ("upgrade after-drop kept data").
func TestUpgradeDropIgnoresOtherAccountsUnattachedEnv(t *testing.T) {
	c := upgradedCluster()
	h := &handler{client: c, imageID: "img"}
	if err := h.afterDrop()(&postgres.Instance{App: oldPrimary}); err != nil {
		t.Fatalf("after-drop refused because of another account's env: %v", err)
	}
	if len(c.deleted) != 1 || c.deleted[0] != oldPrimary {
		t.Fatalf("deleted %v, want the old primary", c.deleted)
	}
}

// An app attached to a resource that still points at the old primary keeps it.
func TestUpgradeDropKeepsAttachedConsumer(t *testing.T) {
	c := upgradedCluster()
	url := "postgres://u:pw@leader." + oldPrimary + ".discoverd:5432/db"
	c.apps = append(c.apps, &ct.App{ID: "a-id", Name: "a-web", OwnerAccount: "user:a"})
	c.rel["a-id"] = &ct.Release{Env: map[string]string{"DATABASE_URL": url}}
	c.resources = []*ct.Resource{{ID: "res", Env: map[string]string{"FLYNN_POSTGRES": oldPrimary, "DATABASE_URL": url}, Apps: []string{"a-id"}}}
	h := &handler{client: c, imageID: "img"}
	if err := h.afterDrop()(&postgres.Instance{App: oldPrimary}); err == nil {
		t.Fatal("an attached consumer must keep the old primary")
	}
	if len(c.deleted) != 0 {
		t.Fatalf("deleted %v", c.deleted)
	}
}

// CORE-37-F1, orphan reaper: tenant B's env naming a finished follower must
// not stop the reaper from deleting it.
func TestReapOrphanIgnoresOtherAccountsUnattachedEnv(t *testing.T) {
	old := time.Now().UTC().Add(-2 * time.Hour)
	c := &fakeOrphanReaper{
		apps: []*ct.App{
			{ID: "basin-id", Name: "postgresql-basin-73690", Meta: metaOf("postgresql-basin-73690")},
			{ID: "meadow-id", Name: "postgresql-meadow-99423", CreatedAt: &old, Meta: metaOf("postgresql-meadow-99423")},
			{ID: "b-id", Name: "b-web", OwnerAccount: "user:b"},
		},
		releases: map[string]*ct.Release{
			"basin-id":  {Env: map[string]string{"FLYNN_POSTGRES": "postgresql-basin-73690", "FLYNN_POSTGRES_ROLE": "primary"}},
			"meadow-id": {Env: map[string]string{"FLYNN_POSTGRES": "postgresql-meadow-99423", "FLYNN_POSTGRES_ROLE": "follower", "FLYNN_POSTGRES_LEADER": "postgresql-basin-73690"}},
			"b-id":      {Env: map[string]string{"X": "postgresql-meadow-99423"}},
		},
		resources: []*ct.Resource{
			{ExternalID: "res-basin", Env: map[string]string{"FLYNN_POSTGRES": "postgresql-basin-73690"}},
		},
	}
	deleted, err := reapOrphanPostgresApps(c)
	if err != nil {
		t.Fatal(err)
	}
	if len(deleted) != 1 || deleted[0] != "postgresql-meadow-99423" {
		t.Fatalf("deleted %v, want the finished follower", deleted)
	}
}
