package main

import (
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/randy-girard/flynn-plugin-postgres"
	controller "github.com/randy-girard/flynn/controller/client"
	ct "github.com/randy-girard/flynn/controller/types"
	"github.com/randy-girard/flynn/pkg/pluginkit"
)

// lookalikeCtl has an instance and the app of a tenant that is named and
// configured like a follower of it.
type lookalikeCtl struct {
	controller.Client
	apps   []*ct.App
	envs   map[string]map[string]string
	mu     sync.Mutex
	writes []string
}

func (c *lookalikeCtl) AppList() ([]*ct.App, error)              { return c.apps, nil }
func (c *lookalikeCtl) ResourceListAll() ([]*ct.Resource, error) { return nil, nil }
func (c *lookalikeCtl) ResourceList(string) ([]*ct.Resource, error) {
	return nil, nil
}
func (c *lookalikeCtl) GetApp(ref string) (*ct.App, error) {
	for _, app := range c.apps {
		if app.ID == ref || app.Name == ref {
			return app, nil
		}
	}
	return nil, controller.ErrNotFound
}
func (c *lookalikeCtl) GetAppRelease(ref string) (*ct.Release, error) {
	app, err := c.GetApp(ref)
	if err != nil {
		return nil, err
	}
	return &ct.Release{ID: "rel-" + app.ID, AppID: app.ID, ArtifactIDs: []string{"old"}, Env: c.envs[app.Name]}, nil
}
func (c *lookalikeCtl) GetRelease(string) (*ct.Release, error) { return nil, controller.ErrNotFound }
func (c *lookalikeCtl) GetFormation(string, string) (*ct.Formation, error) {
	return nil, controller.ErrNotFound
}

func newLookalikeCtl() *lookalikeCtl {
	return &lookalikeCtl{
		apps: []*ct.App{
			{ID: "own", Name: "postgresql-plateau-91572", Meta: map[string]string{"flynn-system-app": "true"}},
			{ID: "evil", Name: "postgresql-evil-33333", Meta: map[string]string{"owner": "a tenant"}},
		},
		envs: map[string]map[string]string{
			"postgresql-plateau-91572": {"FLYNN_POSTGRES": "postgresql-plateau-91572", "FLYNN_POSTGRES_ROLE": "primary", "PGPASSWORD": "p", "FLYNN_RESOURCE_ID": "o"},
			"postgresql-evil-33333":    {"FLYNN_POSTGRES": "postgresql-evil-33333", "FLYNN_POSTGRES_ROLE": "follower", "FLYNN_POSTGRES_LEADER": "postgresql-plateau-91572", "FLYNN_POSTGRES_AUTO_FAILOVER": "true", "FLYNN_RESOURCE_ID": "e", postgres.EnvReaderUser: "app"},
		},
	}
}

// Only the platform can mark an app as a system app, so any other one is no
// instance, whatever its name and its env say (NEW-193).
func TestATenantsAppIsNoInstance(t *testing.T) {
	ctl := newLookalikeCtl()
	h := &handler{store: postgres.NewStore(), client: ctl}
	for _, ref := range []string{"postgresql-evil-33333", "evil", "e"} {
		if inst := loadLivePostgres(ctl, ref); inst != nil {
			t.Errorf("%s is loaded as %s", ref, inst.App)
		}
	}
	own := loadLivePostgres(ctl, "own")
	if own == nil || loadLivePostgres(ctl, "o") == nil {
		t.Fatal("the instance is not loaded")
	}
	all, err := h.liveInstances()
	if err != nil || len(all) != 1 || all[0].App != "postgresql-plateau-91572" {
		t.Errorf("instances %v, %v", all, err)
	}
	if names, err := liveFollowerAppNames(ctl, own); err != nil || len(names) != 0 {
		t.Errorf("followers %v, %v", names, err)
	}
	if used, err := h.followerReaders(); err != nil || len(used) != 0 {
		t.Errorf("logins of followers %v, %v", used, err)
	}
	h.adoptLiveFollowers(own)
	h.adoptFailoverTargets(ctl)
	for _, inst := range h.store.All() {
		if inst.App != "postgresql-plateau-91572" {
			t.Errorf("a failover can choose %s", inst.App)
		}
	}
}

func (c *lookalikeCtl) UpdateAppMeta(app *ct.App) error {
	return c.write("metadata of " + app.Name)
}
func (c *lookalikeCtl) DeleteApp(ref string) (*ct.AppDeletion, error) {
	return nil, c.write("delete " + ref)
}

func (c *lookalikeCtl) write(what string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.writes = append(c.writes, what)
	return nil
}

// wrote waits a moment, because an app is deleted in the background.
func (c *lookalikeCtl) wrote() []string {
	time.Sleep(20 * time.Millisecond)
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.writes
}

// A tenant can write any metadata on an own app, also what the plugin records on
// an instance. It moves, stops and deletes nothing.
func TestATenantsAppIsNoRecordOfAnInstance(t *testing.T) {
	ctl := newLookalikeCtl()
	h := &handler{store: postgres.NewStore(), client: ctl}
	if err := h.deleteInstanceApps("postgresql-evil-33333"); err != nil || len(ctl.wrote()) != 0 {
		t.Errorf("%v, writes %v", err, ctl.wrote())
	}
	if inst, err := h.instanceToRemove("postgresql-evil-33333"); !errors.Is(err, postgres.ErrNotFound) {
		t.Errorf("it can be removed: %v, %v", inst, err)
	}
	ctl.apps[1].Meta[pluginkit.MetaSwitch] = `{"original":"postgresql-plateau-91572","temp":"postgresql-evil-33333"}`
	if found, err := h.storedSwitches("postgresql-plateau-91572"); err != nil || len(found) != 0 {
		t.Errorf("switches of the instance: %v, %v", found, err)
	}
	ctl.apps[1].Meta = map[string]string{deletingMeta: "2026-01-02T03:04:05Z"}
	if err := h.redeleteInstances(); err != nil || len(ctl.wrote()) != 0 {
		t.Errorf("deleted again: %v, writes %v", err, ctl.wrote())
	}
}

// metaOf is the metadata of the app name: that of a system app when it is an
// instance.
func metaOf(name string) map[string]string {
	app := &ct.App{Name: name, Meta: map[string]string{"flynn-system-app": "true"}}
	if _, aside := pluginkit.RetiredFrom(app, postgres.IsolatedInstanceApp); aside || postgres.IsolatedInstanceApp(name) {
		return app.Meta
	}
	return nil
}
