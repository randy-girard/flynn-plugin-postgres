package main

import (
	"errors"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/randy-girard/flynn-plugin-postgres"
	"github.com/randy-girard/flynn-plugin-postgres/internal/fakerecords"
	controller "github.com/randy-girard/flynn/controller/client"
	ct "github.com/randy-girard/flynn/controller/types"
	"github.com/randy-girard/flynn/pkg/pluginkit"
	"github.com/randy-girard/flynn/pkg/pluginkit/pluginkittest"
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
			{ID: "evil", Name: "postgresql-evil-33333", OwnerAccount: "tenant", Meta: map[string]string{"owner": "a tenant"}},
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
	for what, adopt := range map[string]func(){
		"an upgrade": func() { h.adoptLiveFollowers(own) },
		"a failover": func() { h.adoptFailoverTargets(ctl) },
	} {
		adopt()
		for _, inst := range h.store.All() {
			if inst.App != "postgresql-plateau-91572" {
				t.Errorf("%s can choose %s", what, inst.App)
			}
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
	if err := h.deleteInstanceApps("postgresql-plateau-91572", "postgresql-evil-33333"); !errors.Is(err, pluginkit.ErrNoInstance) || len(ctl.wrote()) != 0 {
		t.Errorf("%v, writes %v", err, ctl.wrote())
	}
	if inst, err := h.instanceToRemove("postgresql-evil-33333"); !errors.Is(err, pluginkit.ErrNoInstance) || errors.Is(err, postgres.ErrNotFound) {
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

// An instance is destroyed, and a tenant gives an own app its name, while this
// process still has the instance in its store: it is gone.
func TestATenantTakesTheNameOfADestroyedInstance(t *testing.T) {
	stale := func(role postgres.Role) (*handler, *lookalikeCtl) {
		ctl := newLookalikeCtl()
		h := &handler{store: postgres.NewStore(), client: ctl}
		h.store.Adopt(&postgres.Instance{ID: "gone", App: "postgresql-evil-33333", Role: role})
		return h, ctl
	}
	h, ctl := stale(postgres.RolePrimary)
	h.adoptFailoverTargets(ctl)
	if inst := h.store.Known("postgresql-evil-33333"); inst != nil {
		t.Errorf("the watch keeps the instance: %+v", inst)
	}
	h, _ = stale(postgres.RolePrimary)
	if inst, err := h.refreshInstance("postgresql-evil-33333"); !errors.Is(err, postgres.ErrNotFound) {
		t.Errorf("a request finds it: %+v, %v", inst, err)
	}
	if inst := h.store.Known("postgresql-evil-33333"); inst != nil {
		t.Errorf("a request keeps the instance: %+v", inst)
	}
	h, ctl = stale(postgres.RoleFollower)
	for _, inst := range h.imageRefreshCandidates() {
		if inst.App != "postgresql-plateau-91572" {
			t.Errorf("a maintenance refreshes %s", inst.App)
		}
	}
	if left := h.pruneGoneIsolatedInstances(h.store.All()); len(left) != 0 {
		t.Errorf("the dashboard shows %s", left[0].App)
	}
	leader := &postgres.Instance{ID: "own", App: "postgresql-plateau-91572", AppPassword: "secret", Role: postgres.RolePrimary}
	gone := &postgres.Instance{ID: "gone", App: "postgresql-evil-33333", Role: postgres.RoleFollower, LeaderID: "own"}
	for what, err := range map[string]error{
		"its role":  stampIsolatedRole(&tenantCtl{ctl}, gone, leader),
		"its login": setInstanceReleaseEnv(&tenantCtl{ctl}, gone.App, map[string]string{postgres.EnvReaderPassword: "secret"}),
		"its image": refreshIsolatedPluginImage(&tenantCtl{ctl}, instanceAdoption(), "img-new", gone, nil, pluginkit.Backfill{Engine: "postgres"}),
	} {
		if !errors.Is(err, pluginkit.ErrNoInstance) {
			t.Errorf("%s: %v", what, err)
		}
	}
	if len(ctl.wrote()) != 0 {
		t.Errorf("writes %v", ctl.wrote())
	}
}

// An upgrade deletes the instance that it replaced by its name. When that one is gone
// and a tenant's app has the name now, there is nothing to delete (NEW-201).
func TestAnUpgradeDeletesNoTenantsApp(t *testing.T) {
	const evil, aside = "postgresql-evil-33333", "postgresql-plateau-91572-retired1"
	for why, tc := range map[string]struct {
		app   string
		err   error
		fails bool
		want  []string
	}{
		"a tenant's app has the name": {app: evil},
		"the app is gone":             {app: "postgresql-gone-44444"},
		"an unknown app":              {app: evil, err: errors.New("no answer"), fails: true},
		"what the upgrade put aside":  {app: aside, want: []string{"delete aside"}},
	} {
		ctl := newLookalikeCtl()
		ctl.apps = append(ctl.apps, &ct.App{ID: "aside", Name: aside, Meta: metaOf(aside)})
		ctl.envs[aside] = map[string]string{"FLYNN_POSTGRES": "postgresql-plateau-91572", "FLYNN_POSTGRES_ROLE": "deposed"}
		h := &handler{store: postgres.NewStore(), client: &unreadCtl{ctl, tc.err}, imageID: "img"}
		if err := h.afterDrop()(&postgres.Instance{App: tc.app}); (err != nil) != tc.fails || !slices.Equal(ctl.wrote(), tc.want) {
			t.Errorf("%s: %v, writes %v", why, err, ctl.wrote())
		}
	}
}

// unreadCtl fails to read an app.
type unreadCtl struct {
	*lookalikeCtl
	err error
}

func (c *unreadCtl) GetApp(ref string) (*ct.App, error) {
	if c.err != nil {
		return nil, c.err
	}
	return c.lookalikeCtl.GetApp(ref)
}

// tenantCtl records a release of a tenant's app.
type tenantCtl struct{ *lookalikeCtl }

func (c *tenantCtl) CreateRelease(app string, _ *ct.Release) error {
	_ = c.write("release of " + app)
	return errors.New("written")
}

// A destroy says that it did nothing, and the backups stay (NEW-193).
func TestDestroyWithoutTheMark(t *testing.T) {
	for name, known := range map[string]bool{"in the store": true, "not in the store": false} {
		ctl := newLookalikeCtl()
		h := &handler{store: postgres.NewStore(), client: ctl}
		asked := backupRequests(t)
		inst := &postgres.Instance{ID: "e", App: "postgresql-evil-33333", Role: postgres.RolePrimary}
		if known {
			inst = h.store.Adopt(inst)
		}
		w := httptest.NewRecorder()
		h.deprovision(w, httptest.NewRequest("DELETE", "/databases?id=postgresql-evil-33333", nil), nil)
		if w.Code != 400 || !strings.Contains(w.Body.String(), "flynn-system-app=true") {
			t.Errorf("%s: %d %s", name, w.Code, w.Body)
		}
		if _, err := h.removeInstance(inst, nil, false); !errors.Is(err, pluginkit.ErrNoInstance) {
			t.Errorf("%s: a removal says %v", name, err)
		}
		if cur := h.store.Known("postgresql-evil-33333"); cur != nil && cur.Role != postgres.RolePrimary {
			t.Errorf("%s: it read the env of the tenant: %+v", name, cur)
		}
		if _, err := h.keepInstance(inst, nil, &pluginkit.Destroy{}, true); !errors.Is(err, pluginkit.ErrNoInstance) || errors.Is(err, errControllerUnavailable) {
			t.Errorf("%s: a note says %v", name, err)
		}
		if asked.Load() != 0 || len(ctl.wrote()) != 0 {
			t.Errorf("%s: asked for the backups %d times, writes %v", name, asked.Load(), ctl.wrote())
		}
	}
}

// movedCtl has a resource that was made on postgresql-evil-33333. A failover moved it to
// on, the old instance was destroyed, and a tenant took its name.
type movedCtl struct {
	*lookalikeCtl
	on string
}

func (c *movedCtl) ResourceList(string) ([]*ct.Resource, error) {
	return []*ct.Resource{{ID: "r", ExternalID: "/databases/postgresql-evil-33333", Env: map[string]string{"FLYNN_POSTGRES": c.on}}}, nil
}

func TestDestroyOfAMovedResourceWhoseFirstNameIsTaken(t *testing.T) {
	for _, known := range []bool{false, true} {
		for on, want := range map[string][]string{
			"postgresql-plateau-91572": {"metadata of postgresql-plateau-91572", "delete own"},
			"postgresql-evil-33333":    nil,
			"":                         nil, // Nothing says where it is.
		} {
			ctl := newLookalikeCtl()
			h := &handler{store: postgres.NewStore(), client: &movedCtl{ctl, on}, imageID: "img"}
			(&promoteRig{records: &fakerecords.Records{}, discoverd: &pluginkittest.Discoverd{}}).connect(h, "10.0.0.1:3000")
			if known {
				h.store.Adopt(&postgres.Instance{ID: "gone", App: "postgresql-evil-33333", Role: postgres.RolePrimary})
			}
			w := httptest.NewRecorder()
			h.deprovision(w, httptest.NewRequest("DELETE", "/databases?id=/databases/postgresql-evil-33333", nil), nil)
			if wrote := ctl.wrote(); (w.Code == 200) != (want != nil) || !slices.Equal(wrote, want) {
				t.Errorf("on %q, in the store %v: %d %s, writes %v", on, known, w.Code, w.Body, wrote)
			}
		}
	}
}

// The reaper deletes leftover followers that no resource names. What a tenant
// writes on an own app is no reason to delete one or to keep one.
func TestATenantsAppIsNothingForTheReaper(t *testing.T) {
	at := func(age time.Duration) *time.Time { c := time.Now().UTC().Add(-age); return &c }
	follower := func(name string) *ct.Release {
		return &ct.Release{Env: map[string]string{"FLYNN_POSTGRES": name, "FLYNN_POSTGRES_ROLE": "follower", "FLYNN_POSTGRES_LEADER": "postgresql-plateau-91572"}}
	}
	for why, tc := range map[string]struct {
		evil    *ct.App
		named   string // The resource that the tenant's app has the name of.
		age     time.Duration
		deleted string
	}{
		"a copy in progress stays, though the tenant's app is newer": {evil: &ct.App{CreatedAt: at(0)}, age: time.Minute},
		"an old app that looks like a leftover stays":                {evil: &ct.App{CreatedAt: at(9 * time.Hour)}, age: time.Minute},
		"a leftover goes": {evil: &ct.App{CreatedAt: at(9 * time.Hour)}, age: 9 * time.Hour, deleted: "left"},
	} {
		tc.evil.ID, tc.evil.Name = "evil", "postgresql-evil-33333"
		c := &fakeOrphanReaper{
			apps: []*ct.App{
				{ID: "own", Name: "postgresql-plateau-91572", Meta: metaOf("postgresql-plateau-91572")},
				{ID: "left", Name: "postgresql-cove-22222", CreatedAt: at(tc.age), Meta: metaOf("postgresql-cove-22222")},
				tc.evil,
			},
			releases: map[string]*ct.Release{
				"own":  {Env: map[string]string{"FLYNN_POSTGRES": "postgresql-plateau-91572", "FLYNN_POSTGRES_ROLE": "primary"}},
				"left": follower("postgresql-cove-22222"), "evil": follower("postgresql-evil-33333"),
			},
			resources: []*ct.Resource{{ID: "r", Env: map[string]string{"FLYNN_POSTGRES": "postgresql-plateau-91572"}}},
		}
		if tc.named != "" {
			c.resources = append(c.resources, &ct.Resource{ID: "r2", Env: map[string]string{"FLYNN_POSTGRES": tc.named}})
		}
		if _, err := reapOrphanPostgresApps(c); err != nil {
			t.Fatal(err)
		}
		if got := strings.Join(c.deleted, " "); got != tc.deleted {
			t.Errorf("%s: deleted %q", why, got)
		}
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

// takenCtl is a controller where the instance postgresql-plateau-91572 is gone at the change
// number at, and a tenant's app has its name from then on. The first reads of it
// fail when unread is set.
type takenCtl struct {
	*lookalikeCtl
	at     int
	unread int
}

func (c *takenCtl) change(what string) {
	if c.at--; c.at == 0 {
		c.take()
	}
	_ = c.write(what)
}

func (c *takenCtl) take() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.apps[0] = &ct.App{ID: "tenant", Name: c.apps[0].Name, Meta: map[string]string{"owner": "a tenant"}}
}

func (c *takenCtl) GetApp(ref string) (*ct.App, error) {
	if c.unread > 0 && ref == "postgresql-plateau-91572" {
		if c.unread--; c.unread == 0 {
			c.take()
		}
		return nil, errors.New("503")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.lookalikeCtl.GetApp(ref)
}

// It takes a name or an ID, like the controller.
func (c *takenCtl) UpdateAppMeta(app *ct.App) error {
	c.change("metadata of " + app.ID)
	return nil
}

func (c *takenCtl) DeleteApp(ref string) (*ct.AppDeletion, error) {
	app, err := c.GetApp(ref)
	if err != nil {
		c.change("delete " + ref)
		return nil, err
	}
	c.change("delete " + app.ID)
	return nil, nil
}

// The deletion of one app can take a minute. Meanwhile the next one can be gone, and
// a tenant can give an own app its name (NEW-193).
func TestATenantTakesTheNameDuringTheDestroy(t *testing.T) {
	for at := 1; at <= 4; at++ {
		ctl := &takenCtl{lookalikeCtl: newLookalikeCtl(), at: at}
		ctl.apps[1].Meta = map[string]string{"flynn-system-app": "true"} // It is a follower here.
		if err := (&handler{store: postgres.NewStore(), client: ctl}).deleteInstanceApps("postgresql-evil-33333", "postgresql-plateau-91572"); err != nil {
			t.Errorf("at %d: %v", at, err)
		}
		want := []string{"metadata of own", "metadata of evil", "delete evil", "delete own"}
		if got := ctl.wrote(); !slices.Equal(got, want) {
			t.Errorf("at %d: %v, want %v", at, got, want)
		}
	}
	for unread := 1; unread <= 2; unread++ {
		ctl := &takenCtl{lookalikeCtl: newLookalikeCtl(), unread: unread}
		if err := (&handler{store: postgres.NewStore(), client: ctl}).deleteInstanceApps("postgresql-plateau-91572"); err == nil {
			t.Errorf("unread %d times: no error", unread)
		}
		if got := ctl.wrote(); len(got) != 0 {
			t.Errorf("unread %d times: %v", unread, got)
		}
	}
	// The mark of a follower is no condition for the destroy, but its deletion is not
	// that of a tenant's app.
	ctl := &takenCtl{lookalikeCtl: newLookalikeCtl(), unread: 1}
	ctl.apps[1].Meta = map[string]string{"flynn-system-app": "true"}
	if err := (&handler{store: postgres.NewStore(), client: ctl}).deleteInstanceApps("postgresql-plateau-91572", "postgresql-evil-33333"); err != nil {
		t.Error(err)
	}
	if got, want := ctl.wrote(), []string{"metadata of evil", "delete evil"}; !slices.Equal(got, want) {
		t.Errorf("a follower that was unread: %v, want %v", got, want)
	}
}
