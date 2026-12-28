package main

import (
	"errors"
	"net/url"
	"strings"
	"sync"
	"testing"

	"github.com/randy-girard/flynn-plugin-postgres"
	ct "github.com/randy-girard/flynn/controller/types"
)

// DATA-47: a follower's own login on its leader. It must go when the follow
// fails, and read what is made later.

// readerSQL records what the plugin runs, as "database: statement".
type readerSQL struct {
	mu   sync.Mutex
	ran  []string
	fail func(db, query string) error
}

func recordReaderSQL(t *testing.T, readers ...string) *readerSQL {
	t.Helper()
	r := &readerSQL{}
	orig := runSQL
	t.Cleanup(func() { readerDrops.Wait(); runSQL = orig })
	runSQL = func(connURL, query string) (string, error) {
		u, err := url.Parse(connURL)
		if err != nil {
			return "", err
		}
		db := strings.Trim(u.Path, "/")
		r.mu.Lock()
		defer r.mu.Unlock()
		r.ran = append(r.ran, db+": "+query)
		if r.fail != nil {
			if err := r.fail(db, query); err != nil {
				return "", err
			}
		}
		switch {
		case query == sqlFollower: // It is connected, and has everything.
			return "1|71|0|0", nil
		case query == sqlReplayBytes:
			return "1|0", nil
		case query == sqlWalBytes:
			return "0", nil
		case query == followerReadersSQL:
			return strings.Join(readers, "\n") + "\n", nil
		case strings.Contains(query, "FROM pg_database"):
			return "app_db\nsales\n", nil
		}
		return "", nil
	}
	return r
}

func (r *readerSQL) has(db, part string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, line := range r.ran {
		if strings.HasPrefix(line, db+": ") && strings.Contains(line, part) {
			return true
		}
	}
	return false
}

// failingStart fails one step of starting an instance.
type failingStart struct {
	deleteCtl
	step string
}

func (c failingStart) at(step string) error {
	if c.step == step {
		return errors.New("controller: " + step + " failed")
	}
	return nil
}

func (c failingStart) CreateApp(app *ct.App) error {
	if err := c.at("app"); err != nil {
		return err
	}
	return c.sizeCtl.CreateApp(app)
}

func (c failingStart) CreateRelease(app string, rel *ct.Release) error {
	if err := c.at("release"); err != nil {
		return err
	}
	return c.sizeCtl.CreateRelease(app, rel)
}

func (c failingStart) ScaleAppRelease(app, rel string, opts ct.ScaleOptions) error {
	if err := c.at("scale"); err != nil {
		return err
	}
	return c.sizeCtl.ScaleAppRelease(app, rel, opts)
}

func TestStartIsolatedFollowerDropsReaderWhenAppCreateFails(t *testing.T) {
	for _, step := range []string{"app", "release", "scale", "grant"} {
		t.Run(step, func(t *testing.T) {
			h := newHandler(postgres.NewStore())
			h.client, h.imageID = failingStart{deleteCtl{newSizeCtl(t, true)}, step}, "00000000-0000-0000-0000-0000000000aa"
			leader, _, err := h.store.Provision(postgres.ProvisionRequest{App: "web"})
			if err != nil {
				t.Fatal(err)
			}
			fol, _, err := h.store.Provision(postgres.ProvisionRequest{App: "web", As: "REPLICA", Follow: leader.ID})
			if err != nil {
				t.Fatal(err)
			}
			sql := recordReaderSQL(t)
			if step == "grant" {
				sql.fail = func(_, query string) error {
					if strings.Contains(query, "GRANT SELECT ON ALL TABLES") {
						return errors.New("psql: exit status 1: ERROR: deadlock detected")
					}
					return nil
				}
			}
			if err := h.startInstance(fol); err == nil {
				t.Fatal("fixture: the start did not fail")
			}
			readerDrops.Wait()
			if !sql.has("app_db", "CREATE ROLE "+fol.ReaderUser) && !sql.has(leader.Databases[0].Name, "CREATE ROLE "+fol.ReaderUser) {
				t.Fatalf("fixture: no login was made: %q", sql.ran)
			}
			if !sql.has(leader.Databases[0].Name, "DROP ROLE IF EXISTS "+fol.ReaderUser) {
				t.Fatalf("%s stays on the leader", fol.ReaderUser)
			}
		})
	}
}

// A replacement uses the login of the follower that it replaces. That one goes
// on when the replacement does not start.
func TestFailedReplacementKeepsTheReader(t *testing.T) {
	h := newHandler(postgres.NewStore())
	h.client, h.imageID = failingStart{deleteCtl{newSizeCtl(t, true)}, "app"}, "00000000-0000-0000-0000-0000000000aa"
	leader, _, err := h.store.Provision(postgres.ProvisionRequest{App: "web"})
	if err != nil {
		t.Fatal(err)
	}
	old, _, err := h.store.Provision(postgres.ProvisionRequest{App: "web", As: "REPLICA", Follow: leader.ID})
	if err != nil {
		t.Fatal(err)
	}
	sql := recordReaderSQL(t)
	if _, err := h.startReplacement(nil, old, leader); err == nil {
		t.Fatal("fixture: the start did not fail")
	}
	readerDrops.Wait()
	if sql.has(leader.Databases[0].Name, "DROP ROLE") {
		t.Fatal("dropped the login that the old follower's apps use")
	}
}

func TestCreateDatabaseGrantsExistingFollowerReaders(t *testing.T) {
	const reader = "ro_0123456789abcdef"
	h := newHandler(postgres.NewStore())
	h.client, h.imageID = newSizeCtl(t, true), "00000000-0000-0000-0000-0000000000aa"
	leader, _, err := h.store.Provision(postgres.ProvisionRequest{App: "web"})
	if err != nil {
		t.Fatal(err)
	}
	h.client.(*sizeCtl).apps = []*ct.App{{ID: leader.App, Name: leader.App, Meta: metaOf(leader.App)}}
	h.client.(*sizeCtl).current[leader.App] = &ct.Release{ID: "r", Env: map[string]string{"FLYNN_POSTGRES": leader.App, "FLYNN_POSTGRES_ROLE": "primary"}}
	main := leader.Databases[0].Name
	sql := recordReaderSQL(t, reader)
	if err := h.createLogicalDatabase(leader.ID, "reports"); err != nil {
		t.Fatal(err)
	}
	if !sql.has(main, "GRANT CONNECT ON DATABASE reports TO "+reader) && !sql.has("reports", "GRANT CONNECT ON DATABASE reports TO "+reader) {
		t.Fatalf("%s cannot connect to the new database: %q", reader, sql.ran)
	}
	if !sql.has("reports", "ALTER DEFAULT PRIVILEGES FOR ROLE "+leader.AppUser+" IN SCHEMA public GRANT SELECT ON TABLES TO "+reader) {
		t.Fatalf("%s cannot read tables of the new database: %q", reader, sql.ran)
	}
	if !sql.has("reports", postgres.FollowerReaderOwnersSQL()) {
		t.Fatal("tables that other users make in the new database are not readable")
	}

	// As with a database that is still open to everyone: none is better.
	sql.fail = func(_, query string) error {
		if strings.Contains(query, "GRANT SELECT ON ALL TABLES") {
			return errors.New("psql: exit status 1")
		}
		return nil
	}
	if err := h.createLogicalDatabase(leader.ID, "other"); err == nil || !sql.has(main, "DROP DATABASE IF EXISTS other") {
		t.Fatalf("err %v: the followers cannot read the new database and nobody says so", err)
	}
}

// A dashboard user owns the tables it makes.
func TestFollowersReadTheTablesOfDashboardUsers(t *testing.T) {
	leader := &postgres.Instance{ID: "l", App: "postgresql-x", AppUser: "app_1", AppPassword: "p", ServiceHost: "leader.postgresql-x.discoverd", Databases: []postgres.Database{{Name: "app_db"}}}
	t.Run("user made after the follower", func(t *testing.T) {
		sql := recordReaderSQL(t)
		if err := createUserOnInstance(leader, "dash", "pw", "sales"); err != nil {
			t.Fatal(err)
		}
		if !sql.has("sales", postgres.FollowerReaderOwnersSQL()) {
			t.Fatalf("no grant for the followers: %q", sql.ran)
		}
	})
	t.Run("follower made after the user", func(t *testing.T) {
		sql := recordReaderSQL(t)
		fol := &postgres.Instance{ReaderUser: "ro_0123456789abcdef", ReaderPassword: "ropw_1"}
		if err := createFollowerReader(leader, fol); err != nil {
			t.Fatal(err)
		}
		for _, db := range []string{"app_db", "sales"} {
			if !sql.has(db, postgres.FollowerReaderOwnersSQL()) {
				t.Fatalf("%s: no grant on the users' tables: %q", db, sql.ran)
			}
		}
	})
}

// Databases and users from before the followers got access to them.
func TestMaintenanceRenewsFollowerReaderGrants(t *testing.T) {
	rig, _, fol := legacyFollowerRig(t)
	rig.h.scrubFollowerAttachments(nil)
	got, err := rig.store.Get(fol.ID)
	if err != nil || got.ReaderUser == "" {
		t.Fatalf("fixture: %+v %v", got, err)
	}
	sql := recordReaderSQL(t)
	if report := rig.h.scrubFollowerAttachments(nil); len(report) != 0 {
		t.Fatalf("report %q", report)
	}
	if !sql.has("sales", "GRANT SELECT ON ALL TABLES IN SCHEMA public TO "+got.ReaderUser) || !sql.has("sales", postgres.FollowerReaderOwnersSQL()) {
		t.Fatalf("the grants were not renewed: %q", sql.ran)
	}
}

// What a dashboard user's tables grant to the login keeps PostgreSQL from
// dropping it, and only their owner can take that back.
func TestDropFollowerReaderTakesBackTheUsersGrants(t *testing.T) {
	const reader = "ro_0123456789abcdef"
	leader := &postgres.Instance{ID: "l", App: "postgresql-x", AppUser: "app_1", AppPassword: "p", ServiceHost: "leader.postgresql-x.discoverd", Databases: []postgres.Database{{Name: "app_db"}}}
	revoke, err := postgres.RevokeReaderOwnersSQL(reader)
	if err != nil {
		t.Fatal(err)
	}
	sql := recordReaderSQL(t)
	if err := dropUserOnInstance(leader, reader, ""); err != nil {
		t.Fatal(err)
	}
	for _, db := range []string{"app_db", "sales"} {
		if !sql.has(db, revoke) {
			t.Errorf("%s: the grants on the users' tables stay, so the login cannot be dropped", db)
		}
	}
	if last := sql.ran[len(sql.ran)-1]; !strings.Contains(last, "DROP ROLE IF EXISTS "+reader) {
		t.Errorf("last statement %q", last)
	}
	sql.ran = nil
	if err := dropUserOnInstance(leader, "dash", ""); err != nil {
		t.Fatal(err)
	}
	if sql.has("app_db", "flynn_readers") {
		t.Error("dropping a dashboard user changed the followers' grants")
	}
}
