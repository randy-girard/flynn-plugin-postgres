package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os/exec"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/randy-girard/flynn-plugin-postgres"
	"github.com/randy-girard/flynn-plugin-postgres/internal/fakerecords"
	ct "github.com/randy-girard/flynn/controller/types"
	"github.com/randy-girard/flynn/pkg/pluginkit/pluginkittest"
)

// loginCtl keeps the metadata of the apps.
type loginCtl struct{ deleteCtl }

func (c loginCtl) UpdateAppMeta(app *ct.App) error {
	for _, a := range c.apps {
		if a.ID == app.ID {
			a.Meta = app.Meta
		}
	}
	return nil
}

// newLaterRig is an API process with a primary, and a follower of it that is not started yet.
func newLaterRig(t *testing.T) (*handler, *postgres.Instance, *postgres.Instance) {
	t.Helper()
	wait := waitInstanceReady
	t.Cleanup(func() { readerDrops.Wait(); waitInstanceReady = wait })
	waitInstanceReady = func(string, time.Duration) error { return nil }
	h := newHandler(postgres.NewStore())
	h.client, h.imageID = loginCtl{deleteCtl{newSizeCtl(t, true)}}, "00000000-0000-0000-0000-0000000000aa"
	(&promoteRig{t: t, records: &fakerecords.Records{}, discoverd: &pluginkittest.Discoverd{}}).connect(h, "10.0.0.1:3000")
	leader := h.store.Adopt(&postgres.Instance{
		ID: "1e4d1e4d1e4d1e4d", Tenant: "web", App: "postgresql-lead-11111", Role: postgres.RolePrimary, AppUser: "app_a", AppPassword: "secret",
		Databases: []postgres.Database{{Name: "db_a"}}, ServiceHost: "leader.postgresql-lead-11111.discoverd",
	})
	fol, _, err := h.store.Provision(postgres.ProvisionRequest{App: "web", As: "REPLICA", Follow: leader.ID})
	if err != nil {
		t.Fatal(err)
	}
	return h, leader, fol
}

func writesWait(t *testing.T, h *handler, app string) {
	t.Helper()
	now := time.Now()
	if err := h.records.Put(app, postgres.InstanceRecord{Role: "primary", SyncState: &postgres.SyncState{On: true, Waits: &now}}, 0); err != nil {
		t.Fatal(err)
	}
}

// loginWaits tells whether the login of app is still to be made.
func loginWaits(t *testing.T, h *handler, app string) bool {
	t.Helper()
	a, err := h.client.GetApp(app)
	if err != nil {
		t.Fatal(err)
	}
	return a.Meta[loginLaterMeta] != ""
}

// While commits wait for a follower (DATA-151) a statement of a tenant keeps its locks, and only a
// new follower ends that. So nothing on the way to one may need those locks.
func TestAFollowerComesWhileAStatementOfATenantWaits(t *testing.T) {
	for name, waiting := range map[string]string{
		"a table":           "ALTER TABLE orders ADD COLUMN note text",
		"what a user gives": "ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO app_a",
		"the database":      "ALTER DATABASE db_a CONNECTION LIMIT 50",
		"every connection":  "VACUUM FULL pg_class",
	} {
		t.Run(name, func(t *testing.T) {
			p := startServer(t)
			app := p.Resource("a")
			p.Admin("db_a", "GRANT ALL ON SCHEMA public TO app_a", "CREATE TABLE orders (id int)", "ALTER TABLE orders OWNER TO app_a", "INSERT INTO orders VALUES (1)")
			run, timeout, lock := runSQL, sqlTimeout, loginLockWait
			sqlTimeout, loginLockWait = 5*time.Second, 500*time.Millisecond
			t.Cleanup(func() { runSQL, sqlTimeout, loginLockWait = run, timeout, lock })
			// The URL of an instance has port 5432 and needs TLS.
			runSQL = func(url, sql string) (string, error) {
				_, db := urlUserDB(url)
				return run(inDatabase(app, db), sql)
			}
			h, leader, fol := newLaterRig(t)
			if err := createUserOnInstance(leader, "clerk", "secretsecret", "db_a"); err != nil {
				t.Fatal(err)
			}
			p.Admin("db_a", "CREATE TABLE bills (id int)", "ALTER TABLE bills OWNER TO clerk", "INSERT INTO bills VALUES (1)")
			from := app
			if strings.Contains(waiting, "PRIVILEGES") {
				from = strings.Replace(app, "app_a:secret@", "clerk:secretsecret@", 1)
			}
			confirmedBy := func(name string) {
				p.Admin("postgres", "ALTER SYSTEM SET synchronous_standby_names = '\""+name+"\"'")
				p.Admin("postgres", "SELECT pg_reload_conf()")
				eventually(t, "the setting is not read", func() bool { return strings.Contains(p.Admin("postgres", "SHOW synchronous_standby_names"), name) })
			}
			confirmedBy(postgres.NoStandby)
			writesWait(t, h, leader.App)
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
			t.Cleanup(cancel)
			ended := make(chan error, 1)
			go func() {
				out, err := exec.CommandContext(ctx, "psql", from, "-X", "-v", "ON_ERROR_STOP=1", "-c", waiting).CombinedOutput()
				if err != nil || strings.Contains(string(out), "WARNING") {
					err = fmt.Errorf("%v: %s", err, out)
					t.Log(err)
				}
				ended <- err
			}()
			eventually(t, "it does not wait", func() bool {
				return p.Admin("postgres", "SELECT count(*) FROM pg_stat_activity WHERE wait_event = 'SyncRep'") == "1"
			})

			if err := h.startInstance(fol); err != nil {
				t.Fatalf("the follower does not start: %v", err)
			}
			if !loginWaits(t, h, fol.App) {
				t.Error("nobody knows that its login is not complete")
			}
			select {
			case err := <-ended:
				t.Fatalf("fixture: the statement ended before the follower was there: %v", err)
			default:
			}
			name := postgres.StandbyName(fol.App)
			f := p.Follow(app, "-c cluster_name="+name) // What its job does.
			confirmedBy(name)
			if err := <-ended; err != nil {
				t.Fatalf("the statement: %v", err)
			}

			h.finishLogins(listedApps(h))
			if loginWaits(t, h, fol.App) {
				t.Error("the login is still not complete")
			}
			read := fmt.Sprintf("postgres://%s:%s@%s/db_a?sslmode=disable", fol.ReaderUser, fol.ReaderPassword, f.Host())
			eventually(t, "its login does not read on it", func() bool {
				out, err := run(read, "SELECT count(*) FROM orders, bills")
				return err == nil && strings.TrimSpace(out) == "1"
			})
		})
	}
}

func TestALoginThatWaits(t *testing.T) {
	locked := errors.New("psql: exit status 1: ERROR:  canceling statement due to lock timeout")
	silent := fmt.Errorf("no answer within 1m0s: signal: killed (%w)", context.DeadlineExceeded)
	for name, tc := range map[string]struct {
		statement string
		err       error
		waits     bool // writes wait on the primary
		starts    bool
	}{
		"a table is locked":                         {statement: "GRANT SELECT ON ALL TABLES", err: locked, starts: true},
		"the database is locked":                    {statement: "GRANT CONNECT ON DATABASE", err: locked, starts: true},
		"the tables of the users are locked":        {statement: "DO $flynn_readers$", err: locked, starts: true},
		"a grant has no answer":                     {statement: "GRANT SELECT ON ALL TABLES", err: silent, starts: true},
		"a grant fails":                             {statement: "GRANT SELECT ON ALL TABLES", err: errors.New("ERROR: deadlock detected")},
		"the primary has no answer":                 {statement: "CREATE ROLE", err: silent},
		"no answer while writes wait":               {statement: "CREATE ROLE", err: silent, waits: true, starts: true},
		"the role is refused while the writes wait": {statement: "CREATE ROLE", err: errors.New("ERROR: permission denied"), waits: true},
	} {
		t.Run(name, func(t *testing.T) {
			h, leader, fol := newLaterRig(t)
			sql := recordReaderSQL(t)
			failing := true
			sql.fail = func(_, query string) error {
				if failing && strings.Contains(query, tc.statement) {
					return tc.err
				}
				return nil
			}
			if tc.waits {
				writesWait(t, h, leader.App)
			}
			err := h.startInstance(fol)
			if !tc.starts {
				if err == nil {
					t.Error("it starts")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if !loginWaits(t, h, fol.App) {
				t.Fatal("nobody knows that its login is not complete")
			}
			h.finishLogins(listedApps(h))
			if !loginWaits(t, h, fol.App) {
				t.Fatal("the plugin gave up")
			}
			sql.mu.Lock()
			failing, sql.ran = false, nil
			sql.mu.Unlock()
			// Another process goes on, or this one after a restart.
			other := newHandler(postgres.NewStore())
			other.client, other.records, other.locks, other.store = h.client, h.records, h.locks, h.store
			other.finishLogins(listedApps(other))
			if loginWaits(t, h, fol.App) {
				t.Error("it is still not complete")
			}
			for _, part := range []string{"CREATE ROLE " + fol.ReaderUser, "TO " + fol.ReaderUser} {
				if !sql.has("db_a", part) {
					t.Errorf("no %q in %q", part, sql.ran)
				}
			}
			sql.mu.Lock()
			sql.ran = nil
			sql.mu.Unlock()
			other.finishLogins(listedApps(other))
			if len(sql.ran) > 0 {
				t.Errorf("it is made again: %q", sql.ran)
			}
		})
	}
}

// The watch does it, for a follower and for one that was promoted meanwhile.
func TestTheWatchCompletesALogin(t *testing.T) {
	for _, promoted := range []bool{false, true} {
		t.Run(fmt.Sprintf("promoted=%v", promoted), func(t *testing.T) {
			rig, leader, fol := newPromoteRig(t, true)
			rig.ctl.listApps = true
			noReaper(rig.h)
			on := leader
			if promoted {
				if rec := rig.post("/databases/"+fol.App+"/promote", `{}`); rec.Code != http.StatusOK {
					t.Fatalf("fixture: %s", rec.Body)
				}
				on = fol
			}
			run := runSQL
			var mu sync.Mutex
			made := map[string]bool{}
			t.Cleanup(func() { runSQL = run })
			runSQL = func(url, sql string) (string, error) {
				if app, _ := rig.at(url); strings.Contains(sql, "CREATE ROLE "+fol.ReaderUser) {
					mu.Lock()
					made[app] = true
					mu.Unlock()
				}
				return run(url, sql)
			}
			if err := rig.h.setAppMeta(fol.App, loginLaterMeta, "true"); err != nil {
				t.Fatal(err)
			}
			rig.h.reconcileAutoFailover(&failoverDowntime{})
			eventually(t, "the login is not complete", func() bool { return !loginWaits(t, rig.h, fol.App) })
			mu.Lock()
			defer mu.Unlock()
			if !made[on.App] || len(made) != 1 {
				t.Errorf("the login was made on %v, want %s", made, on.App)
			}
		})
	}
}

func TestMaintenanceLeavesALockedLoginToTheWatch(t *testing.T) {
	rig, _, fol := legacyFollowerRig(t)
	rig.ctl.listApps = true
	rig.h.scrubFollowerAttachments(nil)
	sql := recordReaderSQL(t)
	locked := true
	sql.fail = func(_, query string) error {
		if locked && strings.Contains(query, "GRANT SELECT ON ALL TABLES") {
			return errors.New("ERROR:  canceling statement due to lock timeout")
		}
		return nil
	}
	if report := rig.h.scrubFollowerAttachments(nil); len(report) != 1 || !strings.Contains(report[0], "lock timeout") {
		t.Errorf("report %q", report)
	}
	if !loginWaits(t, rig.h, fol.App) {
		t.Fatal("nobody completes the login")
	}
	locked = false
	rig.h.finishLogins(listedApps(rig.h))
	if loginWaits(t, rig.h, fol.App) {
		t.Error("it is not complete")
	}
}

func TestTheWatchTriesALoginNowAndThen(t *testing.T) {
	h, leader, fol := newLaterRig(t)
	sql := recordReaderSQL(t)
	tries := 0
	sql.fail = func(_, query string) error {
		if strings.Contains(query, "GRANT SELECT ON ALL TABLES") {
			tries++
			return errors.New("ERROR:  canceling statement due to lock timeout")
		}
		return nil
	}
	if err := h.startInstance(fol); err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	h.clock = func() time.Time { return now }
	perTry := tries
	for i, want := range []int{2, 2, 3} { // Each try can hold up others.
		h.tendLogins(listedApps(h))
		if tries != want*perTry {
			t.Errorf("tick %d: %d tries, want %d", i, tries/perTry, want)
		}
		if i == 1 {
			now = now.Add(loginEvery)
		}
	}

	app, err := h.client.GetApp(fol.App)
	if err != nil {
		t.Fatal(err)
	}
	unknown := &ct.App{ID: "x", Name: "postgresql-else-33333", Meta: metaOf("postgresql-else-33333")}
	unknown.Meta[loginLaterMeta] = "true"
	h.finishLogins([]*ct.App{unknown})
	app.Meta[deletingMeta] = "true"
	h.finishLogins([]*ct.App{app})
	delete(app.Meta, deletingMeta)
	h.store.Forget(leader.ID)
	h.finishLogins([]*ct.App{app})
	if tries != 3*perTry {
		t.Error("it tries for one that goes away, or without a primary")
	}
}
