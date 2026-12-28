package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/randy-girard/flynn-plugin-postgres"
	"github.com/randy-girard/flynn-plugin-postgres/internal/fakerecords"
	"github.com/randy-girard/flynn-plugin-postgres/internal/pgtest"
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
// new follower ends that. So nothing on the way to one may need those locks, or a connection that
// counts for the login of the app: a write that waits keeps its own, also when its client has gone.
func TestAFollowerComesWhileAStatementOfATenantWaits(t *testing.T) {
	const limit = 20 // connections of the login (start.sh)
	for name, tc := range map[string]struct {
		waiting string
		times   int
		// blocked is how many more clients of the app try to connect meanwhile.
		blocked int
	}{
		"a table":           {"ALTER TABLE orders ADD COLUMN note text", 1, 0},
		"what a user gives": {"ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO app_a", 1, 0},
		"the database":      {"ALTER DATABASE db_a CONNECTION LIMIT 50", 1, 0},
		"new connections":   {"VACUUM FULL pg_class", 1, 0},
		"every connection":  {"INSERT INTO writes VALUES (1)", limit, 0},
		"new connections, and the app has tried 20 times": {"VACUUM FULL pg_class", 1, limit - 1},
	} {
		t.Run(name, func(t *testing.T) {
			waiting := tc.waiting
			p := startServer(t)
			app := p.Resource("a")
			p.Admin("db_a", "GRANT ALL ON SCHEMA public TO app_a", "CREATE TABLE orders (id int)", "ALTER TABLE orders OWNER TO app_a", "INSERT INTO orders VALUES (1)",
				"CREATE TABLE writes (id int)", "ALTER TABLE writes OWNER TO app_a")
			timeout, lock, retry := sqlTimeout, loginLockWait, followerReaderRetryTimeout
			sqlTimeout, loginLockWait, followerReaderRetryTimeout = 5*time.Second, 500*time.Millisecond, 3*time.Second
			t.Cleanup(func() { sqlTimeout, loginLockWait, followerReaderRetryTimeout = timeout, lock, retry })
			var onFollower atomic.Value
			onFollower.Store("")
			run := onServer(t, func(host string) string {
				if to := onFollower.Load().(string); to != "" && !strings.Contains(host, "lead-11111") {
					return to
				}
				return app
			})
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
			ended := make(chan error, tc.times)
			for range tc.times {
				go func() {
					out, err := exec.CommandContext(ctx, "psql", from, "-X", "-v", "ON_ERROR_STOP=1", "-c", waiting).CombinedOutput()
					if err != nil || strings.Contains(string(out), "WARNING") {
						err = fmt.Errorf("%v: %s", err, out)
						t.Log(err)
					}
					ended <- err
				}()
			}
			eventually(t, "it does not wait", func() bool {
				return p.Admin("postgres", "SELECT count(*) FROM pg_stat_activity WHERE wait_event = 'SyncRep'") == fmt.Sprint(tc.times)
			})
			for range tc.blocked {
				if err := connectFor(app, time.Second); err == nil {
					t.Fatal("fixture: a new connection is not blocked")
				}
			}
			if err := connectFor(app, time.Second); tc.times+tc.blocked == limit && (err == nil || !strings.Contains(err.Error(), "too many connections")) {
				t.Fatalf("fixture: the app has not every connection: %v", err)
			}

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
			onFollower.Store(strings.Replace(app, p.Host(), f.Host(), 1))
			confirmedBy(name)
			for range tc.times {
				if err := <-ended; err != nil {
					t.Fatalf("the statement: %v", err)
				}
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

// identityOf is askIdentity as it is without the init of the tests.
var identityOf = askIdentity

// onServer sends the statements of the plugin to the servers of a test: the URL of an instance has
// port 5432 and needs TLS. at is the URL for the host of an instance. It returns runSQL as it was.
func onServer(t *testing.T, at func(host string) string) func(url, sql string) (string, error) {
	t.Helper()
	run, ask := runSQL, askIdentity
	t.Cleanup(func() { runSQL, askIdentity = run, ask })
	to := func(raw string) string {
		_, db := urlUserDB(raw)
		u, err := url.Parse(raw)
		if err != nil {
			t.Error(err)
			return raw
		}
		return inDatabase(at(u.Hostname()), db)
	}
	runSQL = func(url, sql string) (string, error) { return run(to(url), sql) }
	askIdentity = func(url string) (string, error) { return identityOf(to(url)) }
	return run
}

// connectFor is an error when url takes no connection within d. The client gives up then.
func connectFor(url string, d time.Duration) error {
	ctx, cancel := context.WithTimeout(context.Background(), d)
	defer cancel()
	out, err := exec.CommandContext(ctx, "psql", url, "-X", "-c", "SELECT 1").CombinedOutput()
	if err != nil {
		return fmt.Errorf("%w: %s", err, out)
	}
	return nil
}

// A follower that is broken goes only after the plugin has compared its data with those of the
// primary, and its replacement counts once it has all that the primary has. So a primary has to
// answer that while its app uses every connection, and while it takes no new one.
func TestAPrimaryAnswersWhileItTakesNoConnection(t *testing.T) {
	for name, tc := range map[string]struct {
		waiting string
		times   int
	}{
		"every connection is in use": {"INSERT INTO orders VALUES (1)", 20},
		"new connections wait":       {"VACUUM FULL pg_class", 1},
	} {
		t.Run(name, func(t *testing.T) {
			p := startServer(t)
			app := p.Resource("a")
			p.Admin("db_a", "GRANT ALL ON SCHEMA public TO app_a", "CREATE TABLE orders (id int)", "ALTER TABLE orders OWNER TO app_a")
			f := p.Follow(app)
			timeout := sqlTimeout
			sqlTimeout = 3 * time.Second
			t.Cleanup(func() { sqlTimeout = timeout })
			h, leader, fol := newLaterRig(t)
			onServer(t, func(host string) string {
				if strings.Contains(host, fol.App) {
					return strings.Replace(app, p.Host(), f.Host(), 1)
				}
				return app
			})
			p.Admin("postgres", "ALTER SYSTEM SET synchronous_standby_names = '\""+postgres.NoStandby+"\"'")
			p.Admin("postgres", "SELECT pg_reload_conf()")
			eventually(t, "the setting is not read", func() bool {
				return strings.Contains(p.Admin("postgres", "SHOW synchronous_standby_names"), postgres.NoStandby)
			})
			var writers []*exec.Cmd
			for range tc.times {
				c := exec.Command("psql", app, "-X", "-c", tc.waiting)
				if err := c.Start(); err != nil {
					t.Fatal(err)
				}
				writers = append(writers, c)
			}
			eventually(t, "it does not wait", func() bool {
				return p.Admin("postgres", "SELECT count(*) FROM pg_stat_activity WHERE wait_event = 'SyncRep'") == fmt.Sprint(tc.times)
			})

			for range 3 { // as the watch does
				at, err := readPosition(postgres.ProbeURL(leader.MaintenanceURL(), ""))
				if want := p.Admin("postgres", "SELECT pg_wal_lsn_diff(pg_current_wal_flush_lsn(), '0/0')"); err != nil || at != want {
					t.Errorf("its position is %q, want %s: %v", at, want, err)
				}
			}
			if err := h.answers(leader); err != nil {
				t.Errorf("it does not answer: %v", err)
			}
			if err := h.lostData(leader, fol); err != nil {
				t.Errorf("the follower cannot be replaced: %v", err)
			}
			eventually(t, "nobody sees that the copy is complete", func() bool { return replicaCopyProgress(fol, leader).Ready })
			if _, err := readPrimaryData(fol); err == nil {
				t.Error("a follower counts as a primary")
			}
			if n := p.Admin("postgres", "SELECT count(*) FROM pg_locks WHERE NOT granted"); n != "0" {
				t.Errorf("%s connections of the plugin stay on the primary", n)
			}

			p.Admin("postgres", "ALTER SYSTEM RESET synchronous_standby_names")
			p.Admin("postgres", "SELECT pg_reload_conf()")
			for _, c := range writers {
				if err := c.Wait(); err != nil {
					t.Error(err)
				}
			}
		})
	}
}

// The primary can be lost right after it has made the login. The follower that is promoted then lacks
// it, and only the mark tells that.
func TestALoginIsCompleteWhenTheFollowerHasIt(t *testing.T) {
	p := startServer(t)
	app := p.Resource("a")
	p.Admin("db_a", "GRANT ALL ON SCHEMA public TO app_a", "CREATE TABLE orders (id int)", "ALTER TABLE orders OWNER TO app_a", "INSERT INTO orders VALUES (1)")
	wait := loginReplayWait
	loginReplayWait = 300 * time.Millisecond
	t.Cleanup(func() { loginReplayWait = wait })
	h, _, fol := newLaterRig(t)
	f := p.Follow(app)
	onFollower := strings.Replace(app, p.Host(), f.Host(), 1)
	run := onServer(t, func(host string) string {
		if strings.Contains(host, fol.App) {
			return onFollower
		}
		return app
	})
	if err := h.startInstance(fol); err != nil {
		t.Fatal(err)
	}
	if err := h.setAppMeta(fol.App, loginLaterMeta, "true"); err != nil {
		t.Fatal(err)
	}
	may := func(s *pgtest.Server) string {
		return s.Admin("db_a", "SELECT has_table_privilege(rolname, 'orders', 'SELECT') FROM pg_roles WHERE rolname = '"+fol.ReaderUser+"'")
	}
	eventually(t, "fixture: the follower has not the login", func() bool { return may(f) == "t" })
	p.Admin("db_a", "REVOKE ALL ON ALL TABLES IN SCHEMA public FROM "+fol.ReaderUser)
	eventually(t, "fixture: the follower has the grants", func() bool { return may(f) == "f" })

	f.Stop("fast")
	h.finishLogins(listedApps(h))
	if !loginWaits(t, h, fol.App) {
		t.Error("the login is complete, and the follower is away")
	}
	if may(p) == "t" {
		t.Error("the primary is asked again and again for a follower that is away")
	}
	f.BeginAndWait("")
	eventually(t, "fixture: it does not follow", func() bool { return h.followerStreaming(fol) })
	f.Admin("postgres", "SELECT pg_wal_replay_pause()")
	h.finishLogins(listedApps(h))
	if may(p) != "t" || may(f) != "f" {
		t.Fatalf("fixture: the primary has it: %s, the follower: %s", may(p), may(f))
	}
	if !loginWaits(t, h, fol.App) {
		t.Error("the login is complete, and the follower has not replayed it")
	}

	p.Stop("immediate") // The host is lost, and the follower has not the grants.
	f.Admin("postgres", "SELECT pg_wal_replay_resume()")
	eventually(t, "the follower has not the login", func() bool { return may(f) == "t" })
	f.Admin("postgres", "SELECT pg_promote()")
	f.Admin("db_a", "REVOKE ALL ON ALL TABLES IN SCHEMA public FROM "+fol.ReaderUser)
	h.store.Refresh(&postgres.Instance{ID: fol.ID, App: fol.App, Role: postgres.RolePrimary, AppUser: "app_a", AppPassword: "secret", Databases: fol.Databases, ServiceHost: fol.ServiceHost, ReaderUser: fol.ReaderUser, ReaderPassword: fol.ReaderPassword})
	h.finishLogins(listedApps(h))
	if loginWaits(t, h, fol.App) {
		t.Error("nobody completes the login after the promote")
	}
	read := fmt.Sprintf("postgres://%s:%s@%s/db_a?sslmode=disable", fol.ReaderUser, fol.ReaderPassword, f.Host())
	if out, err := run(read, "SELECT count(*) FROM orders"); err != nil || strings.TrimSpace(out) != "1" {
		t.Errorf("its login reads %q: %v", out, err)
	}
}

// late is an address that leads to host, and gives what comes from there later.
func late(t *testing.T, host string, by time.Duration) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	type part struct {
		at   time.Time
		data []byte
	}
	lead := func(c net.Conn) {
		defer c.Close()
		s, err := net.Dial("tcp", host)
		if err != nil {
			return
		}
		defer s.Close()
		go func() { _, _ = io.Copy(s, c); s.Close() }()
		parts := make(chan part, 1<<16)
		go func() {
			defer close(parts)
			for {
				b := make([]byte, 64<<10)
				n, err := s.Read(b)
				parts <- part{time.Now().Add(by), b[:n]}
				if err != nil {
					return
				}
			}
		}()
		for p := range parts {
			time.Sleep(time.Until(p.at))
			_, _ = c.Write(p.data)
		}
	}
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			go lead(c)
		}
	}()
	return l.Addr().String()
}

// A follower that is well is always a little behind a primary that writes on.
func TestALoginIsMadeWhileThePrimaryWrites(t *testing.T) {
	for _, by := range []time.Duration{20 * time.Millisecond, 500 * time.Millisecond} {
		t.Run(by.String(), func(t *testing.T) {
			p := startServer(t)
			app := p.Resource("a")
			p.Admin("db_a", "GRANT ALL ON SCHEMA public TO app_a", "CREATE TABLE orders (id int)", "ALTER TABLE orders OWNER TO app_a")
			h, _, fol := newLaterRig(t)
			f := p.Follow(strings.Replace(app, p.Host(), late(t, p.Host(), by), 1), "-c cluster_name="+postgres.StandbyName(fol.App))
			onServer(t, func(host string) string {
				if strings.Contains(host, fol.App) {
					return strings.Replace(app, p.Host(), f.Host(), 1)
				}
				return app
			})
			if err := h.startInstance(fol); err != nil {
				t.Fatal(err)
			}
			if err := h.setAppMeta(fol.App, loginLaterMeta, "true"); err != nil {
				t.Fatal(err)
			}
			load := exec.Command("psql", app, "-X", "-c", "DO $$ BEGIN LOOP INSERT INTO orders SELECT generate_series(1, 20); COMMIT; END LOOP; END $$")
			if err := load.Start(); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = load.Process.Kill(); _ = load.Wait() })
			time.Sleep(2 * time.Second)
			for tries := 0; loginWaits(t, h, fol.App); tries++ {
				if tries == 12 {
					t.Fatalf("the follower streams: %v, and its login is not made", h.followerStreaming(fol))
				}
				h.finishLogins(listedApps(h))
				time.Sleep(100 * time.Millisecond)
			}
		})
	}
}

func TestALoginThatWaits(t *testing.T) {
	locked := errors.New("psql: exit status 1: ERROR:  canceling statement due to lock timeout")
	silent := fmt.Errorf("no answer within 1m0s: signal: killed (%w)", context.DeadlineExceeded)
	full := errors.New(`psql: exit status 2: psql: error: connection to server at "10.0.0.1", port 5432 failed: FATAL:  too many connections for role "app_a"`)
	retry, pause := followerReaderRetryTimeout, followerReaderRetryDelay
	followerReaderRetryTimeout, followerReaderRetryDelay = 20*time.Millisecond, time.Millisecond
	t.Cleanup(func() { followerReaderRetryTimeout, followerReaderRetryDelay = retry, pause })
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
		"every connection is in use":                {statement: "CREATE ROLE", err: full},
		"all in use while writes wait":              {statement: "CREATE ROLE", err: full, waits: true, starts: true},
		"all in use for the list of databases":      {statement: "FROM pg_database", err: full, waits: true, starts: true},
		"all in use for a grant":                    {statement: "GRANT SELECT ON ALL TABLES", err: full, waits: true, starts: true},
		"it is down while writes wait":              {statement: "CREATE ROLE", err: errors.New("psql: exit status 2: connection refused"), waits: true},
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
