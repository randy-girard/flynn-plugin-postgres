package main

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/randy-girard/flynn-plugin-postgres"
	"github.com/randy-girard/flynn-plugin-postgres/internal/fakerecords"
	"github.com/randy-girard/flynn-plugin-postgres/internal/pgtest"
)

// syncNode is a real server with the job around it.
type syncNode struct {
	*pgtest.Server
	t   *testing.T
	app string
	i   *instance
	s   *syncer
}

func superuser(s *pgtest.Server) func(context.Context, string) (string, error) {
	return func(ctx context.Context, sql string) (string, error) {
		cmd := exec.CommandContext(ctx, "psql", s.URL("postgres"), "-X", "-A", "-t", "-q", "-v", "ON_ERROR_STOP=1", "-c", sql)
		cmd.Env = localCommit()
		out, err := cmd.CombinedOutput()
		if err != nil {
			err = fmt.Errorf("%w: %s", err, out)
		}
		return string(out), err
	}
}

// runSync starts s, which is stopped, as start.sh and the job with this role do.
func runSync(t *testing.T, records postgres.InstanceRecords, s *pgtest.Server, app, role, leader string) *syncNode {
	t.Helper()
	signals(t, role, s.Dir())
	script(t, "sync_config", s.Dir())
	n := &syncNode{Server: s, t: t, app: app}
	n.i = &instance{service: app, release: "rel of " + app, role: role, leader: leader, records: records, exited: make(chan struct{})}
	n.i.controlData = func() (string, error) {
		out, err := exec.Command("pg_controldata", "-D", s.Dir()).Output()
		return string(out), err
	}
	n.i.signal = s.Signal
	old := dataDir
	defer func() { dataDir = old }()
	dataDir = s.Dir()
	if err := n.i.starting(); err != nil {
		t.Fatal(err)
	}
	s.Begin(quoted(n.i.args()[2:])...)
	n.s = newSyncer(n.i)
	n.s.sql = superuser(s)
	return n
}

// quoted are args for the shell of pg_ctl.
func quoted(args []string) (out []string) {
	for _, a := range args {
		out = append(out, "'"+a+"'")
	}
	return out
}

// script runs a function of start.sh.
func script(t *testing.T, name string, args ...string) {
	t.Helper()
	src, err := os.ReadFile("../../start.sh")
	if err != nil {
		t.Fatal(err)
	}
	_, body, ok := strings.Cut(string(src), "\n"+name+"() {")
	body, _, closed := strings.Cut(body, "\n}\n")
	if !ok || !closed {
		t.Fatalf("start.sh has no function %s", name)
	}
	run := "set -euo pipefail\n" + name + "() {" + body + "\n}\n" + name + ` "$@"`
	if out, err := exec.Command("bash", append([]string{"-c", run, "bash"}, args...)...).CombinedOutput(); err != nil {
		t.Fatalf("%v: %s", err, out)
	}
}

func (n *syncNode) record() postgres.InstanceRecord {
	n.t.Helper()
	rec, _, err := n.i.records.Get(n.app)
	if err != nil {
		n.t.Fatal(err)
	}
	return rec
}

func (n *syncNode) order(order postgres.SyncOrder) {
	n.t.Helper()
	if _, err := postgres.UpdateInstanceRecord(n.i.records, n.app, 0, func(rec *postgres.InstanceRecord) error {
		rec.Sync = &order
		return nil
	}); err != nil {
		n.t.Fatal(err)
	}
}

// steps makes the checks of the job until its record says what is wanted.
func (n *syncNode) steps(what string, want func(postgres.SyncState) bool) {
	n.t.Helper()
	for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(50 * time.Millisecond) {
		n.s.step(context.Background())
		if want(*n.record().SyncState) {
			return
		}
		if time.Now().After(deadline) {
			n.t.Fatalf("%s: %+v. The end of its log:\n%s", what, n.record().SyncState, n.Log()[max(0, len(n.Log())-1500):])
		}
	}
}

func confirmedBy(app string) func(postgres.SyncState) bool {
	return func(s postgres.SyncState) bool { return s.On && s.Standby == app && s.Waits == nil }
}

func isOff(s postgres.SyncState) bool     { return s.Equal(postgres.SyncState{}) }
func isWaiting(s postgres.SyncState) bool { return s.On && s.Waits != nil }

// syncPair is a primary with a follower behind a wire, and a standby of somebody else.
type syncPair struct {
	t         *testing.T
	records   *fakerecords.Records
	p, f      *syncNode
	link      *wire
	url, read string
	// direct is url without the wire.
	direct string
}

const syncFollower = "postgresql-mesa-51779"

func newSyncPair(t *testing.T) *syncPair {
	pg := pgtest.Start(t)
	h := &syncPair{t: t, records: &fakerecords.Records{}}
	at, err := url.Parse(pg.Resource("a"))
	if err != nil {
		t.Fatal(err)
	}
	h.direct = at.String()
	h.link = newWire(t, at.Host)
	at.Host = "127.0.0.1:" + h.link.port
	h.url, h.read = at.String(), pg.URL("postgres")
	foreign := pg.Resource("b")
	pg.Admin("postgres", "CREATE TABLE writes (id text PRIMARY KEY)")
	pg.Stop("fast")
	h.p = runSync(t, h.records, pg, "postgresql-first-1", "primary", "")
	until(t, pg, sqlWritable, "t")
	h.f = h.follower(syncFollower)
	pg.Follow(foreign)
	return h
}

// follower makes a follower of p, as the job of app does.
func (h *syncPair) follower(app string) *syncNode {
	h.t.Helper()
	s := h.p.Follow(h.url)
	s.Stop("fast")
	return runSync(h.t, h.records, s, app, "follower", h.p.app)
}

func (h *syncPair) on(f *syncNode) {
	h.t.Helper()
	h.p.order(postgres.SyncOrder{On: true, Standby: f.app, Of: f.i.release})
	h.p.steps("on", confirmedBy(f.app))
}

// writers commit one row after the other until the server goes away. acked returns the rows that
// were confirmed.
func (h *syncPair) writers(n int) (acked func() []string) {
	var mu sync.Mutex
	var rows []string
	var all sync.WaitGroup
	for w := range n {
		in, out, wait := h.p.Session("postgres")
		all.Add(1)
		go func() {
			defer all.Done()
			defer wait()
			lines := bufio.NewScanner(out)
			for i := 0; ; i++ {
				id := fmt.Sprintf("%d-%d", w, i)
				if _, err := fmt.Fprintf(in, "INSERT INTO writes VALUES ('%s') RETURNING id;\n", id); err != nil || !lines.Scan() {
					return
				}
				mu.Lock()
				rows = append(rows, id)
				mu.Unlock()
			}
		}()
	}
	return func() []string { all.Wait(); return rows }
}

// lacks counts the rows that n does not have.
func (n *syncNode) lacks(rows []string) (lost int) {
	there := strings.Fields(n.Admin("postgres", "SELECT id FROM writes"))
	slices.Sort(there)
	for _, id := range rows {
		if _, ok := slices.BinarySearch(there, id); !ok {
			lost++
		}
	}
	return lost
}

// DATA-151: the cut of TestPrimaryStopsWhenTheNetworkToItsFollowerIsCut, with writers on more
// connections. The follower is promoted then.
func TestNoConfirmedRowIsLostWithSynchronousReplication(t *testing.T) {
	for _, on := range []bool{false, true} {
		t.Run(fmt.Sprintf("on=%v", on), func(t *testing.T) {
			h := newSyncPair(t)
			acked := h.writers(8)
			time.Sleep(time.Second)
			if on {
				h.on(h.f)
				h.f.order(postgres.SyncOrder{On: true})
				h.f.steps("the follower", func(s postgres.SyncState) bool { return s.On })
			}
			time.Sleep(2 * time.Second)

			g := newGuard(h.p.i.release, boottime, boottime(), postgres.InstanceRecord{Followers: []string{h.f.app}})
			g.after, g.every = 4*time.Second, 200*time.Millisecond
			g.discoverd = func() (postgres.InstanceRecord, error) { return postgres.InstanceRecord{}, errors.New("away") }
			g.record = func(string) (postgres.InstanceRecord, error) { return postgres.InstanceRecord{Named: true}, nil }
			psql := serverPsql
			t.Cleanup(func() { serverPsql = psql })
			serverPsql = superuser(h.p.Server)
			g.replies = followerReplies
			go func() {
				for h.p.Runs() {
					time.Sleep(time.Millisecond)
				}
				close(h.p.i.exited)
			}()
			h.link.cut.Store(true)
			go h.p.i.guardedBy(g)
			select {
			case <-h.p.i.exited:
			case <-time.After(30 * time.Second):
				t.Fatal("the primary goes on without its follower")
			}
			rows := acked()

			h.f.Stop("immediate")
			h.f = runSync(t, h.records, h.f.Server, h.f.app, "primary", "")
			until(t, h.f.Server, sqlWritable, "t")
			lost := h.f.lacks(rows)
			t.Logf("%d rows confirmed, %d of them lost", len(rows), lost)
			if len(rows) < 100 || on != (lost == 0) {
				t.Errorf("%d rows confirmed, %d of them lost", len(rows), lost)
			}
		})
	}
}

// commit is a commit in a session of its own.
type commit struct {
	id   string
	out  []byte
	err  error
	done chan struct{}
}

func (h *syncPair) commit(s *pgtest.Server, id string, set ...string) *commit {
	return statement(s.URL("postgres"), id, append(set, "INSERT INTO writes VALUES ('"+id+"')")...)
}

func statement(url, id string, sql ...string) *commit {
	c := &commit{id: id, done: make(chan struct{})}
	args := []string{url, "-X", "-A", "-t", "-v", "ON_ERROR_STOP=1"}
	for _, q := range sql {
		args = append(args, "-c", q)
	}
	go func() {
		defer close(c.done)
		c.out, c.err = exec.Command("psql", args...).CombinedOutput()
	}()
	return c
}

func (c *commit) waits(t *testing.T) {
	t.Helper()
	select {
	case <-c.done:
		t.Fatalf("%s did not wait: %v %s", c.id, c.err, c.out)
	case <-time.After(1500 * time.Millisecond):
	}
}

func (c *commit) ends(t *testing.T) error {
	t.Helper()
	select {
	case <-c.done:
	case <-time.After(15 * time.Second):
		t.Fatalf("%s still waits", c.id)
	}
	return c.err
}

func TestWritesWaitWithoutTheFollower(t *testing.T) {
	h := newSyncPair(t)
	h.p.Admin("postgres", "CREATE TABLE parts (id int)")
	h.on(h.f)
	if err := h.commit(h.p.Server, "with the follower").ends(t); err != nil {
		t.Fatal(err)
	}
	h.link.cut.Store(true)
	h.f.Stop("immediate")
	h.p.steps("the follower is gone", isWaiting)

	// The standby of somebody else is there, and does not confirm it.
	waiting := h.commit(h.p.Server, "waits")
	limited := h.commit(h.p.Server, "has a statement_timeout", "SET statement_timeout = '500ms'")
	canceled := h.commit(h.p.Server, "canceled")
	waiting.waits(t)
	limited.waits(t)
	canceled.waits(t)
	if got := h.p.Admin("postgres", "SELECT string_agg(id, ',') FROM writes"); got != "with the follower" {
		t.Errorf("reads see %q", got)
	}
	// README.md: who reads a table whose ALTER waits, waits too.
	alter := statement(h.p.URL("postgres"), "alter table", "ALTER TABLE parts ADD COLUMN name text")
	alter.waits(t)
	if out, err := tryAdmin(h.p.Server, "SET lock_timeout = '500ms'; SELECT * FROM parts"); err == nil || !strings.Contains(out, "lock timeout") {
		t.Errorf("a read of its table: %v %s", err, out)
	}
	// The statements of the job.
	if _, err := h.p.s.sql(context.Background(), "CREATE ROLE while_writes_wait"); err != nil {
		t.Error(err)
	}
	h.p.Admin("postgres", "SELECT pg_cancel_backend(pid) FROM pg_stat_activity WHERE query LIKE '%canceled%' AND wait_event = 'SyncRep'")
	// README.md and the help tell this: the client gets a success, and only the primary has the row.
	if err := canceled.ends(t); err != nil || !strings.Contains(string(canceled.out), "INSERT 0 1") || !strings.Contains(string(canceled.out), "canceling wait for synchronous replication") {
		t.Errorf("canceled: %v %s", err, canceled.out)
	}

	vacuum := statement(h.p.URL("db_a"), "vacuum full", "VACUUM FULL pg_class")
	vacuum.waits(t)
	h.p.order(postgres.SyncOrder{})
	h.p.steps("off", isOff)
	if err := errors.Join(waiting.ends(t), limited.ends(t), alter.ends(t), vacuum.ends(t)); err != nil {
		t.Error(err)
	}
	if err := h.commit(h.p.Server, "off").ends(t); err != nil {
		t.Error(err)
	}
}

func TestANewFollowerEndsTheWait(t *testing.T) {
	// The second one keeps its table, and the third one the whole database.
	for name, sql := range map[string]string{
		"insert": "INSERT INTO orders VALUES (1)", "alter table": "ALTER TABLE orders ADD COLUMN note text", "vacuum full": "VACUUM FULL pg_class",
	} {
		t.Run(name, func(t *testing.T) {
			h := newSyncPair(t)
			h.p.Admin("db_a", "CREATE TABLE orders (id int)", "ALTER TABLE orders OWNER TO app_a")
			h.on(h.f)
			h.f.Stop("immediate")
			h.p.order(postgres.SyncOrder{On: true})
			h.p.steps("no follower", isWaiting)
			waiting := statement(h.url, name, sql)
			waiting.waits(t)
			next := h.follower("postgresql-second-2")
			waiting.waits(t) // Nobody has named it yet.
			h.on(next)
			if err := waiting.ends(t); err != nil || strings.Contains(string(waiting.out), "WARNING") {
				t.Errorf("%v %s", err, waiting.out)
			}
			until(t, next.Server, "SELECT pg_last_wal_replay_lsn() >= '"+h.p.Admin("postgres", "SELECT pg_current_wal_flush_lsn()")+"'", "t")
		})
	}
}

// Another follower takes over from one that is dead. It lacks rows that only that one had confirmed,
// so it does not count before it has them.
func TestAnotherFollowerCountsWhenItHasEverything(t *testing.T) {
	h := newSyncPair(t)
	near := h.p.Follow(h.direct)
	near.Stop("fast")
	first := runSync(t, h.records, near, "postgresql-first-9", "follower", h.p.app)
	h.on(first)
	h.link.cut.Store(true) // h.f gets nothing from now on.
	acked := h.writers(4)
	time.Sleep(2 * time.Second)
	first.Stop("immediate")
	h.p.steps("the first one is dead", isWaiting)

	h.p.order(postgres.SyncOrder{On: true, Standby: h.f.app, Of: h.f.i.release})
	for range 3 {
		h.p.s.step(context.Background())
		if s := h.p.record().SyncState; s.Standby != "" || s.Waits == nil {
			t.Fatalf("a follower that lacks confirmed rows counts: %+v", s)
		}
	}
	if n := "SELECT count(*) FROM writes"; h.f.Admin("postgres", n) == h.p.Admin("postgres", n) {
		t.Fatal("fixture: it lacks nothing")
	}
	h.link.cut.Store(false)
	h.p.steps("the other one is there again", confirmedBy(h.f.app))
	time.Sleep(time.Second)
	h.p.Stop("immediate")
	rows := acked()

	h.f.Stop("immediate")
	h.f = runSync(t, h.records, h.f.Server, h.f.app, "primary", "")
	until(t, h.f.Server, sqlWritable, "t")
	if lost := h.f.lacks(rows); lost > 0 || len(rows) < 100 {
		t.Errorf("%d rows confirmed, %d of them lost", len(rows), lost)
	}
}

// A VACUUM FULL of the system tables that waits for a follower stops every new connection to its
// database. The job has to go on asking its server: else pg:sync off, and a new follower, do not
// end the wait, and the guard hears no follower.
func TestTheJobAsksItsServerWhileATenantHasTheDatabase(t *testing.T) {
	pg := pgtest.Start(t)
	app, err := url.Parse(pg.Resource("a"))
	if err != nil {
		t.Fatal(err)
	}
	// What the job has: the socket, and the environment of its release.
	pg.Admin("postgres", "ALTER SYSTEM SET unix_socket_directories = '/tmp'")
	pg.Admin("postgres", "ALTER SYSTEM SET synchronous_standby_names = '\""+postgres.NoStandby+"\"'")
	pg.Restart()
	t.Setenv("PGPORT", app.Port())
	t.Setenv("POSTGRES_BIN", filepath.Join(pg.Bin(), "postgres"))
	t.Setenv("POSTGRES_DB", "db_a")
	ctx, cancel := context.WithCancel(context.Background())
	waiting := exec.CommandContext(ctx, "psql", app.String(), "-X", "-c", "VACUUM FULL pg_class")
	if err := waiting.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cancel(); _ = waiting.Wait() })
	until(t, pg, "SELECT count(*) FROM pg_stat_activity WHERE wait_event = 'SyncRep'", "1")

	ask, stop := context.WithTimeout(context.Background(), 5*time.Second)
	defer stop()
	if out, err := newSyncer(&instance{}).sql(ask, sqlSyncWaits); err != nil || strings.TrimSpace(out) != "1" {
		t.Errorf("the syncer: %q %v", out, err)
	}
	if _, err := followerReplies(ask); err != nil {
		t.Errorf("the guard: %v", err)
	}

	// flynn-host asks for the metrics once a minute, and this can take hours. A connection that
	// waits stays, also without its client, and a superuser takes the last ones of the server.
	for range 3 {
		scrape, stop := context.WithTimeout(context.Background(), instanceMetricsTimeout)
		if series := collectInstanceSeries(scrape); series["service_available"] != 0 {
			t.Errorf("nobody can connect to the database, and it is available: %v", series)
		}
		stop()
	}
	if n := pg.Admin("postgres", "SELECT count(*) FROM pg_locks WHERE NOT granted"); n != "0" {
		t.Errorf("%s connections of the metrics stay", n)
	}
	go func() {
		time.Sleep(300 * time.Millisecond) // Such a lock is short as a rule, and says nothing.
		pg.Admin("postgres", "ALTER SYSTEM RESET synchronous_standby_names", "SELECT pg_reload_conf()")
	}()
	scrape, end := context.WithTimeout(context.Background(), 10*time.Second)
	defer end()
	if series := collectInstanceSeries(scrape); series["service_available"] != 1 {
		t.Errorf("the lock has ended: %v", series)
	}

	// Whatever holds up a query, the next look comes.
	limit := serverPsqlLimit
	t.Cleanup(func() { serverPsqlLimit = limit })
	serverPsqlLimit = 500 * time.Millisecond
	start := time.Now()
	if _, err := newSyncer(&instance{}).sql(context.Background(), "SELECT pg_sleep(20)"); err == nil || time.Since(start) > 10*time.Second {
		t.Errorf("it ends after %s: %v", time.Since(start), err)
	}
}

// The stop of the guard, and of a job, gives nobody a success.
func TestAStopDuringTheWaitIsNoSuccess(t *testing.T) {
	h := newSyncPair(t)
	h.on(h.f)
	h.f.Stop("immediate")
	h.p.steps("the follower is gone", isWaiting)
	for _, mode := range []string{"fast", "immediate"} {
		c := h.commit(h.p.Server, mode)
		c.waits(t)
		h.p.Stop(mode)
		if err := c.ends(t); err == nil || strings.Contains(string(c.out), "INSERT 0 1") {
			t.Errorf("%s: %v %s", mode, err, c.out)
		}
		h.p = runSync(t, h.records, h.p.Server, h.p.app, "primary", "")
		until(t, h.p.Server, sqlWritable, "t")
		// The setting is there from the first commit after the start.
		c = h.commit(h.p.Server, "after "+mode)
		c.waits(t)
		h.p.Admin("postgres", "SELECT pg_cancel_backend(pid) FROM pg_stat_activity WHERE wait_event = 'SyncRep'")
		_ = c.ends(t)
	}
}

// A job that is killed while it writes the setting leaves a file that only root can read.
func TestAFileThatAKilledJobLeftIsNoHarm(t *testing.T) {
	h := newSyncPair(t)
	h.on(h.f)
	left, err := os.CreateTemp(h.p.Dir(), syncTemp)
	if err != nil {
		t.Fatal(err)
	}
	left.Close()
	next := h.follower("postgresql-second-2") // A base backup reads every file.
	if exists(filepath.Join(next.Dir(), filepath.Base(left.Name()))) {
		t.Error("the follower has it too")
	}
	if name := syncNames(next.Dir()); name == "" {
		t.Error("the follower has not the setting")
	}
	h.p.Stop("fast")
	h.p = runSync(t, h.records, h.p.Server, h.p.app, "primary", "")
	if exists(left.Name()) {
		t.Error("it stays")
	}
	if name := syncNames(h.p.Dir()); name != postgres.StandbyName(h.f.app) {
		t.Errorf("the setting is %q", name)
	}
}

func TestAPromotedFollowerWaitsForItsOwnFollower(t *testing.T) {
	h := newSyncPair(t)
	h.on(h.f)
	h.f.order(postgres.SyncOrder{On: true})
	h.f.steps("the follower", func(s postgres.SyncState) bool { return s.On })
	h.p.Stop("immediate")
	h.f.Stop("fast")
	h.f = runSync(t, h.records, h.f.Server, h.f.app, "primary", "")
	until(t, h.f.Server, sqlWritable, "t")
	c := h.commit(h.f.Server, "on the new primary")
	c.waits(t)
	// What the job does before clients can find it.
	psql := runIsolationPsql
	t.Cleanup(func() { runIsolationPsql = psql })
	runIsolationPsql = func(_, sql string) error {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, err := superuser(h.f.Server)(ctx, sql)
		return err
	}
	t.Setenv("POSTGRES_USER", "app_a")
	t.Setenv("POSTGRES_DB", "db_a")
	if err := ensureConnectIsolation(""); err != nil {
		t.Errorf("the new primary does not open: %v", err)
	}
	h.f.order(postgres.SyncOrder{})
	h.f.steps("off", isOff)
	if err := c.ends(t); err != nil {
		t.Error(err)
	}
}

// An image from before the option starts postgres without the file of start.sh: it could never
// turn the option off.
func TestAnOlderImageDoesNotWait(t *testing.T) {
	h := newSyncPair(t)
	h.on(h.f)
	h.f.Stop("immediate")
	h.p.Stop("fast")
	h.p.Begin()
	until(t, h.p.Server, sqlWritable, "t")
	if err := h.commit(h.p.Server, "older").ends(t); err != nil {
		t.Error(err)
	}
	if got := h.p.Admin("postgres", "SHOW synchronous_standby_names"); got != "" {
		t.Errorf("names %q", got)
	}
	if syncNames(h.p.Dir()) == "" {
		t.Error("the setting is gone from " + filepath.Join(h.p.Dir(), syncFile))
	}
}
