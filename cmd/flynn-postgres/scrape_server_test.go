package main

import (
	"context"
	"net/url"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/randy-girard/flynn-plugin-postgres"
	"github.com/randy-girard/flynn-plugin-postgres/internal/pgtest"
)

// flynn-host asks for the metrics once a minute, and a statement of the tenant that waits for a
// follower (DATA-151) keeps its locks for hours. Each connection of the metrics that waits for one
// is a superuser's, so together they take the last ones, and the job needs those to end the wait.

// scrapeServer is a server on which every commit waits, with a table of the tenant, and the
// environment of its job.
func scrapeServer(t *testing.T) (pg *pgtest.Server, app string) {
	t.Helper()
	pg = pgtest.Start(t)
	app = pg.Resource("a")
	at, err := url.Parse(app)
	if err != nil {
		t.Fatal(err)
	}
	pg.Admin("db_a", "GRANT ALL ON SCHEMA public TO app_a", "CREATE TABLE orders (id int PRIMARY KEY, note text)", "CREATE INDEX orders_note ON orders (note)", "ALTER TABLE orders OWNER TO app_a")
	pg.Admin("postgres", "ALTER SYSTEM SET unix_socket_directories = '/tmp'")
	pg.Admin("postgres", "ALTER SYSTEM SET max_connections = 12")
	pg.Admin("postgres", "ALTER SYSTEM SET synchronous_standby_names = '\""+postgres.NoStandby+"\"'")
	pg.Restart()
	t.Setenv("PGPORT", at.Port())
	t.Setenv("POSTGRES_BIN", filepath.Join(pg.Bin(), "postgres"))
	t.Setenv("POSTGRES_DB", "db_a")
	return pg, app
}

// tenantRuns runs sql as the tenant until the test ends.
func tenantRuns(t *testing.T, app, sql string) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	c := exec.CommandContext(ctx, "psql", app, "-X", "-c", sql)
	if err := c.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cancel(); _ = c.Wait() })
}

const (
	sqlCommitWaits = "SELECT count(*) FROM pg_stat_activity WHERE wait_event = 'SyncRep'"
	// sqlScrapes counts what waits for a lock and is not the VACUUM FULL of the tenant. A connection
	// that has not begun yet is only in pg_locks.
	sqlScrapes = "SELECT count(DISTINCT pid) FROM pg_locks WHERE NOT granted AND mode <> 'AccessExclusiveLock'"
)

// scrapes asks for the metrics more often than the server has connections. After each time at most
// one connection waits, and the job can ask its server.
func scrapes(t *testing.T, pg *pgtest.Server) {
	t.Helper()
	for n := 1; n <= 15; n++ {
		ctx, stop := context.WithTimeout(context.Background(), 400*time.Millisecond)
		_ = instanceMetricLine(ctx)
		stop()
		if _, err := newSyncer(&instance{}).sql(context.Background(), sqlSyncStandbys); err != nil {
			t.Fatalf("after %d scrapes the job cannot ask its server, so a new follower does not end the wait: %v", n, err)
		}
		if waits := pg.Admin("postgres", sqlScrapes); waits != "0" && waits != "1" {
			t.Fatalf("after %d scrapes %s of their connections wait", n, waits)
		}
	}
	if _, err := followerReplies(context.Background()); err != nil {
		t.Errorf("the guard: %v", err)
	}
}

// The snapshot asks each index for its size, and that needs a lock on it.
func TestScrapesWhileAStatementOfATenantWaits(t *testing.T) {
	for _, statement := range []string{"TRUNCATE orders", "DROP INDEX orders_note", "REINDEX TABLE orders", "ALTER TABLE orders ADD COLUMN more text", "DROP TABLE orders"} {
		t.Run(statement, func(t *testing.T) {
			pg, app := scrapeServer(t)
			tenantRuns(t, app, statement)
			until(t, pg, sqlCommitWaits, "1")
			scrapes(t, pg)
			until(t, pg, sqlScrapes, "0") // The server ends the last one too.
			if strings.Contains(pg.Log(), "concat_ws") {
				t.Error("the log of the tenant has the query of the metrics, once a minute")
			}
		})
	}
}

// A VACUUM FULL of a system table that has no lock yet holds up new connections too: they queue
// behind it. It waits for a transaction that has read that table, and waits for the follower itself.
func TestScrapesBehindALockThatIsNotGranted(t *testing.T) {
	pg, app := scrapeServer(t)
	tenantRuns(t, app, "BEGIN; SELECT count(*) FROM pg_class; INSERT INTO orders VALUES (1); COMMIT")
	until(t, pg, sqlCommitWaits, "1")
	tenantRuns(t, app, "VACUUM FULL pg_class")
	until(t, pg, "SELECT count(*) FROM pg_locks WHERE NOT granted AND mode = 'AccessExclusiveLock'", "1")
	scrapes(t, pg)

	// A stop of the job is no slower with a connection that waits.
	start := time.Now()
	pg.Stop("fast")
	if d := time.Since(start); d > 5*time.Second {
		t.Errorf("the server stops after %s", d)
	}
}

func TestANewFollowerEndsTheWaitAfterManyScrapes(t *testing.T) {
	h := newSyncPair(t)
	h.on(h.f)
	h.f.Stop("immediate")
	h.p.steps("the follower is gone", isWaiting)
	truncate := statement(h.p.URL("postgres"), "TRUNCATE", "TRUNCATE writes")
	truncate.waits(t)
	server, inst := serverPsql, instancePsql
	t.Cleanup(func() { serverPsql, instancePsql = server, inst })
	serverPsql, instancePsql = superuser(h.p.Server), superuser(h.p.Server)
	t.Setenv("POSTGRES_DB", "postgres")
	for range 105 {
		ctx, stop := context.WithTimeout(context.Background(), 150*time.Millisecond)
		_ = instanceMetricLine(ctx)
		stop()
	}
	next := h.follower("postgresql-second-2")
	until(t, next.Server, "SELECT pg_is_in_recovery()", "t")
	h.p.order(postgres.SyncOrder{On: true, Standby: next.app, Of: next.i.release})
	h.p.steps("the new follower does not end the wait", confirmedBy(next.app))
	if err := truncate.ends(t); err != nil {
		t.Error(err)
	}
}
