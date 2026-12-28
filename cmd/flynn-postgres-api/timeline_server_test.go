package main

import (
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/randy-girard/flynn-plugin-postgres"
	"github.com/randy-girard/flynn-plugin-postgres/internal/pgtest"
)

// What real servers answer to the watch after the promote of a follower with a new timeline
// (DATA-112): one follower had more, one is well, and the login of one may not see the state.
func TestTheWatchSeesAFollowerThatWaits(t *testing.T) {
	p := startServer(t)
	admin := p.Resource("a")
	p.Admin("postgres", "CREATE TABLE t (who text)", "CREATE ROLE nobody LOGIN PASSWORD 'nobody'", "GRANT CONNECT ON DATABASE db_a TO nobody")
	well, more, next := p.Follow(admin), p.Follow(admin), p.Follow(admin)
	write := func(s *pgtest.Server) string {
		return s.Admin("postgres", "INSERT INTO t SELECT 'x' FROM generate_series(1, 100)", "SELECT pg_current_wal_lsn()")
	}
	replays := func(s *pgtest.Server, lsn string) {
		t.Helper()
		for n := 0; s.Admin("postgres", "SELECT pg_last_wal_replay_lsn() >= '"+lsn+"'") != "t"; n++ {
			if n > 200 {
				t.Fatalf("it does not replay %s: %s", lsn, s.Log())
			}
			time.Sleep(50 * time.Millisecond)
		}
	}
	at := write(p)
	replays(next, at)
	replays(well, at)
	next.Stop("fast")
	well.Stop("fast")
	replays(more, write(p))
	p.Stop("immediate")
	if err := os.Rename(filepath.Join(next.Dir(), "standby.signal"), filepath.Join(next.Dir(), "recovery.signal")); err != nil {
		t.Fatal(err)
	}
	next.BeginAndWait("-c restore_command=false -c hot_standby=off")

	u, err := url.Parse(admin)
	if err != nil {
		t.Fatal(err)
	}
	_, port, _ := strings.Cut(next.Host(), ":")
	pass, _ := u.User.Password()
	conninfo := "ALTER SYSTEM SET primary_conninfo = 'host=127.0.0.1 port=" + port + " user=" + u.User.Username() + " password=" + pass + " sslmode=disable'"
	well.BeginAndWait("")
	for _, s := range []*pgtest.Server{well, more} {
		s.Admin("postgres", conninfo)
		s.Admin("postgres", "SELECT pg_reload_conf()")
	}
	run := runSQL
	t.Cleanup(func() { runSQL = run })
	look := func(s *pgtest.Server, login *url.Userinfo) followerLook {
		t.Helper()
		// The URL of an instance has port 5432 and needs TLS.
		runSQL = func(_, sql string) (string, error) {
			on := *u
			on.Host, on.User = s.Host(), login
			return run(on.String(), sql)
		}
		at, ok := queryFollower(&postgres.Instance{ServiceHost: "127.0.0.1", AppUser: "a"})
		if !ok {
			t.Fatalf("no answer: %s", s.Log())
		}
		return at
	}
	replays(well, write(next))
	if at := look(well, u.User); !at.recovering || at.receiver == "" || at.waits || at.replayed == 0 {
		t.Errorf("the one that is well: %+v", at)
	}
	var waits followerLook
	for n := 0; !waits.waits; n++ {
		if waits = look(more, u.User); n > 200 {
			t.Fatalf("the one that had more: %+v", waits)
		}
		time.Sleep(50 * time.Millisecond)
	}
	if waits.receiver == "" || !waits.recovering {
		t.Errorf("the one that had more: %+v", waits)
	}
	write(next)
	time.Sleep(6 * time.Second) // It has asked again.
	if at := look(more, u.User); at.replayed != waits.replayed {
		t.Errorf("it had replayed %d and has %d", waits.replayed, at.replayed)
	}
	if at := look(more, url.UserPassword("nobody", "nobody")); at.waits || at.receiver == "" || at.replayed != waits.replayed {
		t.Errorf("a login without pg_monitor: %+v", at)
	}
}
