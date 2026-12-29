package main

import (
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/randy-girard/flynn-plugin-postgres"
	"github.com/randy-girard/flynn-plugin-postgres/internal/pgtest"
)

// historyOf is askHistory as it is without the init of the tests.
var historyOf = askHistory

var checkpointAt = regexp.MustCompile(`Latest checkpoint location: +([0-9A-F]+)/([0-9A-F]+)`)

// stoppedAt is what the job of a primary records after its clean stop: where its shutdown
// checkpoint is (cmd/flynn-postgres/instance.go).
func stoppedAt(t *testing.T, s *pgtest.Server) (lsn string, wal int64) {
	t.Helper()
	out, err := exec.Command(filepath.Join(s.Bin(), "pg_controldata"), "-D", s.Dir()).CombinedOutput()
	m := checkpointAt.FindStringSubmatch(string(out))
	if err != nil || m == nil || !strings.Contains(string(out), "shut down") {
		t.Fatalf("pg_controldata: %v: %s", err, out)
	}
	high, _ := strconv.ParseInt(m[1], 16, 64)
	low, _ := strconv.ParseInt(m[2], 16, 64)
	return m[1] + "/" + m[2], high<<32 | low
}

// DATA-144: the old primary goes only when the primary that serves has all its data. Real
// servers say whether one has: the follower that replayed the whole of a primary that shut
// down, and a follower of that one, have. One that was promoted from an older position, the old
// primary itself when somebody starts it again, and a server with other data have not.
func TestServerOnlyAPrimaryThatWentOnFromTheEndHasAllData(t *testing.T) {
	p := startServer(t)
	admin := p.Resource("a")
	p.Admin("postgres", "CREATE TABLE t (who text)")
	fol, late := p.Follow(admin), p.Follow(admin)
	other := startServer(t)
	other.Resource("a")
	servers := map[string]*pgtest.Server{"old": p, "new": fol, "late": late, "other": other}

	ask, history := askIdentity, askHistory
	t.Cleanup(func() { askIdentity, askHistory = ask, history })
	// The URL of an instance has port 5432 and needs TLS. The login is that of the app, which
	// replication copies.
	at := func(raw string) string {
		u, err := url.Parse(raw)
		if err != nil || servers[u.Hostname()] == nil {
			t.Fatalf("no server for %q: %v", raw, err)
		}
		return strings.Replace(admin, p.Host(), servers[u.Hostname()].Host(), 1)
	}
	askIdentity = func(raw string) (string, error) { return identityOf(at(raw)) }
	askHistory = func(raw string, timeline uint32) (string, error) { return historyOf(at(raw), timeline) }
	inst := func(name string) *postgres.Instance {
		return &postgres.Instance{App: name, ServiceHost: name, AppUser: "a"}
	}
	write := func(s *pgtest.Server) string {
		return s.Admin("postgres", "INSERT INTO t SELECT 'x' FROM generate_series(1, 1000)", "SELECT pg_current_wal_lsn()")
	}
	// replays waits until s has replayed lsn, or with past the record that begins there.
	replays := func(s *pgtest.Server, lsn string, past bool) {
		t.Helper()
		than := ">="
		if past {
			than = ">"
		}
		for n := 0; s.Admin("postgres", "SELECT pg_last_wal_replay_lsn() "+than+" '"+strings.TrimSpace(lsn)+"'") != "t"; n++ {
			if n > 200 {
				t.Fatalf("it does not replay %s: %s", lsn, s.Log())
			}
			time.Sleep(50 * time.Millisecond)
		}
	}

	first := write(p)
	replays(late, first, false)
	late.Stop("fast")
	write(p)

	// The switch: the primary shuts down, and the follower replays past its last record.
	p.Stop("fast")
	lsn, end := stoppedAt(t, p)
	replays(fol, lsn, true)
	id, err := readIdentity(inst("new").MaintenanceURL())
	if err != nil || !id.recovery || id.timeline != 1 || id.system == "" {
		t.Fatalf("the follower before the promote: %+v, %v", id, err)
	}
	d, ok := postgres.ParseDeposed(postgres.Deposed{At: time.Now(), System: id.system, Timeline: id.timeline, End: end + 1}.String())
	if !ok || !d.Complete() {
		t.Fatalf("%+v", d)
	}
	has := func(name, want string) {
		t.Helper()
		err := holds(inst(name), d)
		if want == "" && err != nil || want != "" && (err == nil || !strings.Contains(err.Error(), want)) {
			t.Errorf("%s: %v, want %q", name, err, want)
		}
	}
	has("new", "is no primary")
	if got := fol.Admin("postgres", "SELECT pg_promote()"); got != "t" {
		t.Fatalf("promote: %q: %s", got, fol.Log())
	}
	has("new", "")

	// A follower of the new primary, promoted in its turn: a second failover.
	third := fol.Follow(strings.Replace(admin, p.Host(), fol.Host(), 1))
	replays(third, write(fol), false)
	fol.Stop("immediate")
	if got := third.Admin("postgres", "SELECT pg_promote()"); got != "t" {
		t.Fatalf("promote: %q: %s", got, third.Log())
	}
	servers["third"] = third
	has("third", "")
	if now, err := readIdentity(inst("third").MaintenanceURL()); err != nil || now.timeline != 3 || now.system != id.system {
		t.Errorf("the third one: %+v, %v", now, err)
	}

	// It stopped before the last writes of the old primary, and somebody made it a primary.
	if err := os.Rename(filepath.Join(late.Dir(), "standby.signal"), filepath.Join(late.Dir(), "recovery.signal")); err != nil {
		t.Fatal(err)
	}
	late.BeginAndWait("-c restore_command=false -c hot_standby=off")
	if now, err := readIdentity(inst("late").MaintenanceURL()); err != nil || now.recovery || now.timeline != 2 {
		t.Fatalf("the late one: %+v, %v", now, err)
	}
	has("late", "does not have all its data")

	// The old primary runs again: nothing was promoted there.
	p.BeginAndWait("")
	has("old", "does not have all its data")
	// A position after its end, as when it had written more than the follower got.
	d.End += 1 << 30
	has("third", "does not have all its data")
	d.End -= 1 << 30
	has("other", "has other data")
	third.Stop("fast")
	has("third", "does not say which data it has")
}
