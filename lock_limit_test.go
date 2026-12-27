package postgres

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// lockServer is a real server, whose configuration file start.sh writes.
type lockServer struct {
	t         *testing.T
	bin, dir  string
	port      int
	follower  string // the second argument of apply_lock_limit
	maxLocks  string // FLYNN_POSTGRES_MAX_LOCKS
	oldScript bool   // start.sh as it was: it leaves the limit as it is
}

func (s *lockServer) run(name string, args ...string) (string, error) {
	out, err := exec.Command("setpriv", append([]string{"--reuid=postgres", "--regid=postgres", "--init-groups", filepath.Join(s.bin, name)}, args...)...).CombinedOutput()
	return strings.TrimSpace(string(out)), err
}

func (s *lockServer) must(name string, args ...string) string {
	s.t.Helper()
	out, err := s.run(name, args...)
	if err != nil {
		s.t.Fatalf("%s %v: %v %s", name, args, err, out)
	}
	return out
}

func (s *lockServer) query(q string) string {
	s.t.Helper()
	return s.must("psql", "-XAt", "-h", "/tmp", "-p", fmt.Sprint(s.port), "-d", "postgres", "-c", q)
}

// start is what start.sh does with the limit before it starts the server.
func (s *lockServer) start() {
	s.t.Helper()
	if !s.oldScript {
		script := "set -euo pipefail\n" + startFunction(s.t, "apply_lock_limit") + `
apply_lock_limit "$1/postgresql.conf" "$2" "$("$3/pg_controldata" -D "$1" | sed -n 's/^max_locks_per_xact setting: *//p')"`
		cmd := exec.Command("bash", "-c", script, "bash", s.dir, s.follower, s.bin)
		cmd.Env = append(os.Environ(), "FLYNN_POSTGRES_MAX_LOCKS="+s.maxLocks)
		if out, err := cmd.CombinedOutput(); err != nil {
			s.t.Fatalf("apply_lock_limit: %v %s", err, out)
		}
	}
	s.must("pg_ctl", "-D", s.dir, "-w", "-l", s.dir+".log", "-o", fmt.Sprintf("-p %d -k /tmp -h ''", s.port), "start")
}

func (s *lockServer) stop() { s.must("pg_ctl", "-D", s.dir, "-m", "fast", "-w", "stop") }

func (s *lockServer) restart() {
	s.t.Helper()
	s.stop()
	s.start()
}

// copy is a follower of s, on its data.
func (s *lockServer) copy(port int) *lockServer {
	s.t.Helper()
	fol := &lockServer{t: s.t, bin: s.bin, dir: fmt.Sprintf("%s-%d", s.dir, port), port: port, follower: "yes"}
	s.must("pg_basebackup", "-h", "/tmp", "-p", fmt.Sprint(s.port), "-D", fol.dir, "-Xs", "-R", "--checkpoint=fast")
	return fol
}

// replays is whether s gets a write of primary and does not wait with it.
func (s *lockServer) replays(primary *lockServer) bool {
	s.t.Helper()
	primary.query("CREATE TABLE IF NOT EXISTS w (n int); INSERT INTO w SELECT count(*) FROM w")
	want := primary.query("SELECT count(*) FROM w")
	for end := time.Now().Add(10 * time.Second); time.Now().Before(end); time.Sleep(50 * time.Millisecond) {
		if s.query("SELECT pg_get_wal_replay_pause_state()") == "paused" {
			return false
		}
		if got, err := s.run("psql", "-XAt", "-h", "/tmp", "-p", fmt.Sprint(s.port), "-d", "postgres", "-c", "SELECT count(*) FROM w"); err == nil && got == want {
			return true
		}
	}
	return false
}

func (s *lockServer) wantLimit(what, want string) {
	s.t.Helper()
	if got := s.query("SHOW max_locks_per_transaction"); got != want {
		s.t.Errorf("%s: max_locks_per_transaction = %s, want %s", what, got, want)
	}
}

// The way of a database that was made with 64 to 1024 on real servers (DATA-80): each
// follower first, then the primary. It needs PostgreSQL and root, for example in the
// development image.
func TestTheLockLimitIsRaisedOnTheFollowersFirst(t *testing.T) {
	bins, _ := filepath.Glob("/usr/lib/postgresql/*/bin")
	if len(bins) == 0 || os.Getuid() != 0 {
		t.Skip("needs PostgreSQL and root")
	}
	root, err := os.MkdirTemp("/tmp", "locks")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(root) })
	if err := os.Chmod(root, 0o777); err != nil {
		t.Fatal(err)
	}
	primary := &lockServer{t: t, bin: bins[len(bins)-1], dir: filepath.Join(root, "p"), port: 6001}
	servers := []*lockServer{primary}
	t.Cleanup(func() {
		for _, s := range servers {
			s.run("pg_ctl", "-D", s.dir, "-m", "immediate", "-w", "stop")
		}
	})
	primary.must("initdb", "-D", primary.dir, "--auth=trust")
	primary.start()
	primary.wantLimit("a primary from before", "64")

	// Why the order matters: the followers of a primary that gets it first do not replay.
	late := primary.copy(6002)
	late.oldScript = true
	fol := primary.copy(6003)
	servers = append(servers, late, fol)
	late.start()
	late.wantLimit("a follower from before", "64")
	fol.start()
	fol.wantLimit("a follower", "1024")
	if !fol.replays(primary) || !late.replays(primary) {
		t.Error("a follower does not replay from a primary with 64")
	}

	// A failover in between: the other follower still has 64, so the new primary has it too.
	fol.stop()
	if err := os.Remove(filepath.Join(fol.dir, "standby.signal")); err != nil {
		t.Fatal(err)
	}
	fol.follower = ""
	fol.start()
	fol.wantLimit("a promoted follower", "64")
	fol.stop()
	servers = servers[:2]

	primary.maxLocks = "1024"
	primary.restart()
	primary.wantLimit("a primary with the environment", "1024")
	if late.replays(primary) {
		t.Error("a follower with 64 replays from a primary with 1024: then nothing of this is needed")
	}
	late.oldScript = false
	late.restart()
	late.wantLimit("the late follower", "1024")
	if !late.replays(primary) {
		t.Error("a follower with 1024 does not replay from a primary with 1024")
	}

	// The release of an undone restart has no value. The data keeps it.
	primary.maxLocks = ""
	primary.restart()
	primary.wantLimit("the primary without the environment", "1024")
	late.stop()
	if err := os.Remove(filepath.Join(late.dir, "standby.signal")); err != nil {
		t.Fatal(err)
	}
	late.follower = ""
	late.start()
	late.wantLimit("a follower promoted after that", "1024")
}
