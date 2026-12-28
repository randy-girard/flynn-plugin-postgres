package main

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/randy-girard/flynn-plugin-postgres"
	"github.com/randy-girard/flynn-plugin-postgres/internal/pgtest"
)

// These tests start real servers as the job of an instance does: the files of start.sh, and the
// arguments of this program (DATA-112).

// signals runs role_signals of start.sh.
func signals(t *testing.T, role, dir string) {
	t.Helper()
	src, err := os.ReadFile("../../start.sh")
	if err != nil {
		t.Fatal(err)
	}
	_, body, ok := strings.Cut(string(src), "\nrole_signals() {")
	body, _, closed := strings.Cut(body, "\n}\n")
	if !ok || !closed {
		t.Fatal("start.sh has no function role_signals")
	}
	script := "set -euo pipefail\nchown() { [ \"$(id -u)\" != 0 ] || command chown \"$@\"; }\nrole_signals() {" + body + "\n}\nrole_signals \"$1\" \"$2\""
	if out, err := exec.Command("bash", "-c", script, "bash", role, dir).CombinedOutput(); err != nil {
		t.Fatalf("%v: %s", err, out)
	}
}

// begin starts s as a job with this role does.
func begin(t *testing.T, s *pgtest.Server, role string) {
	t.Helper()
	signals(t, role, s.Dir())
	i := &instance{service: "pg", role: role, controlData: func() (string, error) {
		out, err := exec.Command("pg_controldata", "-D", s.Dir()).Output()
		return string(out), err
	}, walRecords: func(timeline uint64, from string, n int) []walRecord {
		return pgWALRecords(filepath.Join(s.Bin(), "postgres"), timeline, from, n)
	}}
	beginLock.Lock()
	old := dataDir
	dataDir = s.Dir()
	args := i.args()[2:]
	dataDir = old
	beginLock.Unlock()
	s.Begin(args...)
}

// beginLock is for dataDir: the cases of a test run side by side.
var beginLock sync.Mutex

// beginOld starts s as an image from before DATA-112 does.
func beginOld(t *testing.T, s *pgtest.Server, role string) {
	t.Helper()
	for _, name := range []string{"standby.signal", "recovery.signal"} {
		if err := os.Remove(filepath.Join(s.Dir(), name)); role == "primary" && err != nil && !os.IsNotExist(err) {
			t.Fatal(err)
		}
	}
	if role == "follower" {
		signals(t, role, s.Dir())
	}
	s.Begin()
}

// tryAdmin is Admin for a server that may not answer.
func tryAdmin(s *pgtest.Server, sql string) (string, error) {
	out, err := exec.Command("psql", s.URL("postgres"), "-X", "-A", "-t", "-q", "-v", "ON_ERROR_STOP=1", "-c", sql).CombinedOutput()
	return strings.TrimSpace(string(out)), err
}

func until(t *testing.T, s *pgtest.Server, sql, want string) {
	t.Helper()
	var got string
	for deadline := time.Now().Add(time.Minute); time.Now().Before(deadline); time.Sleep(50 * time.Millisecond) {
		if got, _ = tryAdmin(s, sql); got == want {
			return
		}
	}
	t.Fatalf("%s: %q, want %q. The end of its log:\n%s", sql, got, want, s.Log()[max(0, len(s.Log())-1500):])
}

const (
	sqlRows     = "SELECT string_agg(who || ':' || n, ' ' ORDER BY who) FROM (SELECT who, count(*) AS n FROM t GROUP BY who) AS x"
	sqlWritable = "SELECT NOT pg_is_in_recovery()"
	sqlTimeline = "SELECT timeline_id FROM pg_control_checkpoint()"
	sqlReceiver = "SELECT COALESCE((SELECT status || ' ' || received_tli FROM pg_stat_wal_receiver), 'none')"
)

// history is a primary p with the followers f and g, which reach the primary by one name. f is the
// one that is promoted.
type history struct {
	t       *testing.T
	p, f, g *pgtest.Server
	name    *wire
	url     string
}

func newHistory(t *testing.T) *history {
	h := &history{t: t, p: pgtest.Start(t)}
	at, err := url.Parse(h.p.Resource("a"))
	if err != nil {
		t.Fatal(err)
	}
	h.name = newWire(t, at.Host)
	at.Host = "127.0.0.1:" + h.name.port
	h.url = at.String()
	h.p.Admin("postgres", "CREATE TABLE t (who text)")
	h.f, h.g = h.p.Follow(h.url), h.p.Follow(h.url)
	h.write(h.p, "first", 100)
	h.same(h.f, h.g)
	return h
}

func (h *history) write(s *pgtest.Server, who string, n int) {
	h.t.Helper()
	s.Admin("postgres", fmt.Sprintf("INSERT INTO t SELECT '%s' FROM generate_series(1, %d)", who, n))
}

// same waits until each of these followers of p has all of it.
func (h *history) same(followers ...*pgtest.Server) {
	h.t.Helper()
	at := h.p.Admin("postgres", "SELECT pg_current_wal_lsn()")
	for _, f := range followers {
		until(h.t, f, "SELECT pg_last_wal_replay_lsn() >= '"+at+"'", "t")
	}
}

// promote makes s, which is stopped, the primary that has the name.
func (h *history) promote(s *pgtest.Server) {
	h.t.Helper()
	begin(h.t, s, "primary")
	until(h.t, s, sqlWritable, "t")
	promoted(s.Dir())
	h.take(s)
}

func (h *history) take(s *pgtest.Server) {
	to := s.Host()
	h.name.to.Store(&to)
}

// A follower that is well goes on with a promoted one by itself, also when it was down or still
// had to get a part of the old timeline, and when it missed one promote (DATA-112).
func TestFollowersGoOnWithANewTimeline(t *testing.T) {
	t.Parallel()
	h := newHistory(t)
	second := h.p.Follow(h.url)
	h.g.Stop("fast")
	h.write(h.p, "more", 20000)
	h.same(h.f, second)
	h.p.Stop("fast")
	h.f.Stop("fast")
	h.promote(h.f)
	until(t, h.f, sqlTimeline, "2")
	h.write(h.f, "one", 10)
	until(t, second, sqlRows, "first:100 more:20000 one:10")
	until(t, second, sqlReceiver, "streaming 2")

	h.f.Stop("fast")
	second.Stop("fast")
	h.promote(second)
	until(t, second, sqlTimeline, "3")
	h.write(second, "two", 10)
	begin(t, h.g, "follower")
	until(t, h.g, sqlRows, "first:100 more:20000 one:10 two:10")
	until(t, h.g, sqlReceiver, "streaming 3")

	// A primary that starts again promotes nothing.
	second.Stop("immediate")
	begin(t, second, "primary")
	until(t, second, sqlWritable, "t")
	h.write(second, "three", 10)
	until(t, h.g, sqlRows, "first:100 more:20000 one:10 three:10 two:10")
	until(t, second, sqlTimeline, "3")
}

// A follower that had more than the promoted one never gets a mix of the data of both. It keeps
// its own over each restart and can be read, so it can be compared, dumped and replaced.
func TestAFollowerThatHadMoreKeepsItsDataApart(t *testing.T) {
	t.Parallel()
	for name, more := range map[string]int{"in the same WAL segment": 100, "in a later one": 300000} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := newHistory(t)
			h.f.Stop("fast")
			h.write(h.p, "lost", more)
			h.same(h.g)
			h.p.Stop("immediate")
			h.promote(h.f)
			h.write(h.f, "after", 10)
			own := fmt.Sprintf("first:100 lost:%d", more)
			stays := func(what string) {
				t.Helper()
				until(t, h.g, "SELECT pg_is_in_recovery()", "t")
				for range 20 {
					if got := h.g.Admin("postgres", sqlRows); got != own {
						t.Fatalf("%s: it has %q, want %q", what, got, own)
					}
					time.Sleep(50 * time.Millisecond)
				}
			}
			stays("it runs on")
			for _, mode := range []string{"fast", "immediate"} {
				h.g.Stop(mode)
				h.write(h.f, "after", 100000) // It passes the follower.
				begin(t, h.g, "follower")
				stays("after a stop " + mode)
			}
			for n := 0; ; n++ {
				if got := h.g.Admin("postgres", sqlReceiver); got == "waiting 1" || got == "none" {
					break
				} else if n > 20 {
					t.Errorf("the watch sees %q", got)
					break
				}
				time.Sleep(20 * time.Millisecond)
			}
		})
	}
}

// crash kills a process of a client, as the kernel does when there is no memory left. The job starts
// a server that ends then (instance.ended).
func crash(t *testing.T, s *pgtest.Server, role string) {
	t.Helper()
	client := exec.Command("psql", s.URL("postgres"), "-X", "-c", "SELECT pg_sleep(60)")
	if err := client.Start(); err != nil {
		t.Fatal(err)
	}
	var pids []int
	within(t, s, 20*time.Second, "no session", func() bool { pids = children(s, "SELECT"); return len(pids) > 0 })
	if err := syscall.Kill(pids[0], syscall.SIGKILL); err != nil {
		t.Fatal(err)
	}
	_ = client.Wait()
	for end := time.Now().Add(5 * time.Second); s.Runs() && time.Now().Before(end); {
		time.Sleep(20 * time.Millisecond)
	}
	if !s.Runs() {
		begin(t, s, role)
	}
	until(t, s, "SELECT 1", "1")
}

// The postmaster starts recovery again by itself after the crash of a client's process, with the
// arguments of the start before. For a follower they have to be new each time.
func TestAFollowerThatHadMoreKeepsItsDataOverCrashes(t *testing.T) {
	t.Parallel()
	for _, more := range []int{1, 100, 300000} {
		t.Run(strconv.Itoa(more), func(t *testing.T) {
			t.Parallel()
			h := newHistory(t)
			begin(t, restarted(h.g), "follower")
			h.f.Stop("fast")
			h.write(h.p, "lost", more)
			h.same(h.g)
			h.p.Stop("immediate")
			h.promote(h.f)
			h.write(h.f, "after", 10)
			heard(t, h.g)
			own := fmt.Sprintf("first:100 lost:%d", more)
			for n := range 3 {
				h.write(h.f, "after", 100000)
				crash(t, h.g, "follower")
				time.Sleep(3 * time.Second)
				if got := h.g.Admin("postgres", sqlRows); got != own {
					t.Fatalf("after crash %d it has %q, want %q", n+1, got, own)
				}
			}
		})
	}
}

func restarted(s *pgtest.Server) *pgtest.Server { s.Stop("fast"); return s }

// A primary takes writes again by itself, also one that was a follower before.
func TestAPrimaryGoesOnAfterACrash(t *testing.T) {
	t.Parallel()
	h := newHistory(t)
	begin(t, restarted(h.f), "follower")
	h.same(h.f)
	h.p.Stop("fast")
	h.f.Stop("fast")
	h.promote(h.f)
	h.write(h.f, "after", 10)
	at := h.f.Admin("postgres", sqlTimeline)
	const sqlStarted = "SELECT pg_postmaster_start_time()"
	started := h.f.Admin("postgres", sqlStarted)
	for range 2 {
		crash(t, h.f, "primary")
		until(t, h.f, sqlWritable, "t")
		h.write(h.f, "after", 10)
	}
	if got := h.f.Admin("postgres", sqlStarted); got != started {
		t.Error("its job had to start it")
	}
	if got := h.f.Admin("postgres", sqlRows); got != "after:30 first:100" || h.f.Admin("postgres", sqlTimeline) != at {
		t.Errorf("it has %q on timeline %s, want that of before, %s", got, h.f.Admin("postgres", sqlTimeline), at)
	}
}

func TestTheJobStartsAFollowerAgainThatEnded(t *testing.T) {
	for name, tc := range map[string]struct {
		role     string
		ran      time.Duration
		stopping bool
		down     standDown
		again    bool
	}{
		"a follower":                  {role: "follower", ran: time.Hour, again: true},
		"a primary":                   {role: "primary", ran: time.Hour},
		"it ran only for a moment":    {role: "follower", ran: shortRun - 10*time.Second},
		"the job stops":               {role: "follower", ran: time.Hour, stopping: true},
		"the job starts it again now": {role: "follower", ran: time.Hour, down: standDown{at: time.Unix(1, 0), cutOff: true}},
	} {
		i := &instance{role: tc.role, since: boottime() - tc.ran, stopping: tc.stopping, down: tc.down, err: errors.New("exit status 1")}
		i.ended()
		if got := i.stoodDown(); tc.again != (got != tc.down) || tc.again && (got.at.IsZero() || got.cutOff) {
			t.Errorf("%s: %+v", name, got)
		}
	}
	if src := string(mustReadFile(t, "serve.go")); !strings.Contains(src, "\t<-inst.exited\n\tinst.ended()\n\treturn inst.err\n") {
		t.Error("runPostgres does not call it")
	}
}

const sqlInsertAt = "SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(), '0/0')::bigint"

// fillPage writes a record in the primary that ends where a page of the WAL ends.
func (h *history) fillPage() {
	h.t.Helper()
	at := func() int64 {
		n, err := strconv.ParseInt(h.p.Admin("postgres", sqlInsertAt), 10, 64)
		if err != nil {
			h.t.Fatal(err)
		}
		return n
	}
	message := func(n int64) {
		h.p.Admin("postgres", fmt.Sprintf("SELECT pg_logical_emit_message(false, 'a', repeat('x', %d))", n))
	}
	from := at()
	message(304)
	over := at() - from - 304
	for range 50 {
		from := at()
		left := 8192 - from%8192
		if left < 400 {
			message(400)
			continue
		}
		message(left - over)
		// The next record begins after the header of the next page, which is longer in a new file.
		if end := at(); end/8192 == from/8192+1 && (end%8192 == 24 || end%8192 == 40) {
			time.Sleep(500 * time.Millisecond) // The WAL writer writes the message to the disk.
			return
		}
	}
	h.t.Fatal("no record ended at the end of a page")
}

// longRecord writes a record in the primary that ends in the middle of a page, some pages later.
func (h *history) longRecord() {
	h.t.Helper()
	for range 50 {
		h.p.Admin("postgres", "SELECT pg_logical_emit_message(false, 'a', repeat('x', 20000))")
		if at, _ := strconv.ParseInt(h.p.Admin("postgres", sqlInsertAt), 10, 64); at%8192 < 7000 {
			time.Sleep(500 * time.Millisecond) // The WAL writer writes the message to the disk.
			return
		}
	}
	h.t.Fatal("no record ended in the middle of a page")
}

// heard waits until s knows the timeline 2.
func heard(t *testing.T, s *pgtest.Server) {
	t.Helper()
	for n := 0; ; n++ {
		if exists(filepath.Join(s.Dir(), "pg_wal", "00000002.history")) {
			return
		} else if n > 400 {
			t.Fatal("it has not heard of the new timeline")
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// walFile is the file of timeline 1 in s that has the position at, and where at is in it.
func walFile(s *pgtest.Server, at int64) (string, int64) {
	const size = 16 << 20
	n := at / size
	return filepath.Join(s.Dir(), "pg_wal", fmt.Sprintf("%08X%08X%08X", 1, n>>8, n&0xff)), at % size
}

// forkOf is where the timeline 2 began.
func forkOf(t *testing.T, s *pgtest.Server) int64 {
	t.Helper()
	line := strings.Fields(string(mustReadFile(t, filepath.Join(s.Dir(), "pg_wal", "00000002.history"))))
	at, ok := parseLSN(line[1])
	if !ok {
		t.Fatalf("%q", line)
	}
	return at
}

// The processes of a follower that had more are killed before it saved anything of that. Its
// pg_control then says nothing, but its WAL does: also when the record after the fork is at the
// start of a page or of a file, or goes over some of them.
func TestAKilledFollowerThatHadMoreKeepsItsDataApart(t *testing.T) {
	t.Parallel()
	message := func(size int) func(h *history) {
		return func(h *history) {
			h.p.Admin("postgres", fmt.Sprintf("BEGIN; SELECT pg_logical_emit_message(true, 'a', repeat('x', %d)); INSERT INTO t VALUES ('lost'); COMMIT", size))
		}
	}
	row := message(1)
	for name, tc := range map[string]struct {
		before, lost func(h *history)
		// after changes the WAL of g while it is stopped.
		after   func(t *testing.T, h *history)
		follows bool
	}{
		"a row":                          {lost: row},
		"a row at the start of a page":   {before: (*history).fillPage, lost: row},
		"a row at the start of a file":   {before: func(h *history) { h.p.Admin("postgres", "SELECT pg_switch_wal()") }, lost: row},
		"a row after a long record":      {before: message(20000), lost: row},
		"a record over pages":            {lost: message(100000)},
		"a record over files":            {lost: message(20 << 20)},
		"nothing":                        {lost: func(*history) {}, follows: true},
		"nothing at the start of a page": {before: (*history).fillPage, lost: func(*history) {}, follows: true},
		"a part of a record": {lost: message(100000), follows: true, after: func(t *testing.T, h *history) {
			name, at := walFile(h.g, forkOf(t, h.g))
			f, err := os.OpenFile(name, os.O_WRONLY, 0)
			if err != nil {
				t.Fatal(err)
			}
			defer f.Close()
			if _, err := f.WriteAt(make([]byte, 200000), at+3*8192); err != nil {
				t.Fatal(err)
			}
		}},
		// postgres uses old files again, and does not empty them. When a long record ends at the fork,
		// the page has nothing before it that could tell that the next record is of long ago.
		"a record of an old file": {before: (*history).longRecord, lost: func(*history) {}, follows: true, after: func(t *testing.T, h *history) {
			fork := forkOf(t, h.g)
			name, at := walFile(h.g, fork)
			raw := mustReadFile(t, name)
			dump := func(from int64, more ...string) string {
				out, _ := exec.Command("pg_waldump", append([]string{"-p", filepath.Dir(name), "-t", "1", "-s", fmt.Sprintf("0/%X", from)}, more...)...).Output()
				return string(out)
			}
			for _, m := range regexp.MustCompile(`tot\): +\d+/ +(\d+), tx: +\d+, lsn: (\S+), prev`).FindAllStringSubmatch(dump(fork-at), -1) {
				size, _ := strconv.ParseInt(m[1], 10, 64)
				from, _ := parseLSN(m[2])
				if from %= 16 << 20; from%8192+size <= 8192 && size < 300 {
					copy(raw[at:], raw[from:from+size])
					break
				}
			}
			if err := os.WriteFile(name, raw, 0o600); err != nil {
				t.Fatal(err)
			}
			if dump(fork, "-n", "1") == "" {
				t.Fatal("pg_waldump does not take the old record for a new one")
			}
		}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := newHistory(t)
			if tc.before != nil {
				tc.before(h)
			}
			h.same(h.f, h.g)
			h.f.Stop("fast")
			tc.lost(h)
			h.same(h.g)
			had := h.g.Admin("postgres", sqlRows)
			h.p.Stop("immediate")
			h.promote(h.f)
			h.write(h.f, "after", 10)
			heard(t, h.g)
			for range 3 {
				h.g.Stop("immediate")
				if tc.after != nil {
					tc.after(t, h)
					tc.after = nil
				}
				h.write(h.f, "after", 300)
				begin(t, h.g, "follower")
				if tc.follows {
					until(t, h.g, sqlRows, h.f.Admin("postgres", sqlRows))
					continue
				}
				until(t, h.g, "SELECT pg_is_in_recovery()", "t")
				time.Sleep(time.Second)
				if got := h.g.Admin("postgres", sqlRows); got != had {
					t.Fatalf("it has %q, and had %q", got, had)
				}
			}
		})
	}
}

// A follower that had more can have the only copy of these changes. Then the user promotes it with
// --force, after the promote of the other one (README, "A primary that lost its data").
func TestAFollowerThatHadMoreCanBePromoted(t *testing.T) {
	t.Parallel()
	for name, restarts := range map[string]bool{"it ran on": false, "it has started again": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := newHistory(t)
			h.f.Stop("fast")
			h.write(h.p, "lost", 100)
			h.same(h.g)
			h.p.Stop("immediate")
			h.promote(h.f)
			h.write(h.f, "after", 10)
			for n := 0; ; n++ { // It has heard of the new timeline.
				if _, err := os.Stat(filepath.Join(h.g.Dir(), "pg_wal", "00000002.history")); err == nil {
					break
				} else if n > 200 {
					t.Fatal(err)
				}
				time.Sleep(50 * time.Millisecond)
			}
			h.g.Stop("fast")
			if restarts {
				begin(t, h.g, "follower")
				until(t, h.g, "SELECT pg_is_in_recovery()", "t")
				h.g.Stop("immediate")
			}
			h.f.Stop("fast")
			h.promote(h.g)
			h.write(h.g, "saved", 10)
			until(t, h.g, sqlRows, "first:100 lost:100 saved:10")
			until(t, h.g, sqlTimeline, "3")
			h.g.Stop("immediate")
			begin(t, h.g, "primary")
			until(t, h.g, sqlRows, "first:100 lost:100 saved:10")
		})
	}
}

// A follower that is promoted uses all that it has got, also of the newest timeline.
func TestASecondPromoteLosesNothingOfTheFirst(t *testing.T) {
	t.Parallel()
	h := newHistory(t)
	h.p.Stop("fast")
	h.f.Stop("fast")
	h.promote(h.f)
	until(t, h.g, sqlReceiver, "streaming 2")
	h.g.Admin("postgres", "SELECT pg_wal_replay_pause()")
	h.write(h.f, "after", 1000)
	at := h.f.Admin("postgres", "SELECT pg_current_wal_lsn()")
	until(t, h.g, "SELECT flushed_lsn >= '"+at+"' FROM pg_stat_wal_receiver", "t")
	h.f.Stop("immediate")
	h.g.Stop("immediate")
	h.promote(h.g)
	until(t, h.g, sqlRows, "after:1000 first:100")
	until(t, h.g, sqlTimeline, "3")
}

// A volume of an old image has no .flynn-bootstrapped. start.sh starts its server once before serve
// does, and then writes. A long replay came after the first statement, which ended each job.
func TestTheBootstrapStartsAServerThatWrites(t *testing.T) {
	if src := string(mustReadFile(t, "../../start.sh")); !strings.Contains(src, "POSTGRES_BIN=\"${PG_BIN}/postgres\" /bin/flynn-postgres start\n") || strings.Contains(src, "-w start") {
		t.Fatal("start.sh does not start the server for its statements with flynn-postgres")
	}
	old, delay := dataDir, replayRetryDelay
	defer func() { dataDir, replayRetryDelay = old, delay }()
	replayRetryDelay = 20 * time.Millisecond
	for name, tc := range map[string]struct {
		promotes, left bool
		waits          bool // for a follower that is not there (DATA-151)
		timeline       string
	}{
		"a promoted follower":                       {promotes: true, timeline: "2"},
		"one with synchronous replication":          {promotes: true, waits: true, timeline: "2"},
		"a promoted follower that left its primary": {promotes: true, left: true, timeline: "3"},
		"a primary after a crash":                   {timeline: "1"},
	} {
		t.Run(name, func(t *testing.T) {
			h := newHistory(t)
			s, want := h.f, "bootstrap:1 first:100 more:1500000"
			if !tc.promotes {
				s = h.p
			}
			s.Admin("postgres", "ALTER SYSTEM SET checkpoint_timeout = '1h'", "ALTER SYSTEM SET max_wal_size = '4GB'", "SELECT pg_reload_conf()")
			if tc.left {
				h.g.Stop("fast")
			}
			h.write(h.p, "more", 1500000)
			h.same(h.f)
			if tc.left {
				h.p.Stop("immediate")
				h.promote(h.g)
				for n := 0; ; n++ {
					if _, err := os.Stat(filepath.Join(s.Dir(), "pg_wal", "00000002.history")); err == nil {
						break
					} else if n > 200 {
						t.Fatal(err)
					}
					time.Sleep(50 * time.Millisecond)
				}
				s.Stop("fast")
				begin(t, s, "follower") // It says on its disk how far it was.
				until(t, s, "SELECT pg_is_in_recovery()", "t")
				s.Stop("fast")
			} else {
				if tc.promotes {
					h.p.Stop("fast")
				}
				s.Stop("immediate")
			}
			signals(t, "primary", s.Dir())
			dataDir = s.Dir()
			if tc.waits {
				script(t, "sync_config", s.Dir())
				if err := setSyncNames(s.Dir(), postgres.NoStandby); err != nil {
					t.Fatal(err)
				}
			}
			if err := startToWrite(filepath.Join(s.Bin(), "postgres")); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			if out, err := exec.CommandContext(ctx, "psql", s.URL("postgres"), "-X", "-c", "INSERT INTO t VALUES ('bootstrap')").CombinedOutput(); err != nil {
				t.Fatalf("%v: %s", err, out)
			}
			s.Stop("fast")
			begin(t, s, "primary")
			until(t, s, sqlRows, want)
			until(t, s, sqlTimeline, tc.timeline)
		})
	}
}

func TestTheBootstrapEndsWithTheServer(t *testing.T) {
	s := pgtest.Start(t)
	s.Stop("fast")
	old, delay := dataDir, replayRetryDelay
	defer func() { dataDir, replayRetryDelay = old, delay }()
	dataDir, replayRetryDelay = s.Dir(), 20*time.Millisecond
	f, err := os.OpenFile(filepath.Join(s.Dir(), "postgresql.conf"), os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	fmt.Fprintln(f, "no_such_setting = 1")
	f.Close()
	if err := startToWrite(filepath.Join(s.Bin(), "postgres")); err == nil || !strings.Contains(err.Error(), "postgres ended") {
		t.Errorf("%v", err)
	}
}

// The wait goes on as long as the start of postgres works, and ends when it does nothing or has ended.
func TestWhileStarting(t *testing.T) {
	delay, idle := replayRetryDelay, replayIdle
	defer func() { replayRetryDelay, replayIdle = delay, idle }()
	replayRetryDelay, replayIdle = time.Millisecond, 50*time.Millisecond
	starting := errors.New("FATAL: the database system is not accepting connections")
	for name, tc := range map[string]struct {
		// It is ready after the time that is not zero.
		ready  time.Duration
		err    error
		works  bool
		pauses bool // It works, but one cannot see that at each look.
		gone   error
		want   string
		atMost time.Duration
	}{
		"it works for longer than the limit": {ready: 4 * replayIdle, works: true},
		"it works with pauses":               {ready: 4 * replayIdle, pauses: true},
		"it does nothing":                    {want: "has done nothing", atMost: 4 * replayIdle},
		"it has ended":                       {works: true, gone: errors.New("it has ended"), want: "it has ended", atMost: replayIdle},
		"another error":                      {err: errors.New("syntax error"), works: true, want: "syntax error", atMost: replayIdle},
	} {
		start, n := time.Now(), 0
		err := whileStarting(func() error {
			if tc.ready > 0 && time.Since(start) > tc.ready {
				return nil
			}
			return cmp.Or(tc.err, starting)
		}, func() (string, error) {
			if tc.works {
				n++
			}
			if tc.pauses {
				n = int(time.Since(start) / (replayIdle / 2))
			}
			return fmt.Sprint(n), tc.gone
		})
		if took := time.Since(start); (err == nil) != (tc.want == "") || err != nil && !strings.Contains(err.Error(), tc.want) || tc.atMost > 0 && took > tc.atMost+time.Second {
			t.Errorf("%s: %v after %s", name, err, took)
		}
	}
}

// What tells that a replay goes on, and that postgres has ended.
func TestTheWorkOfAStart(t *testing.T) {
	h := newHistory(t)
	h.p.Stop("fast")
	h.f.Admin("postgres", "SELECT 1")
	pid, port, _, address := postmasterFile(h.f.Dir())
	if !processRuns(pid) || net.JoinHostPort(address, port) != h.f.Host() {
		t.Errorf("process %s runs %v, at %s:%s", pid, processRuns(pid), address, port)
	}
	before := startWork(h.f.Dir())
	if !strings.Contains(before, "startup recovering 0000000") || !strings.Contains(before, "checkpointer") {
		t.Fatalf("it does %q", before)
	}
	h.g.Stop("fast")
	if got := startWork(h.g.Dir()); got != "" {
		t.Errorf("a stopped server does %q", got)
	}
	if processRuns("") || processRuns("0") || processRuns("2147483646") {
		t.Error("a process that is not there runs")
	}
}

func mustReadFile(t *testing.T, name string) []byte {
	t.Helper()
	b, err := os.ReadFile(name)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// children are the processes of s with title in their title.
func children(s *pgtest.Server, title string) (pids []int) {
	postmaster, _, _, _ := postmasterFile(s.Dir())
	stats, _ := filepath.Glob("/proc/[0-9]*/stat")
	for _, path := range stats {
		stat, ok := processStat(path)
		if !ok || postmaster == "" || stat[1] != postmaster || stat[0] == "Z" {
			continue
		}
		if name, _ := os.ReadFile(filepath.Join(filepath.Dir(path), "cmdline")); strings.Contains(string(name), title) {
			pid, _ := strconv.Atoi(filepath.Base(filepath.Dir(path)))
			pids = append(pids, pid)
		}
	}
	return pids
}

// within calls done until it is true.
func within(t *testing.T, s *pgtest.Server, d time.Duration, what string, done func() bool) {
	t.Helper()
	for deadline := time.Now().Add(d); !done(); time.Sleep(200 * time.Microsecond) {
		if time.Now().After(deadline) {
			t.Fatalf("not within %s: %s. The end of its log:\n%s", d, what, s.Log()[max(0, len(s.Log())-1500):])
		}
	}
}

// hold stops the process of s with title in its title, where it is.
func hold(t *testing.T, s *pgtest.Server, title string) {
	t.Helper()
	within(t, s, time.Minute, "a process "+title, func() bool {
		pids := children(s, title)
		return len(pids) > 0 && syscall.Kill(pids[0], syscall.SIGSTOP) == nil
	})
}

// kill ends all processes of s at once, as the end of a job does.
func kill(t *testing.T, s *pgtest.Server) {
	t.Helper()
	postmaster, _, _, _ := postmasterFile(s.Dir())
	pids := children(s, "")
	if err := s.Signal(syscall.SIGKILL); err != nil {
		t.Fatal(err)
	}
	for _, pid := range pids {
		_ = syscall.Kill(pid, syscall.SIGKILL)
	}
	within(t, s, time.Minute, "the end of its processes", func() bool {
		return !slices.ContainsFunc(pids, func(pid int) bool { return processRuns(strconv.Itoa(pid)) }) && !processRuns(postmaster)
	})
	if err := os.Remove(filepath.Join(s.Dir(), "postmaster.pid")); err != nil {
		t.Fatal(err)
	}
}

// The job of the promoted follower can end at any point of the promote. The next one goes on, also
// on an image from before DATA-112.
func TestAPromoteThatIsKilledGoesOn(t *testing.T) {
	t.Parallel()
	recovery := func(s *pgtest.Server) bool { return exists(filepath.Join(s.Dir(), "recovery.signal")) }
	for name, tc := range map[string]struct {
		reach   func(*testing.T, *pgtest.Server)
		promote bool // whether recovery.signal is still there then
	}{
		"at once": {func(t *testing.T, s *pgtest.Server) {
			within(t, s, time.Minute, "its file", s.Runs)
		}, true},
		"in the replay": {func(t *testing.T, s *pgtest.Server) {
			hold(t, s, "startup recovering 000000010000000000000005")
		}, true},
		"in the last checkpoint": {func(t *testing.T, s *pgtest.Server) {
			hold(t, s, "checkpointer")
			within(t, s, time.Minute, "the end of the replay", func() bool { return !recovery(s) })
		}, false},
		"when it is open": {func(t *testing.T, s *pgtest.Server) {
			until(t, s, sqlWritable, "t")
			promoted(s.Dir())
		}, false},
	} {
		for image, next := range map[string]func(*testing.T, *pgtest.Server, string){"new": begin, "old": beginOld} {
			t.Run(name+", then an image that is "+image, func(t *testing.T) {
				t.Parallel()
				h := newHistory(t)
				h.f.Admin("postgres", "ALTER SYSTEM SET checkpoint_timeout = '1h'", "ALTER SYSTEM SET max_wal_size = '4GB'", "SELECT pg_reload_conf()")
				h.write(h.p, "more", 600000)
				h.same(h.f, h.g)
				h.p.Stop("fast")
				kill(t, h.f)
				for range 2 {
					begin(t, h.f, "primary")
					tc.reach(t, h.f)
					kill(t, h.f)
					if recovery(h.f) != tc.promote {
						t.Fatalf("recovery.signal is there: %v", !tc.promote)
					}
				}
				next(t, h.f, "primary")
				until(t, h.f, sqlWritable, "t")
				h.take(h.f)
				if image == "new" {
					// A try that was killed in the last checkpoint can have made its timeline already.
					until(t, h.f, "SELECT timeline_id > 1 FROM pg_control_checkpoint()", "t")
				}
				h.write(h.f, "after", 10)
				const want = "after:10 first:100 more:600000"
				if got := h.f.Admin("postgres", sqlRows); got != want {
					t.Fatalf("%q", got)
				}
				until(t, h.g, sqlRows, want)
				if image == "old" { // It left the mark of the promote, so the next new one promotes again.
					h.f.Stop("immediate")
					h.promote(h.f)
					h.write(h.f, "again", 10)
					until(t, h.g, sqlRows, "after:10 again:10 first:100 more:600000")
				}
			})
		}
	}
}

// A promote writes a file of the WAL that the volume may have no room for. postgres says only that
// a write failed.
func TestAPromoteWithoutSpaceSaysWhatToDo(t *testing.T) {
	for name, tc := range map[string]struct {
		file string
		free uint64
		says bool
	}{
		"a promote":                   {promotesFile, 5 << 20, true},
		"a promote with space":        {promotesFile, 100 << 20, false},
		"the start of a primary":      {"", 5 << 20, false},
		"nobody knows how much it is": {promotesFile, 0, false},
	} {
		dir := t.TempDir()
		if tc.file != "" {
			if err := os.WriteFile(filepath.Join(dir, tc.file), nil, 0o600); err != nil {
				t.Fatal(err)
			}
		}
		err := endedInStart(dir, func(string) uint64 { return tc.free }, errors.New("exit status 1"))
		if got := strings.Contains(err.Error(), "needs 20 MB"); got != tc.says || !strings.Contains(err.Error(), "exit status 1") {
			t.Errorf("%s: %v", name, err)
		}
	}
	if free := freeSpace(t.TempDir()); free == 0 {
		t.Error("nobody knows how much space there is")
	}
}

// The mark of a promote goes when clients can find the server, and not before.
func TestTheMarkOfAPromote(t *testing.T) {
	old := dataDir
	defer func() { dataDir = old }()
	dataDir = t.TempDir()
	mark := filepath.Join(dataDir, promotesFile)
	if err := os.WriteFile(mark, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	i, _, records := testInstance(t, syscall.SIGINT, cleanControlData)
	if err := i.open(); err == nil || !exists(mark) {
		t.Errorf("a job that has not started opens: %v, and its mark is there: %v", err, exists(mark))
	}
	if err := i.starting(); err != nil {
		t.Fatal(err)
	}
	if err := i.open(); err != nil || exists(mark) || !mustRecord(t, records).Open {
		t.Errorf("%v, the mark is there: %v", err, exists(mark))
	}
	if err := i.open(); err != nil {
		t.Errorf("without a mark: %v", err)
	}
}

// A primary that dies while it writes: the follower that is promoted and the other one have got
// different parts, and the last record of each can be torn. The other one follows with the same
// data, or keeps its own when it had more.
func TestAfterAKillNoFollowerHasAMix(t *testing.T) {
	t.Parallel()
	for round := range 4 {
		t.Run(fmt.Sprint(round), func(t *testing.T) {
			t.Parallel()
			h := newHistory(t)
			h.p.Admin("postgres", "CREATE TABLE n (id int PRIMARY KEY, pad text)")
			h.same(h.f, h.g)
			in, _, wait := h.p.Session("postgres")
			fmt.Fprintln(in, "INSERT INTO n SELECT g, repeat('x', 200) FROM generate_series(1, 20) g;")
			for n := range 400 {
				fmt.Fprintf(in, "INSERT INTO n SELECT g, repeat('y', 300) FROM generate_series(%d, %d) g;\n", 21+n*10, 30+n*10)
			}
			time.Sleep(time.Duration(5+rand.IntN(60)) * time.Millisecond)
			first, last := h.f, h.g
			behind := round%2 == 1
			if behind {
				last.Stop("immediate")
			} else {
				first.Stop("immediate")
			}
			time.Sleep(time.Duration(rand.IntN(20)) * time.Millisecond)
			h.p.Stop("immediate")
			_ = in.(io.Closer).Close()
			wait()
			if behind {
				first.Stop("immediate")
				begin(t, last, "follower")
			}
			h.promote(first)
			first.Admin("postgres", "INSERT INTO n SELECT -g, 'z' FROM generate_series(1, 50) g")
			const ids = "SELECT count(*) || ' ' || COALESCE(max(id), 0) || ' ' || count(*) FILTER (WHERE id < 0) FROM n"
			want := first.Admin("postgres", ids)
			time.Sleep(1500 * time.Millisecond)
			last.Stop("fast")
			begin(t, last, "follower")
			until(t, last, "SELECT pg_is_in_recovery()", "t")
			time.Sleep(1500 * time.Millisecond)
			got := last.Admin("postgres", ids)
			switch {
			case got == want:
				t.Log("it followed")
			case behind:
				t.Errorf("round %d: the primary has %s, and the follower that was behind %s", round, want, got)
			case strings.HasSuffix(got, " 0"):
				t.Log("it kept its own data")
			default:
				t.Errorf("round %d: the primary has %s, the other follower %s", round, want, got)
			}
			last.Stop("immediate")
			first.Stop("immediate")
		})
	}
}

// The old primary can follow the new one when that has everything, and keeps its own data when not.
func TestTheOldPrimaryAsAFollower(t *testing.T) {
	t.Parallel()
	for name, more := range map[string]int{"it stopped cleanly": 0, "it had more": 100} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := newHistory(t)
			want := "after:10 first:100"
			if more > 0 {
				h.f.Stop("fast")
				h.write(h.p, "lost", more)
				h.p.Stop("immediate")
				want = fmt.Sprintf("first:100 lost:%d", more)
			} else {
				h.p.Stop("fast")
				h.f.Stop("fast")
			}
			h.promote(h.f)
			h.write(h.f, "after", 10)
			at, err := url.Parse(h.url)
			if err != nil {
				t.Fatal(err)
			}
			pass, _ := at.User.Password()
			conf := fmt.Sprintf("primary_conninfo = 'host=127.0.0.1 port=%s user=%s password=%s sslmode=disable'\n", at.Port(), at.User.Username(), pass)
			file, err := os.OpenFile(filepath.Join(h.p.Dir(), "postgresql.auto.conf"), os.O_APPEND|os.O_WRONLY, 0)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := file.WriteString(conf); err != nil {
				t.Fatal(err)
			}
			file.Close()
			begin(t, h.p, "follower")
			until(t, h.p, sqlRows, want)
			h.write(h.f, "after", 100000) // It passes the old primary.
			h.p.Stop("fast")
			begin(t, h.p, "follower")
			if more == 0 {
				want = "after:100010 first:100"
			}
			until(t, h.p, sqlRows, want)
			time.Sleep(time.Second)
			until(t, h.p, sqlRows, want)
		})
	}
}

// The promoted server and its follower can be on images from before and after DATA-112, also when
// one of them goes back to an older image.
func TestTimelinesBetweenOldAndNewImages(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		promote, follow func(*testing.T, *pgtest.Server, string)
		timeline        string
	}{
		"old promotes, new follows": {beginOld, begin, "1"},
		"new promotes, old follows": {begin, beginOld, "2"},
		"old promotes, old follows": {beginOld, beginOld, "1"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := newHistory(t)
			h.p.Stop("fast")
			h.f.Stop("fast")
			h.g.Stop("fast")
			tc.promote(t, h.f, "primary")
			until(t, h.f, sqlWritable, "t")
			h.take(h.f)
			until(t, h.f, sqlTimeline, tc.timeline)
			h.write(h.f, "after", 10)
			tc.follow(t, h.g, "follower")
			until(t, h.g, sqlRows, "after:10 first:100")
			// Both start again on the other image.
			h.f.Stop("fast")
			h.g.Stop("fast")
			tc.follow(t, h.f, "primary")
			until(t, h.f, sqlWritable, "t")
			h.write(h.f, "again", 10)
			tc.promote(t, h.g, "follower")
			until(t, h.g, sqlRows, "after:10 again:10 first:100")
			until(t, h.f, sqlTimeline, tc.timeline)
		})
	}
}

// An older image starts a promoted follower without recovery.signal. Then postgres takes the
// timeline that is in its data directory. The API asks for that (postgres.TimelinesSQL).
func TestAnOldImagePromotesWhenTheTimelineIsSaved(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		save, stop string
		loses      bool
	}{
		"killed too early":            {stop: "immediate", loses: true},
		"a clean stop":                {save: "clean stop", stop: "fast"},
		"killed after a restartpoint": {save: "restartpoint", stop: "immediate"},
		"killed after a clean stop":   {save: "restart", stop: "immediate"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := newHistory(t)
			login, err := url.Parse(h.url)
			if err != nil {
				t.Fatal(err)
			}
			login.Host = h.g.Host()
			saved := func() bool {
				t.Helper()
				out, err := exec.Command("psql", login.String(), "-XAtc", postgres.TimelinesSQL).CombinedOutput()
				if err != nil {
					t.Fatalf("the login of the app: %v: %s", err, out)
				}
				is, err := postgres.TimelineSaved(string(out))
				if err != nil {
					t.Fatal(err)
				}
				return is
			}
			if !saved() {
				t.Error("a follower that has changed nothing has not saved its timeline")
			}
			h.p.Stop("fast")
			h.f.Stop("fast")
			h.promote(h.f)
			until(t, h.g, sqlReceiver, "streaming 2")
			h.write(h.f, "acknowledged", 1000)
			const want = "acknowledged:1000 first:100"
			until(t, h.g, sqlRows, want)
			if saved() {
				t.Error("it has saved the new timeline at once")
			}
			switch tc.save {
			case "restartpoint":
				h.g.Admin("postgres", "CHECKPOINT")
			case "restart":
				h.g.Stop("fast")
				beginOld(t, h.g, "follower")
				until(t, h.g, "SELECT pg_is_in_recovery()", "t")
			}
			if got := saved(); tc.save != "clean stop" && got == tc.loses {
				t.Errorf("saved: %v", got)
			}
			h.f.Stop("fast")
			h.g.Stop(tc.stop)
			beginOld(t, h.g, "primary")
			until(t, h.g, sqlWritable, "t")
			if got := h.g.Admin("postgres", sqlRows); (got != want) != tc.loses {
				t.Errorf("it has %s", got)
			}
		})
	}
}

// Nobody can use the server before it is promoted: a login that reads could write a moment later,
// and the checks of this program take an error about a read-only server for the last word.
func TestAPromotedServerTakesNobodyBeforeItWrites(t *testing.T) {
	t.Parallel()
	h := newHistory(t)
	h.f.Admin("postgres", "ALTER SYSTEM SET checkpoint_timeout = '1h'", "SELECT pg_reload_conf()")
	h.write(h.p, "more", 600000)
	h.same(h.f)
	h.p.Stop("fast")
	h.f.Stop("immediate")
	begin(t, h.f, "primary")
	refused := 0
	for {
		out, err := tryAdmin(h.f, "CREATE TEMP TABLE x ()")
		if err == nil {
			break
		}
		if strings.Contains(out, "Connection refused") {
			continue
		}
		if !postgresStillStarting(fmt.Errorf("%w: %s", err, out)) {
			t.Fatalf("this ends the job: %s", out)
		}
		if strings.Contains(out, "Hot standby mode is disabled") { // A start without a promote says something else.
			refused++
		}
	}
	if refused == 0 {
		t.Error("no try came before the promote")
	}
}

// at is what pg_controldata says about a checkpoint and the point to which a server has replayed.
func at(checkpoint string, timeline int, recovered string, on int) string {
	return fmt.Sprintf("Latest checkpoint location:           %s\nLatest checkpoint's TimeLineID:       %d\nMinimum recovery ending location:     %s\nMin recovery ending loc's timeline:   %d\n", checkpoint, timeline, recovered, on)
}

const sameSegment = `Latest checkpoint location:           0/3000060
Latest checkpoint's TimeLineID:       1
Minimum recovery ending location:     0/4003290
Min recovery ending loc's timeline:   1
`

// The values are those of real servers. postgres refuses to start such a follower.
func TestLeftHistory(t *testing.T) {
	for name, tc := range map[string]struct {
		control string
		files   map[string]string
		want    string
	}{
		"no other timeline":                       {sameSegment, nil, ""},
		"it had more":                             {sameSegment, map[string]string{"00000002.history": "1\t0/4001950\tno recovery target specified\n"}, "current"},
		"it had the same":                         {sameSegment, map[string]string{"00000002.history": "1\t0/4003290\tno recovery target specified\n"}, ""},
		"it had less":                             {sameSegment, map[string]string{"00000002.history": "1\t0/5000000\tno recovery target specified\n"}, ""},
		"the last checkpoint is after that":       {"Latest checkpoint location: 0/4002000\nLatest checkpoint's TimeLineID: 1\nMinimum recovery ending location: 0/0\nMin recovery ending loc's timeline: 0\n", map[string]string{"00000002.history": "1\t0/4001950\tx\n"}, "current"},
		"the last checkpoint is right there":      {"Latest checkpoint location: 0/4001950\nLatest checkpoint's TimeLineID: 1\nMinimum recovery ending location: 0/0\nMin recovery ending loc's timeline: 0\n", map[string]string{"00000002.history": "1\t0/4001950\tx\n"}, "current"},
		"two promotes, it left at the first":      {sameSegment, map[string]string{"00000002.history": "1\t0/4001950\tx\n", "00000003.history": "1\t0/4001950\tx\n\n2\t0/6000000\tx\n"}, "current"},
		"two promotes, it goes on":                {sameSegment, map[string]string{"00000002.history": "1\t0/5001950\tx\n", "00000003.history": "1\t0/5001950\tx\n\n2\t0/6000000\tx\n"}, ""},
		"its own timeline":                        {strings.ReplaceAll(sameSegment, ":       1", ":       2") + "Min recovery ending loc's timeline:   2\n", map[string]string{"00000002.history": "1\t0/4001950\tx\n"}, ""},
		"its timeline is not in the new one":      {strings.ReplaceAll(strings.ReplaceAll(sameSegment, "TimeLineID:       1", "TimeLineID:       2"), "timeline:   1", "timeline:   2"), map[string]string{"00000002.history": "1\t0/3000000\tx\n", "00000003.history": "1\t0/3000000\tx\n"}, "current"},
		"timelines are hex, and not in order":     {sameSegment, map[string]string{"0000000A.history": "1\t0/4001950\tx\n", "00000009.history": "1\t0/5000000\tx\n"}, "current"},
		"a position is hex":                       {sameSegment, map[string]string{"00000002.history": "1\t0/400328F\tx\n"}, "current"},
		"other files":                             {sameSegment, map[string]string{"00000002.history.tmp": "1\t0/1\tx\n", "000000020000000000000004": "", "00000002.history": "# no line\n1\t0/5000000\tx\n"}, ""},
		"it changed, and has no checkpoint since": {at("0/3000060", 1, "0/5000000", 2), map[string]string{"00000002.history": "1\t0/4001950\tx\n"}, ""},
		"it changed to one that was left":         {at("0/3000060", 1, "0/5000000", 2), map[string]string{"00000003.history": "1\t0/4001950\tx\n"}, "current"},
		"a primary with a clean stop":             {at("0/4001000", 1, "0/0", 0), map[string]string{"00000002.history": "1\t0/4001950\tx\n"}, ""},
		"a primary that was left":                 {at("0/4001000", 2, "0/0", 0), map[string]string{"00000003.history": "1\t0/3000000\tx\n"}, "current"},
		"no timeline":                             {"Latest checkpoint location: 0/3000060\n", map[string]string{"00000002.history": "1\t0/4001950\tx\n"}, ""},
		"no checkpoint":                           {"Latest checkpoint's TimeLineID: 3\n", map[string]string{"00000004.history": "1\t0/4001950\tx\n"}, ""},
		"no control data":                         {"", map[string]string{"00000002.history": "1\t0/4001950\tx\n"}, ""},
	} {
		dir := t.TempDir()
		for file, text := range tc.files {
			if err := os.WriteFile(filepath.Join(dir, file), []byte(text), 0o600); err != nil {
				t.Fatal(err)
			}
		}
		if got := leftHistory(dir, tc.control, noRecords); got != tc.want {
			t.Errorf("%s: %q, want %q", name, got, tc.want)
		}
	}
}

func noRecords(uint64, string, int) []walRecord { return nil }

// What the WAL of a killed server tells. The files of a WAL are used again, so what is in them can
// be of long ago.
func TestLeftHistoryInTheWAL(t *testing.T) {
	saved := at("0/3000060", 1, "0/3000100", 1)
	const next = "1\t0/4000000\tx\n\n2\t0/6000000\tx\n"
	for name, tc := range map[string]struct {
		control string
		// wal are the records from a position on, with that of the one before.
		wal  map[string][]walRecord
		want string
	}{
		"nothing after the fork": {control: saved, wal: map[string][]walRecord{"1 0/3FFFF00": {{"0/3FFFF00", "0/3FFFE00"}}}},
		"a record after it": {control: saved, want: "current", wal: map[string][]walRecord{
			"1 0/4000000": {{"0/4000028", "0/3FFFF00"}}, "1 0/3FFFF00": {{"0/3FFFF00", "0/3FFFE00"}, {"0/4000028", "0/3FFFF00"}}}},
		"one of long ago": {control: saved, wal: map[string][]walRecord{"1 0/4000000": {{"0/4000028", "0/2FFFF00"}}}},
		"one of long ago, and its file is still there": {control: saved, wal: map[string][]walRecord{
			"1 0/4000000": {{"0/4000028", "0/2FFFF00"}}, "1 0/2FFFF00": {{"0/2FFFF00", "0/2FFFE00"}, {"0/3000028", "0/2FFFF00"}}}},
		"one of long ago, and another begins at its place": {control: saved, wal: map[string][]walRecord{
			"1 0/4000000": {{"0/4000028", "0/2FFFF00"}}, "1 0/2FFFF00": {{"0/2FFFF80", "0/2FFFE00"}, {"0/4000028", "0/2FFFF00"}}}},
		"after the second fork": {control: saved, want: "2", wal: map[string][]walRecord{
			"2 0/6000000": {{"0/6000028", "0/5FFFF00"}}, "2 0/5FFFF00": {{"0/5FFFF00", "0/5FFFE00"}, {"0/6000028", "0/5FFFF00"}}}},
		"after the second fork, and that is saved": {control: at("0/3000060", 1, "0/5000000", 2), want: "current", wal: map[string][]walRecord{
			"2 0/6000000": {{"0/6000028", "0/5FFFF00"}}, "2 0/5FFFF00": {{"0/5FFFF00", "0/5FFFE00"}, {"0/6000028", "0/5FFFF00"}}}},
		"on a timeline that it left long ago": {control: at("0/5000060", 2, "0/5000100", 2), wal: map[string][]walRecord{
			"1 0/4000000": {{"0/4000028", "0/3FFFF00"}}, "1 0/3FFFF00": {{"0/3FFFF00", "0/3FFFE00"}, {"0/4000028", "0/3FFFF00"}}}},
	} {
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, "00000003.history"), []byte(next), 0o600); err != nil {
			t.Fatal(err)
		}
		if got := leftHistory(dir, tc.control, func(timeline uint64, from string, n int) []walRecord {
			found := tc.wal[fmt.Sprint(timeline, " ", from)]
			return found[:min(n, len(found))]
		}); got != tc.want {
			t.Errorf("%s: %q, want %q", name, got, tc.want)
		}
	}
}

// The files of the role, without a server. A start that was killed between them goes on.
func TestTheSignalFilesOfARole(t *testing.T) {
	file := map[string]string{"standby": "standby.signal", "recovery": "recovery.signal", "promotes": promotesFile}
	for name, tc := range map[string]struct{ role, before, want string }{
		"a promote":                       {"primary", "standby", "recovery promotes"},
		"a promote that was killed":       {"primary", "recovery promotes", "recovery promotes"},
		"both":                            {"primary", "standby recovery", "recovery promotes"},
		"a promote that postgres ended":   {"primary", "promotes", "recovery promotes"},
		"a primary":                       {"primary", "", ""},
		"a follower":                      {"follower", "standby", "standby"},
		"an undone promote":               {"follower", "recovery promotes", "standby"},
		"a primary that becomes follower": {"follower", "", "standby"},
	} {
		dir := t.TempDir()
		for _, f := range strings.Fields(tc.before) {
			if err := os.WriteFile(filepath.Join(dir, file[f]), nil, 0o600); err != nil {
				t.Fatal(err)
			}
		}
		signals(t, tc.role, dir)
		var got []string
		for _, f := range []string{"standby", "recovery", "promotes"} {
			if exists(filepath.Join(dir, file[f])) {
				got = append(got, f)
			}
		}
		if strings.Join(got, " ") != tc.want {
			t.Errorf("%s: %q, want %q", name, got, tc.want)
		}
		old := dataDir
		dataDir = dir
		args := strings.Join((&instance{service: "pg", role: tc.role, before: postgres.InstanceRecord{}, controlData: func() (string, error) { return "", nil }}).args(), " ")
		dataDir = old
		if promotes := strings.Contains(args, "-c restore_command=false -c hot_standby=off"); promotes != strings.Contains(tc.want, "recovery") {
			t.Errorf("%s: postgres gets %q", name, args)
		}
	}
}

// After a loss of power the disk has the start of a promote, or the follower as it was.
func TestTheStartOfAPromoteIsOnTheDisk(t *testing.T) {
	dir, bin := t.TempDir(), t.TempDir()
	log := filepath.Join(bin, "log")
	if err := errors.Join(
		os.WriteFile(filepath.Join(dir, "standby.signal"), nil, 0o600),
		os.WriteFile(filepath.Join(bin, "sync"), []byte("#!/bin/sh\n{ echo \"$@\"; ls -A \"$DATA\"; } >> \"$LOG\"\n"), 0o755),
	); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv("DATA", dir)
	t.Setenv("LOG", log)
	signals(t, "primary", dir)
	got, _ := os.ReadFile(log)
	want := filepath.Join(dir, promotesFile) + " " + filepath.Join(dir, "recovery.signal") + " " + dir + "\n" + promotesFile + "\nrecovery.signal\nstandby.signal\n"
	if string(got) != want {
		t.Errorf("%q, want %q", got, want)
	}
	if exists(filepath.Join(dir, "standby.signal")) {
		t.Error("it is still a follower")
	}
}

// What postgres gets after the files of the role are there.
func TestTheArgumentsOfARole(t *testing.T) {
	const promote, own, ends = "-c restore_command=false -c hot_standby=off", "-c recovery_target_timeline=current", "-c restart_after_crash=off"
	left := at("0/4002000", 1, "0/4003290", 1)
	for name, tc := range map[string]struct {
		role, signal, control string
		err                   error
		want                  string
	}{
		"a primary":                     {role: "primary", control: left},
		"a promote":                     {role: "primary", signal: "recovery", control: at("0/3000060", 1, "0/4001000", 1), want: promote},
		"a promote of one that left":    {role: "primary", signal: "recovery", control: left, want: promote + " " + own},
		"a follower":                    {role: "follower", signal: "standby", control: at("0/3000060", 1, "0/4001000", 1), want: ends},
		"a follower that left":          {role: "follower", signal: "standby", control: left, want: ends + " " + own},
		"no answer from pg_controldata": {role: "follower", signal: "standby", control: left, err: io.EOF, want: ends},
	} {
		dir := t.TempDir()
		if err := os.Mkdir(filepath.Join(dir, "pg_wal"), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "pg_wal", "00000002.history"), []byte("1\t0/4001950\tx\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		if tc.signal != "" {
			if err := os.WriteFile(filepath.Join(dir, tc.signal+".signal"), nil, 0o600); err != nil {
				t.Fatal(err)
			}
		}
		old := dataDir
		dataDir = dir
		got := (&instance{service: "pg", role: tc.role, controlData: func() (string, error) { return tc.control, tc.err }, walRecords: noRecords}).args()
		dataDir = old
		if s := strings.Join(got[2:], " "); s != tc.want {
			t.Errorf("%s: %q, want %q", name, s, tc.want)
		}
	}
}
