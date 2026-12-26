package main

import (
	"cmp"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/inconshreveable/log15"
	"github.com/randy-girard/flynn-plugin-postgres"
)

func init() {
	instanceDiskSpace = func(context.Context, string) (postgres.DiskSpace, error) {
		return postgres.DiskSpace{Total: 20 << 30, Free: 15 << 30}, nil
	}
}

func logRestore(t *testing.T) func() []string {
	t.Helper()
	var mu sync.Mutex
	var lines []string
	orig := restoreLog
	t.Cleanup(func() { restoreLog = orig })
	restoreLog = log15.New()
	restoreLog.SetHandler(log15.FuncHandler(func(r *log15.Record) error {
		mu.Lock()
		defer mu.Unlock()
		lines = append(lines, string(log15.LogfmtFormat().Format(r)))
		return nil
	}))
	return func() []string {
		mu.Lock()
		defer mu.Unlock()
		return append([]string(nil), lines...)
	}
}

// restoreRig answers each pg_restore run into the database with the next error
// of results, and reports free space from disk.
type restoreRig struct {
	mu      sync.Mutex
	results []error
	runs    []string // "atomic", "stepwise", "check"
	args    [][]string
	disk    func() (postgres.DiskSpace, error)
	during  func(ctx context.Context) error
	ended   []string
	logged  func() []string
}

func newRestoreRig(t *testing.T, results ...error) *restoreRig {
	t.Helper()
	r := &restoreRig{results: results, logged: logRestore(t)}
	r.disk = func() (postgres.DiskSpace, error) { return postgres.DiskSpace{Total: 20 << 30, Free: 15 << 30}, nil }
	origPG, origDisk, origEnd, origPoll, origWait, origSpaceWait := runPG, instanceDiskSpace, endRestoreSession, restoreSpacePoll, restoreDeadlockWait, restoreSpaceWait
	t.Cleanup(func() {
		runPG, instanceDiskSpace, endRestoreSession, restoreSpacePoll, restoreDeadlockWait, restoreSpaceWait = origPG, origDisk, origEnd, origPoll, origWait, origSpaceWait
	})
	restoreSpacePoll, restoreDeadlockWait, restoreSpaceWait = time.Millisecond, time.Millisecond, time.Millisecond
	instanceDiskSpace = func(context.Context, string) (postgres.DiskSpace, error) {
		r.mu.Lock()
		defer r.mu.Unlock()
		return r.disk()
	}
	endRestoreSession = func(_, name string) { r.ended = append(r.ended, name) }
	runPG = func(ctx context.Context, cmd postgres.PGCommand, in io.Reader, _ io.Writer) error {
		if cmd.Args[0] != "pg_restore" || cmd.Args[1] == "-l" {
			return nil
		}
		if strings.Contains(strings.Join(cmd.Args, " "), "-f /dev/null") {
			r.ran("check")
			return nil
		}
		if b, err := io.ReadAll(in); err != nil || string(b) != "PGDMP" {
			t.Errorf("pg_restore read %q %v", b, err)
		}
		r.args = append(r.args, cmd.Args)
		if cmd.Atomic() {
			r.ran("atomic")
		} else {
			r.ran("stepwise")
		}
		if r.during != nil {
			return r.during(ctx)
		}
		if len(r.results) == 0 {
			return nil
		}
		err := r.results[0]
		r.results = r.results[1:]
		return err
	}
	return r
}

// ran notes a run. disk reads the runs from another goroutine, under mu.
func (r *restoreRig) ran(kind string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.runs = append(r.runs, kind)
}

func (r *restoreRig) restore() error {
	return runRestore(context.Background(), argvURL("appdb"), strings.NewReader("PGDMP"))
}

func (r *restoreRig) want(t *testing.T, runs string) {
	t.Helper()
	if got := strings.Join(r.runs, ","); got != runs {
		t.Fatalf("ran %s, want %s", got, runs)
	}
}

var errDeadlock = errors.New("pg_restore: exit status 1: pg_restore: error: could not execute query: ERROR:  deadlock detected")

func TestRestoreIsAtomicWhereThereIsRoom(t *testing.T) {
	r := newRestoreRig(t)
	if err := r.restore(); err != nil {
		t.Fatal(err)
	}
	r.want(t, "atomic")
	r = newRestoreRig(t, errors.New("pg_restore: exit status 1: ERROR:  syntax error"))
	if err := r.restore(); err == nil || !strings.Contains(err.Error(), "syntax error") {
		t.Fatalf("err %v", err)
	}
	r.want(t, "atomic")
}

func TestRestoreTriesAgainAfterADeadlock(t *testing.T) {
	r := newRestoreRig(t, errDeadlock, errDeadlock)
	if err := r.restore(); err != nil {
		t.Fatal(err)
	}
	r.want(t, "atomic,atomic,atomic")
	r = newRestoreRig(t, errDeadlock, errDeadlock, errDeadlock, errDeadlock, errDeadlock, errDeadlock)
	if err := r.restore(); err == nil || !strings.Contains(err.Error(), "deadlock") {
		t.Fatalf("err %v", err)
	}
	r.want(t, "atomic,atomic,atomic,atomic,atomic")
}

// An instance made before start.sh raised the limit locks about 700 tables.
func TestRestoreWithTooManyTablesForOneTransaction(t *testing.T) {
	r := newRestoreRig(t, errors.New("pg_restore: exit status 1: ERROR:  out of shared memory\nHINT:  You might need to increase \"max_locks_per_transaction\"."))
	if err := r.restore(); err != nil {
		t.Fatal(err)
	}
	r.want(t, "atomic,check,stepwise")
	if got := strings.Join(r.logged(), "\n"); !strings.Contains(got, "without a transaction") || !strings.Contains(got, "more tables") {
		t.Fatalf("logged %q", got)
	}
}

// Without the free space nothing would stop a restore that needs twice the
// room from filling the volume.
func TestRestoreOnAnInstanceThatReportsNoSpace(t *testing.T) {
	for name, err := range map[string]error{"old route": errNoDiskSpaceRoute, "old image": &url.Error{Op: "Get", Err: &net.OpError{Err: syscall.ECONNREFUSED}}} {
		t.Run(name, func(t *testing.T) {
			r := newRestoreRig(t)
			r.disk = func() (postgres.DiskSpace, error) { return postgres.DiskSpace{}, err }
			if err := r.restore(); err != nil {
				t.Fatal(err)
			}
			r.want(t, "check,stepwise")
			if got := strings.Join(r.logged(), "\n"); !strings.Contains(got, "pg:maintenance") {
				t.Fatalf("logged %q", got)
			}
			r = newRestoreRig(t, errors.New("pg_restore: exit status 1: ERROR:  syntax error"))
			r.disk = func() (postgres.DiskSpace, error) { return postgres.DiskSpace{}, err }
			if err := r.restore(); err == nil || !strings.Contains(err.Error(), "appdb is only partly restored") || !strings.Contains(err.Error(), "syntax error") {
				t.Fatalf("err %v", err)
			}
		})
	}
}

// A lost answer does not make an instance an old one: without a transaction a
// failed restore leaves half a database.
func TestRestoreAsksAgainForTheSpace(t *testing.T) {
	r := newRestoreRig(t)
	n := 0
	r.disk = func() (postgres.DiskSpace, error) {
		if n++; n < 3 {
			return postgres.DiskSpace{}, errors.New("connection reset by peer")
		}
		return postgres.DiskSpace{Total: 20 << 30, Free: 15 << 30}, nil
	}
	if err := r.restore(); err != nil {
		t.Fatal(err)
	}
	r.want(t, "atomic")
	r = newRestoreRig(t)
	r.disk = func() (postgres.DiskSpace, error) {
		return postgres.DiskSpace{}, errors.New("connection reset by peer")
	}
	if err := r.restore(); err == nil || !strings.Contains(err.Error(), "database appdb is as it was before the restore: cannot read the free disk space") {
		t.Fatalf("err %v", err)
	}
	r.want(t, "")
	// An instance that starts refuses at first.
	r = newRestoreRig(t)
	n = 0
	r.disk = func() (postgres.DiskSpace, error) {
		if n++; n < restoreSpaceTries {
			return postgres.DiskSpace{}, errors.New("connection reset by peer")
		}
		return postgres.DiskSpace{}, &url.Error{Op: "Get", Err: &net.OpError{Err: syscall.ECONNREFUSED}}
	}
	if err := r.restore(); err == nil {
		t.Fatal("one refused connection makes the instance an old one")
	}
	r.want(t, "")
}

// The error says what is in the database now.
func TestFailedRestoreSaysWhatIsInTheDatabase(t *testing.T) {
	syntax := errors.New("pg_restore: exit status 1: pg_restore: error: could not execute query: ERROR:  syntax error\nCommand was: SELECT 'connection to server failed'")
	full := errors.New(`pg_restore: exit status 1: pg_restore: error: connection to server at "leader.x.discoverd" (100.100.61.7), port 5432 failed: FATAL:  too many connections for role "app"`)
	exists := errors.New(`psql: exit status 1: ERROR:  database "appdb" already exists`)
	for _, tc := range []struct {
		name         string
		create, list error
		old          bool
		restore      error
		want         string
	}{
		{"atomic", exists, nil, false, syntax, "database appdb is as it was before the restore: "},
		{"atomic into a new database", nil, nil, false, syntax, "database appdb did not exist before the restore and is empty now: "},
		{"stepwise", exists, nil, true, syntax, "database appdb is only partly restored: "},
		{"stepwise into a new database", nil, nil, true, syntax, "database appdb is only partly restored: "},
		{"stepwise without a connection", exists, nil, true, full, "database appdb is as it was before the restore: "},
		{"unreadable dump", exists, errors.New("pg_restore: exit status 1: input file is too short"), false, nil, "database appdb is as it was before the restore: "},
		{"no database", errors.New("psql: exit status 2: refused"), nil, false, nil, "database appdb is as it was before the restore: "},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newRestoreRig(t, tc.restore)
			if tc.old {
				r.disk = func() (postgres.DiskSpace, error) { return postgres.DiskSpace{}, errNoDiskSpaceRoute }
			}
			pg := runPG
			runPG = func(ctx context.Context, cmd postgres.PGCommand, in io.Reader, out io.Writer) error {
				if args := strings.Join(cmd.Args, " "); strings.Contains(args, "CREATE DATABASE") {
					return tc.create
				} else if strings.HasPrefix(args, "pg_restore -l ") {
					return tc.list
				}
				return pg(ctx, cmd, in, out)
			}
			err := execDump{}.RestoreDatabase(context.Background(), argvURL("maindb"), "appdb", strings.NewReader("PGDMP"))
			cause := tc.restore
			if cause == nil {
				cause = cmp.Or(tc.list, tc.create)
			}
			if err == nil || err.Error() != tc.want+cause.Error() {
				t.Fatalf("err %v, want %s", err, tc.want)
			}
		})
	}
}

// The dump's GRANTs need a new connection after the data is in. An app that
// uses all connections of the login lost them all in a restore that "worked".
func TestRestoreWaitsForAConnectionForThePrivileges(t *testing.T) {
	full := errors.New(`psql: exit status 2: psql: error: connection to server failed: FATAL:  too many connections for role "app"`)
	for _, tc := range []struct {
		failures int
		readers  bool
	}{{3, false}, {3, true}, {1 << 30, false}, {1 << 30, true}} {
		r := newRestoreRig(t)
		orig, origWait, origTimeout := runPGStatements, connectRetryWait, connectRetryTimeout
		t.Cleanup(func() { runPGStatements, connectRetryWait, connectRetryTimeout = orig, origWait, origTimeout })
		connectRetryWait, connectRetryTimeout = time.Millisecond, 50*time.Millisecond
		if tc.failures == 3 {
			connectRetryTimeout = 10 * time.Second
		}
		granted, failed := 0, 0
		connect := func() error {
			if failed++; failed <= tc.failures {
				return full
			}
			granted++
			return nil
		}
		pg := runPG
		runPG = func(ctx context.Context, cmd postgres.PGCommand, in io.Reader, out io.Writer) error {
			args := strings.Join(cmd.Args, " ")
			switch {
			case strings.HasPrefix(args, "pg_restore -l "):
				if !tc.readers {
					_, _ = io.WriteString(out, "3473; 0 0 ACL public TABLE r19 app\n")
				}
				return nil
			case cmd.Args[0] == "pg_restore" && strings.HasSuffix(cmd.Args[slices.Index(cmd.Args, "-f")+1], "privileges.sql"):
				return os.WriteFile(cmd.Args[slices.Index(cmd.Args, "-f")+1], []byte("GRANT SELECT ON TABLE public.r19 TO alice;\n"), 0o600)
			case strings.Contains(args, followerReadersSQL) && tc.readers:
				return connect()
			}
			return pg(ctx, cmd, in, out)
		}
		runPGStatements = func(context.Context, postgres.PGCommand) (string, error) { return "", connect() }
		err := r.restore()
		if tc.failures == 3 {
			if err != nil || granted != 1 {
				t.Errorf("readers %v: %d grants, err %v", tc.readers, granted, err)
			}
		} else if err == nil || !strings.HasPrefix(err.Error(), "database appdb has the data of the dump") || !strings.Contains(err.Error(), "too many connections") {
			t.Errorf("readers %v: err %v", tc.readers, err)
		}
	}
}

func TestRestoreStopsBeforeTheVolumeIsFull(t *testing.T) {
	r := newRestoreRig(t)
	free := uint64(3 << 30)
	r.disk = func() (postgres.DiskSpace, error) {
		free -= 1 << 28
		return postgres.DiskSpace{Total: 20 << 30, Free: free}, nil
	}
	r.during = func(ctx context.Context) error {
		select {
		case <-ctx.Done():
			return errors.New("signal: killed")
		case <-time.After(10 * time.Second):
			t.Error("the restore was not stopped")
			return nil
		}
	}
	err := r.restore()
	if err == nil || !strings.Contains(err.Error(), "not enough disk space") || !strings.Contains(err.Error(), "database appdb is as it was") {
		t.Fatalf("err %v", err)
	}
	r.want(t, "atomic")
	if len(r.ended) != 1 || !strings.Contains(strings.Join(r.args[0], " "), "application_name="+r.ended[0]) {
		t.Fatalf("ended %v, args %v", r.ended, r.args)
	}
}

// The restore of an old instance is stopped too, once it has the new image.
func TestStoppedStepwiseRestoreSaysSo(t *testing.T) {
	r := newRestoreRig(t, errors.New("pg_restore: exit status 1: ERROR:  out of shared memory\nHINT:  You might need to increase \"max_locks_per_transaction\"."))
	r.disk = func() (postgres.DiskSpace, error) {
		if len(r.runs) == 3 {
			return postgres.DiskSpace{Total: 20 << 30, Free: 1 << 20}, nil
		}
		return postgres.DiskSpace{Total: 20 << 30, Free: 15 << 30}, nil
	}
	first := true
	r.during = func(ctx context.Context) error {
		if first {
			first = false
			return r.results[0]
		}
		<-ctx.Done()
		return errors.New("signal: killed")
	}
	if err := r.restore(); err == nil || strings.Count(err.Error(), "appdb is only partly restored") != 1 || !strings.Contains(err.Error(), "not enough disk space") {
		t.Fatalf("err %v", err)
	}
}

func TestRestoreDoesNotStartOnAFullVolume(t *testing.T) {
	r := newRestoreRig(t)
	r.disk = func() (postgres.DiskSpace, error) { return postgres.DiskSpace{Total: 20 << 30, Free: 1<<30 - 1}, nil }
	if err := r.restore(); err == nil || !strings.Contains(err.Error(), "database appdb is as it was") {
		t.Fatalf("err %v", err)
	}
	r.want(t, "")
}

// One lost answer is no reason to stop a restore.
func TestRestoreGoesOnWhenTheSpaceIsUnknownForAMoment(t *testing.T) {
	r := newRestoreRig(t)
	n := 0
	r.disk = func() (postgres.DiskSpace, error) {
		if n++; n > 2 {
			return postgres.DiskSpace{}, errors.New("timeout")
		}
		return postgres.DiskSpace{Total: 20 << 30, Free: 15 << 30}, nil
	}
	r.during = func(ctx context.Context) error {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(50 * time.Millisecond):
			return nil
		}
	}
	if err := r.restore(); err != nil {
		t.Fatal(err)
	}
	r.want(t, "atomic")
}

func TestGetDiskSpace(t *testing.T) {
	status, body := http.StatusOK, `{"total":100,"free":40}`
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(status)
		_, _ = io.WriteString(w, body)
	}))
	defer srv.Close()
	if d, err := getDiskSpace(context.Background(), srv.URL); err != nil || d.Total != 100 || d.Free != 40 {
		t.Fatalf("%+v %v", d, err)
	}
	body = `{}`
	if _, err := getDiskSpace(context.Background(), srv.URL); err == nil {
		t.Fatal("an answer without a size counts as a full volume")
	}
	status, body = http.StatusNotFound, "404 page not found"
	if _, err := getDiskSpace(context.Background(), srv.URL); !errors.Is(err, errNoDiskSpaceRoute) {
		t.Fatalf("404: %v", err)
	}
	status = http.StatusInternalServerError
	if _, err := getDiskSpace(context.Background(), srv.URL); err == nil || errors.Is(err, errNoDiskSpaceRoute) {
		t.Fatalf("500: %v", err)
	}
}

func TestPGToolEnvHasNoClusterKeys(t *testing.T) {
	got := pgToolEnv([]string{"PATH=/bin", "CONTROLLER_KEY=k", "PGPASSWORD=old", "PGSSLROOTCERT=/ca", "LC_ALL=C", "HOME=/root", "DISCOVERD=x"})
	if strings.Join(got, " ") != "PATH=/bin PGSSLROOTCERT=/ca LC_ALL=C HOME=/root" {
		t.Fatalf("env %v", got)
	}
}

func TestRestoreLeavesNoFiles(t *testing.T) {
	t.Setenv("TMPDIR", t.TempDir())
	r := newRestoreRig(t)
	if err := r.restore(); err != nil {
		t.Fatal(err)
	}
	if left, _ := filepath.Glob(filepath.Join(os.TempDir(), "*")); len(left) != 0 {
		t.Fatalf("left %v", left)
	}
}
