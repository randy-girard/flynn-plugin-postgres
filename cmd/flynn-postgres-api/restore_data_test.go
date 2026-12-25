package main

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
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
	origPG, origDisk, origEnd, origPoll, origWait := runPG, instanceDiskSpace, endRestoreSession, restoreSpacePoll, restoreDeadlockWait
	t.Cleanup(func() {
		runPG, instanceDiskSpace, endRestoreSession, restoreSpacePoll, restoreDeadlockWait = origPG, origDisk, origEnd, origPoll, origWait
	})
	restoreSpacePoll, restoreDeadlockWait = time.Millisecond, time.Millisecond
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
			r.runs = append(r.runs, "check")
			return nil
		}
		if b, err := io.ReadAll(in); err != nil || string(b) != "PGDMP" {
			t.Errorf("pg_restore read %q %v", b, err)
		}
		r.args = append(r.args, cmd.Args)
		if cmd.Atomic() {
			r.runs = append(r.runs, "atomic")
		} else {
			r.runs = append(r.runs, "stepwise")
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
	r := newRestoreRig(t)
	r.disk = func() (postgres.DiskSpace, error) { return postgres.DiskSpace{}, errors.New("404 Not Found") }
	if err := r.restore(); err != nil {
		t.Fatal(err)
	}
	r.want(t, "check,stepwise")
	if got := strings.Join(r.logged(), "\n"); !strings.Contains(got, "pg:maintenance") {
		t.Fatalf("logged %q", got)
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
	if err == nil || !strings.Contains(err.Error(), "not enough disk space") || !strings.Contains(err.Error(), "The database is as it was") {
		t.Fatalf("err %v", err)
	}
	r.want(t, "atomic")
	if len(r.ended) != 1 || !strings.Contains(strings.Join(r.args[0], " "), "application_name="+r.ended[0]) {
		t.Fatalf("ended %v, args %v", r.ended, r.args)
	}
}

func TestRestoreDoesNotStartOnAFullVolume(t *testing.T) {
	r := newRestoreRig(t)
	r.disk = func() (postgres.DiskSpace, error) { return postgres.DiskSpace{Total: 20 << 30, Free: 1<<30 - 1}, nil }
	if err := r.restore(); err == nil || !strings.Contains(err.Error(), "Nothing was changed") {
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
	if _, err := getDiskSpace(context.Background(), srv.URL); err == nil {
		t.Fatal("no error for 404")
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
