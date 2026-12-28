package main

import (
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/randy-girard/flynn-plugin-postgres"
)

// flynn-host kills a job 30 seconds after it asked it to stop, and of these
// containerinit can use 5 before it passes the SIGTERM on. The steps of
// instance.stop fit in the rest.
var (
	deregisterTimeout = 2 * time.Second
	fastStopTimeout   = 17 * time.Second
	quitTimeout       = 2 * time.Second
	stopRecordTimeout = 3 * time.Second
	// startRecordTimeout is longer than a leader election of discoverd.
	startRecordTimeout = 30 * time.Second
)

var (
	errReleaseClosed = errors.New("the plugin gave this release up, another instance is the primary")
	errOtherRelease  = errors.New("a job of another release has started postgres in the meantime")
)

// instance is the postgres process of this job and what discoverd knows of it.
type instance struct {
	service, release, role string
	records                postgres.InstanceRecords
	// signal, exited and err are the postmaster. exited is closed when it ended.
	signal func(os.Signal) error
	exited chan struct{}
	err    error
	// controlData runs pg_controldata.
	controlData func() (string, error)

	mu       sync.Mutex
	names    []io.Closer
	stopping bool
	once     sync.Once
}

// starting records that postgres is about to run. Without that a clean stop
// from before could still count when postgres has crashed since.
func (i *instance) starting() error {
	_, err := postgres.UpdateInstanceRecord(i.records, i.service, startRecordTimeout, func(rec *postgres.InstanceRecord) error {
		if rec.IsClosed(i.release) {
			return errReleaseClosed
		}
		rec.Open = rec.Open && rec.Release == i.release
		rec.Release, rec.Role = i.release, i.role
		rec.Stopped, rec.WAL, rec.TLSOnly = false, 0, true // start.sh writes such a pg_hba.conf.
		return nil
	})
	return err
}

// open records that clients can find this instance from now on. It comes
// before the first registration. The API closes a release in the same record,
// so exactly one of the two happens.
func (i *instance) open() error {
	_, err := postgres.UpdateInstanceRecord(i.records, i.service, startRecordTimeout, func(rec *postgres.InstanceRecord) error {
		if rec.IsClosed(i.release) {
			return errReleaseClosed
		}
		if rec.Release != i.release {
			return errOtherRelease
		}
		rec.Open = true
		return nil
	})
	return err
}

// registered keeps a discoverd registration until stop.
func (i *instance) registered(name io.Closer) {
	i.mu.Lock()
	stopping := i.stopping
	if !stopping {
		i.names = append(i.names, name)
	}
	i.mu.Unlock()
	if stopping {
		_ = name.Close()
	}
}

// stop takes the instance out of discoverd, shuts postgres down and records
// where it ended. Fast shutdown (SIGINT) ends the clients' sessions, writes a
// checkpoint and then waits until every connected replica has all WAL. SIGTERM
// waits for the clients instead, and the host kills the job before that
// (DATA-21). A second call waits for the first.
func (i *instance) stop() {
	i.once.Do(func() {
		i.deregister()
		if !i.shutDown() {
			return
		}
		out, err := i.controlData()
		if err != nil {
			fmt.Fprintln(os.Stderr, "pg_controldata:", err)
			return
		}
		state, wal, err := parseControlData(out)
		if err != nil {
			fmt.Fprintln(os.Stderr, "pg_controldata:", err)
			return
		}
		if state != "shut down" {
			fmt.Fprintf(os.Stderr, "postgres ended without a primary's clean shutdown: %s\n", state)
			return
		}
		_, err = postgres.UpdateInstanceRecord(i.records, i.service, stopRecordTimeout, func(rec *postgres.InstanceRecord) error {
			if rec.Release != i.release {
				return errOtherRelease
			}
			rec.Stopped, rec.WAL = true, wal
			return nil
		})
		if err != nil {
			fmt.Fprintln(os.Stderr, "record the clean shutdown:", err)
			return
		}
		fmt.Printf("postgres shut down cleanly at WAL %d\n", wal)
	})
}

func (i *instance) deregister() {
	i.mu.Lock()
	i.stopping = true
	names := i.names
	i.mu.Unlock()
	done := make(chan struct{})
	go func() {
		defer close(done)
		for n := len(names) - 1; n >= 0; n-- {
			_ = names[n].Close()
		}
	}()
	select {
	case <-done:
	case <-time.After(deregisterTimeout):
	}
}

// shutDown ends postgres. false: it still runs.
func (i *instance) shutDown() bool {
	for _, step := range []struct {
		sig  os.Signal
		wait time.Duration
	}{{syscall.SIGINT, fastStopTimeout}, {syscall.SIGQUIT, quitTimeout}} {
		select {
		case <-i.exited:
			return true
		default:
		}
		_ = i.signal(step.sig)
		select {
		case <-i.exited:
			return true
		case <-time.After(step.wait):
			fmt.Fprintf(os.Stderr, "postgres still runs %s after %s\n", step.wait, step.sig)
		}
	}
	return false
}

// parseControlData reads the state of the database cluster and the position of
// the latest checkpoint record. After a clean shutdown that is the last record.
func parseControlData(out string) (state string, wal int64, err error) {
	var lsn string
	for _, line := range strings.Split(out, "\n") {
		key, val, _ := strings.Cut(line, ":")
		switch strings.TrimSpace(key) {
		case "Database cluster state":
			state = strings.TrimSpace(val)
		case "Latest checkpoint location":
			lsn = strings.TrimSpace(val)
		}
	}
	hi, lo, ok := strings.Cut(lsn, "/")
	h, herr := strconv.ParseUint(hi, 16, 31)
	l, lerr := strconv.ParseUint(lo, 16, 32)
	if state == "" || !ok || herr != nil || lerr != nil {
		return "", 0, fmt.Errorf("no state or checkpoint in %q", out)
	}
	return state, int64(h<<32 | l), nil
}

func pgControlData(postgresBin string) (string, error) {
	cmd := exec.Command(filepath.Join(filepath.Dir(postgresBin), "pg_controldata"), "-D", dataDir)
	cmd.Env = append(os.Environ(), "LC_ALL=C")
	out, err := cmd.CombinedOutput()
	if err != nil {
		return "", fmt.Errorf("%w: %s", err, strings.TrimSpace(string(out)))
	}
	return string(out), nil
}
