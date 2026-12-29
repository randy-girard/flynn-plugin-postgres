package main

import (
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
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
	errYields        = errors.New("another instance takes the place of this one")
	errConfirmed     = errors.New("the record says so already")
)

// instance is the postgres process of this job and what discoverd knows of it.
type instance struct {
	// leader is the app of the primary that a follower has.
	service, release, role, leader string
	records                        postgres.InstanceRecords
	// signal, exited and err are the postmaster. exited is closed when it ended.
	signal func(os.Signal) error
	exited chan struct{}
	err    error
	// controlData runs pg_controldata.
	controlData func() (string, error)
	// walRecords runs pg_waldump (pgWALRecords).
	walRecords func(timeline uint64, from string, n int) []walRecord

	// before is the record that starting wrote, and since when on boottime.
	before postgres.InstanceRecord
	since  time.Duration
	// syncState is what the record says about synchronous replication. Only the syncer changes it.
	syncState postgres.SyncState
	// last is the stop that this start comes after.
	last standDown

	mu       sync.Mutex
	names    []io.Closer
	stopping bool
	down     standDown
	once     sync.Once
	// gone is closed when the names are out of discoverd, or cannot be taken out.
	gone chan struct{}
}

// starting records that postgres is about to run. Without that a clean stop
// from before could still count when postgres has crashed since.
func (i *instance) starting() error {
	since := boottime()
	named := i.primaryCountsNames()
	removeSyncTemps(dataDir)
	has := syncNames(dataDir)
	var names string
	rec, err := postgres.UpdateInstanceRecord(i.records, i.service, startRecordTimeout, func(rec *postgres.InstanceRecord) error {
		if rec.IsClosed(i.release) {
			return errReleaseClosed
		}
		if rec.Yield != "" && rec.Yield == i.release {
			return errYields
		}
		if i.last.cutOff {
			at := i.last.at
			rec.CutOffAt = &at
		}
		rec.CutOffAfter = int(cutOffAfter.Seconds())
		rec.Knows = nil
		if i.role != "follower" { // A follower has no guard.
			rec.Knows = rec.Followers
		}
		rec.CountsNames, rec.Named, rec.NewTimeline = true, named, true
		var state postgres.SyncState
		names, state = postgres.SyncAtStart(*rec, i.role, has, time.Now().UTC().Truncate(time.Second))
		rec.SyncState = &state
		rec.Open = rec.Open && rec.Release == i.release
		rec.Release, rec.Role = i.release, i.role
		rec.Stopped, rec.WAL, rec.TLSOnly = false, 0, true // start.sh writes such a pg_hba.conf.
		rec.System, rec.Timeline = "", 0
		return nil
	})
	if err == nil {
		i.before, i.since, i.syncState = rec, since, *rec.SyncState
		if names != has {
			err = setSyncNames(dataDir, names)
		}
	}
	return err
}

// primaryCountsNames tells whether a follower can give its name to its primary. The guard of an
// older image counts only standbys without one: with a name this follower would not keep a primary
// up that does not hear from discoverd. So also when it is not known (DATA-153).
func (i *instance) primaryCountsNames() bool {
	if i.role != "follower" {
		return false
	}
	rec, _, err := i.records.Get(i.leader)
	return err == nil && rec.CountsNames
}

// confirm records that the guard of this job counts followers. When that fails, the next
// question to discoverd tries again. While another instance takes its place it changes nothing:
// the API has decided with what is there.
func (i *instance) confirm(followers []string) error {
	_, err := postgres.UpdateInstanceRecord(i.records, i.service, 0, func(rec *postgres.InstanceRecord) error {
		switch {
		case rec.Release != i.release:
			return errOtherRelease
		case rec.Yield != "" && rec.Yield == i.release:
			return errYields
		case slices.Equal(rec.Knows, followers):
			return errConfirmed
		}
		rec.Knows = followers
		return nil
	})
	if errors.Is(err, errConfirmed) {
		return nil
	}
	return err
}

// begin is starting for a job that waits while another instance takes its place: that can be
// undone. After a stop by this job it also waits for discoverd.
func (i *instance) begin() error {
	said := ""
	for {
		err := i.starting()
		if err == nil || errors.Is(err, errReleaseClosed) || i.last.at.IsZero() && !errors.Is(err, errYields) {
			return err
		}
		if said != err.Error() {
			said = err.Error()
			fmt.Printf("postgres is not started yet: %s\n", said)
		}
		time.Sleep(standDownPoll)
	}
}

// guardedBy stops postgres when g says so.
func (i *instance) guardedBy(g *guard) {
	why := g.watch(i.exited)
	if why == "" {
		return
	}
	i.mu.Lock()
	i.down = standDown{time.Now().UTC().Truncate(time.Second), why != whyYields}
	i.mu.Unlock()
	fmt.Printf("postgres stops: %s\n", why)
	// First the sessions. discoverd may not answer now.
	if !i.shutDown(cutOffSteps) {
		// The end of this process ends the job, and postgres with it.
		fmt.Fprintln(os.Stderr, "postgres does not stop")
		os.Exit(1)
	}
	i.stop()
}

// again stops postgres, and the job starts it again.
func (i *instance) again(why string) {
	i.mu.Lock()
	i.down = standDown{at: time.Now().UTC().Truncate(time.Second)}
	i.mu.Unlock()
	fmt.Printf("postgres starts again: %s\n", why)
	i.stop()
}

// shortRun is less than postgres has to run before the job starts it again after its end. A server
// that ends again and again is one for the scheduler, which waits longer each time.
const shortRun = time.Minute

// ended is for a postgres that clients could find, and that has ended. That of a follower ends
// with each crash of one of its processes (startArgs). The job starts it again then.
func (i *instance) ended() {
	i.mu.Lock()
	defer i.mu.Unlock()
	if i.role != "follower" || i.stopping || !i.down.at.IsZero() || boottime()-i.since < shortRun {
		return
	}
	i.down = standDown{at: time.Now().UTC().Truncate(time.Second)}
	fmt.Printf("postgres starts again: it has ended: %v\n", i.err)
}

// standDown is a stop of postgres by its own job, or an end after which that starts it again. The
// zero value is none.
type standDown struct {
	at     time.Time
	cutOff bool
}

func (i *instance) stoodDown() standDown {
	i.mu.Lock()
	defer i.mu.Unlock()
	return i.down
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
	if err == nil {
		promoted(dataDir)
	}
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
		if !i.shutDown(stopSteps()) {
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
			rec.System, rec.Timeline = controlIdentity(out)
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
	done := make(chan struct{})
	i.gone = done
	i.mu.Unlock()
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

type stopStep struct {
	sig  os.Signal
	wait time.Duration
}

func stopSteps() []stopStep {
	return []stopStep{{syscall.SIGINT, fastStopTimeout}, {syscall.SIGQUIT, quitTimeout}}
}

// cutOffSteps have less time: SIGINT ends the sessions at once, and then waits for a follower
// that cannot be reached. After SIGQUIT postgres kills what does not end within 5 seconds.
var cutOffSteps = []stopStep{{syscall.SIGINT, 3 * time.Second}, {syscall.SIGQUIT, 6 * time.Second}}

// shutDown ends postgres. false: it still runs.
func (i *instance) shutDown(steps []stopStep) bool {
	for _, step := range steps {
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
	wal, ok := parseLSN(lsn)
	if state == "" || !ok {
		return "", 0, fmt.Errorf("no state or checkpoint in %q", out)
	}
	return state, wal, nil
}

// controlIdentity reads which data the latest checkpoint belongs to: both or none.
func controlIdentity(out string) (system string, timeline uint32) {
	for _, line := range strings.Split(out, "\n") {
		key, val, _ := strings.Cut(line, ":")
		switch val = strings.TrimSpace(val); strings.TrimSpace(key) {
		case "Database system identifier":
			system = val
		case "Latest checkpoint's TimeLineID":
			n, _ := strconv.ParseUint(val, 10, 32)
			timeline = uint32(n)
		}
	}
	if system == "" || strings.ContainsAny(system, " \t") || timeline == 0 {
		return "", 0
	}
	return system, timeline
}

// parseLSN reads a WAL position like 1/3000028.
func parseLSN(lsn string) (int64, bool) {
	hi, lo, ok := strings.Cut(lsn, "/")
	h, herr := strconv.ParseUint(hi, 16, 31)
	l, lerr := strconv.ParseUint(lo, 16, 32)
	return int64(h<<32 | l), ok && herr == nil && lerr == nil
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
