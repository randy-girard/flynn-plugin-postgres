package main

import (
	"errors"
	"os"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/randy-girard/flynn-plugin-postgres"
	"github.com/randy-girard/flynn-plugin-postgres/internal/fakerecords"
)

const cleanControlData = `pg_control version number:            1300
Database system identifier:           7412345678901234567
Database cluster state:               shut down
Latest checkpoint's TimeLineID:       3
Latest checkpoint location:           1/3000028
Latest checkpoint's REDO location:    1/3000028
`

type closer func()

func (c closer) Close() error { c(); return nil }

// fakePostgres is a postmaster that ends on the signal endsOn.
type fakePostgres struct {
	mu     sync.Mutex
	events []string
	endsOn os.Signal
}

func (p *fakePostgres) event(e string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.events = append(p.events, e)
}

func testInstance(t *testing.T, endsOn os.Signal, controlData string) (*instance, *fakePostgres, *fakerecords.Records) {
	t.Helper()
	fast, quit, dereg := fastStopTimeout, quitTimeout, deregisterTimeout
	t.Cleanup(func() { fastStopTimeout, quitTimeout, deregisterTimeout = fast, quit, dereg })
	fastStopTimeout, quitTimeout, deregisterTimeout = 50*time.Millisecond, 50*time.Millisecond, 50*time.Millisecond
	p := &fakePostgres{endsOn: endsOn}
	records := &fakerecords.Records{}
	i := &instance{service: "pg", release: "rel-1", role: "primary", records: records, exited: make(chan struct{})}
	i.controlData = func() (string, error) { p.event("controldata"); return controlData, nil }
	i.signal = func(s os.Signal) error {
		p.event(s.String())
		if s == p.endsOn {
			time.AfterFunc(10*time.Millisecond, func() { p.event("exited"); close(i.exited) })
		}
		return nil
	}
	i.registered(closer(func() { p.event("deregistered") }))
	return i, p, records
}

func mustRecord(t *testing.T, r *fakerecords.Records) postgres.InstanceRecord {
	t.Helper()
	rec, _, err := r.Get("pg")
	if err != nil {
		t.Fatal(err)
	}
	return rec
}

// DATA-21: a job stop sent SIGTERM (smart shutdown) and exited at once, so the
// container killed postgres before a replica had the last WAL.
func TestStopWaitsForAFastShutdownAndRecordsItsEnd(t *testing.T) {
	i, p, records := testInstance(t, syscall.SIGINT, cleanControlData)
	if err := i.starting(); err != nil {
		t.Fatal(err)
	}
	if err := i.open(); err != nil {
		t.Fatal(err)
	}
	if rec := mustRecord(t, records); rec.Release != "rel-1" || rec.Role != "primary" || !rec.Open || rec.Stopped || !rec.TLSOnly {
		t.Fatalf("%+v", rec)
	}
	i.stop()
	if want := []string{"deregistered", "interrupt", "exited", "controldata"}; !slices.Equal(p.events, want) {
		t.Fatalf("events %v, want %v", p.events, want)
	}
	if rec := mustRecord(t, records); !rec.Stopped || rec.WAL != 1<<32+0x3000028 || !rec.Open {
		t.Fatalf("%+v", rec)
	}
	// DATA-144: which data ended there. The API takes that from the primary, not from its follower.
	if rec := mustRecord(t, records); rec.System != "7412345678901234567" || rec.Timeline != 3 {
		t.Fatalf("%+v", rec)
	}
	// The next start makes the old stop worthless.
	if err := i.starting(); err != nil {
		t.Fatal(err)
	}
	if rec := mustRecord(t, records); rec.Stopped || rec.WAL != 0 || !rec.Open || rec.System != "" || rec.Timeline != 0 {
		t.Fatalf("%+v", rec)
	}
}

// DATA-144: a stop without them is still a clean stop for a promote. It names no data.
func TestStopRecordsNoDataThatPostgresDoesNotName(t *testing.T) {
	for _, without := range []string{"Database system identifier:           7412345678901234567\n", "Latest checkpoint's TimeLineID:       3\n"} {
		i, _, records := testInstance(t, syscall.SIGINT, strings.Replace(cleanControlData, without, "", 1))
		if err := i.starting(); err != nil {
			t.Fatal(err)
		}
		i.stop()
		if rec := mustRecord(t, records); !rec.Stopped || rec.WAL == 0 || rec.System != "" || rec.Timeline != 0 {
			t.Errorf("without %q: %+v", without, rec)
		}
	}
}

func TestStopRecordsNothingWithoutACleanShutdown(t *testing.T) {
	for name, tc := range map[string]struct {
		endsOn os.Signal
		data   string
		setup  func(*instance)
		want   string
	}{
		"crash recovery needed": {syscall.SIGINT, strings.Replace(cleanControlData, "shut down", "in production", 1), nil, "deregistered interrupt exited controldata"},
		"a follower":            {syscall.SIGINT, strings.Replace(cleanControlData, "shut down", "shut down in recovery", 1), nil, "deregistered interrupt exited controldata"},
		"too slow":              {syscall.SIGQUIT, strings.Replace(cleanControlData, "shut down", "shutting down", 1), nil, "deregistered interrupt quit exited controldata"},
		"still running":         {syscall.SIGKILL, cleanControlData, nil, "deregistered interrupt quit"},
		"another release has started since": {syscall.SIGINT, cleanControlData, func(i *instance) {
			other := &instance{service: i.service, release: "rel-2", records: i.records}
			if err := other.starting(); err != nil {
				t.Fatal(err)
			}
		}, "deregistered interrupt exited controldata"},
	} {
		t.Run(name, func(t *testing.T) {
			old := stopRecordTimeout
			stopRecordTimeout = 20 * time.Millisecond
			defer func() { stopRecordTimeout = old }()
			i, p, records := testInstance(t, tc.endsOn, tc.data)
			if err := i.starting(); err != nil {
				t.Fatal(err)
			}
			if tc.setup != nil {
				tc.setup(i)
			}
			i.stop()
			p.mu.Lock()
			defer p.mu.Unlock()
			if got := strings.Join(p.events, " "); got != tc.want {
				t.Errorf("events %s, want %s", got, tc.want)
			}
			if rec := mustRecord(t, records); rec.Stopped {
				t.Errorf("%+v", rec)
			}
		})
	}
}

// main returns when postgres has ended. It must not exit the process while the
// signal handler still records the stop.
func TestSecondStopWaitsForTheFirst(t *testing.T) {
	i, _, records := testInstance(t, syscall.SIGINT, cleanControlData)
	if err := i.starting(); err != nil {
		t.Fatal(err)
	}
	go i.stop()
	<-i.exited
	i.stop()
	if rec := mustRecord(t, records); !rec.Stopped {
		t.Fatalf("%+v", rec)
	}
	closed := false
	i.registered(closer(func() { closed = true }))
	if !closed {
		t.Fatal("an instance that stops stays in discoverd")
	}
}

func TestStopDoesNotWaitForDiscoverd(t *testing.T) {
	i, p, _ := testInstance(t, syscall.SIGINT, cleanControlData)
	i.registered(closer(func() { select {} }))
	i.stop()
	if len(p.events) == 0 || p.events[0] != "interrupt" {
		t.Fatalf("events %v", p.events)
	}
}

// B1: the API gives a copy up and the copy opens to clients: only one of the
// two can happen.
func TestClosedReleaseDoesNotStartOrOpen(t *testing.T) {
	i, _, records := testInstance(t, syscall.SIGINT, cleanControlData)
	if err := i.starting(); err != nil {
		t.Fatal(err)
	}
	rec, index, _ := records.Get("pg")
	rec.Close("rel-1")
	if err := records.Put("pg", rec, index); err != nil {
		t.Fatal(err)
	}
	if err := i.open(); !errors.Is(err, errReleaseClosed) {
		t.Fatalf("open: %v", err)
	}
	if err := i.starting(); !errors.Is(err, errReleaseClosed) {
		t.Fatalf("start: %v", err)
	}
	next := &instance{service: "pg", release: "rel-2", records: records}
	if err := next.starting(); err != nil {
		t.Fatal(err)
	}
	if err := i.open(); !errors.Is(err, errReleaseClosed) {
		t.Fatalf("another start forgot the closed release: %v", err)
	}
	third := &instance{service: "pg", release: "rel-3", records: records}
	if err := third.starting(); err != nil {
		t.Fatal(err)
	}
	if err := next.open(); !errors.Is(err, errOtherRelease) {
		t.Fatalf("open after another job has started: %v", err)
	}
}

func TestParseControlData(t *testing.T) {
	for _, bad := range []string{"", "Database cluster state: shut down\n", "Latest checkpoint location: 0/28\n", strings.Replace(cleanControlData, "1/3000028", "x", 1)} {
		if _, _, err := parseControlData(bad); err == nil {
			t.Errorf("no error for %q", bad)
		}
	}
}
