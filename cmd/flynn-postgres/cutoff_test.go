package main

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/randy-girard/flynn-plugin-postgres"
	"github.com/randy-girard/flynn-plugin-postgres/internal/fakerecords"
	"github.com/randy-girard/flynn-plugin-postgres/internal/pgtest"
)

// cutOffRig is a guard whose clock, discoverd and followers the test moves.
type cutOffRig struct {
	*guard
	mu      sync.Mutex
	clock   time.Duration
	rec     postgres.InstanceRecord
	away    bool
	answers map[string]string
}

func newCutOffRig(followers ...string) *cutOffRig {
	r := &cutOffRig{rec: postgres.InstanceRecord{Release: "rel-1", Followers: followers}}
	r.guard = newGuard("rel-1", r.now, 0, r.rec)
	r.guard.discoverd = func() (postgres.InstanceRecord, error) {
		r.mu.Lock()
		defer r.mu.Unlock()
		if r.away {
			return postgres.InstanceRecord{}, errors.New("no known leader")
		}
		return r.rec, nil
	}
	r.guard.replies = func(context.Context) (map[string]string, error) {
		r.mu.Lock()
		defer r.mu.Unlock()
		return maps.Clone(r.answers), nil
	}
	return r
}

func (r *cutOffRig) now() time.Duration {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.clock
}

func (r *cutOffRig) set(change func()) {
	r.mu.Lock()
	defer r.mu.Unlock()
	change()
}

// step moves the clock and asks as the loops of the guard do. It returns why postgres stops.
func (r *cutOffRig) step(d time.Duration) string {
	r.set(func() { r.clock += d })
	why := r.mustStop()
	r.askDiscoverd()
	r.askFollowers(context.Background())
	if why == "" {
		why = r.mustStop()
	}
	return why
}

func TestCutOffPrimaryStopsBeforeAFollowerCanTakeItsPlace(t *testing.T) {
	r := newCutOffRig("fol-1")
	for range 100 {
		if why := r.step(contactEvery); why != "" {
			t.Fatalf("stopped with discoverd there: %s", why)
		}
	}
	r.set(func() { r.away = true })
	for past := contactEvery; past <= cutOffAfter; past += contactEvery {
		if why := r.step(contactEvery); why != "" {
			t.Fatalf("stopped after %s: %s", past, why)
		}
	}
	if why := r.step(contactEvery); !strings.Contains(why, "cut off") {
		t.Fatalf("goes on after %s: %q", cutOffAfter+contactEvery, why)
	}
	// Somebody can have been promoted, so only a new start may go on.
	r.set(func() { r.away = false })
	if why := r.step(contactEvery); why == "" {
		t.Error("goes on without a new start")
	}
}

func TestCutOffPrimaryWithoutAFollowerGoesOn(t *testing.T) {
	r := newCutOffRig()
	r.set(func() { r.away = true })
	for range 1000 {
		if why := r.step(contactEvery); why != "" {
			t.Fatal(why)
		}
	}
	// The API gives it one when discoverd is back. The time before does not count.
	r.set(func() { r.away, r.rec.Followers = false, []string{"fol-1"} })
	if why := r.step(contactEvery); why != "" {
		t.Fatal(why)
	}
	r.set(func() { r.away = true })
	r.step(contactEvery)
	if why := r.step(cutOffAfter); why == "" {
		t.Error("a primary that got a follower goes on")
	}
	// The follower was destroyed.
	r = newCutOffRig("fol-1")
	r.set(func() { r.rec.Followers = nil })
	r.step(contactEvery)
	r.set(func() { r.away = true })
	if why := r.step(time.Hour); why != "" {
		t.Errorf("its follower is gone: %s", why)
	}
}

// Only discoverd is away, for the whole cluster. A follower sends a reply every 10 s.
func TestFollowersKeepThePrimaryUpWhileDiscoverdIsAway(t *testing.T) {
	for name, tc := range map[string]struct {
		followers []string
		connected int
		silent    bool
		stops     bool
	}{
		"its follower":                   {[]string{"a"}, 1, false, false},
		"both of two":                    {[]string{"a", "b"}, 2, false, false},
		"one of two":                     {[]string{"a", "b"}, 1, false, true},
		"none":                           {[]string{"a"}, 0, false, true},
		"a connection that says nothing": {[]string{"a"}, 1, true, true},
	} {
		t.Run(name, func(t *testing.T) {
			r := newCutOffRig(tc.followers...)
			r.set(func() { r.away = true })
			var why string
			for i := 0; i < 200 && why == ""; i++ {
				r.set(func() {
					r.answers = map[string]string{}
					for n := range tc.connected {
						// Not at the same moment.
						last := (r.clock + time.Duration(n)*4*time.Second) / (10 * time.Second)
						if tc.silent {
							last = 0
						}
						r.answers[fmt.Sprint(n)] = fmt.Sprint(last)
					}
				})
				why = r.step(contactEvery)
			}
			if stopped := why != ""; stopped != tc.stops {
				t.Errorf("stopped %v (%q) at %s, want %v", stopped, why, r.now(), tc.stops)
			}
		})
	}
}

// A host that was suspended, or a job that was frozen: an answer to a question from before
// says nothing about now.
func TestAnAnswerFromBeforeASuspendIsNoContact(t *testing.T) {
	r := newCutOffRig("fol-1")
	r.step(contactEvery)
	inner := r.guard.discoverd
	r.guard.discoverd = func() (postgres.InstanceRecord, error) {
		r.set(func() { r.clock += time.Hour }) // It sleeps while it asks.
		return inner()
	}
	r.askDiscoverd()
	if r.mustStop() == "" {
		t.Error("the answer to an old question let it go on")
	}
	// Its loop asks again before the check has run.
	r = newCutOffRig("fol-1")
	r.set(func() { r.clock += time.Hour })
	r.askDiscoverd()
	if r.mustStop() == "" {
		t.Error("a new question after the suspend let it go on without a new start")
	}
}

func TestPrimaryStopsWhenAnotherTakesItsPlace(t *testing.T) {
	r := newCutOffRig() // Also when it does not know that it has a follower.
	r.set(func() { r.rec.Yield = "rel-0" })
	if why := r.step(contactEvery); why != "" {
		t.Fatalf("stopped for another release: %s", why)
	}
	r.set(func() { r.rec.Yield = "rel-1" })
	if why := r.step(contactEvery); !strings.Contains(why, "takes its place") {
		t.Errorf("goes on: %q", why)
	}
}

func TestGuardStopsPostgres(t *testing.T) {
	i, p, records := testInstance(t, syscall.SIGINT, cleanControlData)
	if err := i.starting(); err != nil {
		t.Fatal(err)
	}
	g := newGuard("rel-1", boottime, boottime(), postgres.InstanceRecord{Followers: []string{"a"}})
	g.after, g.every = 150*time.Millisecond, 10*time.Millisecond
	var away atomic.Bool
	g.discoverd = func() (postgres.InstanceRecord, error) {
		if away.Load() {
			return postgres.InstanceRecord{}, errors.New("away")
		}
		return postgres.InstanceRecord{Followers: []string{"a"}}, nil
	}
	g.replies = func(context.Context) (map[string]string, error) { return nil, nil }
	go i.guardedBy(g)
	time.Sleep(3 * g.after)
	select {
	case <-i.exited:
		t.Fatal("stopped with discoverd there")
	default:
	}
	away.Store(true)
	select {
	case <-i.exited:
	case <-time.After(5 * time.Second):
		t.Fatal("goes on")
	}
	i.stop()
	if down := i.stoodDown(); !down.cutOff || time.Since(down.at) > time.Minute {
		t.Errorf("down: %+v", down)
	}
	// Sessions end first: discoverd, which does not answer now, can wait.
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.events) == 0 || p.events[0] != os.Signal(syscall.SIGINT).String() {
		t.Errorf("events %v", p.events)
	}
	if rec := mustRecord(t, records); !rec.Stopped {
		t.Errorf("record %+v", rec)
	}
}

// Between its return and the stop of its job by the scheduler, the old primary must not run.
func TestStartWaitsWhileAnotherTakesItsPlace(t *testing.T) {
	poll := standDownPoll
	t.Cleanup(func() { standDownPoll = poll })
	standDownPoll = 5 * time.Millisecond
	i, _, records := testInstance(t, syscall.SIGINT, cleanControlData)
	change := func(f func(*postgres.InstanceRecord)) {
		if _, err := postgres.UpdateInstanceRecord(records, "pg", time.Second, func(r *postgres.InstanceRecord) error { f(r); return nil }); err != nil {
			t.Fatal(err)
		}
	}
	at := time.Date(2026, 12, 27, 4, 0, 0, 0, time.UTC)
	i.last = standDown{at, true}
	change(func(r *postgres.InstanceRecord) { r.Yield, r.Followers = "rel-1", []string{"a"} })
	if err := i.starting(); !errors.Is(err, errYields) {
		t.Fatalf("starting: %v", err)
	}
	begun := make(chan error, 1)
	go func() { begun <- i.begin() }()
	select {
	case err := <-begun:
		t.Fatalf("started: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	records.SetDown(true) // Discoverd fails meanwhile.
	time.Sleep(20 * time.Millisecond)
	records.SetDown(false)
	change(func(r *postgres.InstanceRecord) { r.Yield = "" })
	if err := <-begun; err != nil {
		t.Fatal(err)
	}
	rec := mustRecord(t, records)
	if rec.CutOffAfter != int(cutOffAfter.Seconds()) || rec.CutOffAt == nil || !rec.CutOffAt.Equal(at) || len(rec.Followers) != 1 || len(i.before.Followers) != 1 {
		t.Errorf("record %+v, before %+v", rec, i.before)
	}
	// A later start keeps the time, and one after a stop for another instance has none.
	i.last = standDown{at.Add(time.Hour), false}
	if err := i.begin(); err != nil {
		t.Fatal(err)
	}
	if rec := mustRecord(t, records); rec.CutOffAt == nil || !rec.CutOffAt.Equal(at) {
		t.Error("the next start changed when it was cut off")
	}
	// A release that the API gave up never starts.
	change(func(r *postgres.InstanceRecord) { r.Close("rel-1") })
	if err := i.begin(); !errors.Is(err, errReleaseClosed) {
		t.Errorf("closed: %v", err)
	}
}

// A first start must not wait for discoverd for ever: the job ends, and the scheduler tries again.
func TestFirstStartFailsWithoutDiscoverd(t *testing.T) {
	wait := startRecordTimeout
	t.Cleanup(func() { startRecordTimeout = wait })
	startRecordTimeout = 10 * time.Millisecond
	i, _, records := testInstance(t, syscall.SIGINT, cleanControlData)
	records.SetDown(true)
	if err := i.begin(); err == nil {
		t.Error("started without a record")
	}
}

// What really ends the acknowledgements was measured: with default_transaction_read_only, and
// also when the sessions are ended after that, a session that turns it off goes on.
func TestNoCommitIsAcknowledgedAfterTheStop(t *testing.T) {
	pg := pgtest.Start(t)
	pg.Admin("postgres", "CREATE TABLE writes (id text PRIMARY KEY)")
	i := &instance{service: "pg", release: "rel-1", role: "primary", records: &fakerecords.Records{}, exited: make(chan struct{})}
	i.controlData = func() (string, error) { return cleanControlData, nil }
	i.signal = pg.Signal
	go func() {
		for pg.Runs() {
			time.Sleep(time.Millisecond)
		}
		close(i.exited)
	}()

	var mu sync.Mutex
	acked := map[string]time.Time{}
	var sessions sync.WaitGroup
	for n, first := range []string{"", "", "SET default_transaction_read_only = off;", "BEGIN; INSERT INTO writes VALUES ('open'); SELECT pg_sleep(60); COMMIT; SELECT 'open';"} {
		in, out, wait := pg.Session("postgres")
		sessions.Add(1)
		go func() {
			defer sessions.Done()
			defer wait()
			lines := bufio.NewScanner(out)
			fmt.Fprintln(in, first)
			for k := 0; ; k++ {
				id := fmt.Sprintf("%d-%d", n, k)
				if _, err := fmt.Fprintf(in, "INSERT INTO writes VALUES ('%s') RETURNING id;\n", id); err != nil || !lines.Scan() {
					return
				}
				mu.Lock()
				acked[lines.Text()] = time.Now()
				mu.Unlock()
			}
		}()
	}
	g := newGuard("rel-1", boottime, boottime(), postgres.InstanceRecord{Followers: []string{"a"}})
	g.after, g.every = time.Second, 50*time.Millisecond
	g.discoverd = func() (postgres.InstanceRecord, error) { return postgres.InstanceRecord{}, errors.New("away") }
	g.replies = func(context.Context) (map[string]string, error) { return nil, nil }
	begun := time.Now()
	go i.guardedBy(g)
	select {
	case <-i.exited:
	case <-time.After(20 * time.Second):
		t.Fatal("postgres still runs")
	}
	sessions.Wait()
	if took := time.Since(begun); took < g.after {
		t.Errorf("stopped after %s", took)
	}
	pg.Restart()
	have := strings.Fields(pg.Admin("postgres", "SELECT id FROM writes"))
	if len(acked) < 10 || slices.Contains(have, "open") {
		t.Errorf("%d writes acknowledged, the open transaction is there: %v", len(acked), slices.Contains(have, "open"))
	}
	for id, at := range acked {
		if !slices.Contains(have, id) {
			t.Errorf("%s was acknowledged and is lost", id)
		}
		if late := at.Sub(begun); late > g.after+time.Second {
			t.Errorf("%s was acknowledged after %s", id, late)
		}
	}
}

func TestRepliesOfARealFollower(t *testing.T) {
	pg := pgtest.Start(t)
	psql := instancePsql
	t.Cleanup(func() { instancePsql = psql })
	instancePsql = func(_ context.Context, sql string) (string, error) { return pg.Admin("postgres", sql) + "\n", nil }
	if got, err := followerReplies(context.Background()); err != nil || len(got) != 0 {
		t.Fatalf("without a follower: %v, %v", got, err)
	}
	pg.Follow(pg.Resource("a"))
	var before map[string]string
	for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(200 * time.Millisecond) {
		got, err := followerReplies(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if len(got) == 1 && len(before) == 1 && !maps.Equal(got, before) {
			return // The second reply. An idle follower sends one every 10 seconds.
		}
		if before = got; time.Now().After(deadline) {
			t.Fatalf("no new reply: %v", got)
		}
	}
}
