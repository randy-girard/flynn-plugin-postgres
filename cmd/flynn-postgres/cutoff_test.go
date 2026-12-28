package main

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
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
	discoverd "github.com/randy-girard/flynn/discoverd/client"
	"github.com/randy-girard/flynn/pkg/httphelper"
)

// noRecord is the record of a follower on an older image, as far as names go.
func noRecord(string) (postgres.InstanceRecord, error) { return postgres.InstanceRecord{}, nil }

// cutOffRig is a guard whose clock, discoverd and followers the test moves.
type cutOffRig struct {
	*guard
	mu      sync.Mutex
	clock   time.Duration
	rec     postgres.InstanceRecord
	away    bool
	answers map[string]standby
	// named are the followers whose record says that they give their name.
	named map[string]bool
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
	r.guard.confirm = func(followers []string) error { r.set(func() { r.rec.Knows = followers }); return nil }
	r.guard.replies = func(context.Context) (map[string]standby, error) {
		r.mu.Lock()
		defer r.mu.Unlock()
		return maps.Clone(r.answers), nil
	}
	r.guard.record = func(app string) (postgres.InstanceRecord, error) {
		r.mu.Lock()
		defer r.mu.Unlock()
		if r.away {
			return postgres.InstanceRecord{}, errors.New("no known leader")
		}
		return postgres.InstanceRecord{Role: "follower", Named: r.named[app]}, nil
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
	r.askNames()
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

// The API promotes a follower only when the primary has said that it knows it. From then on
// the primary has to stop for it, also when it reads an older record.
func TestPrimaryConfirmsItsFollowers(t *testing.T) {
	r := newCutOffRig()
	var said [][]string
	fails := true
	r.guard.confirm = func(followers []string) error {
		if fails {
			return errors.New("no known leader")
		}
		said = append(said, followers)
		r.set(func() { r.rec.Knows = followers })
		return nil
	}
	r.step(contactEvery)
	if len(said) != 0 {
		t.Errorf("without a follower: %v", said)
	}
	r.set(func() { r.rec.Followers = []string{"a"} })
	r.step(contactEvery)
	if fails = false; !slices.Equal(r.guard.followers, []string{"a"}) {
		t.Error("it does not count a follower that it could not confirm")
	}
	for range 3 {
		r.step(contactEvery)
	}
	if len(said) != 1 || !slices.Equal(said[0], []string{"a"}) || !slices.Equal(r.guard.followers, []string{"a"}) {
		t.Errorf("said %v, counts %v", said, r.guard.followers)
	}
	// As long as the record says that it knows one, it stops for that one.
	fails = true
	r.set(func() { r.rec.Followers = nil })
	r.step(contactEvery)
	r.set(func() { r.away = true })
	if r.step(cutOffAfter+contactEvery) == "" {
		t.Error("goes on, and the API may promote")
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
		silent    int
		stops     bool
	}{
		"its follower":                          {[]string{"a"}, 1, 0, false},
		"both of two":                           {[]string{"a", "b"}, 2, 0, false},
		"one of two":                            {[]string{"a", "b"}, 1, 0, true},
		"none":                                  {[]string{"a"}, 0, 0, true},
		"a connection that says nothing":        {[]string{"a"}, 1, 1, true},
		"one of two connections says nothing":   {[]string{"a", "b"}, 2, 1, true},
		"one says nothing, and another is more": {[]string{"a"}, 2, 1, false},
	} {
		t.Run(name, func(t *testing.T) {
			r := newCutOffRig(tc.followers...)
			r.set(func() { r.away = true })
			var why string
			for i := 0; i < 200 && why == ""; i++ {
				r.set(func() {
					r.answers = map[string]standby{}
					for n := range tc.connected {
						// Not at the same moment.
						last := (r.clock + time.Duration(n)*4*time.Second) / (10 * time.Second)
						if n < tc.silent {
							last = 0
						}
						r.answers[fmt.Sprint(n)] = standby{"walreceiver", fmt.Sprint(last)}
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

// Somebody's own replica stood in for a lost follower: every standby counted that had the default
// name (DATA-153). A follower on an older image has that name too, and must not stop its primary.
func TestAForeignStandbyDoesNotStandInForAFollower(t *testing.T) {
	const old = "walreceiver"
	long := "postgresql-" + strings.Repeat("x", 70) + "-12345"
	for name, tc := range map[string]struct {
		// named and unnamed are the followers, connected the names of the standbys that reply, and
		// silent those of the ones that do not.
		named, unnamed, connected, silent []string
		stops                             bool
	}{
		"its follower":                                {named: []string{"a"}, connected: []string{"a"}},
		"its follower and a foreign one":              {named: []string{"a"}, connected: []string{"a", old, "x"}},
		"a foreign one in place of its follower":      {named: []string{"a"}, connected: []string{old}, stops: true},
		"many foreign ones":                           {named: []string{"a"}, connected: []string{old, old, "x", "pg_basebackup"}, stops: true},
		"its follower says nothing, a foreign does":   {named: []string{"a"}, connected: []string{old}, silent: []string{"a"}, stops: true},
		"a follower with two connections":             {named: []string{"a"}, connected: []string{"a"}, silent: []string{"a"}},
		"one of two twice":                            {named: []string{"a", "b"}, connected: []string{"a", "a"}, stops: true},
		"a name that postgres cuts":                   {named: []string{long}, connected: []string{long[:63]}},
		"an old follower":                             {unnamed: []string{"b"}, connected: []string{old}},
		"a foreign one with a name, for an old one":   {unnamed: []string{"b"}, connected: []string{"x", "pg_basebackup"}, stops: true},
		"a new and an old follower":                   {named: []string{"a"}, unnamed: []string{"b"}, connected: []string{"a", old}},
		"the old one of these is lost":                {named: []string{"a"}, unnamed: []string{"b"}, connected: []string{"a", "a"}, stops: true},
		"the new one of these is lost":                {named: []string{"a"}, unnamed: []string{"b"}, connected: []string{old, old}, stops: true},
		"one of two old ones is lost":                 {unnamed: []string{"b", "c"}, connected: []string{old}, stops: true},
		"two old ones":                                {unnamed: []string{"b", "c"}, connected: []string{old, old}},
		"an old one got the new image since":          {unnamed: []string{"b"}, connected: []string{"b"}},
		"one of two old ones got the new image since": {unnamed: []string{"b", "c"}, connected: []string{"c", old}},
		"the first of two old ones got it":            {unnamed: []string{"b", "c"}, connected: []string{"b", old}},
	} {
		t.Run(name, func(t *testing.T) {
			r := newCutOffRig(slices.Concat(tc.named, tc.unnamed)...)
			r.named = map[string]bool{}
			for _, app := range tc.named {
				r.named[app] = true
			}
			if why := r.step(contactEvery); why != "" {
				t.Fatal(why)
			}
			r.set(func() { r.away = true })
			var why string
			for i := 0; i < 100 && why == ""; i++ {
				r.set(func() {
					r.answers = map[string]standby{}
					for n, name := range slices.Concat(tc.connected, tc.silent) {
						last := (r.clock + time.Duration(n)*4*time.Second) / (10 * time.Second)
						if n >= len(tc.connected) {
							last = 0
						}
						r.answers[fmt.Sprint(n)] = standby{name, fmt.Sprint(last)}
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

// It counts from the follower that was heard least lately, and of the connections of one from the
// newest.
func TestAllHeardCountsFromTheLeastRecentFollower(t *testing.T) {
	for range 20 { // The order of a map is a new one each time.
		r := newCutOffRig()
		r.guard.seenAt = 9 * time.Second
		r.guard.seen, r.guard.fresh = map[string]standby{}, map[string]time.Duration{"gone": 8 * time.Second}
		for id, s := range map[string]struct {
			name string
			at   int
		}{"1": {"a", 3}, "2": {"a", 7}, "3": {"a", 5}, "4": {noName, 2}, "5": {noName, 6}, "6": {noName, 4}} {
			r.guard.seen[id], r.guard.fresh[id] = standby{s.name, "x"}, time.Duration(s.at)*time.Second
		}
		for _, tc := range []struct {
			followers []string
			want      time.Duration
		}{{[]string{"a"}, 7}, {[]string{"b"}, 6}, {[]string{"a", "b"}, 6}, {[]string{"b", "a"}, 6}, {[]string{"b", "c"}, 4}, {[]string{"b", "c", "d"}, 2}, {[]string{"b", "c", "d", "e"}, 0}} {
			if got, ok := r.guard.allHeard(tc.followers); got != tc.want*time.Second || ok != (tc.want > 0) {
				t.Fatalf("%v: %s %v, want %ds", tc.followers, got, ok, tc.want)
			}
		}
	}
}

// The guard goes by what a follower said last: it can move to another image while its primary runs.
func TestTheGuardLearnsWhetherAFollowerGivesItsName(t *testing.T) {
	r := newCutOffRig("a")
	runs := func(name string) string {
		for range 20 {
			r.set(func() { r.answers = map[string]standby{"1": {name, fmt.Sprint(r.clock / (10 * time.Second))}} })
			if why := r.step(contactEvery); why != "" {
				return why
			}
		}
		return ""
	}
	for _, named := range []bool{false, true, false} {
		r.set(func() { r.away, r.named = false, map[string]bool{"a": named} })
		if why := r.step(contactEvery); why != "" {
			t.Fatal(why)
		}
		if named {
			continue
		}
		r.set(func() { r.away = true })
		if why := runs("walreceiver"); why != "" {
			t.Fatalf("a follower without a name does not count: %s", why)
		}
	}
	r.set(func() { r.away, r.named = false, map[string]bool{"a": true} })
	if why := r.step(contactEvery); why != "" {
		t.Fatal(why)
	}
	r.set(func() { r.away = true })
	if why := runs("walreceiver"); why == "" {
		t.Error("a foreign standby counts for a follower that gives its name")
	}
}

// A primary on an older image counts only standbys with the default name. When it does not hear
// from discoverd, a follower with another name would not keep it up.
func TestAFollowerGivesItsNameOnlyToAPrimaryThatCountsNames(t *testing.T) {
	for name, tc := range map[string]struct {
		leader string
		rec    *postgres.InstanceRecord
		role   string
		named  bool
	}{
		"a new primary":               {"pg-b", &postgres.InstanceRecord{Role: "primary", CountsNames: true}, "follower", true},
		"an old primary":              {"pg-b", &postgres.InstanceRecord{Role: "primary", CutOffAfter: 20}, "follower", false},
		"a primary without a record":  {"pg-b", nil, "follower", false},
		"nobody says who the primary": {"", nil, "follower", false},
		"it is a primary":             {"pg-b", &postgres.InstanceRecord{CountsNames: true}, "primary", false},
	} {
		t.Run(name, func(t *testing.T) {
			i, _, records := testInstance(t, syscall.SIGINT, cleanControlData)
			i.role, i.leader = tc.role, tc.leader
			if tc.rec != nil {
				if err := records.Put("pg-b", *tc.rec, 0); err != nil {
					t.Fatal(err)
				}
			}
			// What it said on the last start does not stay.
			if err := records.Put("pg", postgres.InstanceRecord{Named: !tc.named}, 0); err != nil {
				t.Fatal(err)
			}
			if err := i.starting(); err != nil {
				t.Fatal(err)
			}
			want := []string{"-D", dataDir}
			if tc.named {
				want = append(want, "-c", "cluster_name=pg")
			}
			if tc.role == "follower" {
				want = append(want, "-c", "restart_after_crash=off")
			}
			if rec := mustRecord(t, records); rec.Named != tc.named || !rec.CountsNames || !rec.NewTimeline || !slices.Equal(i.args(), want) {
				t.Errorf("named %v, counts names %v, postgres gets %q", rec.Named, rec.CountsNames, i.args())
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

// An answer shows that somebody was there when the question was asked, and a new reply of a
// follower that it came after the look before.
func TestAContactCountsFromTheQuestion(t *testing.T) {
	r := newCutOffRig("fol-1")
	inner := r.guard.discoverd
	r.guard.discoverd = func() (postgres.InstanceRecord, error) {
		r.set(func() { r.clock += 15 * time.Second })
		return inner()
	}
	r.askDiscoverd()
	r.set(func() { r.clock += 5*time.Second + time.Millisecond })
	if r.mustStop() == "" {
		t.Error("a slow answer counts from its end")
	}

	r = newCutOffRig("fol-1")
	r.set(func() {
		r.away, r.answers, r.clock = true, map[string]standby{"1": {"walreceiver", "a"}}, 10*time.Second
	})
	r.askFollowers(context.Background())
	r.set(func() { r.answers, r.clock = map[string]standby{"1": {"walreceiver", "b"}}, 18*time.Second })
	r.askFollowers(context.Background())
	r.set(func() { r.clock = 30 * time.Second })
	if why := r.mustStop(); why != "" {
		t.Errorf("the reply does not count: %s", why)
	}
	r.set(func() { r.clock += time.Millisecond })
	if r.mustStop() == "" {
		t.Error("the reply counts from the look that found it")
	}

	// One of two followers is silent after its first reply, and stays connected.
	r = newCutOffRig("fol-1", "fol-2")
	r.set(func() { r.away = true })
	why := ""
	for n := 0; n < 60 && why == ""; n++ {
		r.set(func() {
			r.answers = map[string]standby{"1": {"walreceiver", fmt.Sprint(n)}, "2": {"walreceiver", fmt.Sprint(min(n, 5))}}
		})
		why = r.step(time.Second)
	}
	if at := r.now(); why == "" || at > 5*time.Second+cutOffAfter+3*time.Second {
		t.Errorf("stopped at %s: %q", at, why)
	}

	// The follower is gone. Its last reply counts no more.
	r = newCutOffRig("fol-1")
	r.set(func() {
		r.away, r.answers, r.clock = true, map[string]standby{"1": {"walreceiver", "a"}}, 10*time.Second
	})
	r.askFollowers(context.Background())
	r.set(func() {
		r.answers, r.clock = map[string]standby{"1": {"walreceiver", "b"}, "2": {"walreceiver", "a"}}, 12*time.Second
	})
	r.askFollowers(context.Background())
	r.set(func() {
		r.guard.heard, r.answers, r.clock = 0, map[string]standby{"3": {"walreceiver", "a"}}, 13*time.Second
	})
	r.guard.fresh = map[string]time.Duration{"1": 12 * time.Second}
	r.guard.seen = map[string]standby{"3": {"walreceiver", "a"}}
	r.askFollowers(context.Background())
	if r.guard.heard != 0 {
		t.Error("a follower that is gone is a contact")
	}
}

// A discoverd on a host that is cut off still answers what it knew before.
func TestContactNeedsADiscoverdWithALeader(t *testing.T) {
	var asked []string
	var mu sync.Mutex
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		asked = append(asked, r.URL.Path)
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.URL.Path != "/raft/leader":
			fmt.Fprint(w, `{"data":{"release":"rel-1","followers":["a"]},"index":7}`)
		case len(asked) < 5:
			httphelper.ServiceUnavailableError(w, "discoverd: no known leader")
		default:
			fmt.Fprint(w, `{"host":"10.0.0.1:1111"}`)
		}
	}))
	defer srv.Close()
	disc := discoverd.NewClientWithURL(srv.URL)
	rec, err := discoverdContact(disc, postgres.NewInstanceRecords(disc), "pg")()
	if err != nil || !slices.Equal(rec.Followers, []string{"a"}) {
		t.Fatalf("%+v, %v", rec, err)
	}
	if want := []string{"/raft/leader", "/raft/leader", "/raft/leader", "/raft/leader", "/raft/leader", "/services/pg/meta"}; !slices.Equal(asked, want) {
		t.Errorf("asked %v", asked)
	}
}

// Another host that is away says nothing about this one. The client asked it first in a third of
// all requests and waited five seconds each time, so that a primary on a healthy host stopped
// after a failover (seen live on 2026-12-28).
func TestAPrimaryGoesOnWhenADiscoverdOfAnotherHostIsAway(t *testing.T) {
	serve := func() string {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			if r.URL.Path == "/raft/leader" {
				fmt.Fprint(w, `{"host":"10.0.0.1:1111"}`)
				return
			}
			fmt.Fprint(w, `{"data":{"release":"rel-1","followers":["a"],"knows":["a"]},"index":7}`)
		}))
		t.Cleanup(srv.Close)
		return srv.URL
	}
	away, err := net.Listen("tcp", "127.0.0.1:0") // Takes connections and never answers.
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { away.Close() })
	a, b := serve(), serve()
	for range 8 { // The order in which a client asks is random.
		t.Run("", func(t *testing.T) {
			t.Parallel()
			disc := discoverd.NewClientWithURL("http://" + away.Addr().String() + "," + a + "," + b)
			start := time.Now()
			g := newGuard("rel-1", func() time.Duration { return time.Since(start) }, 0, postgres.InstanceRecord{Release: "rel-1", Followers: []string{"a"}})
			g.discoverd = discoverdContact(disc, postgres.NewInstanceRecords(disc), "pg")
			g.replies = func(context.Context) (map[string]standby, error) { return nil, nil }
			g.record = noRecord
			g.confirm = func([]string) error { return nil }
			g.after, g.every = 8*time.Second, 100*time.Millisecond
			end := make(chan struct{})
			time.AfterFunc(20*time.Second, func() { close(end) })
			if why := g.watch(end); why != "" {
				t.Errorf("stopped after %s: %s", time.Since(start), why)
			}
		})
	}
}

func TestPrimaryStopsWhenAnotherTakesItsPlace(t *testing.T) {
	r := newCutOffRig() // Also when it does not know that it has a follower.
	r.set(func() { r.rec.Yield = "rel-0" })
	if why := r.step(contactEvery); why != "" {
		t.Fatalf("stopped for another release: %s", why)
	}
	r.set(func() { r.rec.Yield = "rel-1" })
	if why := r.step(contactEvery); why != whyYields {
		t.Errorf("goes on: %q", why)
	}
	r.guard.followers = []string{"a"}
	if why := r.step(time.Hour); why != whyYields { // pg:info would call it cut off.
		t.Errorf("the reason changed: %q", why)
	}

	i, _, _ := testInstance(t, syscall.SIGINT, cleanControlData)
	i.guardedBy(r.guard)
	if down := i.stoodDown(); down.at.IsZero() || down.cutOff {
		t.Errorf("down: %+v", down)
	}
}

func TestGuardStopsPostgres(t *testing.T) {
	i, p, records := testInstance(t, syscall.SIGINT, cleanControlData)
	if err := i.starting(); err != nil {
		t.Fatal(err)
	}
	g := newGuard("rel-1", boottime, boottime(), postgres.InstanceRecord{Followers: []string{"a"}})
	g.after, g.every, g.confirm = 150*time.Millisecond, 10*time.Millisecond, func([]string) error { return nil }
	var away atomic.Bool
	g.discoverd = func() (postgres.InstanceRecord, error) {
		if away.Load() {
			return postgres.InstanceRecord{}, errors.New("away")
		}
		return postgres.InstanceRecord{Followers: []string{"a"}}, nil
	}
	g.replies = func(context.Context) (map[string]standby, error) { return nil, nil }
	g.record = noRecord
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
	poll, wait := standDownPoll, startRecordTimeout
	t.Cleanup(func() { standDownPoll, startRecordTimeout = poll, wait })
	standDownPoll, startRecordTimeout = 5*time.Millisecond, 0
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
	if rec.CutOffAfter != int(cutOffAfter.Seconds()) || rec.CutOffAt == nil || !rec.CutOffAt.Equal(at) || len(rec.Followers) != 1 || !slices.Equal(rec.Knows, []string{"a"}) || len(i.before.Followers) != 1 {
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
	g.replies = func(context.Context) (map[string]standby, error) { return nil, nil }
	g.record = noRecord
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

// The names are those that a real postgres reports. The guard of an older image, whose query this
// is, sees a follower only when that gives no name, and a new one tells them apart.
func TestRepliesOfRealFollowers(t *testing.T) {
	const oldReplies = `SELECT pid || '/' || backend_start, reply_time FROM pg_stat_replication WHERE application_name = 'walreceiver' AND reply_time IS NOT NULL`
	pg := pgtest.Start(t)
	psql := serverPsql
	t.Cleanup(func() { serverPsql = psql })
	serverPsql = func(_ context.Context, sql string) (string, error) { return pg.Admin("postgres", sql) + "\n", nil }
	if got, err := followerReplies(context.Background()); err != nil || len(got) != 0 {
		t.Fatalf("without a follower: %v, %v", got, err)
	}
	long := "postgresql-" + strings.Repeat("x", 70) + "-12345"
	url := pg.Resource("a")
	pg.Follow(url, (&instance{service: "postgresql-old-00001"}).args()[2:]...)
	for _, app := range []string{"postgresql-mesa-51779", long} {
		pg.Follow(url, (&instance{service: app, before: postgres.InstanceRecord{Named: true}}).args()[2:]...)
	}
	want := []string{"postgresql-mesa-51779", long[:63], noName}
	first := map[string]standby{}
	for deadline := time.Now().Add(40 * time.Second); ; time.Sleep(200 * time.Millisecond) {
		got, err := followerReplies(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		var names []string
		again := len(got) == len(want)
		for id, s := range got {
			names = append(names, s.name)
			if _, ok := first[id]; !ok {
				first[id] = s
			}
			again = again && first[id].last != s.last // An idle follower replies every 10 seconds.
		}
		if slices.Sort(names); again {
			if !slices.Equal(names, want) {
				t.Errorf("names %q, want %q", names, want)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("no new reply of each: %v, first %v", got, first)
		}
	}
	if old := pg.Admin("postgres", oldReplies); len(strings.Split(old, "\n")) != 1 || old == "" {
		t.Errorf("an older image counts %q, want only the one without a name", old)
	}
}

// wire is the network between a primary and its follower. cut keeps the connections, and
// nothing arrives any more.
type wire struct {
	port string
	cut  atomic.Bool
	// to is where a new connection goes: another server can take over the name of the primary.
	to atomic.Pointer[string]
}

func newWire(t *testing.T, to string) *wire {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	_, port, _ := net.SplitHostPort(ln.Addr().String())
	w := &wire{port: port}
	w.to.Store(&to)
	pass := func(from, to net.Conn) {
		defer to.Close()
		buf := make([]byte, 64<<10)
		for {
			n, err := from.Read(buf)
			for w.cut.Load() {
				time.Sleep(10 * time.Millisecond)
			}
			if _, werr := to.Write(buf[:n]); err != nil || werr != nil {
				return
			}
		}
	}
	go func() {
		for {
			a, err := ln.Accept()
			if err != nil {
				return
			}
			b, err := net.Dial("tcp", *w.to.Load())
			if err != nil {
				a.Close()
				continue
			}
			go pass(a, b)
			go pass(b, a)
		}
	}()
	return w
}

// Real servers: a follower keeps its primary up while discoverd is away. When the network
// goes, the primary still lists the follower as connected, and stops all the same. After its
// restart the follower gets the rest, and nothing that was acknowledged is missing.
func TestPrimaryStopsWhenTheNetworkToItsFollowerIsCut(t *testing.T) {
	pg := pgtest.Start(t)
	resource, err := url.Parse(pg.Resource("a"))
	if err != nil {
		t.Fatal(err)
	}
	link := newWire(t, resource.Host)
	resource.Host = "127.0.0.1:" + link.port
	const app = "postgresql-mesa-51779"
	fol := pg.Follow(resource.String(), (&instance{service: app, before: postgres.InstanceRecord{Named: true}}).args()[2:]...)
	// Somebody's own replica, on a host that is not cut off. It does not take the follower's place.
	foreign := pg.Follow(pg.Resource("b"))
	foreign.Admin("postgres", "ALTER SYSTEM SET wal_receiver_status_interval = 1", "SELECT pg_reload_conf()")
	fol.Admin("postgres", "ALTER SYSTEM SET wal_receiver_status_interval = 1", "SELECT pg_reload_conf()")
	pg.Admin("postgres", "CREATE TABLE writes (id int PRIMARY KEY)")

	psql := serverPsql
	t.Cleanup(func() { serverPsql = psql })
	serverPsql = func(_ context.Context, sql string) (string, error) {
		out, err := exec.Command("psql", pg.URL("postgres"), "-X", "-A", "-t", "-q", "-c", sql).Output()
		return string(out), err
	}
	i := &instance{service: "pg", release: "rel-1", role: "primary", records: &fakerecords.Records{}, exited: make(chan struct{})}
	i.controlData = func() (string, error) { return cleanControlData, nil }
	i.signal = pg.Signal
	go func() {
		for pg.Runs() {
			time.Sleep(time.Millisecond)
		}
		close(i.exited)
	}()
	g := newGuard("rel-1", boottime, boottime(), postgres.InstanceRecord{Followers: []string{app}})
	g.after, g.every = 4*time.Second, 200*time.Millisecond
	g.discoverd = func() (postgres.InstanceRecord, error) { return postgres.InstanceRecord{}, errors.New("away") }
	g.replies = followerReplies
	g.record = func(string) (postgres.InstanceRecord, error) { return postgres.InstanceRecord{Named: true}, nil }
	go i.guardedBy(g)

	in, out, wait := pg.Session("postgres")
	last := make(chan int, 1)
	go func() {
		defer wait()
		lines := bufio.NewScanner(out)
		n := 0
		for ; ; n++ {
			if _, err := fmt.Fprintf(in, "INSERT INTO writes VALUES (%d) RETURNING id;\n", n+1); err != nil || !lines.Scan() {
				break
			}
			time.Sleep(time.Millisecond)
		}
		last <- n
	}()
	select {
	case <-i.exited:
		t.Fatal("stopped while its follower was there")
	case <-time.After(3 * g.after):
	}
	link.cut.Store(true)
	cut := time.Now()
	select {
	case <-i.exited:
	case <-time.After(30 * time.Second):
		t.Fatal("goes on without its follower")
	}
	if took := time.Since(cut); took < g.after-2*time.Second || took > g.after+5*time.Second {
		t.Errorf("stopped after %s", took)
	}
	acked := <-last
	link.cut.Store(false)
	pg.Restart()
	want := fmt.Sprint(acked)
	if got := pg.Admin("postgres", "SELECT count(*) FROM writes WHERE id <= "+want); got != want || acked == 0 {
		t.Fatalf("%s acknowledged, %s there", want, got)
	}
	for deadline := time.Now().Add(30 * time.Second); fol.Admin("postgres", "SELECT count(*) FROM writes WHERE id <= "+want) != want; time.Sleep(100 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the follower does not get the rest")
		}
	}
}

func TestConfirmWritesOnlyForItsRelease(t *testing.T) {
	i, _, records := testInstance(t, syscall.SIGINT, cleanControlData)
	if err := i.starting(); err != nil {
		t.Fatal(err)
	}
	if err := i.confirm([]string{"a"}); err != nil {
		t.Fatal(err)
	}
	_, before, _ := records.Get("pg")
	if err := i.confirm([]string{"a"}); err != nil {
		t.Fatal(err)
	}
	if _, after, _ := records.Get("pg"); after != before || !slices.Equal(mustRecord(t, records).Knows, []string{"a"}) {
		t.Errorf("written again, or not at all: %+v", mustRecord(t, records))
	}
	// The API has decided to promote a, so that name has to stay.
	rec, index, _ := records.Get("pg")
	rec.Yield = i.release
	if err := records.Put("pg", rec, index); err != nil {
		t.Fatal(err)
	}
	if err := i.confirm(nil); !errors.Is(err, errYields) || !slices.Equal(mustRecord(t, records).Knows, []string{"a"}) {
		t.Errorf("confirmed while it yields: %v", err)
	}
	i.release = "rel-0"
	if err := i.confirm([]string{"b"}); err == nil || !slices.Equal(mustRecord(t, records).Knows, []string{"a"}) {
		t.Errorf("an old job wrote: %v", err)
	}
}

func TestAFollowerKnowsNoFollowers(t *testing.T) {
	i, _, records := testInstance(t, syscall.SIGINT, cleanControlData)
	_, index, _ := records.Get("pg")
	if err := records.Put("pg", postgres.InstanceRecord{Followers: []string{"a"}, Knows: []string{"a"}}, index); err != nil {
		t.Fatal(err)
	}
	i.role = "follower"
	if err := i.starting(); err != nil || mustRecord(t, records).Knows != nil {
		t.Errorf("err %v, record %+v: it has no guard, so it does not stop itself", err, mustRecord(t, records))
	}
}
