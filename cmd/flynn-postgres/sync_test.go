package main

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/randy-girard/flynn-plugin-postgres"
	"github.com/randy-girard/flynn-plugin-postgres/internal/fakerecords"
)

// syncRig is a primary whose processes take a new setting one after the other, as those of
// postgres do: first the checkpointer, which decides whether commits wait, and the walsenders,
// each of which decides whether its standby confirms them.
type syncRig struct {
	t       *testing.T
	i       *instance
	s       *syncer
	records *hookedRecords

	mu sync.Mutex
	// late is how many looks a process needs to take a new setting.
	late                 func() int
	defined, server      bool
	senders              string
	definedIn, sendersIn int
	lsn, acked           int
	waiters              []int
	disks                map[string]*disk
	// patience is syncer.confirms.
	patience time.Duration
	ops      int
	dieAt    int
}

// disk is what a standby has on its disk.
type disk struct {
	flushed int
	there   bool
	// deaf: the network to it is cut, and its connection still looks open.
	deaf    bool
	replies int
}

type hookedRecords struct {
	*fakerecords.Records
	hook func()
}

func (r *hookedRecords) Put(service string, rec postgres.InstanceRecord, index uint64) error {
	err := r.Records.Put(service, rec, index)
	r.hook()
	return err
}

type died struct{}

func newSyncRig(t *testing.T) *syncRig {
	t.Helper()
	orig := dataDir
	t.Cleanup(func() { dataDir = orig })
	dataDir = t.TempDir()
	r := &syncRig{t: t, disks: map[string]*disk{}, patience: 50 * time.Millisecond, late: func() int { return 2 }}
	r.records = &hookedRecords{Records: &fakerecords.Records{}}
	r.records.hook = func() { r.check(); r.op() }
	r.start("primary")
	return r
}

// op is a step of the job, at which it can die.
func (r *syncRig) op() {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.ops++; r.ops == r.dieAt {
		panic(died{})
	}
}

// start is a new job on the volume. The sessions of the last one are gone.
func (r *syncRig) start(role string) {
	r.i = &instance{service: "pg", release: "rel-1", role: role, records: r.records, exited: make(chan struct{})}
	r.i.controlData = func() (string, error) { return cleanControlData, nil }
	r.i.signal = func(sig os.Signal) error {
		if sig != syscall.SIGHUP {
			r.t.Errorf("signal %s", sig)
		}
		if s := r.record().SyncState; s != nil && s.Standby != "" {
			r.t.Errorf("the setting changes while the record says that %s has everything", s.Standby)
		}
		r.op()
		r.mu.Lock()
		r.definedIn, r.sendersIn = r.late(), r.late()
		r.mu.Unlock()
		return nil
	}
	if err := r.i.starting(); err != nil {
		r.t.Fatal(err)
	}
	r.mu.Lock()
	r.defined, r.senders, r.definedIn, r.sendersIn, r.waiters = syncNames(dataDir) != "", syncNames(dataDir), 0, 0, nil
	r.mu.Unlock()
	r.s = newSyncer(r.i)
	r.s.sql, r.s.pause, r.s.prove, r.s.confirms = r.sql, 20*time.Microsecond, 2*time.Second, r.patience
	r.check()
}

func (r *syncRig) settle() {
	if r.definedIn--; r.definedIn == 0 {
		if r.defined = syncNames(dataDir) != ""; !r.defined {
			r.ack(r.lsn)
		}
	}
	if r.sendersIn--; r.sendersIn == 0 {
		r.senders = syncNames(dataDir)
	}
	for _, d := range r.disks {
		if d.there && !d.deaf {
			d.replies++
		}
	}
	if d := r.disks[r.senders]; d != nil && d.there && !d.deaf {
		d.flushed = r.lsn
		r.ack(d.flushed)
	}
}

// ack ends the wait of each commit up to lsn.
func (r *syncRig) ack(lsn int) {
	var left []int
	for _, w := range r.waiters {
		if w > lsn {
			left = append(left, w)
		} else {
			r.acked = max(r.acked, w)
		}
	}
	r.waiters = left
}

func (r *syncRig) commit() (lsn int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.lsn++
	if r.defined {
		r.waiters = append(r.waiters, r.lsn)
	} else {
		r.acked = r.lsn
	}
	return r.lsn
}

func (r *syncRig) sql(ctx context.Context, query string) (string, error) {
	switch query {
	case sqlSyncProbe:
		lsn := r.commit()
		for ctx.Err() == nil {
			r.mu.Lock()
			done := r.acked >= lsn
			r.mu.Unlock()
			if done {
				return "", nil
			}
			time.Sleep(20 * time.Microsecond)
		}
		return "", ctx.Err()
	case sqlSyncEnd:
		return "", nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.settle()
	switch query {
	case sqlSyncWaits:
		return fmt.Sprintln(len(r.waiters)), nil
	case sqlSyncStandbys:
		out := ""
		for name, d := range r.disks {
			if d.there {
				state := "async"
				if name == r.senders {
					state = "sync"
				}
				out += fmt.Sprintf("streaming|%s|%d|%d|%d|%s\n", state, d.flushed, r.lsn, d.replies, name)
			}
		}
		return out, nil
	}
	return "", errors.New("syntax error at " + query)
}

// check is the promise: a follower that the record names has every commit that was confirmed.
func (r *syncRig) check() {
	rec := r.record()
	r.mu.Lock()
	defer r.mu.Unlock()
	if rec.SyncState == nil || rec.SyncState.Standby == "" {
		return
	}
	name := rec.SyncState.Standby
	if d := r.disks[name]; d == nil || rec.SyncState.Of == of(name, d) && d.flushed < r.acked {
		r.t.Errorf("the record says that %s has everything, but it has %+v of %d", name, d, r.acked)
	}
}

// of is the release of the job with this disk.
func of(name string, d *disk) string { return fmt.Sprintf("%s-%p", name, d) }

func (r *syncRig) record() postgres.InstanceRecord {
	rec, _, err := r.records.Get("pg")
	if err != nil {
		r.t.Fatal(err)
	}
	return rec
}

func (r *syncRig) standby(name string, flushed int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.disks[name] = &disk{flushed: flushed, there: true}
}

func (r *syncRig) order(on bool, name string) {
	order := &postgres.SyncOrder{On: on, Standby: name}
	if d := r.disks[name]; d != nil {
		order.Of = of(name, d)
	}
	r.put(func(rec *postgres.InstanceRecord) { rec.Sync = order })
}

func (r *syncRig) put(change func(*postgres.InstanceRecord)) {
	rec, index, err := r.records.Get("pg")
	if err != nil {
		r.t.Fatal(err)
	}
	change(&rec)
	if err := r.records.Records.Put("pg", rec, index); err != nil {
		r.t.Fatal(err)
	}
}

func (r *syncRig) steps(n int) {
	for range n {
		r.s.step(context.Background())
	}
}

// confirms tells whether lsn is confirmed when all processes have the setting.
func (r *syncRig) confirms(lsn int) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	for range 10 {
		r.settle()
	}
	return r.acked >= lsn
}

func (r *syncRig) wantState(what string, on bool, standby string, waits bool) {
	r.t.Helper()
	rec := r.record()
	if rec.SyncState == nil || rec.SyncState.On != on || rec.SyncState.Standby != standby || (rec.SyncState.Waits != nil) != waits {
		r.t.Fatalf("%s: %+v, want on %v, standby %q, waits %v", what, rec.SyncState, on, standby, waits)
	}
}

func TestSynchronousReplicationIsOffWithoutAnOrder(t *testing.T) {
	r := newSyncRig(t)
	r.standby("fol", 0)
	r.steps(2)
	r.wantState("without an order", false, "", false)
	if lsn := r.commit(); !r.confirms(lsn) || syncNames(dataDir) != "" {
		t.Errorf("a commit waits, names %q", syncNames(dataDir))
	}
}

func TestSynchronousReplicationGoesOnAndOff(t *testing.T) {
	r := newSyncRig(t)
	r.standby("fol", 0)
	r.order(true, "fol")
	r.steps(1)
	r.wantState("on", true, "fol", false)
	if lsn := r.commit(); !r.confirms(lsn) {
		t.Error("a commit with the follower there is not confirmed")
	}

	r.disks["fol"].there = false
	r.steps(1)
	r.wantState("without the follower", true, "fol", true)
	since := *r.record().SyncState.Waits
	lsn := r.commit()
	r.steps(3)
	if r.confirms(lsn) {
		t.Error("a commit is confirmed that only the primary has")
	}
	if now := r.record().SyncState.Waits; now == nil || !now.Equal(since) {
		t.Errorf("writes wait since %v, and then since %v", since, now)
	}

	r.disks["fol"].there = true
	r.steps(1)
	r.wantState("with the follower again", true, "fol", false)
	if !r.confirms(lsn) {
		t.Error("the commit still waits")
	}

	r.disks["fol"].there = false
	lsn = r.commit()
	r.steps(1)
	r.order(false, "")
	r.steps(2)
	r.wantState("off", false, "", false)
	if !r.confirms(lsn) || syncNames(dataDir) != "" {
		t.Errorf("the commit waits after the end, names %q", syncNames(dataDir))
	}
}

// The connection of a follower whose network is cut looks open for a minute.
func TestWritesWaitForAFollowerThatDoesNotAnswer(t *testing.T) {
	r := newSyncRig(t)
	r.standby("fol", 0)
	r.order(true, "fol")
	r.steps(1)
	r.s.silent = 5 * time.Millisecond
	r.disks["fol"].deaf = true
	r.steps(1)
	r.wantState("at once", true, "fol", false)
	time.Sleep(2 * r.s.silent)
	r.steps(1)
	r.wantState("without an answer", true, "fol", true)
	r.disks["fol"].deaf = false
	r.steps(1)
	r.wantState("with an answer", true, "fol", false)
}

// While the option is turned on, it is not in force yet: the follower can lack what was confirmed
// before.
func TestSynchronousReplicationIsOnWhenTheFollowerHasAll(t *testing.T) {
	r := newSyncRig(t)
	r.standby("fol", 0)
	for range 5 {
		r.commit()
	}
	r.disks["fol"].deaf = true
	r.order(true, "fol")
	r.steps(2)
	r.wantState("the follower lacks five commits", false, "", true)
	r.disks["fol"].deaf = false
	r.steps(1)
	r.wantState("it has them", true, "fol", false)
}

// Somebody else took the setting away, or postgres did not take it.
func TestSynchronousReplicationSetsItAgain(t *testing.T) {
	r := newSyncRig(t)
	r.standby("fol", 0)
	signal := r.i.signal
	calls := 0
	r.i.signal = func(sig os.Signal) error {
		if calls++; calls == 2 {
			return errors.New("no such process")
		}
		return signal(sig)
	}
	r.order(true, "fol")
	r.steps(1)
	r.wantState("postgres has not read it", false, "", false)
	r.steps(2)
	r.wantState("postgres has read it", true, "fol", false)
	if err := setSyncNames(dataDir, ""); err != nil {
		t.Fatal(err)
	}
	r.steps(2)
	r.wantState("set again", true, "fol", false)
	if syncNames(dataDir) != "fol" {
		t.Errorf("names %q", syncNames(dataDir))
	}
}

// A job changes nothing when the record is not its own any more, or when it cannot say so first.
func TestTheRecordComesBeforeTheSetting(t *testing.T) {
	for what, records := range map[string]func(r *syncRig) postgres.InstanceRecords{
		"no write": func(r *syncRig) postgres.InstanceRecords {
			return &otherRecords{InstanceRecords: r.records, from: 99, fail: true}
		},
		"another release at once": func(r *syncRig) postgres.InstanceRecords { return &otherRecords{InstanceRecords: r.records, from: 1} },
		"another release soon":    func(r *syncRig) postgres.InstanceRecords { return &otherRecords{InstanceRecords: r.records, from: 2} },
	} {
		r := newSyncRig(t)
		r.standby("fol", 0)
		r.standby("fol-2", 0)
		r.order(true, "fol")
		r.steps(1)
		r.order(true, "fol-2")
		r.i.records = records(r)
		r.steps(1)
		r.wantState(what, true, "fol", false)
		if syncNames(dataDir) != "fol" {
			t.Errorf("%s: names %q", what, syncNames(dataDir))
		}
	}
}

// With no follower there is nothing to take back in the record first.
func TestTheOrderOfAnotherReleaseDoesNotCount(t *testing.T) {
	r := newSyncRig(t)
	r.order(true, "")
	r.steps(1)
	r.wantState("no follower", true, "", true)
	r.order(false, "")
	r.i.records = &otherRecords{InstanceRecords: r.records, from: 1}
	r.steps(1)
	if syncNames(dataDir) != postgres.NoStandby {
		t.Errorf("names %q", syncNames(dataDir))
	}
}

// otherRecords have another release from the call from on, or take no write.
type otherRecords struct {
	postgres.InstanceRecords
	from, gets int
	fail       bool
}

func (o *otherRecords) Get(service string) (postgres.InstanceRecord, uint64, error) {
	rec, index, err := o.InstanceRecords.Get(service)
	if o.gets++; o.gets >= o.from {
		rec.Release = "rel-2"
	}
	return rec, index, err
}

func (o *otherRecords) Put(service string, rec postgres.InstanceRecord, index uint64) error {
	if o.fail {
		return errors.New("discoverd is away")
	}
	return o.InstanceRecords.Put(service, rec, index)
}

// Only a standby that alone can confirm a commit has them all.
func TestWhoConfirmsTheCommits(t *testing.T) {
	for _, c := range []struct {
		rows string
		want standbyLook
	}{
		{"", standbyLook{}},
		{"streaming|sync|7|9|now|fol\n", standbyLook{alone: true, flushed: 7, server: 9, reply: "now"}},
		{"streaming|async|1|9|now|other\nstreaming|sync|7|9|now|fol\nstreaming|async|1|9|now|a|b\n", standbyLook{alone: true, flushed: 7, server: 9, reply: "now"}},
		{"streaming|async|7|9|now|fol\n", standbyLook{}},
		{"catchup|potential|7|9|now|fol\n", standbyLook{}},
		{"catchup|sync|7|9|now|fol\n", standbyLook{}},
		{"streaming|sync|7|9|now|other\n", standbyLook{}},
		{"streaming|sync|7|9|now|fol\nstreaming|potential|7|9|now|other\n", standbyLook{}},
		// The job of a follower that was replaced, and the new one: postgres does not say which
		// of the two has confirmed the last commit.
		{"streaming|sync|9|9|now|fol\nstreaming|potential|7|9|now|fol\n", standbyLook{}},
		{"streaming|potential|7|9|now|fol\nstreaming|sync|9|9|now|fol\n", standbyLook{}},
	} {
		s := &syncer{sql: func(context.Context, string) (string, error) { return c.rows, nil }}
		if got, err := s.standby(context.Background(), "fol"); err != nil || got != c.want {
			t.Errorf("%q: %+v, %v", c.rows, got, err)
		}
	}
}

// The API of another version removes what it does not know.
func TestSynchronousReplicationStaysWithoutItsOrder(t *testing.T) {
	r := newSyncRig(t)
	r.standby("fol", 0)
	r.order(true, "fol")
	r.steps(1)
	r.put(func(rec *postgres.InstanceRecord) { rec.Sync, rec.SyncState = nil, nil })
	r.steps(1)
	r.wantState("without its order", true, "fol", false)
	if syncNames(dataDir) != "fol" {
		t.Errorf("names %q", syncNames(dataDir))
	}
	r.put(func(rec *postgres.InstanceRecord) { rec.Sync = nil })
	r.start("primary")
	r.steps(1)
	r.wantState("after a start", true, "fol", false)
}

func TestSynchronousReplicationWithoutAnyFollower(t *testing.T) {
	r := newSyncRig(t)
	r.standby("fol", 0)
	r.order(true, "fol")
	r.steps(1)
	r.disks["fol"].there = false
	r.order(true, "")
	r.steps(1)
	r.wantState("no follower", true, "", true)
	lsn := r.commit()
	r.confirms(lsn)
	// Another standby is not asked, and neither is the last follower.
	r.standby("foreign", 0)
	r.disks["fol"].there = true
	r.steps(2)
	if r.confirms(lsn) {
		t.Fatal("a standby that nobody named confirms")
	}
	r.standby("fol-2", 0)
	r.order(true, "fol-2")
	r.steps(1)
	r.wantState("a new follower", true, "fol-2", false)
	if !r.confirms(lsn) {
		t.Error("the commit still waits")
	}
}

// A replaced follower has the name of the one before, and its data can be older.
func TestSynchronousReplicationAsksAReplacedFollowerAgain(t *testing.T) {
	r := newSyncRig(t)
	r.standby("fol", 0)
	r.order(true, "fol")
	r.steps(1)
	for range 10 {
		r.commit()
	}
	r.confirms(10)
	r.standby("fol", 3)
	r.disks["fol"].there = false
	r.order(true, "fol")
	r.steps(1)
	r.wantState("the replaced one is away", true, "", true)
	r.disks["fol"].there = true
	r.steps(1)
	r.wantState("the replaced one has all", true, "fol", false)
	if got := r.record().SyncState.Of; got != of("fol", r.disks["fol"]) {
		t.Errorf("of %s", got)
	}
}

func TestAFollowerKeepsTheSettingForItsPromote(t *testing.T) {
	r := newSyncRig(t)
	r.start("follower")
	r.order(true, "")
	r.steps(1)
	r.wantState("a follower", true, "", false)
	r.start("primary")
	r.wantState("promoted", true, "", true)
	if lsn := r.commit(); r.confirms(lsn) {
		t.Error("the new primary confirms a commit alone")
	}
	r.start("follower")
	r.order(false, "")
	r.steps(1)
	r.start("primary")
	r.wantState("promoted after the end", false, "", false)
	if lsn := r.commit(); !r.confirms(lsn) {
		t.Error("the new primary waits")
	}
}

// A follower that started before its primary counted names has none, so it cannot confirm anything.
func TestAFollowerWithoutANameStartsAgain(t *testing.T) {
	for _, c := range []struct {
		what                string
		on, named, counts   bool
		wantStop, wantState bool
	}{
		{what: "on", on: true, counts: true, wantStop: true},
		{what: "it has its name", on: true, named: true, counts: true, wantState: true},
		{what: "its primary is on an older image", on: true, wantState: true},
		{what: "off", counts: true},
	} {
		dir := dataDir
		dataDir = t.TempDir()
		i, p, records := testInstance(t, syscall.SIGINT, cleanControlData)
		i.role, i.leader = "follower", "leader"
		if err := i.starting(); err != nil {
			t.Fatal(err)
		}
		i.before.Named = c.named
		if err := records.Put("leader", postgres.InstanceRecord{CountsNames: c.counts}, 0); err != nil {
			t.Fatal(err)
		}
		if _, err := postgres.UpdateInstanceRecord(records, "pg", 0, func(rec *postgres.InstanceRecord) error {
			rec.Sync = &postgres.SyncOrder{On: c.on}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		newSyncer(i).step(context.Background())
		p.mu.Lock()
		stopped := len(p.events) > 0
		p.mu.Unlock()
		if again := !i.stoodDown().at.IsZero(); stopped != c.wantStop || again != c.wantStop || i.stoodDown().cutOff || mustRecord(t, records).SyncState.On != c.wantState {
			t.Errorf("%s: stopped %v, starts again %v, %+v", c.what, stopped, again, mustRecord(t, records).SyncState)
		}
		dataDir = dir
	}
}

// Without discoverd nobody can say whether the last order still counts.
func TestSynchronousReplicationStaysWithoutDiscoverd(t *testing.T) {
	r := newSyncRig(t)
	r.standby("fol", 0)
	r.order(true, "fol")
	r.steps(1)
	r.records.SetDown(true)
	r.steps(2)
	if syncNames(dataDir) != "fol" {
		t.Errorf("names %q", syncNames(dataDir))
	}
}

// An answer of discoverd can be older than the last one.
func TestAnOldOrderDoesNotCount(t *testing.T) {
	r := newSyncRig(t)
	r.standby("fol", 0)
	r.order(true, "fol")
	r.steps(1)
	old, oldIndex, _ := r.records.Get("pg")
	r.order(false, "")
	r.steps(1)
	r.i.records = staleRecords{r.records, old, oldIndex}
	r.steps(1)
	if syncNames(dataDir) != "" {
		t.Errorf("names %q after an old answer", syncNames(dataDir))
	}
}

type staleRecords struct {
	postgres.InstanceRecords
	rec   postgres.InstanceRecord
	index uint64
}

func (s staleRecords) Get(string) (postgres.InstanceRecord, uint64, error) {
	return s.rec, s.index, nil
}

// Whatever happens and wherever the job dies: when the record names a follower, that has every
// commit that was confirmed, and in the end the last order is in force.
func TestTheNamedFollowerHasEveryConfirmedCommit(t *testing.T) {
	seeds := int64(60)
	if testing.Short() {
		seeds = 20
	}
	for seed := range seeds {
		if t.Run(fmt.Sprint(seed), func(t *testing.T) { randomSync(t, rand.New(rand.NewSource(seed))) }); t.Failed() {
			return
		}
	}
}

func randomSync(t *testing.T, rnd *rand.Rand) {
	r := newSyncRig(t)
	r.late = func() int { return 1 + rnd.Intn(6) }
	r.patience, r.s.confirms = 3*time.Millisecond, 3*time.Millisecond
	names := []string{"a", "b", "foreign"}
	for _, name := range names {
		r.standby(name, 0)
	}
	did := []string{}
	guarded := func(what string, f func()) {
		did = append(did, what)
		defer func() {
			if e := recover(); e != nil {
				if _, ok := e.(died); !ok {
					panic(e)
				}
				did = append(did, "died")
				r.dieAt = 0
				time.Sleep(100 * time.Microsecond) // its probe
				r.start("primary")
			}
		}()
		f()
	}
	for range 40 {
		name := names[rnd.Intn(2)]
		switch rnd.Intn(9) {
		case 0:
			guarded("off", func() { r.order(false, "") })
		case 1, 2:
			guarded("on "+name, func() { r.order(true, name) })
		case 3:
			name := names[rnd.Intn(3)]
			guarded("toggle "+name, func() { r.mu.Lock(); defer r.mu.Unlock(); r.disks[name].there = !r.disks[name].there })
		case 4:
			// Another job with the name, on a copy that is a little older.
			guarded("replace "+name, func() {
				r.mu.Lock()
				r.disks[name] = &disk{flushed: max(0, r.disks[name].flushed-rnd.Intn(3)), there: true}
				r.mu.Unlock()
			})
		case 5:
			guarded("start", func() { r.start("primary") })
		case 6:
			guarded("an older API writes", func() {
				r.put(func(rec *postgres.InstanceRecord) { rec.Sync, rec.SyncState = nil, nil })
			})
		case 7:
			r.dieAt = r.ops + 1 + rnd.Intn(4)
			guarded("dies soon", func() { r.steps(1) })
		default:
			guarded("commit", func() { r.commit(); r.mu.Lock(); defer r.mu.Unlock(); r.settle() })
		}
		guarded("step", func() { r.commit(); r.steps(1); r.check() })
		if t.Failed() {
			t.Fatal(strings.Join(did, ", "))
		}
	}
	r.dieAt = 0
	on := rnd.Intn(2) == 0
	r.disks["a"].there = true
	r.order(on, map[bool]string{true: "a"}[on])
	r.s.confirms = 50 * time.Millisecond
	r.steps(4)
	lsn := r.commit()
	if state := r.record().SyncState; !r.confirms(lsn) || state.On != on || state.Waits != nil || on != (state.Standby == "a") {
		t.Fatalf("in the end: on %v, %+v, after %s", on, state, strings.Join(did, ", "))
	}
}
