package main

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/randy-girard/flynn-plugin-postgres"
	ct "github.com/randy-girard/flynn/controller/types"
	discoverd "github.com/randy-girard/flynn/discoverd/client"
	"github.com/randy-girard/flynn/pkg/pluginkit"
)

// DATA-17: the watch must go on while one instance takes long, and a process
// that lost the lease must stop changing things.

// watchRig runs the watch's ticks one after the other, as the lease holder
// does, on a clock that moves 5 seconds per tick.
type watchRig struct {
	*promoteRig
	lose func()
	now  atomic.Int64
	quit chan struct{}
}

func newWatchRig(t *testing.T, rig *promoteRig) *watchRig {
	noReaper(rig.h)
	w := &watchRig{promoteRig: rig, quit: make(chan struct{})}
	w.now.Store(time.Now().UnixNano())
	rig.h.clock = func() time.Time { return time.Unix(0, w.now.Load()) }
	var tick func()
	tick, w.lose = holdLease(rig.h)
	var loop sync.WaitGroup
	loop.Add(1)
	go func() {
		defer loop.Done()
		for {
			select {
			case <-w.quit:
				return
			case <-time.After(20 * time.Millisecond):
				w.now.Add(int64(autoFailoverTick))
				tick()
			}
		}
	}()
	t.Cleanup(func() {
		close(w.quit)
		w.lose()
		loop.Wait()
		waitForWork(rig.h)
	})
	return w
}

// The helpers below run the watch's work and wait for it.

func waitForWork(h *handler) { h.work.wait() }

func (w *instanceWork) wait() {
	for {
		w.mu.Lock()
		n := len(w.busy)
		w.mu.Unlock()
		if n == 0 {
			return
		}
		time.Sleep(time.Millisecond)
	}
}

// noReaper is for rigs without resource rows: every follower is an orphan there.
func noReaper(h *handler) { h.lastReap.Store(1 << 62) }

func holdLease(h *handler) (tick func(), lose func()) {
	term := newFailoverTerm()
	return func() { h.sampleFailoverPrimaries(); h.startFailoverTick(term) }, term.end
}

func termWith(down *failoverDowntime) *failoverTerm {
	term := newFailoverTerm()
	term.down = down
	return term
}

func (h *handler) failoverTick(down *failoverDowntime, isLeader bool) {
	var term *failoverTerm
	if isLeader {
		term = termWith(down)
	}
	noReaper(h)
	h.sampleFailoverPrimaries()
	h.startFailoverTick(term)
	waitForWork(h)
}

// sampleFailoverPrimaries is what samplePrimaries does in each tick.
func (h *handler) sampleFailoverPrimaries() {
	if err := h.sightings.Sample(h.sampled, h.now); err != nil {
		h.samplesNotStored(err)
	}
}

func listedApps(h *handler) []*ct.App {
	if h.client == nil {
		return nil
	}
	apps, _ := h.client.AppList()
	return apps
}

func (h *handler) reconcileAutoFailover(down *failoverDowntime) {
	noReaper(h)
	h.startFailoverWork(termWith(down), listedApps(h))
	waitForWork(h)
}

func (h *handler) settleSwitches(down *failoverDowntime) {
	h.startSettling(termWith(down), listedApps(h))
	waitForWork(h)
}

func (h *handler) replaceBrokenFollowers() {
	h.startFollowerChecks(newFailoverTerm(), nil, followerNotes(listedApps(h)))
	waitForWork(h)
}

func eventually(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for end := time.Now().Add(5 * time.Second); time.Now().Before(end); time.Sleep(10 * time.Millisecond) {
		if ok() {
			return
		}
	}
	t.Fatal(what)
}

// addPrimary adds another primary to the rig.
func (r *promoteRig) addPrimary(app string) *postgres.Instance {
	r.t.Helper()
	leader, _, err := r.store.Provision(postgres.ProvisionRequest{App: app, Tenant: app})
	if err != nil {
		r.t.Fatal(err)
	}
	r.ctl.addApp(leader.App, map[string]string{"FLYNN_POSTGRES": leader.App, "FLYNN_POSTGRES_ROLE": "primary"})
	r.set(leader.App, func(n *pgNode) { *n = pgNode{up: true, wal: 5000} })
	return leader
}

func (r *promoteRig) addFollower(leader *postgres.Instance, auto bool) *postgres.Instance {
	r.t.Helper()
	fol, _, err := r.store.Provision(postgres.ProvisionRequest{App: leader.Tenant, Follow: leader.App, AutoFailover: auto})
	if err != nil {
		r.t.Fatal(err)
	}
	return r.startFollower(leader, fol, auto)
}

// addReplacement adds the follower that is to take the place of old, which is still there.
func (r *promoteRig) addReplacement(leader, old *postgres.Instance) *postgres.Instance {
	r.t.Helper()
	fol, _, err := r.store.ProvisionTrusted(postgres.ProvisionRequest{Tenant: old.Tenant, Follow: leader.App, Mode: postgres.ModeStreaming, AutoFailover: true, Replaces: old.ID})
	if err != nil {
		r.t.Fatal(err)
	}
	return r.startFollower(leader, fol, true)
}

func (r *promoteRig) startFollower(leader, fol *postgres.Instance, auto bool) *postgres.Instance {
	env := map[string]string{"FLYNN_POSTGRES": fol.App, "FLYNN_POSTGRES_ROLE": "follower", "FLYNN_POSTGRES_LEADER": leader.App}
	if auto {
		env[postgres.EnvAutoFailover] = "true"
	}
	r.ctl.addApp(fol.App, env)
	r.set(fol.App, func(n *pgNode) { *n = pgNode{up: true, recovery: true, replay: 5000} })
	return fol
}

// slowCopies makes every new replica take until the returned func is called.
func (r *promoteRig) slowCopies(known ...*postgres.Instance) (started chan string, finish func()) {
	next := r.onRestart
	started, gate := make(chan string, 16), make(chan struct{})
	r.onRestart = func(app string, rel *ct.Release) {
		if next != nil {
			next(app, rel)
		}
		for _, inst := range known {
			if app == inst.App {
				return
			}
		}
		started <- app
		<-gate
	}
	var once sync.Once
	finish = func() { once.Do(func() { close(gate) }) }
	return started, finish
}

func TestFailoverTickNotBlockedByFollowerReplace(t *testing.T) {
	for _, name := range []string{"another primary", "another follower of the same primary"} {
		t.Run(name, func(t *testing.T) {
			rig, ctl, leader, broken := brokenFollowerRig(t)
			ctl.failDeploy = nil
			var target *postgres.Instance
			if name == "another primary" {
				leader = rig.addPrimary("shop-c")
			} else {
				env := ctl.releases[ctl.current[broken.App]].Env
				env[postgres.EnvAutoFailover] = ""
				rig.store.Refresh(postgres.InstanceFromEnv(broken.ID, broken.App, env))
			}
			target = rig.addFollower(leader, true)
			started, finish := rig.slowCopies(leader, broken, target)
			newWatchRig(t, rig)
			defer finish()
			select {
			case <-started:
			case <-time.After(5 * time.Second):
				t.Fatal("fixture: the broken follower is not replaced")
			}
			killPrimary(rig, leader)
			eventually(t, "the outage of "+leader.App+" was not handled while a follower was copied", func() bool {
				got, err := rig.store.Get(target.ID)
				return err == nil && got.Role == postgres.RolePrimary
			})
			if copies := ctl.newApps(); len(copies) != 1 {
				t.Fatalf("started %v, want one replacement", copies)
			}
			finish()
			eventually(t, "the replacement was not finished", func() bool { return rig.store.Known(broken.ID) == nil })
			nf := rig.store.Known(ctl.newApps()[0])
			want := broken.LeaderID
			if want == leader.ID {
				want = target.ID
			}
			if nf == nil || nf.LeaderID != want {
				t.Fatalf("the replacement is %+v, want a follower of %s", nf, want)
			}
		})
	}
}

// The old follower goes at the end of a replacement. A promote in the other API
// process would make it the primary before that.
func TestFollowerThatIsReplacedIsNotPromotedElsewhere(t *testing.T) {
	rig, ctl, leader, old := brokenFollowerRig(t)
	ctl.failDeploy = nil
	started, finish := rig.slowCopies(leader, old)
	defer finish()
	done := make(chan error, 1)
	go func() { done <- rig.h.recreateFollower(nil, old, leader) }()
	<-started
	other := rig.otherProcess()
	if _, err := other.promoteFollower(old.App, promoteOptions{}); !errors.Is(err, pluginkit.ErrLocked) {
		t.Errorf("promote during the replacement: %v", err)
	}
	if _, err := other.unfollowFollower(old.App); !errors.Is(err, pluginkit.ErrLocked) {
		t.Errorf("unfollow during the replacement: %v", err)
	}
	finish()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestReconcileStopsAfterLeaseLoss(t *testing.T) {
	t.Run("while a follower is copied", func(t *testing.T) {
		rig, ctl, leader, broken := brokenFollowerRig(t)
		ctl.failDeploy = nil
		started, finish := rig.slowCopies(leader, broken)
		w := newWatchRig(t, rig)
		defer finish()
		nf := <-started
		w.lose()
		finish()
		eventually(t, "the unused copy was left behind", func() bool {
			ctl.mu.Lock()
			defer ctl.mu.Unlock()
			return ctl.apps[nf] == nil
		})
		if row := ctl.resource("res-fol"); urlApp(row.Env) != broken.App {
			t.Fatalf("the resource was moved to %s after the lease was lost", urlApp(row.Env))
		}
		if ops := rig.opsWith("deploy "); len(ops) != 0 {
			t.Fatalf("deployed after the lease was lost: %v", ops)
		}
		if got, err := rig.store.Get(broken.ID); err != nil || !got.AutoFailover {
			t.Fatalf("the old follower: %+v %v", got, err)
		}
	})
	t.Run("while the apps are moved", func(t *testing.T) {
		rig, ctl, _, broken := brokenFollowerRig(t)
		ctl.failDeploy = nil
		var w *watchRig
		ready := make(chan struct{})
		moved := make(chan struct{})
		ctl.onDeploy = func(string) {
			<-ready
			w.lose()
			select {
			case <-moved:
			default:
				close(moved)
			}
		}
		w = newWatchRig(t, rig)
		close(ready)
		<-moved
		time.Sleep(200 * time.Millisecond)
		if ops := rig.opsWith("deploy "); len(ops) != 1 {
			t.Fatalf("deploys %v, want only the one that ran when the lease was lost", ops)
		}
		if len(ctl.deleted) != 0 {
			t.Fatalf("deleted %v after the lease was lost", ctl.deleted)
		}
		// The next holder finishes with the same replacement.
		ctl.onDeploy = nil
		h := newHandler(rig.store)
		rig.connect(h, "10.0.0.2:3000")
		h.client, h.imageID, h.availability, h.hostFits = rig.h.client, rig.h.imageID, rig.h.availability, rig.h.hostFits
		h.replaceBrokenFollowers()
		if len(ctl.created) != 1 || strings.Join(ctl.deleted, ",") != broken.App {
			t.Fatalf("created %v, deleted %v", ctl.created, ctl.deleted)
		}
	})
	t.Run("before a failover", func(t *testing.T) {
		rig, leader, fol := newPromoteRig(t, true)
		var w atomic.Pointer[watchRig]
		asked := make(chan struct{}, 16)
		next := runSQL
		runSQL = func(connURL, query string) (string, error) {
			if query == sqlReceiveReplay {
				if r := w.Load(); r != nil {
					r.lose()
				}
				asked <- struct{}{}
			}
			return next(connURL, query)
		}
		rig.h.sightings.Record(leader.App, pluginkit.Sighting{Position: "5000", At: time.Now()})
		killPrimary(rig, leader)
		w.Store(newWatchRig(t, rig))
		select {
		case <-asked:
		case <-time.After(5 * time.Second):
			t.Fatal("fixture: the follower was not considered")
		}
		time.Sleep(200 * time.Millisecond)
		if got, _ := rig.store.Get(fol.ID); got.Role != postgres.RoleFollower {
			t.Fatalf("promoted after the lease was lost: %s", got.Role)
		}
		if ops := append(rig.opsWith("scale "), rig.opsWith("release ")...); len(ops) != 0 {
			t.Fatalf("changed after the lease was lost: %v", ops)
		}
	})
}

// The API runs psql: a server that accepts the connection and does not answer
// must not hold the caller forever.
func TestRunSQLHasDeadline(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "psql"), []byte("#!/bin/sh\nexec sleep 60\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", dir+":"+os.Getenv("PATH"))
	shorten(t, &sqlTimeout)
	done := make(chan error, 1)
	go func() {
		_, err := runSQL("postgres://u:p@leader.postgresql-x.discoverd:5432/postgres", "SELECT 1")
		done <- err
	}()
	select {
	case err := <-done:
		if !errors.Is(err, context.DeadlineExceeded) { // Look counts it as a server that hangs
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("psql runs without a deadline")
	}
}

func TestControllerGETUsesTimeoutClient(t *testing.T) {
	hang := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// The controller sent the headers and stopped.
		w.WriteHeader(200)
		w.(http.Flusher).Flush()
		<-hang
	}))
	defer srv.Close()
	defer close(hang)
	t.Setenv("CONTROLLER_URL", srv.URL)
	shorten(t, &pluginkit.ControllerTimeout)
	done := make(chan error, 1)
	go func() {
		_, err := fetchPostgresAvailability()
		done <- err
	}()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("no error")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("it waits for the controller without a limit")
	}
}

func shorten(t *testing.T, d *time.Duration) {
	t.Helper()
	orig := *d
	t.Cleanup(func() { *d = orig })
	*d = 200 * time.Millisecond
}

func TestInstanceWorkIsBounded(t *testing.T) {
	var w instanceWork
	slots := make(workSlots, 2)
	var now, over atomic.Int32
	gate := make(chan struct{})
	for _, name := range []string{"a", "b", "c", "d", "e"} {
		if !w.start(context.Background(), slots, []string{name}, func(*workTask) {
			if now.Add(1) > 2 {
				over.Add(1)
			}
			<-gate
			now.Add(-1)
		}) {
			t.Fatalf("%s was not started", name)
		}
	}
	if w.start(context.Background(), slots, []string{"z", "c"}, func(*workTask) { t.Error("two tasks for one instance") }) {
		t.Fatal("started a second task for an instance whose first one waits for a slot")
	}
	eventually(t, "nothing runs", func() bool { return now.Load() == 2 })
	close(gate)
	w.wait()
	if over.Load() != 0 {
		t.Fatal("more than 2 tasks at once")
	}
	ran := false
	if !w.start(context.Background(), slots, []string{"z", "c"}, func(*workTask) { ran = true }) {
		t.Fatal("the instances are still taken")
	}
	w.wait()
	if !ran || len(slots) != 0 {
		t.Fatalf("ran %v, slots in use %d", ran, len(slots))
	}
}

// A task that waited for a slot must not start with a lease that is gone, and
// one that moves to long work must leave its slot to the checks.
func TestInstanceWorkStopsWithTheLease(t *testing.T) {
	var w instanceWork
	checks, copies := make(workSlots, 1), make(workSlots, 1)
	ctx, lose := context.WithCancel(context.Background())
	copying := make(chan struct{})
	var err error
	w.start(ctx, checks, []string{"a"}, func(t *workTask) {
		if t.moveTo(copies) == nil {
			close(copying)
			<-t.context().Done()
			err = t.mayChange()
		}
	})
	<-copying
	checked := make(chan struct{})
	w.start(ctx, checks, []string{"b"}, func(t *workTask) {
		close(checked)
		if t.moveTo(copies) == nil {
			copies <- struct{}{} // never: a has the only slot
		}
	})
	select {
	case <-checked:
	case <-time.After(5 * time.Second):
		t.Fatal("the copy keeps the slot of the checks")
	}
	lose()
	w.wait()
	if err != errLeaseLost || len(checks) != 0 || len(copies) != 0 {
		t.Fatalf("err %v, slots in use %d and %d", err, len(checks), len(copies))
	}
	w.start(ctx, checks, []string{"c"}, func(*workTask) { t.Error("ran without the lease") })
	w.wait()
}

// The lease must be followed while the controller hangs in a tick.
func TestLeaseIsReadDuringATick(t *testing.T) {
	rig, _, _ := newPromoteRig(t, true)
	noReaper(rig.h)
	gate, asked := make(chan struct{}), make(chan struct{}, 16)
	rig.h.availability = func() (string, error) {
		asked <- struct{}{}
		<-gate
		return "", errors.New("timeout")
	}
	leaders, ticks := make(chan *discoverd.Instance), make(chan time.Time)
	ended := make(chan struct{})
	go func() {
		defer close(ended)
		rig.h.watchFailoverLease("me", leaders, ticks)
	}()
	send := func(what string, addr string) {
		t.Helper()
		select {
		case leaders <- &discoverd.Instance{Addr: addr}:
		case <-time.After(5 * time.Second):
			t.Fatalf("%s is not read", what)
		}
	}
	send("the lease", "me")
	ticks <- time.Now()
	<-asked
	send("the loss of the lease", "other")
	send("the lease that came back", "me")
	select {
	case ticks <- time.Now():
	case <-time.After(5 * time.Second):
		t.Fatal("a tick waits for the one before")
	}
	leaders <- nil // the second tick was handled
	close(gate)
	waitForWork(rig.h)
	if len(asked) != 0 {
		t.Fatal("two ticks ran together")
	}
	close(leaders)
	<-ended
}

// A process that is not the lease holder, or no longer, starts nothing.
func TestLostLeaseEndsTheTerm(t *testing.T) {
	rig, _, _ := newPromoteRig(t, true)
	noReaper(rig.h)
	acted := make(chan struct{}, 16)
	rig.h.availability = func() (string, error) {
		acted <- struct{}{}
		return postgres.AvailabilityManual, nil
	}
	leaders, ticks := make(chan *discoverd.Instance), make(chan time.Time)
	go rig.h.watchFailoverLease("me", leaders, ticks)
	defer close(leaders)
	leaders <- &discoverd.Instance{Addr: "other"}
	ticks <- time.Now()
	leaders <- nil // the tick was handled
	waitForWork(rig.h)
	if len(acted) != 0 {
		t.Fatal("acted without the lease")
	}
	leaders <- &discoverd.Instance{Addr: "me"}
	ticks <- time.Now()
	leaders <- nil
	waitForWork(rig.h)
	if len(acted) != 1 {
		t.Fatalf("the lease holder acted %d times", len(acted))
	}
}

// A copy that is still running is in no resource. The reaper keeps only one
// such follower per primary, so it must not run meanwhile.
func TestReaperWaitsForCopies(t *testing.T) {
	rig, _, fol := newPromoteRig(t, false)
	rig.ctl.listApps = true
	rig.ctl.resources = []*ct.Resource{{ID: "other", ExternalID: "other"}}
	rig.store.Forget(fol.ID) // no other work for it
	deleted := func() int {
		rig.h.startFailoverWork(newFailoverTerm(), nil)
		waitForWork(rig.h)
		return len(rig.opsWith("delete "))
	}
	rig.h.copies <- struct{}{}
	if n := deleted(); n != 0 {
		t.Fatalf("deleted %d apps while a follower is copied", n)
	}
	<-rig.h.copies
	if deleted(); len(rig.opsWith("delete ")) == 0 {
		t.Fatalf("fixture: the reaper does not delete %s", fol.App)
	}
}

func TestReaperStopsAfterLeaseLoss(t *testing.T) {
	rig, leader, fol := newPromoteRig(t, false)
	rig.ctl.listApps = true
	rig.ctl.resources = []*ct.Resource{{ID: "other", ExternalID: "other"}}
	rig.addFollower(leader, false)
	rig.addFollower(leader, false)
	for _, inst := range rig.store.All() {
		rig.store.Forget(inst.ID)
	}
	term := newFailoverTerm()
	rig.ctl.onDeleteApp = func(string) { term.end() }
	rig.h.startFailoverWork(term, nil)
	waitForWork(rig.h)
	if ops := rig.opsWith("delete "); len(ops) != 1 {
		t.Fatalf("%v, want only the deletion that ran when the lease was lost (%s)", ops, fol.App)
	}
}

// While an upgrade copies the replacement of a follower, that follower stays
// what a failover promotes, also in the process that upgrades.
func TestAnUpgradeDoesNotHoldUpAFailover(t *testing.T) {
	for _, upgrades := range []bool{true, false} {
		rig, two, leader, fol, nf, finish := upgradeAtReplacement(t, true)
		if !upgrades {
			rig.h = two
		}
		rig.h.sampleFailoverPrimaries()
		newWatchRig(t, rig)
		killPrimary(rig, leader)
		role := func(app string) string {
			rel, err := rig.ctl.GetAppRelease(app)
			if err != nil {
				return "" // The copy has none yet.
			}
			return rel.Env["FLYNN_POSTGRES_ROLE"]
		}
		for end := time.Now().Add(5 * time.Second); role(fol.App) != "primary" && time.Now().Before(end); time.Sleep(10 * time.Millisecond) {
		}
		if role(fol.App) != "primary" || role(nf) == "primary" {
			t.Errorf("the upgrading process has the lease %v: the follower is a %s and its unfinished copy a %s", upgrades, role(fol.App), role(nf))
		}
		finish()
	}
}
