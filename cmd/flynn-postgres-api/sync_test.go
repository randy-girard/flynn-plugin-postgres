package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/randy-girard/flynn-plugin-postgres"
	"github.com/randy-girard/flynn-plugin-postgres/internal/fakerecords"
	controller "github.com/randy-girard/flynn/controller/client"
	ct "github.com/randy-girard/flynn/controller/types"
	"github.com/randy-girard/flynn/pkg/pluginkit"
	"github.com/randy-girard/flynn/pkg/pluginkit/pluginkittest"
)

// syncJobs is what the job of each instance does about synchronous replication
// (cmd/flynn-postgres/sync.go).
type syncJobs struct {
	r  *promoteRig
	mu sync.Mutex
	// names is the setting on the volume of each app. old are on an image from before the option.
	names map[string]string
	old   map[string]bool
	// deaf are the followers that do not confirm anything, and stuck the jobs that do nothing.
	deaf, stuck map[string]bool
}

func (s *syncJobs) start(app string, rel *ct.Release, was postgres.InstanceRecord, rec *postgres.InstanceRecord) {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.old[app] {
		return
	}
	names, there := s.names[app]
	if !there { // Its volume is a copy of the one of its primary.
		names = s.names[rel.Env["FLYNN_POSTGRES_LEADER"]]
	}
	names, state := postgres.SyncAtStart(was, rec.Role, names, time.Now())
	s.names[app] = names
	rec.Sync, rec.SyncState = was.Sync, &state
	rec.CountsNames, rec.Named = true, rec.Role == "follower"
}

// step is one check of the job of app.
func (s *syncJobs) step(app string) {
	// After an upgrade another app has the name.
	s.r.ctl.mu.Lock()
	app = s.r.ctl.key(app)
	s.r.ctl.mu.Unlock()
	id := s.r.ctl.runningRelease(app)
	if id == "" || !s.r.look(app).up {
		return
	}
	s.r.ctl.mu.Lock()
	service := s.r.ctl.releases[id].Processes[postgres.ProcessName].Service
	s.r.ctl.mu.Unlock()
	rec, index, err := s.r.records.Get(service)
	if err != nil || rec.Release != id {
		return
	}
	confirms := false
	if rec.Sync != nil && rec.Sync.Standby != "" {
		fol := s.r.ctl.serving(rec.Sync.Standby)
		confirms = fol != "" && s.r.look(fol).up && s.r.receives(fol)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.old[app] || s.stuck[app] {
		return
	}
	state := postgres.SyncState{On: s.names[app] != ""}
	if rec.SyncState != nil {
		state = *rec.SyncState
	}
	order := rec.Sync
	if order == nil {
		order = &postgres.SyncOrder{On: s.names[app] != "", Standby: state.Standby, Of: state.Of}
	}
	now := time.Now()
	switch {
	case !order.On:
		s.names[app], state = "", postgres.SyncState{}
	case rec.Role == "follower":
		s.names[app], state = postgres.NoStandby, postgres.SyncState{On: true}
	case order.Standby == "":
		s.names[app] = postgres.NoStandby
		state = postgres.SyncState{On: true, Waits: firstTime(state.Waits, now)}
	case confirms && !s.deaf[order.Standby]:
		s.names[app] = order.Standby
		state = postgres.SyncState{On: true, Standby: order.Standby, Of: order.Of}
	default:
		if state.Standby != order.Standby || state.Of != order.Of {
			state.Standby, state.Of = "", ""
		}
		s.names[app], state.Waits = order.Standby, firstTime(state.Waits, now)
	}
	if rec.SyncState == nil || !rec.SyncState.Equal(state) {
		rec.SyncState = &state
		_ = s.r.records.Put(service, rec, index)
	}
}

func firstTime(a *time.Time, b time.Time) *time.Time {
	if a != nil {
		return a
	}
	return &b
}

// newSyncRig is newPromoteRig with jobs that have the option, on two hosts.
func newSyncRig(t *testing.T) (*promoteRig, *postgres.Instance, *postgres.Instance) {
	t.Helper()
	rig, leader, fol := newPromoteRig(t, true)
	return withSync(rig), leader, fol
}

func withSync(rig *promoteRig) *promoteRig {
	t := rig.t
	rig.ctl.listApps = true
	rig.syncs = &syncJobs{r: rig, names: map[string]string{}, old: map[string]bool{}, deaf: map[string]bool{}, stuck: map[string]bool{}}
	rig.ctl.mu.Lock()
	running := map[string]*ct.Release{}
	for app, id := range rig.ctl.current {
		if postgres.IsolatedInstanceApp(app) {
			running[app] = rig.ctl.releases[id]
		}
	}
	rig.ctl.mu.Unlock()
	for app, rel := range running {
		if inst := rig.store.Known(app); inst != nil { // what loadLivePostgres needs
			rel.Env["FLYNN_POSTGRES_USER"], rel.Env["FLYNN_POSTGRES_PASSWORD"], rel.Env["FLYNN_POSTGRES_ID"] = inst.AppUser, inst.AppPassword, inst.ID
		}
		rig.change(app, func(rec *postgres.InstanceRecord) { rig.syncs.start(app, rel, *rec, rec) })
	}
	confirm, copied, change, older := syncConfirmWait, syncCopyWait, syncChangeWait, olderImageAfter
	syncConfirmWait, syncCopyWait, syncChangeWait, olderImageAfter = 300*time.Millisecond, 300*time.Millisecond, 100*time.Millisecond, 300*time.Millisecond
	done, ended := make(chan struct{}), make(chan struct{})
	t.Cleanup(func() {
		close(done)
		<-ended
		syncConfirmWait, syncCopyWait, syncChangeWait, olderImageAfter = confirm, copied, change, older
	})
	go func() {
		defer close(ended)
		for {
			rig.mu.Lock()
			var apps []string
			for app := range rig.nodes {
				apps = append(apps, app)
			}
			rig.mu.Unlock()
			for _, app := range apps {
				rig.syncs.step(app)
			}
			select {
			case <-done:
				return
			case <-time.After(time.Millisecond):
			}
		}
	}()
	list := rig.h.jobs
	if list == nil {
		list = rig.ctl.JobList
	}
	rig.h.jobs = func(app string) ([]*ct.Job, error) {
		jobs, err := list(app)
		for _, j := range jobs {
			if pluginkit.JobRuns(j) {
				j.HostID = "host-of-" + app
			}
		}
		return jobs, err
	}
	return rig
}

func (r *promoteRig) recordOf(app string) postgres.InstanceRecord {
	r.t.Helper()
	rec, _, err := r.records.Get(app)
	if err != nil {
		r.t.Fatal(err)
	}
	return rec
}

func (r *promoteRig) setSync(app, state string) *httptest.ResponseRecorder {
	return r.post("/databases/"+app+"/sync", `{"state":"`+state+`"}`)
}

func (r *promoteRig) mustSync(app, state string) string {
	r.t.Helper()
	rec := r.setSync(app, state)
	if rec.Code != http.StatusOK {
		r.t.Fatalf("pg:sync %s %s: %d %s", app, state, rec.Code, rec.Body)
	}
	return rec.Body.String()
}

// syncTick is what the lease holder does in a tick.
func (r *promoteRig) syncTick() {
	r.h.adoptFailoverTargets(r.ctl)
	system, _ := r.h.systemReplicas()
	r.h.tendSync(listedApps(r.h), system)
}

func (r *promoteRig) wantSync(what, app, standby string) {
	r.t.Helper()
	want := "off"
	if standby != "" {
		want = "on " + standby
	}
	got := ""
	for end := time.Now().Add(3 * time.Second); time.Now().Before(end); time.Sleep(5 * time.Millisecond) {
		rec := r.recordOf(app)
		got = "off"
		if s := rec.SyncState; s == nil {
			got = "none"
		} else if s.On && s.Waits != nil {
			got = "on waits"
		} else if s.On {
			got = "on " + s.Standby
		}
		if got == want {
			return
		}
		r.syncTick()
	}
	r.t.Fatalf("%s: synchronous replication of %s is %s, want %s: %+v", what, app, got, want, r.recordOf(app).Sync)
}

func (r *promoteRig) syncInfo(app string) string {
	r.t.Helper()
	api := httptest.NewServer(r.h)
	defer api.Close()
	r.t.Setenv("POSTGRES_PLUGIN_URL", api.URL)
	out := pluginkittest.Stdout(r.t, func() error { return runInfoTask(app) })
	for _, line := range strings.Split(out, "\n") {
		if text, ok := strings.CutPrefix(line, "synchronous\t"); ok {
			return text
		}
	}
	return ""
}

func TestSyncGoesOnAndOff(t *testing.T) {
	rig, leader, fol := newSyncRig(t)
	if got := rig.syncInfo(leader.App); got != "off" {
		t.Errorf("pg:info says %q", got)
	}
	if said := rig.mustSync(leader.App, "on"); !strings.Contains(said, "each commit waits for "+fol.App) {
		t.Errorf("on said %s", said)
	}
	rec := rig.recordOf(leader.App)
	if rec.Sync == nil || *rec.Sync != (postgres.SyncOrder{On: true, Standby: fol.App, Of: rig.recordOf(fol.App).Release}) || !rig.recordOf(fol.App).SyncState.On {
		t.Fatalf("primary %+v %+v, follower %+v", rec.Sync, rec.SyncState, rig.recordOf(fol.App).SyncState)
	}
	if got := rig.syncInfo(leader.App); got != "on: each commit waits for "+fol.App {
		t.Errorf("pg:info says %q", got)
	}
	if said := rig.mustSync(leader.App, ""); !strings.Contains(said, "each commit waits for "+fol.App) {
		t.Errorf("without a state it said %s", said)
	}
	rig.mustSync(leader.App, "on")

	rig.set(fol.App, func(n *pgNode) { n.up = false })
	eventually(t, "nobody says that writes wait", func() bool { return rig.recordOf(leader.App).SyncState.Waits != nil })
	since := rig.recordOf(leader.App).SyncState.Waits.UTC().Format("2006-01-02 15:04:05 MST")
	if got := rig.syncInfo(leader.App); got != "on: WRITES WAIT since "+since+", because "+fol.App+" does not confirm them. pg:sync "+leader.App+" off ends that at once" {
		t.Errorf("pg:info says %q", got)
	}
	rig.mustSync(leader.App, "on") // Once more: it must not go off, because its follower is gone.
	if state := rig.recordOf(leader.App).SyncState; !state.On || state.Waits == nil {
		t.Errorf("after the second on: %+v", state)
	}
	rig.mustSync(leader.App, "off")
	if state := rig.recordOf(leader.App).SyncState; !state.Equal(postgres.SyncState{}) {
		t.Errorf("after off: %+v", state)
	}
	rig.set(fol.App, func(n *pgNode) { n.up = true })
	eventually(t, "the follower keeps the setting", func() bool { return !rig.recordOf(fol.App).SyncState.On })
	rig.wantSync("off stays", leader.App, "")
}

func TestSyncTask(t *testing.T) {
	rig, leader, fol := newSyncRig(t)
	api := httptest.NewServer(rig.h)
	defer api.Close()
	t.Setenv("POSTGRES_PLUGIN_URL", api.URL)
	for _, c := range []struct{ state, want string }{
		{"on", "on: each commit waits for " + fol.App}, {"", "on: each commit waits for " + fol.App}, {"off", "off"},
	} {
		args := []string{"sync", leader.App}
		if c.state != "" {
			args = append(args, c.state)
		}
		if got := pluginkittest.Stdout(t, func() error { return runPluginTask(args) }); got != "app\t"+leader.App+"\nsynchronous\t"+c.want+"\n" {
			t.Errorf("sync %s prints %q", c.state, got)
		}
	}
	if err := runPluginTask([]string{"sync", leader.App, "maybe"}); err == nil || !strings.Contains(err.Error(), "on or off") {
		t.Errorf("%v", err)
	}
	if err := runPluginTask([]string{"sync"}); err == nil || !strings.Contains(err.Error(), "usage") {
		t.Errorf("%v", err)
	}
}

func TestSyncNeedsAFollowerThatAFailoverPromotes(t *testing.T) {
	type rigged struct {
		*promoteRig
		leader, fol *postgres.Instance
	}
	for name, tc := range map[string]struct {
		change func(r rigged)
		app    func(r rigged) string
		state  string
		want   string
	}{
		"it is a follower":     {app: func(r rigged) string { return r.fol.App }, want: "is a follower"},
		"an unknown state":     {state: "maybe", want: "on or off"},
		"no failover follower": {change: func(r rigged) { r.store.Forget(r.fol.ID); _, _ = r.ctl.DeleteApp(r.fol.App) }, want: "--auto-failover"},
		"an image from before it": {change: func(r rigged) {
			r.syncs.old[r.leader.App] = true
			r.change(r.leader.App, func(rec *postgres.InstanceRecord) { rec.SyncState = nil })
		}, want: "pg:maintenance"},
		"the follower's image is from before it": {change: func(r rigged) {
			r.syncs.old[r.fol.App] = true
			r.change(r.fol.App, func(rec *postgres.InstanceRecord) { rec.SyncState = nil })
		}, want: "pg:maintenance"},
		"both on one host": {change: func(r rigged) {
			r.h.jobs = func(app string) ([]*ct.Job, error) {
				jobs, err := r.ctl.JobList(app)
				for _, j := range jobs {
					j.HostID = "host-1"
				}
				return jobs, err
			}
		}, want: "host-1"},
		"the follower does not run": {change: func(r rigged) {
			jobs := r.h.jobs
			r.h.jobs = func(app string) ([]*ct.Job, error) {
				if app == r.fol.App {
					return nil, nil
				}
				return jobs(app)
			}
		}, want: "do not both run"},
		"the job of the follower does nothing": {change: func(r rigged) { r.syncs.stuck[r.fol.App] = true }, want: "did not take the setting"},
		"the follower is not open": {change: func(r rigged) {
			r.change(r.fol.App, func(rec *postgres.InstanceRecord) { rec.Open = false })
		}, want: "did not take the setting"},
		"the last off is not done yet": {change: func(r rigged) {
			r.syncs.stuck[r.leader.App] = true
			r.change(r.leader.App, func(rec *postgres.InstanceRecord) {
				rec.Sync, rec.SyncState = &postgres.SyncOrder{}, &postgres.SyncState{On: true}
			})
		}, want: "did not confirm a commit"},
		"the follower is not connected": {change: func(r rigged) { r.set(r.fol.App, func(n *pgNode) { n.severed = true }) }, want: "has not caught up"},
		"the follower is far behind":    {change: func(r rigged) { r.set(r.leader.App, func(n *pgNode) { n.wal = 1 << 40 }) }, want: "has not caught up"},
		"the follower has no name":      {change: func(r rigged) { r.change(r.fol.App, func(rec *postgres.InstanceRecord) { rec.Named = false }) }, want: "name"},
		"the follower confirms nothing": {change: func(r rigged) { r.syncs.deaf[r.fol.App] = true }, want: "is off again"},
		"somebody promotes it":          {change: func(r rigged) { _, _, _ = r.otherProcess().claim(r.leader.App) }, want: "already running"},
	} {
		t.Run(name, func(t *testing.T) {
			rig, leader, fol := newSyncRig(t)
			readBasebackupActive = func(string) (bool, bool) { return false, true }
			t.Cleanup(func() { readBasebackupActive = basebackupActive })
			r := rigged{rig, leader, fol}
			if tc.change != nil {
				rig.syncs.mu.Lock()
				tc.change(r)
				rig.syncs.mu.Unlock()
			}
			app, state := leader.App, tc.state
			if tc.app != nil {
				app = tc.app(r)
			}
			if state == "" {
				state = "on"
			}
			rec := rig.setSync(app, state)
			if rec.Code == http.StatusOK || !strings.Contains(rec.Body.String(), tc.want) {
				t.Errorf("%d %s, want %q", rec.Code, rec.Body, tc.want)
			}
			if name == "somebody promotes it" {
				return
			}
			rig.syncs.mu.Lock()
			clear(rig.syncs.stuck)
			rig.syncs.mu.Unlock()
			eventually(t, "it is not off again", func() bool {
				p, f := rig.recordOf(leader.App), rig.recordOf(fol.App)
				rig.syncTick()
				return (p.SyncState == nil || !p.SyncState.On && (p.Sync == nil || !p.Sync.On)) && (f.SyncState == nil || !f.SyncState.On)
			})
		})
	}
}

// A process that dies leaves its order half done. The next one finishes or undoes that, and the
// primary and its follower agree in the end.
func TestSyncAfterAProcessThatDied(t *testing.T) {
	for _, state := range []string{"on", "off"} {
		for at := 1; ; at++ {
			rig, leader, fol := newSyncRig(t)
			readBasebackupActive = func(string) (bool, bool) { return false, true }
			t.Cleanup(func() { readBasebackupActive = basebackupActive })
			if state == "off" {
				rig.mustSync(leader.App, "on")
			}
			dying := &dyingRecords{InstanceRecords: rig.records, left: at}
			rig.h.records = dying
			_ = rig.setSync(leader.App, state)
			if !dying.dead() {
				if at < 3 {
					t.Fatalf("%s needs only %d writes", state, at-1)
				}
				break
			}
			what := fmt.Sprintf("%s, dead at write %d", state, at)
			rig.h = rig.otherProcess()
			rig.h.jobs = func(app string) ([]*ct.Job, error) { return rig.ctl.JobList(app) }
			// The lock of the dead process ends by itself.
			time.Sleep(250 * time.Millisecond)
			t.Cleanup(func() {
				if t.Failed() {
					p, f := rig.recordOf(leader.App), rig.recordOf(fol.App)
					t.Logf("primary %+v %+v, follower %+v %+v", p.Sync, p.SyncState, f.Sync, f.SyncState)
				}
			})
			eventually(t, what+": the two do not agree", func() bool {
				rig.syncTick()
				p, f := rig.recordOf(leader.App), rig.recordOf(fol.App)
				return p.SyncState.On == f.SyncState.On && (p.Sync == nil || p.Sync.On == p.SyncState.On) && p.SyncState.Waits == nil
			})
			rig.mustSync(leader.App, "off")
			rig.wantSync(what+", then off", leader.App, "")
		}
	}
}

// dyingRecords are those of a process that dies at one of its writes.
type dyingRecords struct {
	postgres.InstanceRecords
	mu   sync.Mutex
	left int
}

func (d *dyingRecords) dead() bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.left <= 0
}

func (d *dyingRecords) Get(service string) (postgres.InstanceRecord, uint64, error) {
	if d.dead() {
		return postgres.InstanceRecord{}, 0, errors.New("this process is dead")
	}
	return d.InstanceRecords.Get(service)
}

func (d *dyingRecords) Put(service string, rec postgres.InstanceRecord, index uint64) error {
	d.mu.Lock()
	d.left--
	dead := d.left <= 0
	d.mu.Unlock()
	if dead {
		return errors.New("this process is dead")
	}
	return d.InstanceRecords.Put(service, rec, index)
}

// An API from before the option writes the record without it.
func TestSyncStaysWhenAnOlderAPIWrites(t *testing.T) {
	rig, leader, fol := newSyncRig(t)
	rig.mustSync(leader.App, "on")
	rig.change(leader.App, func(rec *postgres.InstanceRecord) { rec.Sync, rec.SyncState = nil, nil })
	rig.change(fol.App, func(rec *postgres.InstanceRecord) { rec.Sync, rec.SyncState = nil, nil })
	eventually(t, "the job does not say it again", func() bool { s := rig.recordOf(leader.App).SyncState; return s != nil && s.On })
	rig.syncTick()
	rig.wantSync("after an older API", leader.App, fol.App)
	if order := rig.recordOf(leader.App).Sync; order == nil || !order.On {
		t.Errorf("order %+v", order)
	}
}

// Only the follower that is known to have every confirmed commit may be promoted by itself.
func TestFailoverOnlyToTheFollowerThatHasEveryCommit(t *testing.T) {
	for _, complete := range []bool{true, false} {
		t.Run(fmt.Sprint(complete), func(t *testing.T) {
			o := newOutage(t)
			withSync(o.promoteRig)
			o.mustSync(o.leader.App, "on")
			// The watch repairs what an older API or a dead process left.
			o.change(o.fol.App, func(rec *postgres.InstanceRecord) { rec.Sync = &postgres.SyncOrder{} })
			o.ticks(o.h, true, 3*autoFailoverTick)
			eventually(t, "the watch does not repair the follower", func() bool { s := o.recordOf(o.fol.App); return s.Sync.On && s.SyncState.On })
			if !complete {
				o.syncs.mu.Lock()
				o.syncs.deaf[o.fol.App] = true
				o.syncs.mu.Unlock()
				o.change(o.fol.App, func(rec *postgres.InstanceRecord) { rec.Release = "another" })
			}
			logged := o.logged(o.h)
			o.kill()
			o.ticks(o.h, true, 3*autoFailoverGrace)
			if o.promoted() != complete {
				t.Fatalf("promoted %v; ops %v", o.promoted(), o.ops)
			}
			if !complete {
				if logged("synchronous replication") == 0 {
					t.Error("nobody says why")
				}
				return
			}
			if lost := o.infoOf(o.h, o.fol.App); len(lost) != 0 {
				t.Errorf("pg:info says that writes can be lost: %v", lost)
			}
			rec := o.recordOf(o.fol.App)
			if rec.SyncState == nil || !rec.SyncState.On {
				t.Errorf("the new primary does not wait: %+v", rec.SyncState)
			}
		})
	}
}

// After a failover writes wait until the new follower is there.
func TestANewFollowerConfirmsAfterAPromote(t *testing.T) {
	rig, leader, fol := newSyncRig(t)
	rig.mustSync(leader.App, "on")
	if rec := rig.post("/databases/"+fol.ID+"/promote", "{}"); rec.Code != 200 {
		t.Fatalf("promote %d %s", rec.Code, rec.Body)
	}
	eventually(t, "the new primary does not wait", func() bool {
		s := rig.recordOf(fol.App).SyncState
		return s != nil && s.On && s.Waits != nil && s.Standby == ""
	})
	if got := rig.syncInfo(fol.App); !strings.Contains(got, "WRITES WAIT since ") || !strings.Contains(got, "it has no follower") {
		t.Errorf("pg:info says %q", got)
	}
	next := rig.addFollower(rig.store.Known(fol.ID), true)
	rig.wantSync("with a new follower", fol.App, next.App)
}

// README.md tells what an upgrade costs: writes do not wait for the new copies. Both modes copy the
// volume, so the followers of before go on with the new primary, and confirm.
func TestSyncStaysThroughAnUpgrade(t *testing.T) {
	for _, mode := range []postgres.ReplicationMode{postgres.ModeStreaming, postgres.ModeLogical} {
		t.Run(string(mode), func(t *testing.T) { syncThroughAnUpgrade(t, mode) })
	}
}

func syncThroughAnUpgrade(t *testing.T, mode postgres.ReplicationMode) {
	rig, leader := upgradeRig(t)
	fol := rig.addFollower(leader, true)
	withSync(rig)
	rig.mustSync(leader.App, "on")
	opts := rig.h.upgradeOptions(mode, "")
	// The followers of before confirm the commits until each has its new copy.
	replaceable, asked := opts.Replaceable, false
	name := leader.App
	opts.Replaceable = func(old, primary *postgres.Instance) error {
		asked = true
		rig.wantSync("before the follower is replaced", name, fol.App)
		return replaceable(old, primary)
	}
	if _, _, err := rig.runUpgrade(leader, opts); err != nil {
		t.Fatal(err)
	}
	if !asked {
		t.Fatal("fixture: no follower was replaced")
	}
	rig.wantSync("after the upgrade", name, fol.App)
	// The one that has the name now has other data than the one before.
	t.Cleanup(func() {
		if t.Failed() {
			p, f := rig.recordOf(name), rig.recordOf(fol.App)
			t.Logf("primary %+v %+v, follower %+v %+v %+v; known %+v", p.Sync, p.SyncState, f, f.Sync, f.SyncState, rig.store.Known(fol.App))
		}
	})
	eventually(t, "the primary trusts the follower from before", func() bool {
		rig.syncTick()
		s := rig.recordOf(name).SyncState
		return s.Standby == fol.App && s.Of == rig.recordOf(fol.App).Release
	})
}

func TestUnfollowWithSync(t *testing.T) {
	rig, leader, fol := newSyncRig(t)
	plain := rig.addFollower(leader, false)
	rig.mustSync(leader.App, "on")
	eventually(t, "the other follower does not know the setting", func() bool { rig.syncTick(); return rig.recordOf(plain.App).SyncState.On })
	if rec := rig.post("/databases/"+fol.ID+"/unfollow", "{}"); rec.Code == 200 || !strings.Contains(rec.Body.String(), "pg:sync "+leader.App+" off") {
		t.Errorf("unfollow of the follower that confirms: %d %s", rec.Code, rec.Body)
	}
	if rec := rig.post("/databases/"+plain.ID+"/unfollow", "{}"); rec.Code != 200 {
		t.Fatalf("unfollow of the other one: %d %s", rec.Code, rec.Body)
	}
	rig.syncTick()
	if s := rig.recordOf(plain.App).SyncState; s == nil || s.On {
		t.Errorf("writes of the copy wait for nobody: %+v", s)
	}
	rig.wantSync("the primary", leader.App, fol.App)
	rig.mustSync(leader.App, "off")
	if rec := rig.post("/databases/"+fol.ID+"/unfollow", "{}"); rec.Code != 200 {
		t.Errorf("unfollow after off: %d %s", rec.Code, rec.Body)
	}
}

// What a user gets an OK for is on the follower too, and nothing waits for ever.
func TestChangesOfAUserWithSync(t *testing.T) {
	rig, leader, fol := newSyncRig(t)
	rig.mustSync(leader.App, "on")
	inner := runSQL
	confirmed := "1"
	var asked []string
	runSQL = func(connURL, query string) (string, error) {
		if strings.Contains(query, "pg_stat_replication") && strings.Contains(query, "flush_lsn") {
			asked = append(asked, query)
			return confirmed, nil
		}
		if query == sqlFlushed {
			return "0/5000", nil
		}
		return inner(connURL, query)
	}
	user := func() error {
		_, err := rig.h.store.Get(leader.ID)
		return errors.Join(err, rig.h.createUserOnInstance(leader.ID, fmt.Sprintf("u%d", len(asked)), "secretsecret", ""))
	}
	if err := user(); err != nil {
		t.Fatal(err)
	}
	if len(asked) == 0 || !strings.Contains(asked[0], fol.App) || !strings.Contains(asked[0], "0/5000") {
		t.Errorf("asked %q", asked)
	}
	confirmed = "0"
	if err := user(); err == nil || !strings.Contains(err.Error(), "has not confirmed") {
		t.Errorf("not confirmed: %v", err)
	}
	rig.set(fol.App, func(n *pgNode) { n.up = false })
	eventually(t, "nobody says that writes wait", func() bool { return rig.recordOf(leader.App).SyncState.Waits != nil })
	rig.clearOps()
	if err := user(); err == nil || !strings.Contains(err.Error(), "writes wait") || len(rig.opsWith("sql "+leader.App+" other")) != 0 {
		t.Errorf("while writes wait: %v, %v", err, rig.ops)
	}
	if err := rig.h.createLogicalDatabase(leader.ID, "another"); err == nil || !strings.Contains(err.Error(), "writes wait") {
		t.Errorf("a database while writes wait: %v", err)
	}
	rig.mustSync(leader.App, "off")
	asked = nil
	if err := rig.h.createLogicalDatabase(leader.ID, "another"); err != nil || len(asked) != 0 {
		t.Errorf("off: %v, asked %q", err, asked)
	}
}

// A restore would hang, with a half restored database.
func TestNoRestoreWhileWritesWait(t *testing.T) {
	h := dashFileHandler(t).(*handler)
	inst := h.store.All()[0]
	h.appReleaseEnv = func(name string) map[string]string {
		return map[string]string{"FLYNN_POSTGRES": name, "POSTGRES_USER": "u", "POSTGRES_PASSWORD": "secret", "POSTGRES_DB": "d"}
	}
	h.backupResources = func() ([]*ct.Resource, error) {
		return []*ct.Resource{{ID: "res-1", ExternalID: "/databases/" + inst.ID, Env: map[string]string{"FLYNN_POSTGRES": inst.App}}}, nil
	}
	orig := runRestore
	defer func() { runRestore = orig }()
	runRestore = func(context.Context, string, io.Reader) error { t.Error("it ran"); return nil }
	h.records = &fakerecords.Records{}
	now := time.Now()
	if err := h.records.Put(inst.App, postgres.InstanceRecord{Role: "primary", SyncState: &postgres.SyncState{On: true, Waits: &now}}, 0); err != nil {
		t.Fatal(err)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, dashFileRequest(context.Background(), "/dashboard/api/restore", "PGDMP"))
	if rec.Code == 200 || !strings.Contains(rec.Body.String(), "writes wait") {
		t.Errorf("a file: %d %s", rec.Code, rec.Body)
	}
	if err := (liveBackups{h}).Restore("res-1", "20261227T080000Z"); err == nil || !strings.Contains(err.Error(), "writes wait") {
		t.Errorf("a backup: %v", err)
	}
}

// A user who gave the waiting up gets a failover by the rules of before.
func TestFailoverWhenThePrimaryDiedBeforeItWasOff(t *testing.T) {
	o := newOutage(t)
	withSync(o.promoteRig)
	o.mustSync(o.leader.App, "on")
	o.ticks(o.h, true, 3*autoFailoverTick)
	o.syncs.mu.Lock()
	o.syncs.old[o.leader.App] = true // It does nothing more.
	o.syncs.mu.Unlock()
	now := time.Now()
	o.change(o.leader.App, func(rec *postgres.InstanceRecord) { rec.SyncState = &postgres.SyncState{On: true, Waits: &now} })
	o.kill()
	if rec := o.setSync(o.leader.App, "off"); rec.Code == 200 || !strings.Contains(rec.Body.String(), "has not turned") {
		t.Errorf("off: %d %s", rec.Code, rec.Body)
	}
	o.ticks(o.h, true, 3*autoFailoverGrace)
	if !o.promoted() {
		t.Fatalf("not promoted; ops %v", o.ops)
	}
	eventually(t, "the new primary waits", func() bool {
		s := o.recordOf(o.fol.App).SyncState
		return s != nil && !s.On
	})
}

// A follower that no failover promotes does not matter.
func TestSyncWithAPlainFollowerOnAnOlderImage(t *testing.T) {
	rig, leader, _ := newSyncRig(t)
	plain := rig.addFollower(leader, false)
	rig.syncs.mu.Lock()
	rig.syncs.old[plain.App] = true
	rig.syncs.mu.Unlock()
	rig.change(plain.App, func(rec *postgres.InstanceRecord) { rec.SyncState = nil })
	rig.mustSync(leader.App, "on")
	rig.syncTick()
	if rec := rig.recordOf(plain.App); rec.Sync != nil {
		t.Errorf("it got the order %+v", rec.Sync)
	}
}

func TestPromoteOfAFollowerThatCannotKeepTheOption(t *testing.T) {
	for _, down := range []bool{false, true} {
		t.Run(fmt.Sprintf("down=%v", down), func(t *testing.T) {
			rig, leader, _ := newSyncRig(t)
			plain := rig.addFollower(leader, false)
			rig.syncs.mu.Lock()
			rig.syncs.old[plain.App] = true
			rig.syncs.mu.Unlock()
			rig.change(plain.App, func(rec *postgres.InstanceRecord) { rec.SyncState = nil })
			rig.mustSync(leader.App, "on")
			if down {
				rig.set(leader.App, func(n *pgNode) { n.up = false })
			}
			before := rig.ctl.runningRelease(leader.App)
			rec := rig.post("/databases/"+plain.App+"/promote", `{}`)
			if rec.Code == http.StatusOK || !down && (!strings.Contains(rec.Body.String(), "Run pg:maintenance first") || !strings.Contains(rec.Body.String(), "--force")) {
				t.Fatalf("promote: %d %s", rec.Code, rec.Body)
			}
			if now := rig.ctl.runningRelease(leader.App); now != before {
				t.Errorf("the refused promote changed %s to %s", before, now)
			}

			rec = rig.post("/databases/"+plain.App+"/promote", `{"force":true}`)
			if rec.Code != http.StatusOK {
				t.Fatalf("with --force: %d %s", rec.Code, rec.Body)
			}
			var res postgres.PromoteResult
			if err := json.Unmarshal(rec.Body.Bytes(), &res); err != nil {
				t.Fatal(err)
			}
			if want := "Synchronous replication is off on " + plain.App + ", because its image is from before synchronous replication. Run pg:maintenance, and then pg:sync " + plain.App + " on"; !strings.Contains(res.Warning, want) {
				t.Errorf("it says %q, want %q", res.Warning, want)
			}
		})
	}
}

// unreadable are records that give no answer to the next question about app.
type unreadable struct {
	postgres.InstanceRecords
	app string
}

func (u *unreadable) Get(service string) (postgres.InstanceRecord, uint64, error) {
	if service == u.app {
		u.app = ""
		return postgres.InstanceRecord{}, 0, errors.New("discoverd: timeout")
	}
	return u.InstanceRecords.Get(service)
}

func TestPromoteWhenNobodyKnowsWhetherTheOptionIsOn(t *testing.T) {
	rig, leader, fol := newSyncRig(t)
	rig.mustSync(leader.App, "on")
	rig.h.records = &unreadable{rig.records, leader.App}
	rec := rig.post("/databases/"+fol.App+"/promote", `{}`)
	if body := rec.Body.String(); rec.Code == http.StatusOK || !strings.Contains(body, "not known: discoverd: timeout. Try again, or pass --force") {
		t.Fatalf("promote: %d %s", rec.Code, body)
	}
	rig.h.records = &unreadable{rig.records, leader.App}
	rec = rig.post("/databases/"+fol.App+"/promote", `{"force":true}`)
	if body := rec.Body.String(); rec.Code != http.StatusOK || !strings.Contains(body, "can be off on "+fol.App) {
		t.Fatalf("with --force: %d %s", rec.Code, body)
	}
}

// The watch gives a new follower the setting of its primary, in its next tick.
func TestAPromoteKeepsTheOption(t *testing.T) {
	rig, leader, _ := newSyncRig(t)
	rig.mustSync(leader.App, "on")
	plain := rig.addFollower(leader, false)
	rig.change(plain.App, func(rec *postgres.InstanceRecord) {
		rec.Sync, rec.SyncState = &postgres.SyncOrder{}, &postgres.SyncState{}
	})
	rec := rig.post("/databases/"+plain.App+"/promote", `{}`)
	if rec.Code != http.StatusOK || strings.Contains(rec.Body.String(), "Synchronous") {
		t.Fatalf("promote: %d %s", rec.Code, rec.Body)
	}
	eventually(t, "the new primary confirms what only it has", func() bool { return rig.h.writesWait(plain.App) })
}

func TestSyncTargets(t *testing.T) {
	rig, leader, auto := newPromoteRig(t, true)
	other := rig.addPrimary("shop-b")
	plain, foreign := rig.addFollower(leader, false), rig.addFollower(other, true)
	platform := rig.addFollower(leader, false)
	for app, change := range map[string]func(*postgres.Instance){
		plain.App:    func(f *postgres.Instance) { f.AutoFailover = false },
		foreign.App:  func(f *postgres.Instance) { f.AutoFailover = true },
		platform.App: func(f *postgres.Instance) { f.AutoFailover, f.PlatformReplica = true, true },
	} {
		f := *rig.store.Known(app)
		change(&f)
		rig.store.Refresh(&f)
	}
	for system, want := range map[bool]string{false: auto.App, true: platform.App} {
		var got []string
		for _, f := range rig.h.syncTargets(leader, system) {
			got = append(got, f.App)
		}
		if strings.Join(got, " ") != want {
			t.Errorf("system %v: %v, want %s", system, got, want)
		}
	}
}

// What tendSync corrects.
func TestSyncOrders(t *testing.T) {
	now := time.Now()
	order := func(on bool, standby, of string) *postgres.SyncOrder {
		return &postgres.SyncOrder{On: on, Standby: standby, Of: of}
	}
	state := func(standby, of string, waits bool) *postgres.SyncState {
		s := &postgres.SyncState{On: true, Standby: standby, Of: of}
		if waits {
			s.Waits = &now
		}
		return s
	}
	ready := postgres.InstanceRecord{Release: "1", Open: true, Named: true, Sync: order(true, "", ""), SyncState: &postgres.SyncState{On: true}}
	with := func(change func(*postgres.InstanceRecord)) postgres.InstanceRecord {
		rec := ready
		change(&rec)
		return rec
	}
	for name, tc := range map[string]struct {
		primary, a, b postgres.InstanceRecord
		severed       string
		want          string
	}{
		"off":                               {primary: postgres.InstanceRecord{SyncState: &postgres.SyncState{}}, a: with(func(r *postgres.InstanceRecord) { r.Sync, r.SyncState = nil, &postgres.SyncState{} })},
		"off, and one keeps it":             {primary: postgres.InstanceRecord{SyncState: &postgres.SyncState{}}, a: ready, want: "a:off"},
		"an older image":                    {primary: postgres.InstanceRecord{Sync: order(true, "", "")}, a: ready},
		"on":                                {primary: postgres.InstanceRecord{Sync: order(true, "a", "1"), SyncState: state("a", "1", false)}, a: ready, b: ready},
		"on, and one lacks it":              {primary: postgres.InstanceRecord{Sync: order(true, "a", "1"), SyncState: state("a", "1", false)}, a: ready, b: with(func(r *postgres.InstanceRecord) { r.Sync = nil; r.SyncState = &postgres.SyncState{} }), want: "b:on"},
		"on, after an off":                  {primary: postgres.InstanceRecord{Sync: &postgres.SyncOrder{On: true, Standby: "a", Of: "1", Offs: 2}, SyncState: state("a", "1", false)}, a: ready, b: ready},
		"it waits, after an off":            {primary: postgres.InstanceRecord{Sync: &postgres.SyncOrder{On: true, Offs: 2}, SyncState: state("", "", true)}, a: ready, b: ready, want: "p:a/1 after 2"},
		"on, one is on an old image":        {primary: postgres.InstanceRecord{Sync: order(true, "a", "1"), SyncState: state("a", "1", false)}, a: ready},
		"its order is gone":                 {primary: postgres.InstanceRecord{SyncState: state("a", "1", false)}, a: ready, want: "p:a/1"},
		"nobody is asked":                   {primary: postgres.InstanceRecord{Sync: order(true, "", ""), SyncState: state("", "", true)}, a: ready, b: ready, want: "p:a/1"},
		"nobody is ready":                   {primary: postgres.InstanceRecord{Sync: order(true, "", ""), SyncState: state("", "", true)}, a: with(func(r *postgres.InstanceRecord) { r.Named = false }), b: with(func(r *postgres.InstanceRecord) { r.Open = false })},
		"it has not the setting yet":        {primary: postgres.InstanceRecord{Sync: order(true, "", ""), SyncState: state("", "", true)}, a: with(func(r *postgres.InstanceRecord) { r.SyncState = &postgres.SyncState{} })},
		"it is not connected":               {primary: postgres.InstanceRecord{Sync: order(true, "", ""), SyncState: state("", "", true)}, b: ready, severed: "b"},
		"it was replaced":                   {primary: postgres.InstanceRecord{Sync: order(true, "a", "0"), SyncState: state("a", "0", false)}, a: ready, want: "p:a/1"},
		"it is being replaced":              {primary: postgres.InstanceRecord{Sync: order(true, "a", "0"), SyncState: state("a", "0", true)}, a: with(func(r *postgres.InstanceRecord) { r.Open = false })},
		"it is gone":                        {primary: postgres.InstanceRecord{Sync: order(true, "x", "1"), SyncState: state("x", "1", true)}, a: postgres.InstanceRecord{}, want: "p:/"},
		"it waits, another is there":        {primary: postgres.InstanceRecord{Sync: order(true, "a", "1"), SyncState: state("a", "1", true)}, a: ready, b: ready, severed: "a", want: "p:b/1"},
		"it never confirmed, one is there":  {primary: postgres.InstanceRecord{Sync: order(true, "a", "1"), SyncState: state("", "", true)}, a: ready, b: ready, severed: "a", want: "p:b/1"},
		"it waits, and is connected":        {primary: postgres.InstanceRecord{Sync: order(true, "a", "1"), SyncState: state("a", "1", true)}, a: ready, b: ready},
		"it is away, and nothing waits yet": {primary: postgres.InstanceRecord{Sync: order(true, "a", "1"), SyncState: state("a", "1", false)}, a: ready, b: ready, severed: "a"},
		"it waits, both are away":           {primary: postgres.InstanceRecord{Sync: order(true, "a", "1"), SyncState: state("a", "1", true)}, a: ready, b: ready, severed: "a b"},
		"it waits, the other is not ready":  {primary: postgres.InstanceRecord{Sync: order(true, "a", "1"), SyncState: state("a", "1", true)}, a: ready, b: with(func(r *postgres.InstanceRecord) { r.Named = false }), severed: "a"},
		"it confirms, another is there":     {primary: postgres.InstanceRecord{Sync: order(true, "b", "1"), SyncState: state("b", "1", false)}, a: ready, b: ready},
	} {
		rig, leader, a := newPromoteRig(t, true)
		b := rig.addFollower(leader, false)
		b.AutoFailover = true
		rig.store.Refresh(b)
		if a.App > b.App {
			a, b = b, a
		}
		rig.set(a.App, func(n *pgNode) { n.severed = strings.Contains(tc.severed, "a") })
		rig.set(b.App, func(n *pgNode) { n.severed = strings.Contains(tc.severed, "b") })
		apps := map[string]string{"a": a.App, "b": b.App}
		rename := func(o *postgres.SyncOrder) {
			if o != nil && apps[o.Standby] != "" {
				o.Standby = apps[o.Standby]
			}
		}
		rename(tc.primary.Sync)
		if s := tc.primary.SyncState; s != nil && apps[s.Standby] != "" {
			s.Standby = apps[s.Standby]
		}
		for app, rec := range map[string]postgres.InstanceRecord{leader.App: tc.primary, a.App: tc.a, b.App: tc.b} {
			rig.change(app, func(r *postgres.InstanceRecord) { *r = rec })
		}
		var got []string
		for app, o := range rig.h.syncOrders(leader, []*postgres.Instance{a, b}, false) {
			switch app {
			case leader.App:
				got = append(got, "p:"+strings.NewReplacer(a.App, "a", b.App, "b").Replace(o.Standby)+"/"+o.Of)
				if o.Offs > 0 {
					got[len(got)-1] += fmt.Sprintf(" after %d", o.Offs)
				}
			case a.App, b.App:
				got = append(got, map[string]string{a.App: "a", b.App: "b"}[app]+map[bool]string{true: ":on", false: ":off"}[o.On])
			}
		}
		if s := strings.Join(got, " "); s != tc.want {
			t.Errorf("%s: %q, want %q", name, s, tc.want)
		}
	}
}

// While somebody has the primary, for example a promote, tendSync leaves it alone.
// A question to a host that is gone can take a minute, and the watch has more to do.
func TestTheWatchDoesNotAskADeadFollowerWithoutAnother(t *testing.T) {
	rig, leader, fol := newSyncRig(t)
	rig.mustSync(leader.App, "on")
	rig.set(fol.App, func(n *pgNode) { n.up = false })
	eventually(t, "writes do not wait", func() bool { return rig.h.writesWait(leader.App) })
	run := runSQL
	t.Cleanup(func() { runSQL = run })
	runSQL = func(url, sql string) (string, error) {
		if app, _ := rig.at(url); app != leader.App {
			t.Errorf("it asks %q", url)
		}
		return run(url, sql)
	}
	if orders := rig.h.syncOrders(leader, []*postgres.Instance{fol}, false); len(orders) > 0 {
		t.Errorf("orders %+v", orders)
	}
}

// changedMeanwhile are records that somebody else changes right before the first write to app.
type changedMeanwhile struct {
	postgres.InstanceRecords
	app    string
	change func()
	// later is what was written in the record of app after change.
	later []postgres.InstanceRecord
}

func (c *changedMeanwhile) Put(service string, rec postgres.InstanceRecord, index uint64) error {
	if change := c.change; service == c.app && change != nil {
		c.change = nil
		change()
		return c.InstanceRecords.Put(service, rec, index) // It is refused, because change was first.
	}
	err := c.InstanceRecords.Put(service, rec, index)
	if err == nil && service == c.app {
		c.later = append(c.later, rec)
	}
	return err
}

// pg:sync off needs no lock, so it can come while the watch corrects an order.
func TestOffStaysOffWhileTheWatchCorrects(t *testing.T) {
	for _, first := range []string{"primary", "follower"} {
		t.Run(first, func(t *testing.T) {
			rig, leader, fol := newSyncRig(t)
			rig.mustSync(leader.App, "on")
			other := rig.otherProcess()
			at := leader.App
			if first == "follower" {
				at = fol.App
				rig.change(fol.App, func(rec *postgres.InstanceRecord) { rec.Sync = &postgres.SyncOrder{} })
			}
			rig.change(leader.App, func(rec *postgres.InstanceRecord) { o := *rec.Sync; o.Of = "before"; rec.Sync = &o })
			off := false
			rig.h.records = &changedMeanwhile{InstanceRecords: rig.records, app: at, change: func() {
				if err := other.syncOff(leader); err != nil {
					t.Error(err)
				}
				off = true
			}}
			rig.syncTick()
			if !off {
				t.Fatal("fixture: the watch corrected nothing")
			}
			if order := rig.recordOf(leader.App).Sync; order == nil || order.On {
				t.Errorf("off is undone: %+v", order)
			}
			// The follower gets the setting of its primary back.
			rig.syncTick()
			for _, app := range []string{leader.App, fol.App} {
				eventually(t, app+" does not stay off", func() bool {
					rec := rig.recordOf(app)
					return !rec.Sync.On && rec.SyncState.Equal(postgres.SyncState{})
				})
			}
		})
	}
}

// slowController does first before its first answer about an app.
type slowController struct {
	controller.Client
	first func()
}

func (c *slowController) GetApp(ref string) (*ct.App, error) {
	if first := c.first; first != nil {
		c.first = nil
		first()
	}
	return c.Client.GetApp(ref)
}

// pg:sync on can take minutes. Who ends the command and says off gets an OK, and that counts, also
// when the option was off before: on has written nothing to the primary then.
func TestOffStaysOffWhileOnIsAtWork(t *testing.T) {
	for _, at := range []string{"the start", "the order of the follower", "the order of the primary", "the wait for the follower"} {
		t.Run(at, func(t *testing.T) {
			rig, leader, fol := newSyncRig(t)
			rig.mustSync(leader.App, "off") // so that both have an order
			other := rig.otherProcess()
			said := make(chan error, 1)
			off := func() { said <- other.syncOff(leader) }
			id, app := leader.App, leader.App
			if at == "the order of the follower" {
				app = fol.App
			}
			switch at {
			case "the start": // The controller can be slow.
				id = leader.ID
				rig.h.client = &slowController{Client: rig.h.client, first: off}
			case "the wait for the follower":
				rig.syncs.mu.Lock()
				rig.syncs.deaf[fol.App] = true
				rig.syncs.mu.Unlock()
				syncConfirmWait = 5 * time.Second
				go func() {
					for {
						if rec, _, err := rig.records.Get(leader.App); err == nil && rec.Sync != nil && rec.Sync.On {
							break
						}
						time.Sleep(time.Millisecond)
					}
					off()
				}()
			default:
				rig.h.records = &changedMeanwhile{InstanceRecords: rig.records, app: app, change: off}
			}
			start := time.Now()
			_, err := rig.h.setSync(id, "on")
			if at == "the order of the primary" {
				for _, rec := range rig.h.records.(*changedMeanwhile).later {
					if rec.Sync.On {
						t.Error("the primary gets an on after the off") // Its writes would wait for that moment.
					}
				}
			}
			if err == nil || !strings.Contains(err.Error(), "pg:sync off") {
				t.Errorf("on ended with %v", err)
			}
			if d := time.Since(start); d > 3*time.Second {
				t.Errorf("on goes on for %s", d)
			}
			select {
			case err := <-said:
				if err != nil {
					t.Fatalf("off: %v", err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("fixture: nobody said off")
			}
			for range 3 {
				rig.syncTick()
			}
			for _, app := range []string{leader.App, fol.App} {
				eventually(t, app+" does not stay off", func() bool {
					rec := rig.recordOf(app)
					return !rec.Sync.On && rec.SyncState.Equal(postgres.SyncState{})
				})
			}
			rig.syncs.mu.Lock()
			rig.syncs.deaf[fol.App] = false
			rig.syncs.mu.Unlock()
			rig.mustSync(leader.App, "on") // The next one counts.
		})
	}
}

// An API process that has just begun reads the database from the controller first.
func TestOffStaysOffInAProcessThatDoesNotKnowTheDatabase(t *testing.T) {
	rig, leader, _ := newSyncRig(t)
	rig.mustSync(leader.App, "off")
	begun := rig.otherProcess()
	begun.jobs = rig.h.jobs
	load, asked := begun.store.LoadMissing, false
	begun.store.LoadMissing = func(ref string) *postgres.Instance {
		if !asked {
			asked = true
			if err := rig.h.syncOff(leader); err != nil {
				t.Errorf("off: %v", err)
			}
		}
		return load(ref)
	}
	if _, err := begun.setSync(leader.App, "on"); !asked || err == nil || !strings.Contains(err.Error(), "pg:sync off") {
		t.Errorf("asked %v, and on ended with %v", asked, err)
	}
	rig.wantSync("off was last", leader.App, "")
	id := begun.store.Known(leader.App).ID
	if id == leader.App {
		t.Fatalf("fixture: %s has no id of its own", id)
	}
	if _, err := begun.setSync(id, "on"); err != nil {
		t.Errorf("the next on, by the id: %v", err)
	}
	rig.mustSync(leader.App, "off")
	rig.ctl.addApp("postgresql-before-10000", map[string]string{"FLYNN_POSTGRES": leader.App})
	begun = rig.otherProcess()
	begun.jobs = rig.h.jobs
	if inst, err := begun.setSync("postgresql-before-10000", "on"); err != nil || inst.App != leader.App {
		t.Errorf("by a name that leads to it: %v", err)
	}
	if _, err := begun.setSync("postgresql-nobody-10000", "on"); !errors.Is(err, postgres.ErrNotFound) {
		t.Errorf("of a database that is not there: %v", err)
	}
	if _, err := begun.setSync("nobody", "on"); !errors.Is(err, postgres.ErrNotFound) {
		t.Errorf("of an id that is not there: %v", err)
	}
}

// A promote gives the follower the option of the primary, and off has no lock.
func TestOffStaysOffDuringAPromote(t *testing.T) {
	for _, first := range []string{"off", "promote"} {
		t.Run(first, func(t *testing.T) {
			rig, leader, fol := newSyncRig(t)
			rig.mustSync(leader.App, "on")
			rig.change(fol.App, func(rec *postgres.InstanceRecord) { rec.Sync = &postgres.SyncOrder{} })
			other, asked := rig.otherProcess(), false
			off := func() error { return other.syncOff(leader) }
			keep := func() error { return rig.h.keepSync(leader.App, fol.App) }
			var err error
			if first == "off" { // The follower has its off already, and the primary has not.
				other.records = &changedMeanwhile{InstanceRecords: rig.records, app: leader.App, change: func() { asked, err = true, keep() }}
				err = errors.Join(off(), err)
			} else {
				rig.h.records = &changedMeanwhile{InstanceRecords: rig.records, app: fol.App, change: func() { asked, err = true, off() }}
				err = errors.Join(keep(), err)
			}
			if err != nil || !asked {
				t.Fatalf("fixture: %v %v", asked, err)
			}
			if rec := rig.recordOf(fol.App); rec.Sync.On {
				t.Error("the follower is promoted with the option")
			}
		})
	}
}

// pg:promote --force of a follower on an older image says that the option is off. The volume of that
// one can have the setting all the same: the older image does not read it, and each copy has it.
func TestMaintenanceDoesNotTurnTheOptionOn(t *testing.T) {
	rig, leader := upgradeRig(t)
	fol := rig.addFollower(leader, true)
	withSync(rig)
	rig.syncs.mu.Lock()
	for _, app := range []string{leader.App, fol.App} {
		rig.syncs.names[app], rig.syncs.old[app] = postgres.NoStandby, true
	}
	rig.syncs.mu.Unlock()
	for _, app := range []string{leader.App, fol.App} {
		rig.change(app, func(rec *postgres.InstanceRecord) { rec.Sync, rec.SyncState = nil, nil })
	}
	name := leader.App
	if _, _, err := rig.runUpgrade(leader, rig.h.upgradeOptions(postgres.ModeStreaming, "")); err != nil {
		t.Fatal(err)
	}
	rig.wantSync("after the maintenance", name, "")
	if rig.h.writesWait(name) {
		t.Error("writes wait")
	}
}

// An API from before the option takes the order and the state out of a record that it writes, and the
// job puts its state back at its next look. A record that is lost says nothing either. Only an older
// image goes on without a state.
func TestARecordWithoutAStateDoesNotTurnTheOptionOff(t *testing.T) {
	rig, leader, fol := newSyncRig(t)
	rig.mustSync(leader.App, "on")
	now := time.Now()
	rig.h.clock = func() time.Time { return now }
	eventually(t, "the follower does not get the option", func() bool {
		rig.syncTick()
		s := rig.recordOf(fol.App).SyncState
		return s != nil && s.On
	})
	stuck := func(yes bool) {
		rig.syncs.mu.Lock()
		defer rig.syncs.mu.Unlock()
		rig.syncs.stuck[leader.App] = yes
	}
	for _, name := range []string{"an older API wrote it", "an older API wrote it again", "it is lost"} {
		change, wait := func(rec *postgres.InstanceRecord) { rec.Sync, rec.SyncState = nil, nil }, olderImageAfter*2/3
		if name == "it is lost" {
			change, wait = func(rec *postgres.InstanceRecord) { *rec = postgres.InstanceRecord{} }, 2*olderImageAfter
		}
		before := rig.recordOf(leader.App)
		stuck(true)
		rig.change(leader.App, change)
		rig.syncTick()
		now = now.Add(wait)
		rig.syncTick()
		if at := rig.recordOf(fol.App); !at.Sync.On {
			t.Errorf("%s: the watch turns it off for the follower", name)
		}
		back := time.AfterFunc(50*time.Millisecond, func() {
			if before.Release == rig.recordOf(leader.App).Release {
				stuck(false)
			}
		})
		if err := rig.h.keepSync(leader.App, fol.App); err != nil {
			t.Errorf("%s: %v", name, err)
		}
		if at := rig.recordOf(fol.App); !at.Sync.On {
			t.Errorf("%s: a promote turns it off", name)
		}
		if err := rig.h.copySync(leader.App, fol.App); err != nil {
			t.Errorf("%s: maintenance: %v", name, err)
		}
		back.Stop()
		rig.change(leader.App, func(rec *postgres.InstanceRecord) { *rec = before })
		stuck(false)
		rig.syncTick()
	}

	rig.syncs.mu.Lock()
	rig.syncs.old[leader.App] = true
	rig.syncs.mu.Unlock()
	rig.change(leader.App, func(rec *postgres.InstanceRecord) { rec.Sync, rec.SyncState = nil, nil })
	rig.syncTick()
	now = now.Add(olderImageAfter)
	rig.syncTick()
	if at := rig.recordOf(fol.App); at.Sync.On {
		t.Error("the image of the primary is older, and a failover to its follower turns the option on")
	}
	rig.wantSync("the follower of an older image", fol.App, "")
	before := rig.recordOf(fol.App).Offs()
	if err := rig.h.copySync(leader.App, fol.App); err != nil || rig.recordOf(fol.App).Offs() != before {
		t.Errorf("it is off already, and maintenance waits for the older image: %v", err)
	}
}

// Another API process can have the lease in between, and see the state come back.
func TestAStateThatIsAwayTwiceForAMoment(t *testing.T) {
	var u unsaidSync
	start := time.Now()
	for _, tc := range []struct {
		after  time.Duration
		unsaid bool
		older  bool
	}{
		{after: 0, unsaid: true},
		{after: time.Hour, unsaid: true}, // the second time
		{after: time.Hour + olderImageAfter - 1, unsaid: true},
		{after: time.Hour + olderImageAfter, unsaid: true, older: true},
		{after: 2 * time.Hour, unsaid: true},
		{after: 2*time.Hour + olderImageAfter/2, unsaid: false},
		{after: 2*time.Hour + olderImageAfter, unsaid: true},
	} {
		if got := u.older("postgresql-pine-10000", tc.unsaid, start.Add(tc.after)); got != tc.older {
			t.Errorf("after %s: older %v", tc.after, got)
		}
	}
}

// While a broken follower is replaced the primary has two that a failover can promote.
func TestTheReplacementConfirmsWhenTheOldFollowerIsDead(t *testing.T) {
	rig, leader, old := newSyncRig(t)
	rig.mustSync(leader.App, "on")
	next := rig.addReplacement(leader, old)
	eventually(t, "the new one does not get the setting", func() bool {
		rig.syncTick()
		rec := rig.recordOf(next.App)
		return rec.SyncState != nil && rec.SyncState.On
	})
	rig.wantSync("both are there", leader.App, old.App)
	rig.set(old.App, func(n *pgNode) { n.up = false })
	rig.wantSync("the old one is dead", leader.App, next.App)
	if why := rig.h.syncLacks(next); why != "" {
		t.Errorf("a failover to the new one: %s", why)
	}
	if why := rig.h.syncLacks(old); why == "" {
		t.Error("a failover to the old one is possible, and it lacks what the new one confirmed")
	}
}

func TestTendSyncWaitsForTheLock(t *testing.T) {
	rig, leader, fol := newSyncRig(t)
	rig.mustSync(leader.App, "on")
	rig.syncs.mu.Lock()
	rig.syncs.stuck[leader.App] = true
	rig.syncs.mu.Unlock()
	want := postgres.SyncOrder{On: true, Standby: "somebody"}
	rig.change(leader.App, func(rec *postgres.InstanceRecord) { rec.Sync = &want })
	_, release, err := rig.otherProcess().claim(leader.App)
	if err != nil {
		t.Fatal(err)
	}
	rig.syncTick()
	if got := rig.recordOf(leader.App).Sync; *got != want {
		t.Errorf("it wrote %+v", got)
	}
	release()
	rig.syncTick()
	if got := rig.recordOf(leader.App).Sync; got.Standby != fol.App {
		t.Errorf("without the lock %+v", got)
	}
}

// Who may be promoted by itself.
func TestSyncComplete(t *testing.T) {
	h := &handler{records: &fakerecords.Records{}}
	on := &postgres.SyncOrder{On: true, Standby: "fol", Of: "1"}
	for name, tc := range map[string]struct {
		order        *postgres.SyncOrder
		state        *postgres.SyncState
		on, complete bool
	}{
		"an older image":     {order: on},
		"off":                {state: &postgres.SyncState{}},
		"being turned on":    {order: on, state: &postgres.SyncState{}},
		"it has all":         {order: on, state: &postgres.SyncState{On: true, Standby: "fol", Of: "1"}, on: true, complete: true},
		"another one has":    {order: on, state: &postgres.SyncState{On: true, Standby: "other", Of: "1"}, on: true},
		"the one before had": {order: on, state: &postgres.SyncState{On: true, Standby: "fol", Of: "0"}, on: true},
		"nobody has":         {order: on, state: &postgres.SyncState{On: true}, on: true},
		"off is ordered":     {order: &postgres.SyncOrder{}, state: &postgres.SyncState{On: true, Standby: "fol", Of: "1"}, complete: true},
	} {
		for app, rec := range map[string]postgres.InstanceRecord{"primary": {Sync: tc.order, SyncState: tc.state}, "fol": {Release: "1"}} {
			if _, err := postgres.UpdateInstanceRecord(h.records, app, 0, func(r *postgres.InstanceRecord) error { *r = rec; return nil }); err != nil {
				t.Fatal(err)
			}
		}
		if on, complete, err := h.syncComplete("primary", "fol"); err != nil || on != tc.on || complete != tc.complete {
			t.Errorf("%s: on %v, complete %v, %v", name, on, complete, err)
		}
	}
	h.records.(*fakerecords.Records).SetDown(true)
	if _, _, err := h.syncComplete("primary", "fol"); err == nil {
		t.Error("no error without discoverd")
	}
}

func TestSyncState(t *testing.T) {
	at := time.Date(2026, 12, 28, 8, 0, 0, 0, time.UTC)
	on := &postgres.SyncOrder{On: true, Standby: "fol"}
	for _, c := range []struct {
		order *postgres.SyncOrder
		state *postgres.SyncState
		want  string
	}{
		{nil, nil, ""},
		{nil, &postgres.SyncState{}, "off"},
		{&postgres.SyncOrder{}, &postgres.SyncState{}, "off"},
		{on, &postgres.SyncState{}, "being turned on"},
		{&postgres.SyncOrder{}, &postgres.SyncState{On: true, Standby: "fol"}, "being turned off"},
		{on, &postgres.SyncState{On: true, Standby: "fol"}, "on: each commit waits for fol"},
		{on, &postgres.SyncState{On: true}, "on: each commit waits for fol, which has not all earlier ones yet"},
		{on, &postgres.SyncState{On: true, Waits: &at}, "on: WRITES WAIT since 2026-12-28 08:00:00 UTC, because fol does not confirm them. pg:sync db off ends that at once"},
		{&postgres.SyncOrder{On: true}, &postgres.SyncState{On: true, Waits: &at}, "on: WRITES WAIT since 2026-12-28 08:00:00 UTC, because it has no follower yet that a failover can promote. pg:sync db off ends that at once"},
	} {
		if got := syncState("db", postgres.InstanceRecord{Sync: c.order, SyncState: c.state}); got != c.want {
			t.Errorf("%+v %+v:\n%s\nwant\n%s", c.order, c.state, got, c.want)
		}
	}
}
