package main

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/randy-girard/flynn-plugin-postgres"
	controller "github.com/randy-girard/flynn/controller/client"
	ct "github.com/randy-girard/flynn/controller/types"
	"github.com/randy-girard/flynn/pkg/pluginkit"
)

// DATA-144: a primary that a promote or a failover replaced goes after 7 days, with its volume,
// when the new primary was shown to have all its data and nothing names it. Every doubt keeps it.

type oldRig struct {
	*removalRig
	t *testing.T
}

var replacedAt = time.Date(2026, 12, 28, 10, 0, 0, 0, time.UTC)

// beforeSwitch is a removals rig whose servers say which data they have, and whose controller
// has the clock of the test.
func beforeSwitch(t *testing.T, auto bool) *oldRig {
	t.Helper()
	r := removals(t, auto)
	r.now = replacedAt
	r.clock = func() time.Time { return r.now }
	r.answersFollowers()
	return &oldRig{r, t}
}

// replaced is a database whose follower was promoted in place of its primary, which had shut
// down: a plain one moved the app to its own name, an auto-failover one serves the old name.
func replaced(t *testing.T, auto bool) *oldRig {
	t.Helper()
	r := beforeSwitch(t, auto)
	r.promote(t, r.h, r.fol)
	return r
}

func (r *oldRig) env(app string) map[string]string {
	r.ctl.mu.Lock()
	defer r.ctl.mu.Unlock()
	return r.ctl.releases[r.ctl.current[r.ctl.key(app)]].Env
}

func (r *oldRig) stamp(app string) (postgres.Deposed, bool) {
	return postgres.ParseDeposed(r.env(app)[postgres.EnvDeposed])
}

func (r *oldRig) after(d time.Duration) { r.now = replacedAt.Add(d) }

// goes is whether a pass of the reaper of h removed app.
func (r *oldRig) goes(h *handler, app string) bool {
	r.t.Helper()
	h.reapOrphanInstances(nil)
	a, err := r.ctl.GetApp(app)
	return err != nil || instanceDeleting(a)
}

// says is what pg:info of the primary app says about the ones before it.
func (r *oldRig) says(h *handler, app string) string {
	r.t.Helper()
	return strings.Join(getInfo(r.t, h, app).OldPrimaries, "\n")
}

const day = 24 * time.Hour

func TestAPromoteRecordsWhichDataTheNewPrimaryHas(t *testing.T) {
	for _, auto := range []bool{false, true} {
		r := replaced(t, auto)
		d, ok := r.stamp(r.leader.App)
		rec := r.recordOf(r.leader.App)
		if !ok || !d.Complete() || !d.At.Equal(replacedAt) || d.System != "id" || d.Timeline != 1 || d.End != rec.WAL+1 || !rec.Stopped {
			t.Errorf("auto %v: %q, the record %+v", auto, r.env(r.leader.App)[postgres.EnvDeposed], rec)
		}
		if got := r.env(r.fol.App)[postgres.EnvDeposed]; got != "" {
			t.Errorf("auto %v: the new primary has %q", auto, got)
		}
	}
}

// Nothing shows that the follower has every write: the primary was killed, and the user forced it.
func TestAForcedPromoteRecordsNoData(t *testing.T) {
	r := beforeSwitch(t, false)
	r.set(r.leader.App, func(n *pgNode) { n.killed = true })
	if rec := call(r.h, "POST", "/databases/"+r.fol.App+"/promote", `{"force":true}`); rec.Code != 200 {
		t.Fatalf("promote: %d %s", rec.Code, rec.Body)
	}
	if d, ok := r.stamp(r.leader.App); !ok || d.Complete() || !d.At.Equal(replacedAt) {
		t.Fatalf("%q", r.env(r.leader.App)[postgres.EnvDeposed])
	}
	r.after(30 * day)
	if r.goes(r.h, r.leader.App) {
		t.Fatal("it is removed although it can have the only copy of its last writes")
	}
	if got := r.says(r.two, r.fol.App); !strings.Contains(got, r.leader.App+" stays") || !strings.Contains(got, "can have writes that "+r.fol.App+" lacks") {
		t.Errorf("pg:info: %q", got)
	}
}

// A failover knows only the position that the plugin read last, unless the primary had shut down.
func TestAFailoverRecordsTheDataOnlyAfterACleanStop(t *testing.T) {
	for name, clean := range map[string]bool{"the primary was killed": false, "the primary had shut down": true} {
		r := beforeSwitch(t, true)
		opts := promoteOptions{PrimaryDown: true, Target: 4000, ReadAt: replacedAt.Add(-5 * time.Second)}
		if clean {
			rel := r.ctl.runningRelease(r.leader.App)
			if err := r.ctl.ScaleAppRelease(r.leader.App, rel, ct.ScaleOptions{Processes: map[string]int{postgres.ProcessName: 0}}); err != nil {
				t.Fatal(err)
			}
			end, ok := r.h.stoppedTarget(r.leader.App, rel)
			if !ok {
				t.Fatalf("%s: no record of the stop", name)
			}
			opts.Target, opts.ReadAt = end.wal, end.readAt
		} else {
			killPrimary(r.promoteRig, r.leader)
		}
		if _, err := r.h.promoteFollower(r.fol.ID, opts); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		d, ok := r.stamp(r.leader.App)
		if !ok || d.Complete() != clean {
			t.Errorf("%s: %q", name, r.env(r.leader.App)[postgres.EnvDeposed])
		}
		r.after(8 * day)
		if got := r.goes(r.h, r.leader.App); got != clean {
			t.Errorf("%s: removed %v; pg:info %q", name, got, r.says(r.h, r.fol.App))
		}
	}
}

// A switch that is undone makes the primary serve again. What it writes from then on is in no
// follower, so the value goes with the role.
func TestAPrimaryThatServesAgainHasNoRecord(t *testing.T) {
	r := beforeSwitch(t, false)
	r.set(r.fol.App, func(n *pgNode) { n.stuck = true })
	if rec := call(r.h, "POST", "/databases/"+r.fol.App+"/promote", "{}"); rec.Code == 200 {
		t.Fatalf("setup: %s", rec.Body)
	}
	env := r.env(r.leader.App)
	if env["FLYNN_POSTGRES_ROLE"] != "primary" || env[postgres.EnvDeposed] != "" {
		t.Fatalf("role %q, %q", env["FLYNN_POSTGRES_ROLE"], env[postgres.EnvDeposed])
	}
	r.after(8 * day)
	if r.goes(r.h, r.leader.App) {
		t.Fatal("the primary is removed")
	}
	for role, want := range map[postgres.Role]bool{postgres.RoleDeposed: true, postgres.RolePrimary: false, postgres.RoleFollower: false} {
		env := isolatedRoleEnv(&postgres.Instance{App: "postgresql-a-1", Role: role}, map[string]string{"FLYNN_POSTGRES_ROLE": "deposed", postgres.EnvDeposed: "2026-12-28T10:00:00Z"}, nil)
		if (env[postgres.EnvDeposed] != "") != want {
			t.Errorf("%s: %q", role, env[postgres.EnvDeposed])
		}
	}
}

func TestAnOldPrimaryGoesAfterSevenDays(t *testing.T) {
	for _, auto := range []bool{false, true} {
		r := replaced(t, auto)
		old, primary := r.leader.App, r.fol.App
		want := old + " is removed with its volume after 2027-01-04 10:00 UTC"
		for _, d := range []time.Duration{0, time.Hour, 7*day - time.Second} {
			r.after(d)
			if r.goes(r.h, old) {
				t.Fatalf("auto %v: removed after %s", auto, d)
			}
			if got := r.says(r.two, primary); !strings.Contains(got, want) {
				t.Fatalf("auto %v, after %s: pg:info %q, want %q", auto, d, got, want)
			}
		}
		r.after(7 * day)
		if !r.goes(r.two, old) {
			t.Fatalf("auto %v: not removed after 7 days: pg:info %q", auto, r.says(r.h, primary))
		}
		// The controller lets it go, and nothing else.
		if gone := r.deletes.worker(t, 1); !slices.Equal(gone, []string{old}) {
			t.Fatalf("auto %v: the controller deleted %v", auto, gone)
		}
		r.isUp(t, primary)
		if got := r.says(r.h, primary); got != "" {
			t.Errorf("auto %v: pg:info still says %q", auto, got)
		}
		if on := r.shopOn(); on != primary && !auto {
			t.Errorf("the app is on %s", on)
		}
		// Its add-on leads to the primary that serves, and takes that one with it.
		r.detach()
		r.destroy(t, r.h, "res-1")
		r.destroy(t, r.two, "res-2")
		r.wantAllGone(t, 2)
	}
}

// pg:info of the old primary itself says the same.
func TestInfoOfAnOldPrimary(t *testing.T) {
	r := replaced(t, true)
	if got := r.says(r.two, r.leader.App); !strings.Contains(got, "is removed with its volume after 2027-01-04 10:00 UTC") {
		t.Errorf("%q", got)
	}
}

func TestAnOldPrimaryStays(t *testing.T) {
	later := "postgresql-late-00001"
	for name, tc := range map[string]struct {
		// alias: only after a failover, where the new primary serves the name of the old one.
		plain, alias bool
		setup        func(r *oldRig, old, primary string)
		says         string
		// forGood: no later pass removes it while that is so, whatever the clock says.
		forGood bool
	}{
		"an older version of the plugin replaced it": {true, true, func(r *oldRig, old, _ string) {
			delete(r.env(old), postgres.EnvDeposed)
		}, "stays: the plugin did not record whether", true},
		"the value cannot be read": {true, true, func(r *oldRig, old, _ string) {
			r.env(old)[postgres.EnvDeposed] = "2026-12-28T10:00:00Z id 1"
		}, "stays: the plugin did not record whether", true},
		"an add-on names it": {true, true, func(r *oldRig, old, _ string) {
			r.ctl.mu.Lock()
			defer r.ctl.mu.Unlock()
			r.ctl.resources = append(r.ctl.resources, &ct.Resource{ID: "res-9", Env: map[string]string{"FLYNN_POSTGRES": old}})
		}, "stays: the add-on res-9 names it", true},
		"its own add-on does not name the new primary": {true, true, func(r *oldRig, old, _ string) {
			r.ctl.mu.Lock()
			defer r.ctl.mu.Unlock()
			delete(r.ctl.resources[0].Env, "FLYNN_POSTGRES")
		}, "stays: its add-on res-1 does not name", true},
		"the controller lists no add-on": {true, true, func(r *oldRig, _, _ string) {
			r.ctl.mu.Lock()
			defer r.ctl.mu.Unlock()
			r.ctl.resources = nil
		}, "no add-on", true},
		"a follower still follows it": {true, true, func(r *oldRig, old, _ string) {
			r.ctl.addApp(later, map[string]string{"FLYNN_POSTGRES": later, "FLYNN_POSTGRES_ROLE": "follower", "FLYNN_POSTGRES_LEADER": old})
		}, "stays: " + later + " names it", true},
		"an app has its address in a variable of its own": {true, false, func(r *oldRig, old, _ string) {
			r.env("shop")["DB_HOST"] = "leader." + old + ".discoverd"
		}, "stays: the app shop names it", true},
		"it has a job": {true, true, func(r *oldRig, old, _ string) {
			r.ctl.mu.Lock()
			defer r.ctl.mu.Unlock()
			r.ctl.scale[old][r.ctl.current[old]] = 1
		}, "it has a job", true},
		"it had a job since": {true, true, func(r *oldRig, old, _ string) {
			at := replacedAt.Add(day)
			for _, h := range []*handler{r.h, r.two} {
				h.jobs = func(app string) ([]*ct.Job, error) {
					if app != old {
						return r.ctl.JobList(app)
					}
					return []*ct.Job{{ID: "job-9", State: ct.JobStateDown, CreatedAt: &at, UpdatedAt: &at}}, nil
				}
			}
		}, "stays: it had the job job-9 after", true},
		"nobody knows when one of its jobs ran": {true, true, func(r *oldRig, old, _ string) {
			for _, h := range []*handler{r.h, r.two} {
				h.jobs = func(app string) ([]*ct.Job, error) {
					if app != old {
						return r.ctl.JobList(app)
					}
					return []*ct.Job{{ID: "job-9", State: ct.JobStateDown}}, nil
				}
			}
		}, "stays: it had the job job-9 after", true},
		"its server started again": {true, true, func(r *oldRig, old, _ string) {
			r.promoteRig.change(old, func(rec *postgres.InstanceRecord) { rec.Stopped = false })
		}, "stays: its server started again", true},
		"its server started again and shut down": {true, true, func(r *oldRig, old, _ string) {
			r.promoteRig.change(old, func(rec *postgres.InstanceRecord) { rec.WAL += 500 })
		}, "stays: its server started again", true},
		"the new primary does not answer": {true, true, func(r *oldRig, _, primary string) {
			r.set(primary, func(n *pgNode) { n.unreadable = true })
		}, "waits: PRIMARY does not say which data it has", true},
		"the new primary has no job": {true, true, func(r *oldRig, _, primary string) {
			killPrimary(r.promoteRig, &postgres.Instance{App: primary})
		}, "waits: PRIMARY does not run", true},
		"the new primary has other data": {true, true, func(r *oldRig, _, primary string) {
			r.set(primary, func(n *pgNode) { n.system = "-of-an-empty-volume" })
		}, "stays: PRIMARY has other data", true},
		"the new primary left its timeline before its end": {true, true, func(r *oldRig, _, primary string) {
			r.set(primary, func(n *pgNode) { n.history = "1\t0/1388\tno recovery target specified\n" })
		}, "stays: PRIMARY does not have all its data", true},
		"the new primary began no timeline": {true, true, func(r *oldRig, _, primary string) {
			r.set(primary, func(n *pgNode) { n.timeline, n.history = 1, "" })
		}, "stays: PRIMARY does not have all its data", true},
		"the new primary is in recovery": {true, true, func(r *oldRig, _, primary string) {
			r.set(primary, func(n *pgNode) { n.recovery = true })
		}, "waits: PRIMARY is no primary", true},
		"a switch of the new primary is not finished": {true, true, func(r *oldRig, _, primary string) {
			r.ctl.mu.Lock()
			defer r.ctl.mu.Unlock()
			r.ctl.apps[primary].Meta[pluginkit.MetaSwitch] = `{"temp":"` + primary + `"}`
		}, "is not finished", true},
		"the clock of the host that replaced it was ahead": {true, true, func(r *oldRig, old, _ string) {
			d, _ := r.stamp(old)
			d.At = d.At.Add(3 * day)
			r.env(old)[postgres.EnvDeposed] = d.String()
		}, "is removed with its volume after 2027-01-07 10:00 UTC", false},
	} {
		for _, auto := range []bool{false, true} {
			if auto && !tc.alias || !auto && !tc.plain {
				continue
			}
			r := replaced(t, auto)
			old, primary := r.leader.App, r.fol.App
			r.after(8 * day)
			tc.setup(r, old, primary)
			want := strings.ReplaceAll(tc.says, "PRIMARY", primary)
			if r.goes(r.h, old) || r.goes(r.two, old) {
				t.Errorf("%s, auto %v: it is removed", name, auto)
				continue
			}
			if got := r.says(r.two, primary); !strings.Contains(got, old) || !strings.Contains(got, want) {
				t.Errorf("%s, auto %v: pg:info %q, want %q", name, auto, got, want)
			}
			r.after(400 * day)
			if got := r.goes(r.h, old); got == tc.forGood {
				t.Errorf("%s, auto %v: after a year removed %v; pg:info %q", name, auto, got, r.says(r.two, primary))
			}
		}
	}
}

// After a failover the apps keep the name of the old primary, which the new one serves. That
// does not keep the old one.
func TestTheNameOfAnOldPrimaryDoesNotKeepIt(t *testing.T) {
	r := replaced(t, true)
	if on := r.shopOn(); on != r.leader.App {
		t.Fatalf("setup: the app is on %s", on)
	}
	r.after(7 * day)
	if !r.goes(r.h, r.leader.App) {
		t.Fatalf("pg:info %q", r.says(r.h, r.fol.App))
	}
}

// The controller does not answer, in any of the questions of a pass: nothing goes.
func TestNoRemovalWithoutTheController(t *testing.T) {
	r := replaced(t, false)
	r.after(8 * day)
	r.ctl.failList = errors.New("controller: 503")
	if r.goes(r.h, r.leader.App) {
		t.Fatal("removed without the list of the apps")
	}
	r.ctl.failList = nil
	for _, h := range []*handler{r.h, r.two} {
		h.listAllResources = func() ([]*ct.Resource, error) { return nil, errors.New("controller: 503") }
	}
	if r.goes(r.h, r.leader.App) {
		t.Fatal("removed without the list of the add-ons")
	}
	for _, h := range []*handler{r.h, r.two} {
		h.listAllResources = nil
		h.jobs = func(string) ([]*ct.Job, error) { return nil, errors.New("controller: 503") }
	}
	if r.goes(r.h, r.leader.App) {
		t.Fatal("removed without the list of its jobs")
	}
	r.records.SetDown(true)
	for _, h := range []*handler{r.h, r.two} {
		h.jobs = nil
	}
	if r.goes(r.h, r.leader.App) {
		t.Fatal("removed without discoverd")
	}
	r.records.SetDown(false)
	if !r.goes(r.two, r.leader.App) {
		t.Fatalf("pg:info %q", r.says(r.h, r.fol.App))
	}
}

type unmarked struct{ controller.Client }

func (c unmarked) UpdateAppMeta(app *ct.App) error {
	if instanceDeleting(app) {
		return errors.New("controller: 503")
	}
	return c.Client.UpdateAppMeta(app)
}

// An error in the middle: the mark cannot be written, so nothing is deleted. The next pass does it.
func TestARemovalThatFailsIsTriedAgain(t *testing.T) {
	r := replaced(t, false)
	r.after(8 * day)
	r.h.client = unmarked{r.h.client}
	if r.goes(r.h, r.leader.App) || len(r.deletes.asked) != 0 {
		t.Fatalf("asked for %v", r.deletes.asked)
	}
	r.h.client = r.deletes
	if !r.goes(r.h, r.leader.App) {
		t.Fatalf("pg:info %q", r.says(r.h, r.fol.App))
	}
}

// Both API processes look at the same moment. The app is asked for once.
func TestTwoProcessesRemoveAnOldPrimaryOnce(t *testing.T) {
	r := replaced(t, true)
	r.after(8 * day)
	done := make(chan struct{})
	go func() { r.two.reapOrphanInstances(nil); close(done) }()
	r.h.reapOrphanInstances(nil)
	<-done
	if gone := r.deletes.worker(t, 1); !slices.Equal(gone, []string{r.leader.App}) {
		t.Fatalf("deleted %v, asked for %v", gone, r.deletes.asked)
	}
	r.h.reapOrphanInstances(nil)
	r.two.reapOrphanInstances(nil)
	r.isUp(t, r.fol.App)
	if len(r.deletes.asked) != 0 {
		t.Errorf("asked again for %v", r.deletes.asked)
	}
}

// Somebody destroys an add-on of the database in the same moment. The database stays for the
// other one, and the old primary goes once.
func TestADestroyDuringTheRemoval(t *testing.T) {
	r := replaced(t, false)
	r.after(8 * day)
	done := make(chan struct{})
	go func() { r.two.reapOrphanInstances(nil); close(done) }()
	r.destroy(t, r.h, "res-2")
	<-done
	r.two.reapOrphanInstances(nil)
	if gone := r.deletes.worker(t, 1); !slices.Equal(gone, []string{r.leader.App}) {
		t.Fatalf("deleted %v, asked for %v", gone, r.deletes.asked)
	}
	r.isUp(t, r.fol.App)
}

// X, then Y, then Z. Z serves the name of X, and the add-on of Y finds its database only through
// the app of Y. So X goes first, and Y stays with its add-on.
func TestOldPrimariesAfterASecondFailover(t *testing.T) {
	r := replaced(t, true)
	x, y := r.leader.App, r.fol.App
	at := mustGet(t, r.store, y)
	at.Tenant = "shop"
	last := r.addFollower(at, true)
	z := last.App
	from := r.look(y) // A follower is a copy of its primary.
	r.set(z, func(n *pgNode) {
		*n = pgNode{up: true, recovery: true, replay: from.wal, timeline: from.timeline, history: from.history}
	})
	r.ctl.mu.Lock()
	r.ctl.apps[z].Meta = map[string]string{"flynn-system-app": "true"}
	r.ctl.mu.Unlock()
	r.after(2 * day)
	r.promote(t, r.two, last)
	if d, ok := r.stamp(y); !ok || !d.Complete() || d.Timeline != 2 {
		t.Fatalf("the second one: %q", r.env(y)[postgres.EnvDeposed])
	}
	if got := r.says(r.h, z); !strings.Contains(got, x+" is removed with its volume after 2027-01-04 10:00 UTC") || !strings.Contains(got, y+" stays: "+x+" names it") {
		t.Errorf("pg:info after 2 days: %q", got)
	}
	r.after(7 * day)
	if r.goes(r.h, y) || !r.goes(r.h, x) {
		t.Fatalf("after 7 days: pg:info %q", r.says(r.h, z))
	}
	if gone := r.deletes.worker(t, 1); !slices.Equal(gone, []string{x}) {
		t.Fatalf("deleted %v", gone)
	}
	r.after(30 * day)
	if r.goes(r.two, y) {
		t.Fatal("the second one is removed although its add-on names it")
	}
	if got := r.says(r.h, z); !strings.Contains(got, y+" stays: the add-on res-2 names it") {
		t.Errorf("pg:info after 30 days: %q", got)
	}
	// It goes with that add-on, as before.
	r.destroy(t, r.h, "res-2")
	if gone := r.deletes.worker(t, 2); !slices.Contains(gone, y) || slices.Contains(gone, z) {
		t.Fatalf("deleted %v", gone)
	}
	r.isUp(t, z)
}

// What the README gives the user to remove one that stays: the mark of a destroyed instance,
// by hand. The watch deletes it, and nothing else.
func TestAnOldPrimaryThatIsMarkedByHandGoes(t *testing.T) {
	r := beforeSwitch(t, true)
	r.set(r.leader.App, func(n *pgNode) { n.killed = true })
	if rec := call(r.h, "POST", "/databases/"+r.fol.App+"/promote", `{"force":true}`); rec.Code != 200 {
		t.Fatalf("promote: %d %s", rec.Code, rec.Body)
	}
	r.after(time.Hour)
	if r.goes(r.h, r.leader.App) {
		t.Fatal("removed without the mark")
	}
	app, err := r.ctl.GetApp(r.leader.App)
	if err != nil {
		t.Fatal(err)
	}
	marked := *app
	marked.Meta = cloneEnv(app.Meta)
	marked.Meta[deletingMeta] = "now"
	if err := r.ctl.UpdateAppMeta(&marked); err != nil {
		t.Fatal(err)
	}
	r.h.reapOrphanInstances(nil)
	if gone := r.deletes.worker(t, 1); !slices.Equal(gone, []string{r.leader.App}) {
		t.Fatalf("deleted %v, asked for %v", gone, r.deletes.asked)
	}
	r.isUp(t, r.fol.App)
}

// The record of which data the old primary had comes from the old primary: its job writes at
// its clean stop what pg_controldata names. A follower that has another database, or other
// data of the same one, has replayed past any position of a primary that began again.
func TestAPrimaryWithOtherDataGetsNoCompleteRecord(t *testing.T) {
	for name, was := range map[string]func(r *oldRig, stopped bool){
		// It came back on an empty volume, took writes, and was stopped before the watch noted it.
		"an empty volume": func(r *oldRig, stopped bool) {
			if !stopped {
				r.losesItsData(r.leader.App)
			}
		},
		// It came back on an older volume of the same database.
		"an older volume": func(r *oldRig, stopped bool) {
			if !stopped {
				n := r.node(r.leader.App)
				r.mu.Lock()
				n.wal = 100
				r.mu.Unlock()
			}
		},
		"another timeline": func(r *oldRig, stopped bool) {
			if stopped {
				r.promoteRig.change(r.leader.App, func(rec *postgres.InstanceRecord) { rec.Timeline++ })
			}
		},
		"an image that does not say which data it has": func(r *oldRig, stopped bool) {
			if stopped {
				r.promoteRig.change(r.leader.App, func(rec *postgres.InstanceRecord) { rec.System, rec.Timeline = "", 0 })
			}
		},
		"": func(*oldRig, bool) {},
	} {
		r := beforeSwitch(t, true)
		old := r.leader.App
		was(r, false)
		rel := r.ctl.runningRelease(old)
		if err := r.ctl.ScaleAppRelease(old, rel, ct.ScaleOptions{Processes: map[string]int{postgres.ProcessName: 0}}); err != nil {
			t.Fatal(err)
		}
		was(r, true)
		end, ok := r.h.stoppedTarget(old, rel)
		if !ok {
			t.Fatalf("%s: no record of the stop", name)
		}
		if _, err := r.h.promoteFollower(r.fol.ID, promoteOptions{PrimaryDown: true, Target: end.wal, ReadAt: end.readAt}); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		d, ok := r.stamp(old)
		if !ok || d.Complete() != (name == "") {
			t.Errorf("%s: the record %q", name, r.env(old)[postgres.EnvDeposed])
		}
		r.after(8 * day)
		if got := r.goes(r.h, old); got != (name == "") {
			t.Errorf("%s: removed %v", name, got)
		}
	}
}

// The same through the watch: the primary on an empty volume was killed after a clean stop.
func TestTheWatchFailsOverFromAPrimaryOnAnEmptyVolume(t *testing.T) {
	r := beforeSwitch(t, true)
	old := r.leader.App
	release := r.ctl.runningRelease(old)
	r.losesItsData(old)
	r.promoteRig.change(old, func(rec *postgres.InstanceRecord) {
		rec.Stopped, rec.WAL, rec.System, rec.Timeline = true, 150, "id-new", 1
	})
	killPrimary(r.promoteRig, r.leader)
	stopped := r.now
	for _, h := range []*handler{r.h, r.two} {
		h.jobs = func(app string) ([]*ct.Job, error) {
			if app != old {
				return r.ctl.JobList(app)
			}
			return []*ct.Job{{ID: "j1", HostID: "h", State: ct.JobStateDown, ReleaseID: release, CreatedAt: &stopped, UpdatedAt: &stopped}}, nil
		}
	}
	down := newFailoverDowntime()
	for elapsed := time.Duration(0); elapsed <= autoFailoverGrace+autoFailoverTick; elapsed += autoFailoverTick {
		r.now = stopped.Add(elapsed)
		r.h.considerFailover(nil, down, r.fol)
	}
	if got := mustGet(t, r.store, r.fol.ID); got.Role != postgres.RolePrimary {
		t.Fatalf("the watch did not fail over: %v", r.ops)
	}
	if d, ok := r.stamp(old); !ok || d.Complete() {
		t.Errorf("the record %q for a primary whose data have another identifier", r.env(old)[postgres.EnvDeposed])
	}
	r.now = stopped.Add(8 * day)
	if r.goes(r.h, old) {
		t.Errorf("the old primary is removed with what it took on its empty volume")
	}
}

// jobsOf makes the controller list jobs for app.
func (r *oldRig) jobsOf(app string, jobs ...*ct.Job) {
	for _, h := range []*handler{r.h, r.two} {
		h.jobs = func(name string) ([]*ct.Job, error) {
			if name != app {
				return r.ctl.JobList(name)
			}
			return jobs, nil
		}
	}
}

// newRelease is what `flynn -a app env:set` and env:unset do: a new release with env changed.
func (r *oldRig) newRelease(app string, change func(env map[string]string)) {
	r.t.Helper()
	rel, err := r.ctl.GetAppRelease(app)
	if err != nil {
		r.t.Fatal(err)
	}
	next := *rel
	next.ID, next.Env = "", cloneEnv(rel.Env)
	change(next.Env)
	if err := r.ctl.CreateRelease(app, &next); err != nil {
		r.t.Fatal(err)
	}
	if err := r.ctl.SetAppRelease(app, next.ID); err != nil {
		r.t.Fatal(err)
	}
}

// The old primary had a job after the switch. Then something writes its release again: a
// promote that is run again, or env:set. The job is older than that release, and still counts.
func TestAJobBeforeANewReleaseOfTheOldPrimaryKeepsIt(t *testing.T) {
	for _, auto := range []bool{false, true} {
		for _, by := range []string{"promote", "env:set"} {
			r := replaced(t, auto)
			old, primary := r.leader.App, r.fol.App
			at := replacedAt.Add(day)
			r.jobsOf(old, &ct.Job{ID: "job-9", State: ct.JobStateDown, CreatedAt: &at, UpdatedAt: &at})
			r.after(2 * day)
			if by == "promote" {
				call(r.h, "POST", "/databases/"+primary+"/promote", "{}")
			} else {
				r.newRelease(old, func(env map[string]string) { env["NOTE"] = "x" })
			}
			r.after(8 * day)
			if got := r.says(r.h, primary); !strings.Contains(got, "it had the job job-9") {
				t.Errorf("auto %v, %s: pg:info %q", auto, by, got)
			}
			if r.goes(r.h, old) {
				t.Errorf("auto %v, %s: removed although it had a job after it was replaced", auto, by)
			}
		}
	}
}

// An update of the cluster writes every row of a stopped job again, with the time of the
// update. Only when a job was made says something.
func TestAnUpdateOfTheClusterDoesNotKeepAnOldPrimary(t *testing.T) {
	r := replaced(t, false)
	old := r.leader.App
	made, updated := replacedAt.Add(-day), replacedAt.Add(3*day)
	r.jobsOf(old, &ct.Job{ID: "job-1", State: ct.JobStateDown, CreatedAt: &made, UpdatedAt: &updated})
	r.after(8 * day)
	if !r.goes(r.h, old) {
		t.Errorf("pg:info %q", r.says(r.h, r.fol.App))
	}
}

// A record counts only when the release that has it already was that of a replaced primary. One
// in the release of a primary is from an earlier life: an API process of an older version made
// it the primary again, or somebody set it. A switch then writes what it knows, and an upgrade
// knows nothing.
func TestARecordFromAnEarlierLifeIsNotKept(t *testing.T) {
	stale := postgres.Deposed{At: replacedAt.Add(-30 * day), System: "id", Timeline: 1, End: 50}.String()
	now := postgres.Deposed{At: replacedAt}.String()
	for _, tc := range []struct {
		was, knows, want string
	}{
		{"primary", "", ""},
		{"primary", now, now},
		{"follower", "", ""},
		{"", "", ""},
		{"deposed", "", stale},
		{"deposed", now, now},
	} {
		inst := &postgres.Instance{App: "postgresql-old", Role: postgres.RoleDeposed, Deposed: tc.knows}
		env := isolatedRoleEnv(inst, map[string]string{"FLYNN_POSTGRES_ROLE": tc.was, postgres.EnvDeposed: stale}, nil)
		if got := env[postgres.EnvDeposed]; got != tc.want {
			t.Errorf("it was %q, the switch knows %q: %q, want %q", tc.was, tc.knows, got, tc.want)
		}
	}
}

// The same through a promote and a failover, which is then removed by no clock.
func TestASwitchReplacesARecordFromAnEarlierLife(t *testing.T) {
	stale := postgres.Deposed{At: replacedAt.Add(-30 * day), System: "id", Timeline: 1, End: 50}.String()
	for _, kind := range []string{"promote", "failover"} {
		r := beforeSwitch(t, true)
		old := r.leader.App
		r.env(old)[postgres.EnvDeposed] = stale
		if kind == "promote" {
			r.promote(t, r.h, r.fol)
		} else {
			killPrimary(r.promoteRig, r.leader)
			if _, err := r.h.promoteFollower(r.fol.ID, promoteOptions{PrimaryDown: true, Force: true}); err != nil {
				t.Fatal(err)
			}
		}
		d, ok := r.stamp(old)
		if !ok || !d.At.Equal(replacedAt) || d.Complete() != (kind == "promote") {
			t.Errorf("%s: the record %q", kind, r.env(old)[postgres.EnvDeposed])
		}
		r.after(8 * day)
		if got := r.goes(r.h, old); got != (kind == "promote") {
			t.Errorf("%s: removed %v", kind, got)
		}
	}
}

// The user took the variable away to keep the old primary. A promote of the new primary that
// is run again does not write it back.
func TestAVariableThatWasTakenAwayIsNotWrittenBack(t *testing.T) {
	for _, auto := range []bool{false, true} {
		for _, h := range []string{"the same process", "the other process"} {
			r := replaced(t, auto)
			old, primary := r.leader.App, r.fol.App
			r.after(day)
			r.newRelease(old, func(env map[string]string) { delete(env, postgres.EnvDeposed) })
			by := r.h
			if h != "the same process" {
				by = r.two
			}
			call(by, "POST", "/databases/"+primary+"/promote", "{}")
			if got := r.env(old)[postgres.EnvDeposed]; got != "" {
				t.Errorf("auto %v, %s: the record is back: %q", auto, h, got)
			}
			r.after(30 * day)
			if r.goes(r.h, old) || r.goes(r.two, old) {
				t.Errorf("auto %v, %s: removed although the user took the variable away", auto, h)
			}
		}
	}
}

// pg:info asks the primary that serves also before the 7 days are over. An answer that cannot
// change makes the line say that the old primary stays, without a date that never comes. One
// that can change leaves the date.
func TestInfoSaysBeforeTheDateThatAnOldPrimaryStays(t *testing.T) {
	for name, tc := range map[string]struct {
		setup func(n *pgNode)
		says  string
	}{
		"other data":          {func(n *pgNode) { n.system = "-of-an-empty-volume" }, "stays: PRIMARY has other data"},
		"no new timeline":     {func(n *pgNode) { n.timeline, n.history = 1, "" }, "stays: PRIMARY does not have all its data"},
		"left before the end": {func(n *pgNode) { n.history = "1\t0/1388\tno recovery target specified\n" }, "stays: PRIMARY does not have all its data"},
		"it does not answer":  {func(n *pgNode) { n.unreadable = true }, "is removed with its volume after 2027-01-04 10:00 UTC"},
		"it is in recovery":   {func(n *pgNode) { n.recovery = true }, "is removed with its volume after 2027-01-04 10:00 UTC"},
		"it has all the data": {func(n *pgNode) {}, "is removed with its volume after 2027-01-04 10:00 UTC"},
	} {
		r := replaced(t, true)
		old, primary := r.leader.App, r.fol.App
		r.after(day)
		r.set(primary, tc.setup)
		want := old + " " + strings.ReplaceAll(tc.says, "PRIMARY", primary)
		if got := r.says(r.h, primary); !strings.HasPrefix(got, want) || strings.Contains(tc.says, "stays") && strings.Contains(got, "2027") {
			t.Errorf("%s: pg:info %q, want %q", name, got, want)
		}
	}
}

// Before its date the reaper asks nothing about an old primary: not the controller for its
// jobs, its releases and the apps that name it, and not the primary that serves.
func TestTheReaperLeavesAnOldPrimaryAloneBeforeItsDate(t *testing.T) {
	r := replaced(t, true)
	old := r.leader.App
	var asked []string
	for _, h := range []*handler{r.h, r.two} {
		h.jobs = func(app string) ([]*ct.Job, error) {
			if app == old {
				asked = append(asked, "its jobs")
			}
			return r.ctl.JobList(app)
		}
	}
	ask := askIdentity
	t.Cleanup(func() { askIdentity = ask })
	askIdentity = func(url string) (string, error) {
		asked = append(asked, "identity")
		return ask(url)
	}
	r.after(7*day - time.Minute)
	if r.goes(r.h, old) || len(asked) > 0 {
		t.Fatalf("before the date: asked %v", asked)
	}
	r.after(7 * day)
	if !r.goes(r.h, old) || len(asked) == 0 {
		t.Fatalf("at the date: asked %v", asked)
	}
}

func (r *oldRig) mark(app string) string {
	a, err := r.ctl.GetApp(app)
	if err != nil {
		return "gone"
	}
	return a.Meta[deletingMeta]
}

// Between the last look at its jobs and the mark, a job of the old primary starts: its host came
// back with one. The plugin asks once more after the mark, takes its mark away, and the old
// primary stays.
func TestAJobThatStartsWhileAnOldPrimaryIsMarkedKeepsIt(t *testing.T) {
	for name, job := range map[string]*ct.Job{
		"it runs":     {ID: "job-9", State: ct.JobStateUp, ReleaseID: "rel-before"},
		"it has been": {ID: "job-9", State: ct.JobStateDown},
	} {
		r := replaced(t, true)
		old, primary := r.leader.App, r.fol.App
		started := false
		for _, h := range []*handler{r.h, r.two} {
			h.jobs = func(app string) ([]*ct.Job, error) {
				if started = started || r.mark(old) != ""; app == old && started {
					return []*ct.Job{job}, nil
				}
				return r.ctl.JobList(app)
			}
		}
		r.after(8 * day)
		r.h.reapOrphanInstances(nil)
		if gone := r.deletes.worker(t, 0); len(gone) != 0 || len(r.deletes.asked) != 0 || r.mark(old) != "" {
			t.Errorf("%s: deleted %v, asked for %v, mark %q", name, gone, r.deletes.asked, r.mark(old))
		}
		if got := r.says(r.h, primary); !strings.Contains(got, old+" stays: it ha") {
			t.Errorf("%s: pg:info %q", name, got)
		}
	}
}

// Somebody marks the old primary by hand in that moment: before the plugin marks it, or after
// it. That mark is theirs. It stays, and the old primary goes by it.
func TestAMarkByHandIsNotTakenAway(t *testing.T) {
	for _, when := range []string{"before the mark of the plugin", "after the mark of the plugin"} {
		r := replaced(t, true)
		old := r.leader.App
		byHand := func() {
			app, err := r.ctl.GetApp(old)
			if err != nil {
				t.Fatal(err)
			}
			marked := *app
			marked.Meta = cloneEnv(app.Meta)
			marked.Meta[deletingMeta] = "now"
			if err := r.ctl.UpdateAppMeta(&marked); err != nil {
				t.Fatal(err)
			}
		}
		looks := 0
		for _, h := range []*handler{r.h, r.two} {
			h.jobs = func(app string) ([]*ct.Job, error) {
				if app != old {
					return r.ctl.JobList(app)
				}
				// The reaper looks, and looks again under the lock. Then it marks.
				if looks++; when == "before the mark of the plugin" && looks == 4 {
					byHand()
				}
				if when == "after the mark of the plugin" && r.mark(old) != "" {
					byHand()
					return []*ct.Job{{ID: "job-9", State: ct.JobStateDown}}, nil
				}
				return r.ctl.JobList(app)
			}
		}
		r.after(8 * day)
		r.h.reapOrphanInstances(nil)
		if got := r.mark(old); got == "" {
			t.Fatalf("%s: the mark is gone after %d looks", when, looks)
		}
		r.h.reapOrphanInstances(nil)
		if gone := r.deletes.worker(t, 1); !slices.Equal(gone, []string{old}) {
			t.Fatalf("%s: deleted %v, asked for %v", when, gone, r.deletes.asked)
		}
	}
}

// upgradedBeforeSwitch is a database whose primary was upgraded and then replaced: it returns the
// old primary, the new one, and what the upgrade put aside for the old one, with the note about
// its data changed by note.
func upgradedBeforeSwitch(t *testing.T, auto bool, note func(meta map[string]string)) (r *oldRig, old, primary, aside string) {
	t.Helper()
	r = beforeSwitch(t, auto)
	old, primary = r.leader.App, r.fol.App
	aside = old + "-retired1"
	r.store.SetLiveProgress(nil)
	r.onRestart = func(app string, rel *ct.Release) {
		if from := r.ctl.serving(rel.Env["FLYNN_POSTGRES_LEADER"]); from != "" && rel.Env["FLYNN_POSTGRES_ROLE"] == "follower" {
			src, n := r.node(from), r.node(app)
			r.mu.Lock()
			n.system, n.replay, n.dataLocks, n.timeline, n.history = src.system, src.wal, src.dataLocks, src.timeline, src.history
			r.mu.Unlock()
		}
	}
	if _, err := r.upgrades(mustGet(t, r.store, old), r.h.upgradeOptions("logical", "")); err != nil {
		t.Fatal(err)
	}
	app, err := r.ctl.GetApp(aside)
	if err != nil {
		t.Fatalf("the upgrade put nothing aside: %v; apps %v", err, r.left())
	}
	r.ctl.mu.Lock()
	for _, a := range r.ctl.apps {
		if a.ID == app.ID {
			note(a.Meta)
		}
	}
	r.ctl.mu.Unlock()
	r.promote(t, r.h, mustGet(t, r.store, primary))
	r.gone(primary + "-retired1") // It goes a week after the upgrade, before the old primary.
	return r, old, primary, aside
}

// gone is what the controller does with an app that it was asked to delete.
func (r *oldRig) gone(name string) {
	r.ctl.mu.Lock()
	defer r.ctl.mu.Unlock()
	for id, a := range r.ctl.apps {
		if a.Name == name {
			delete(r.ctl.apps, id)
		}
	}
}

// What an upgrade put aside for the old primary can be the last copy of other data. The removal
// proves nothing about it, so both stay until somebody removes that copy.
func TestAnOldPrimaryStaysWithWhatAnUpgradePutAside(t *testing.T) {
	for _, auto := range []bool{false, true} {
		for name, note := range map[string]func(map[string]string){
			"the same data":                func(map[string]string) {},
			"put aside by an older plugin": func(meta map[string]string) { delete(meta, dataMeta) },
			"other data than the primary":  func(meta map[string]string) { meta[dataMeta] = "another-system" },
		} {
			t.Run(fmt.Sprintf("%s, auto-failover %v", name, auto), func(t *testing.T) {
				r, old, primary, aside := upgradedBeforeSwitch(t, auto, note)
				says := func() string {
					lines, err := r.h.oldPrimaries(mustGet(t, r.store, primary))
					if err != nil {
						t.Fatal(err)
					}
					return strings.Join(lines, "\n")
				}
				for _, d := range []time.Duration{6, 8, 30} {
					r.after(d * day)
					if says := says(); !strings.HasPrefix(says, old+" stays: ") || !strings.Contains(says, "flynn -a "+aside+" apps:destroy") {
						t.Errorf("day %d: info says %q", d, says)
					}
					if r.goes(r.h, old) || r.marked(t, aside) || slices.Contains(r.deletes.asked, aside) {
						t.Fatalf("day %d: removed; asked %v", d, r.deletes.asked)
					}
				}
				r.gone(aside)
				if !r.goes(r.h, old) {
					t.Errorf("the old primary stays without that copy: %s", says())
				}
			})
		}
	}
}

// An add-on keeps the ID of the instance that it was made with. After the promote it names the
// new primary all the same, so the ID keeps nothing.
func TestTheIDInItsAddOnDoesNotKeepAnOldPrimary(t *testing.T) {
	for _, auto := range []bool{false, true} {
		r := replaced(t, auto)
		old, primary := r.leader.App, r.fol.App
		r.ctl.mu.Lock()
		env := r.ctl.resources[0].Env
		env[postgres.ResourceIDEnv] = r.leader.ID
		r.ctl.mu.Unlock()
		if env["FLYNN_POSTGRES"] != primary {
			t.Fatalf("auto %v: the add-on names %q", auto, env["FLYNN_POSTGRES"])
		}
		r.after(8 * day)
		if !r.goes(r.h, old) {
			t.Errorf("auto %v: %s", auto, r.says(r.h, primary))
		}
	}
}

// After the promote no add-on names the old primary. Its accounts are then those of the primary
// that took its place, so a variable in another app of them keeps it, and one of a stranger does not.
func TestAVariableInAnotherAppOfTheAccountKeepsAnOldPrimary(t *testing.T) {
	for owner, stays := range map[string]bool{"user:ada": true, "user:team": true, "user:eve": false} {
		r := replaced(t, false)
		old, primary := r.leader.App, r.fol.App
		r.ctl.addApp("reports", map[string]string{"DB_HOST": "leader." + old + ".discoverd"})
		r.ctl.mu.Lock()
		r.ctl.apps["reports"].OwnerAccount = owner
		// The add-ons are of one account, and an app of another one is attached.
		r.ctl.apps["shop"].OwnerAccount = "user:team"
		for _, res := range r.ctl.resources {
			res.OwnerAccount = "user:ada"
		}
		r.ctl.resources[0].Apps = []string{r.ctl.apps["shop"].ID}
		r.ctl.mu.Unlock()
		r.after(8 * day)
		if r.goes(r.h, old) == stays || r.goes(r.two, old) == stays {
			t.Errorf("a variable in an app of %s: removed %v; pg:info %q", owner, stays, r.says(r.h, primary))
		}
		if got := r.says(r.two, primary); stays && !strings.Contains(got, "stays: the app reports names it") {
			t.Errorf("a variable in an app of %s: pg:info %q", owner, got)
		}
	}
}
