package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/randy-girard/flynn-plugin-postgres"
	ct "github.com/randy-girard/flynn/controller/types"
	"github.com/randy-girard/flynn/pkg/pluginkit"
)

// DATA-21: two changes of one database at the same time, also when the first one
// died in the middle, and also when the other API process does the second one.

// overlapRig is newPromoteRig with an app on the primary, the resources of both
// instances and the other API process.
func overlapRig(t *testing.T, auto bool) (rig *promoteRig, two *handler, leader, fol *postgres.Instance) {
	t.Helper()
	rig, leader, fol = newPromoteRig(t, auto)
	pause := settleAgain
	settleAgain = 0
	t.Cleanup(func() { settleAgain = pause })
	rig.ctl.listApps = true
	for _, app := range []string{leader.App, fol.App} {
		rig.ctl.apps[app].Meta = map[string]string{"flynn-system-app": "true"}
	}
	url := leader.ConnectionURL()
	rig.ctl.addApp("shop", map[string]string{"DATABASE_URL": url, "FLYNN_POSTGRES": leader.App})
	rig.ctl.resources = []*ct.Resource{
		{ID: "res-1", ExternalID: "/databases/" + leader.ID, Apps: []string{"shop"}, Env: map[string]string{"DATABASE_URL": url, "FLYNN_POSTGRES": leader.App}},
		{ID: "res-2", ExternalID: "/databases/" + fol.ID, Env: map[string]string{"FLYNN_POSTGRES": fol.App}},
	}
	rig.store.LoadMissing = func(ref string) *postgres.Instance { return loadLivePostgres(rig.ctl, ref) }
	two = rig.otherProcess()
	two.adoptFailoverTargets(rig.ctl)
	return rig, two, leader, fol
}

func (r *promoteRig) jobs(app string) (n int) {
	r.ctl.mu.Lock()
	defer r.ctl.mu.Unlock()
	for _, count := range r.ctl.scale[r.ctl.key(app)] {
		n += count
	}
	return n
}

// shopOn is the instance app that shop connects to.
func (r *promoteRig) shopOn() string {
	return appFromURL(r.ctl.currentRelease(r.t, "shop").Env["DATABASE_URL"])
}

// upgradeAtReplacement runs pg:upgrade until the replacement nf of the follower
// copies the new primary. finish lets the copy end and returns the task.
func upgradeAtReplacement(t *testing.T, auto bool) (rig *promoteRig, two *handler, leader, fol *postgres.Instance, nf string, finish func() *postgres.Task) {
	t.Helper()
	rig, two, leader, fol = overlapRig(t, auto)
	rig.store.SetLiveProgress(nil) // a copy is complete when its job has started
	copying, done := make(chan string, 1), make(chan struct{})
	var once sync.Once
	rig.onRestart = func(app string, rel *ct.Release) {
		if app == fol.App || rel.Env["FLYNN_POSTGRES_ROLE"] != "follower" {
			return
		}
		rig.node(app).replay = 6000
		if now, _ := rig.ctl.GetApp(leader.App); now != nil && now.ID != "id-"+leader.App {
			once.Do(func() { copying <- app; <-done })
		}
	}
	task, err := rig.h.startUpgrade(leader.ID, rig.h.upgradeOptions(postgres.ModeLogical, ""))
	if err != nil {
		t.Fatal(err)
	}
	select {
	case nf = <-copying:
	case <-time.After(20 * time.Second):
		t.Fatal("no replacement of the follower was started")
	}
	rig.node(fol.App).replay = 6000
	return rig, two, leader, fol, nf, func() *postgres.Task {
		close(done)
		for end := time.Now().Add(20 * time.Second); ; time.Sleep(5 * time.Millisecond) {
			task, err := rig.store.GetTask(task.ID)
			if err != nil {
				t.Fatal(err)
			}
			if task.Status == postgres.TaskDone || task.Status == postgres.TaskFailed {
				return task
			}
			if time.Now().After(end) {
				t.Fatalf("the upgrade still runs: %s", task.Status)
			}
		}
	}
}

// Until its replacement has copied the new primary, a follower of an upgraded
// database can be promoted, unfollowed or destroyed. The upgrade must not
// replace it then: it can be the only copy of what clients wrote.
func TestUpgradeLeavesAFollowerThatIsNoneAnyMore(t *testing.T) {
	for _, what := range []string{"unfollow", "promote", "promote auto-failover", "destroy"} {
		for _, other := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, other process %v", what, other), func(t *testing.T) {
				rig, two, leader, fol, nf, finish := upgradeAtReplacement(t, what == "promote auto-failover")
				api := &promoteRig{h: rig.h}
				if other {
					two.adoptFailoverTargets(rig.ctl)
					api.h = two
				}
				verb, _, _ := strings.Cut(what, " ")
				rec := api.post("/databases/"+fol.App+"/"+verb, "{}")
				if verb == "destroy" {
					rec = api.del("/databases?id=/databases/" + fol.ID)
				}
				if rec.Code != http.StatusOK {
					t.Fatalf("%s: %d %s", what, rec.Code, rec.Body)
				}
				task := finish()
				gone, stays := []string{"id-" + nf}, "id-"+fol.App
				if verb == "destroy" {
					gone, stays = append(gone, "id-"+fol.App), ""
				}
				for _, id := range gone {
					if app, err := rig.ctl.GetApp(id); err == nil {
						t.Errorf("%s is left behind as %s", id, app.Name)
					}
				}
				if app, err := rig.ctl.GetApp(stays); stays != "" && (err != nil || app.Name != fol.App || rig.jobs(stays) != 1) {
					t.Fatalf("%s: %v, %v; task %s %s", fol.App, app, err, task.Status, task.Error)
				}
				switch verb {
				case "promote":
					if got := rig.primaries(); len(got) != 1 || got[0] != fol.App {
						t.Errorf("primaries %v, want %s", got, fol.App)
					}
					if task.Status != postgres.TaskFailed || strings.Contains(task.Error, "serves") || !strings.Contains(task.Error, "pg:upgrade "+fol.App) {
						t.Errorf("the user is told %s %q", task.Status, task.Error)
					}
				case "unfollow":
					if got := rig.primaries(); len(got) != 2 || !slices.Contains(got, fol.App) {
						t.Errorf("primaries %v", got)
					}
					fallthrough
				default:
					if task.Status != postgres.TaskDone {
						t.Errorf("task %s: %s", task.Status, task.Error)
					}
				}
				for name, h := range map[string]*handler{"this": rig.h, "the other": two} {
					h.adoptFailoverTargets(rig.ctl)
					if got := h.store.Known(nf); got != nil {
						t.Errorf("%s process still lists the replacement as %s", name, got.App)
					}
					if _, err := h.refreshInstance(leader.App); err != nil {
						t.Error(err)
					}
					if verb == "destroy" {
						continue
					}
					if got, err := h.refreshInstance(fol.App); err != nil || got.Role == postgres.RoleFollower || got.LeaderID != "" {
						t.Errorf("%s process has %+v, %v", name, got, err)
					}
				}
			})
		}
	}
}

// The replacement is in the list of followers too. When it was promoted or
// unfollowed before it has the name, it can be the only copy as well.
func TestUpgradeKeepsAReplacementThatBecameAPrimary(t *testing.T) {
	for _, verb := range []string{"promote", "unfollow"} {
		rig, two, leader, fol := overlapRig(t, false)
		nf := rig.addFollower(mustGet(t, rig.store, leader.ID), false)
		rig.ctl.apps[nf.App].Meta = map[string]string{"flynn-system-app": "true"}
		old := mustGet(t, rig.store, fol.ID)
		if rec := (&promoteRig{h: two}).post("/databases/"+nf.App+"/"+verb, "{}"); rec.Code != http.StatusOK {
			t.Fatalf("%s: %d %s", verb, rec.Code, rec.Body)
		}
		rig.clearOps()
		if err := rig.h.afterReplace()(old, nf); err == nil || !strings.Contains(err.Error(), nf.App) || errors.Is(err, postgres.ErrPrimaryLeft) != (verb == "promote") {
			t.Errorf("%s: err %v", verb, err)
		}
		// What the upgrade does after that error.
		if err := rig.h.afterDrop()(nf); err == nil {
			t.Errorf("%s: %s is dropped", verb, nf.App)
		}
		if ops := append(rig.opsWith("scale "), rig.opsWith("delete ")...); len(ops) != 0 {
			t.Errorf("%s: %v", verb, ops)
		}
	}
}

// A replacement that cannot start under the name of the follower goes, and the
// follower serves again.
func TestUpgradeKeepsAFollowerWhoseReplacementFails(t *testing.T) {
	for _, what := range []string{"rename", "start"} {
		rig, _, leader, fol, nf, finish := upgradeAtReplacement(t, false)
		switch what {
		case "rename":
			rig.ctl.failUpdate = func(app *ct.App) error {
				if app.ID == "id-"+nf && app.Name == fol.App {
					return errors.New("controller: 500")
				}
				return nil
			}
		case "start":
			rig.h.client = &pendingCtl{promoteCtl: rig.ctl, app: nf, name: fol.App}
		}
		task := finish()
		if task.Status != postgres.TaskFailed || !strings.Contains(task.Error, leader.App+" is upgraded and serves") {
			t.Errorf("%s: task %s: %s", what, task.Status, task.Error)
		}
		if app, err := rig.ctl.GetApp(fol.App); err != nil || app.ID != "id-"+fol.App || rig.jobs(fol.App) != 1 {
			t.Errorf("%s: %s is %v, %v with %d jobs", what, fol.App, app, err, rig.jobs(fol.App))
		}
		if _, err := rig.ctl.GetApp("id-" + nf); err == nil {
			t.Errorf("%s: the replacement is left behind", what)
		}
		if len(rig.marked()) != 0 {
			t.Errorf("%s: stored %v", what, rig.marked())
		}
	}
}

// pendingCtl has no host for the job of app under name.
type pendingCtl struct {
	*promoteCtl
	app, name string
}

func (c *pendingCtl) placed(app string) bool {
	now, err := c.promoteCtl.GetApp(app)
	return err != nil || now.ID != "id-"+c.app || now.Name != c.name
}

func (c *pendingCtl) ScaleAppRelease(app, id string, opts ct.ScaleOptions) error {
	err := c.promoteCtl.ScaleAppRelease(app, id, opts)
	if opts.Processes[postgres.ProcessName] > 0 && !c.placed(app) {
		return errors.New("timed out waiting for the job")
	}
	return err
}

func (c *pendingCtl) JobList(app string) ([]*ct.Job, error) {
	jobs, err := c.promoteCtl.JobList(app)
	for _, j := range jobs {
		if !c.placed(app) {
			j.State = ct.JobStatePending
		}
	}
	return jobs, err
}

// The API process dies at every step that puts the replacement in place of the
// follower. The other process ends that, and the name has a running follower.
func TestOtherProcessSettlesACrashedFollowerReplacement(t *testing.T) {
	for at, crashed := 1, true; crashed; at++ {
		for _, after := range []bool{false, true} {
			rig, two, leader, fol := overlapRig(t, false)
			rig.ctl.addApp("reports", map[string]string{"DATABASE_URL": fol.ConnectionURL()})
			rig.ctl.resources[1].Apps = []string{"reports"}
			nf := rig.addFollower(mustGet(t, rig.store, leader.ID), false)
			rig.ctl.apps[nf.App].Meta = map[string]string{"flynn-system-app": "true"}
			ctl := &crashCtl{promoteCtl: rig.ctl, at: at, after: after}
			rig.h.client = ctl
			crashed = crashes(func() {
				if err := rig.h.afterReplace()(mustGet(t, rig.store, fol.ID), mustGet(t, rig.store, nf.ID)); err != nil {
					t.Fatal(err)
				}
			})
			if !crashed {
				break
			}
			rig.h.client = rig.ctl
			stored := len(rig.marked()) != 0
			two.settleSwitches(newFailoverDowntime())
			name := fmt.Sprintf("crash at %q, written=%v", ctl.op, after)
			if got := rig.marked(); len(got) != 0 {
				t.Errorf("%s: stored on %v", name, got)
			}
			app, err := rig.ctl.GetApp(fol.App)
			if err != nil || rig.jobs(app.ID) != 1 || !rig.node(strings.TrimPrefix(app.ID, "id-")).recovery {
				t.Errorf("%s: %s has no running follower: %v, %v", name, fol.App, app, err)
				continue
			}
			// Before the first step nothing is stored, and the copy is an orphan. After
			// the last one the reaper finds the old app.
			_, oldErr := rig.ctl.GetApp("id-" + fol.App)
			_, newErr := rig.ctl.GetApp("id-" + nf.App)
			if oldErr == nil && newErr == nil && stored {
				t.Errorf("%s: both the old and the new follower are left", name)
			}
			if got := appFromURL(rig.ctl.currentRelease(t, "reports").Env["DATABASE_URL"]); got != fol.App {
				t.Errorf("%s: its app is on %s", name, got)
			}
			if got := rig.primaries(); len(got) != 1 || got[0] != leader.App {
				t.Errorf("%s: primaries %v", name, got)
			}
			if got, err := two.refreshInstance(fol.App); err != nil || got.Role != postgres.RoleFollower {
				t.Errorf("%s: the other process has %+v, %v", name, got, err)
			}
			if got, err := two.refreshFollowers(mustGet(t, two.store, leader.App)); err != nil || len(got) > 2 || app.ID != "id-"+fol.App && len(got) != 1 {
				t.Errorf("%s: followers %v, %v", name, got, err)
			}
		}
	}
}

// A promote of the old or of the new follower died before the upgrade puts one in
// place of the other. That promote ends first.
func TestFollowerReplacementSettlesACrashedPromote(t *testing.T) {
	for _, which := range []string{"old", "new"} {
		rig, two, leader, fol := overlapRig(t, false)
		nf := rig.addFollower(mustGet(t, rig.store, leader.ID), false)
		rig.ctl.apps[nf.App].Meta = map[string]string{"flynn-system-app": "true"}
		promoted := map[string]*postgres.Instance{"old": fol, "new": nf}[which]
		ctl := &crashCtl{promoteCtl: rig.ctl, at: 3, after: true}
		rig.h.client = ctl
		if !crashes(func() { _, _ = rig.h.promoteFollower(promoted.ID, promoteOptions{}) }) || len(rig.marked()) != 1 {
			t.Fatalf("no crash in the switch; stored %v", rig.marked())
		}
		rig.h.client = rig.ctl
		next, err := two.refreshInstance(nf.App)
		if err != nil {
			t.Fatal(err)
		}
		if err := two.afterReplace()(mustGet(t, two.store, fol.App), next); err != nil {
			t.Errorf("%s, crash after %q: %v", which, ctl.op, err)
		}
		if got := rig.primaries(); len(got) != 1 || got[0] != leader.App || len(rig.marked()) != 0 {
			t.Errorf("%s: primaries %v, stored %v", which, got, rig.marked())
		}
		if app, err := rig.ctl.GetApp(fol.App); err != nil || app.ID != "id-"+nf.App || rig.jobs(app.ID) != 1 {
			t.Errorf("%s: %s is %v, %v", which, fol.App, app, err)
		}
	}
}

// The process of an upgrade died. Until that is settled the primary's name can
// be on the copy or on the old app, so a promote of a follower settles it first,
// and a failover waits.
func TestPromoteSettlesACrashedUpgradeOfThePrimary(t *testing.T) {
	for _, how := range []string{"promote", "promote --force", "failover"} {
		for _, auto := range []bool{false, true} {
			if how == "failover" && !auto {
				continue
			}
			for at, crashed := 1, true; crashed; at++ {
				rig, two, leader, fol := overlapRig(t, auto)
				next := rig.addFollower(mustGet(t, rig.store, leader.ID), false)
				rig.ctl.apps[next.App].Meta = map[string]string{"flynn-system-app": "true"}
				ctl := &crashCtl{promoteCtl: rig.ctl, at: at, after: true}
				rig.h.client = ctl
				crashed = crashes(func() {
					if err := rig.h.upgradeSwitch(mustGet(t, rig.store, next.ID), mustGet(t, rig.store, leader.ID)); err != nil {
						t.Fatal(err)
					}
				})
				if !crashed {
					break
				}
				rig.h.client = rig.ctl
				name := fmt.Sprintf("%s, auto %v, crash after %q", how, auto, ctl.op)
				_, err := two.promoteFollower(fol.App, promoteOptions{Force: how == "promote --force", PrimaryDown: how == "failover", Target: 5000})
				if how == "failover" {
					if err == nil {
						t.Errorf("%s: promoted during the switch", name)
					}
				} else if err != nil {
					t.Errorf("%s: %v", name, err)
				}
				for range 2 {
					two.settleSwitches(newFailoverDowntime())
				}
				if got := rig.primaries(); len(got) != 1 || len(rig.marked()) != 0 {
					t.Errorf("%s: primaries %v, stored %v", name, got, rig.marked())
				} else if err == nil && got[0] != fol.App {
					t.Errorf("%s: promoted, but the primary is %s", name, got[0])
				}
			}
		}
	}
}

// The promote of another follower died after that one had opened. The next
// promote finishes it, and must not go on with the primary from before.
func TestPromoteAfterACrashedPromoteOfAnotherFollower(t *testing.T) {
	rig, two, leader, fol := overlapRig(t, false)
	third := rig.addFollower(leader, false)
	rig.ctl.apps[third.App].Meta = map[string]string{"flynn-system-app": "true"}
	promoteThenCrash(t, rig, third)
	_, err := two.promoteFollower(fol.App, promoteOptions{})
	if err == nil || !strings.Contains(err.Error(), third.App+" was promoted in place of "+leader.App) {
		t.Fatalf("err %v", err)
	}
	if got := rig.primaries(); len(got) != 1 || got[0] != third.App || rig.shopOn() != third.App || len(rig.marked()) != 0 {
		t.Fatalf("primaries %v, the app is on %s, stored %v", got, rig.shopOn(), rig.marked())
	}
	if _, err := two.promoteFollower(fol.App, promoteOptions{}); err != nil || rig.shopOn() != fol.App {
		t.Fatalf("again: %v, the app is on %s", err, rig.shopOn())
	}
}

// oneErrorCtl fails the first read of the release of app, or of all resources.
type oneErrorCtl struct {
	*promoteCtl
	app    string
	failed bool
}

func (c *oneErrorCtl) GetAppRelease(app string) (*ct.Release, error) {
	if c.app != "" && !c.failed && c.key(app) == c.app {
		c.failed = true
		return nil, errors.New("controller: 503")
	}
	return c.promoteCtl.GetAppRelease(app)
}

func (c *oneErrorCtl) ResourceListAll() ([]*ct.Resource, error) {
	if c.app == "" && !c.failed {
		c.failed = true
		return nil, errors.New("controller: 503")
	}
	return c.promoteCtl.ResourceListAll()
}

// promoteThenCrash promotes fol in a process that dies as soon as the new
// primary has opened.
func promoteThenCrash(t *testing.T, rig *promoteRig, fol *postgres.Instance) {
	t.Helper()
	ctl := &crashCtl{promoteCtl: rig.ctl, at: -1}
	rig.h.client = ctl
	rig.onRestart = func(app string, rel *ct.Release) {
		if app == fol.App && rel.Env["FLYNN_POSTGRES_ROLE"] == "primary" && ctl.at < 0 {
			ctl.at = ctl.n + 1
		}
	}
	if !crashes(func() { _, _ = rig.h.promoteFollower(fol.ID, promoteOptions{}) }) {
		t.Fatal("no crash")
	}
	rig.h.client, rig.onRestart = rig.ctl, nil
}

// One controller error while the watch finishes a promote must not leave the
// apps on the stopped primary.
func TestSettledPromoteTriesTheRestAgain(t *testing.T) {
	for _, what := range []string{"the release of another instance", "the resources", "a deploy"} {
		rig, two, _, fol := overlapRig(t, false)
		faulty := &oneErrorCtl{promoteCtl: rig.ctl}
		if what == "the release of another instance" {
			faulty.app = rig.addPrimary("else").App
		}
		two.adoptFailoverTargets(rig.ctl)
		promoteThenCrash(t, rig, fol)
		two.client = faulty
		if what == "a deploy" {
			faulty.failed = true
			rig.ctl.failDeploy = map[string]error{"shop": errors.New("no host")}
		}
		down := newFailoverDowntime()
		two.settleSwitches(down)
		if !faulty.failed {
			t.Fatalf("%s: no error", what)
		}
		rig.ctl.failDeploy = nil
		two.settleSwitches(down)
		if got := rig.shopOn(); got != fol.App || len(rig.marked()) != 0 {
			t.Errorf("%s: the app is on %s, want %s; stored %v", what, got, fol.App, rig.marked())
		}
	}
}

// What cannot be finished must not hold up failovers for ever. The user gets
// the command that repeats it.
func TestSettlingGivesUpAndNamesTheCommand(t *testing.T) {
	for _, command := range []bool{false, true} {
		rig, two, _, fol := overlapRig(t, false)
		var mu sync.Mutex
		var lines []string
		writeResourceLog = func(_ *handler, app, line string) {
			mu.Lock()
			defer mu.Unlock()
			lines = append(lines, app+" "+line)
		}
		promoteThenCrash(t, rig, fol)
		rig.ctl.failDeploy = map[string]error{"shop": errors.New("no host")}
		down, now := newFailoverDowntime(), time.Now()
		two.clock = func() time.Time { return now }
		for range 5 {
			two.settleSwitches(down)
			if len(rig.marked()) != 1 {
				t.Fatal("gave up too early")
			}
			now = now.Add(finishWait / 5)
		}
		if command {
			// It does the same itself, says what fails, and leaves the rest to the watch.
			if _, err := two.promoteFollower(fol.App, promoteOptions{}); err == nil || !strings.Contains(err.Error(), "no host") || len(rig.marked()) != 1 {
				t.Errorf("err %v, stored on %v", err, rig.marked())
			}
		}
		two.settleSwitches(down)
		mu.Lock()
		said := strings.Join(lines, "\n")
		mu.Unlock()
		if !strings.Contains(said, fol.App+" ") || !strings.Contains(said, "pg:promote "+fol.App) || !strings.Contains(said, "no host") {
			t.Errorf("the log of %s says %q", fol.App, said)
		}
		if len(rig.marked()) != 0 {
			t.Errorf("command %v: still stored on %v", command, rig.marked())
		}
		rig.ctl.failDeploy = nil
		if _, err := two.promoteFollower(fol.App, promoteOptions{}); err != nil || rig.shopOn() != fol.App {
			t.Errorf("command %v: pg:promote again: %v, the app is on %s", command, err, rig.shopOn())
		}
	}
}

// A stored switch keeps a failover away only while it can still be undone.
func TestFailoverWaitsOnlyForAnUndecidedSwitch(t *testing.T) {
	for _, opened := range []bool{true, false} {
		rig, two, leader, fol := overlapRig(t, false)
		if opened {
			promoteThenCrash(t, rig, fol)
		} else {
			rig.h.client = &crashCtl{promoteCtl: rig.ctl, at: 6}
			if !crashes(func() { _, _ = rig.h.promoteFollower(fol.ID, promoteOptions{}) }) {
				t.Fatal("no crash")
			}
		}
		for _, app := range []string{fol.App, leader.App} {
			if err := two.refuseUndecided(app); len(rig.marked()) != 1 || (err == nil) != opened {
				t.Errorf("opened %v: %v; stored %v", opened, err, rig.marked())
			}
		}
	}
}

// The other process ran a failover: the leader serves an older name since. A
// process that has not seen that yet promotes with the name.
func TestPromoteTakesTheNameFromTheLiveLeader(t *testing.T) {
	const alias = "postgresql-gone-22222"
	rig, two, leader, fol := overlapRig(t, true)
	if got := mustGet(t, two.store, leader.App); got.ServiceAlias != "" {
		t.Fatalf("alias %q", got.ServiceAlias)
	}
	rig.ctl.releases[rig.ctl.current[leader.App]].Env[postgres.EnvServiceAlias] = alias
	if _, err := two.promoteFollower(fol.App, promoteOptions{}); err != nil {
		t.Fatal(err)
	}
	if got := rig.ctl.releases[rig.ctl.runningRelease(fol.App)].Env[postgres.EnvServiceAlias]; got != alias {
		t.Fatalf("the new primary serves %q, the apps use %q", got, alias)
	}
}

// onStopCtl runs do once, when app was asked to stop.
type onStopCtl struct {
	*promoteCtl
	app string
	do  func()
}

func (c *onStopCtl) ScaleAppRelease(app, id string, opts ct.ScaleOptions) error {
	err := c.promoteCtl.ScaleAppRelease(app, id, opts)
	if do := c.do; do != nil && opts.Processes[postgres.ProcessName] == 0 && c.key(app) == c.app {
		c.do = nil
		do()
	}
	return err
}

// pg:maintenance restarts a follower on the current image. An unfollow or a
// promote at the same time must not be undone by that.
func TestImageRefreshOfAFollowerTakesTheLock(t *testing.T) {
	stale := func(t *testing.T) (*promoteRig, *handler, *postgres.Instance) {
		rig, two, _, fol := overlapRig(t, false)
		rel := rig.ctl.releases[rig.ctl.current[fol.App]]
		rel.ArtifactIDs, rel.Env["ENGINE_VERSION"] = []string{"img-before"}, postgres.EngineVersion()
		return rig, two, fol
	}
	t.Run("unfollow during the refresh", func(t *testing.T) {
		rig, two, fol := stale(t)
		var err error
		rig.h.client = &onStopCtl{promoteCtl: rig.ctl, app: fol.App, do: func() { _, err = two.unfollowFollower(fol.App) }}
		if err := rig.h.refreshInstanceImage(mustGet(t, rig.store, fol.ID)); err != nil {
			t.Fatal(err)
		}
		if !errors.Is(err, pluginkit.ErrLocked) {
			t.Errorf("unfollow: %v", err)
		}
		if rig.jobs(fol.App) != 1 {
			t.Errorf("%d jobs", rig.jobs(fol.App))
		}
	})
	for _, what := range []string{"promote", "unfollow"} {
		t.Run("refresh during "+what, func(t *testing.T) {
			rig, two, fol := stale(t)
			snap := *mustGet(t, two.store, fol.App)
			var err error
			rig.onRestart = func(app string, rel *ct.Release) {
				if app == fol.App && rel.Env["FLYNN_POSTGRES_ROLE"] == "primary" && err == nil {
					err = two.refreshInstanceImage(&snap)
				}
			}
			if rec := rig.post("/databases/"+fol.App+"/"+what, "{}"); rec.Code != http.StatusOK {
				t.Fatalf("%d %s", rec.Code, rec.Body)
			}
			if !errors.Is(err, pluginkit.ErrLocked) {
				t.Errorf("refresh: %v", err)
			}
			if role := rig.ctl.currentRelease(t, fol.App).Env["FLYNN_POSTGRES_ROLE"]; rig.jobs(fol.App) != 1 || role == "follower" {
				t.Errorf("%d jobs, role %s", rig.jobs(fol.App), role)
			}
		})
	}
	t.Run("in place, after a promote", func(t *testing.T) {
		rig, _, leader, fol := overlapRig(t, false)
		if _, err := rig.h.promoteFollower(fol.ID, promoteOptions{}); err != nil {
			t.Fatal(err)
		}
		rig.ctl.releases[rig.ctl.current[leader.App]].ArtifactIDs = []string{"img-before"}
		rig.clearOps()
		if err := rig.h.refreshPrimaryInPlace(leader); err != nil || len(rig.opsWith("scale ")) != 0 {
			t.Errorf("the retired primary: err %v, ops %v", err, rig.ops)
		}
	})
	t.Run("refresh after a crashed switch", func(t *testing.T) {
		rig, two, fol := stale(t)
		promoteThenCrash(t, rig, fol)
		rig.clearOps()
		if err := two.refreshInstanceImage(mustGet(t, two.store, fol.App)); err == nil || len(rig.opsWith("scale ")) != 0 {
			t.Errorf("err %v, ops %v", err, rig.ops)
		}
	})
}

// The unfollow of a follower whose promote died in the middle ends that promote
// itself. That needs the lock of the leader, which the unfollow takes later.
func TestUnfollowSettlesACrashedPromote(t *testing.T) {
	rig, two, leader, fol := overlapRig(t, false)
	ctl := &crashCtl{promoteCtl: rig.ctl, at: 3, after: true}
	rig.h.client = ctl
	if !crashes(func() { _, _ = rig.h.promoteFollower(fol.ID, promoteOptions{}) }) || len(rig.marked()) != 1 {
		t.Fatalf("no crash in the switch; stored %v", rig.marked())
	}
	rig.h.client = rig.ctl
	if _, err := two.unfollowFollower(fol.App); err != nil {
		t.Fatalf("crash after %q: %v", ctl.op, err)
	}
	got := rig.primaries()
	slices.Sort(got)
	want := []string{leader.App, fol.App}
	slices.Sort(want)
	if !slices.Equal(got, want) || len(rig.marked()) != 0 {
		t.Fatalf("primaries %v, want %v; stored %v", got, want, rig.marked())
	}
}

// A promote again finishes the work of an earlier one with the old primary, so
// it needs the lock of that too.
func TestPromoteAgainTakesTheLockOfTheOldPrimary(t *testing.T) {
	rig, two, leader, fol := overlapRig(t, false)
	rig.ctl.failDeploy = map[string]error{"shop": errors.New("no host")}
	if _, err := rig.h.promoteFollower(fol.ID, promoteOptions{}); err == nil {
		t.Fatal("no error")
	}
	rig.ctl.failDeploy = nil
	_, release, err := two.claim(leader.App)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rig.h.promoteFollower(fol.ID, promoteOptions{}); !errors.Is(err, pluginkit.ErrLocked) {
		t.Errorf("err %v", err)
	}
	release()
	if _, err := rig.h.promoteFollower(fol.ID, promoteOptions{}); err != nil || rig.shopOn() != fol.App {
		t.Errorf("err %v, the app is on %s", err, rig.shopOn())
	}
}

// A refusal gives the real reason when the controller does not answer.
func TestRefusalsDoNotBlameTheInstance(t *testing.T) {
	rig, _, leader, fol := overlapRig(t, true)
	rig.h.client = &noAppCtl{promoteCtl: rig.ctl}
	if err := rig.h.checkRoles(leader.App, fol.App); err == nil || strings.Contains(err.Error(), "removed") || !strings.Contains(err.Error(), "503") {
		t.Errorf("err %v", err)
	}
	rig.h.client = rig.ctl
	rig.h.jobs = func(string) ([]*ct.Job, error) { return nil, errors.New("controller: 503") }
	if _, err := rig.h.promoteFollower(fol.ID, promoteOptions{PrimaryDown: true, Target: 5000}); err == nil || strings.Contains(err.Error(), "any more") {
		t.Errorf("err %v", err)
	}
}

// noAppCtl answers the first read of an app and fails the next ones.
type noAppCtl struct {
	*promoteCtl
	reads int
}

func (c *noAppCtl) GetApp(app string) (*ct.App, error) {
	if c.reads++; c.reads > 1 {
		return nil, errors.New("controller: 503")
	}
	return c.promoteCtl.GetApp(app)
}

// A promote ends after the request to remove the follower has read its role and
// before it has the lock. The primary that it is now has a follower itself.
func TestDeprovisionReadsTheRoleUnderTheLock(t *testing.T) {
	rig, two, leader, fol := overlapRig(t, false)
	third := rig.addFollower(leader, false)
	rig.ctl.apps[third.App].Meta = map[string]string{"flynn-system-app": "true"}
	rig.ctl.resources = rig.ctl.resources[1:] // no other one keeps the instance
	reads := 0
	rig.h.client = &readHook{promoteCtl: rig.ctl, app: fol.App, do: func() {
		if reads++; reads == 1 {
			if _, err := two.promoteFollower(fol.App, promoteOptions{}); err != nil {
				t.Errorf("promote: %v", err)
			}
		}
	}}
	rec := rig.del("/databases?id=/databases/" + fol.ID)
	if _, err := rig.ctl.GetApp(fol.App); err != nil || rec.Code == http.StatusOK {
		t.Fatalf("removed the primary of %s: %d %s", third.App, rec.Code, rec.Body)
	}
}

// readHook runs do after each read of the release of app.
type readHook struct {
	*promoteCtl
	app string
	do  func()
}

func (c *readHook) GetAppRelease(app string) (*ct.Release, error) {
	rel, err := c.promoteCtl.GetAppRelease(app)
	if c.key(app) == c.app {
		c.do()
	}
	return rel, err
}

// stepCtl calls do once, right after change number at.
type stepCtl struct {
	*promoteCtl
	n, at int
	op    string
	do    func()
}

func (c *stepCtl) did(err error, op string) error {
	if c.n++; c.n == c.at && c.do != nil {
		do := c.do
		c.do, c.op = nil, op
		do()
	}
	return err
}

func (c *stepCtl) UpdateApp(a *ct.App) error {
	return c.did(c.promoteCtl.UpdateApp(a), "rename "+a.Name)
}

func (c *stepCtl) CreateRelease(app string, r *ct.Release) error {
	return c.did(c.promoteCtl.CreateRelease(app, r), "release "+app)
}

func (c *stepCtl) SetAppRelease(app, r string) error {
	return c.did(c.promoteCtl.SetAppRelease(app, r), "set "+app)
}

func (c *stepCtl) ScaleAppRelease(app, r string, o ct.ScaleOptions) error {
	return c.did(c.promoteCtl.ScaleAppRelease(app, r, o), fmt.Sprintf("scale %s %d", app, o.Processes[postgres.ProcessName]))
}

// A promote of a third follower restarts the others on the new primary. In the
// middle of a replacement the copy missed that, and followed the stopped one.
func TestSiblingPromoteDuringAFollowerReplacement(t *testing.T) {
	steps := 0
	for _, sameProcess := range []bool{false, true} {
		for at := 1; ; at++ {
			rig, two, leader, fol := overlapRig(t, false)
			sib := rig.addFollower(mustGet(t, rig.store, leader.ID), false)
			nf := rig.addFollower(mustGet(t, rig.store, leader.ID), false)
			for _, a := range []string{sib.App, nf.App} {
				rig.ctl.apps[a].Meta = map[string]string{"flynn-system-app": "true"}
			}
			other := two
			if sameProcess {
				other = rig.h
			}
			ctl := &stepCtl{promoteCtl: rig.ctl, at: at}
			var promoted error
			ctl.do = func() { _, promoted = other.promoteFollower(sib.App, promoteOptions{}) }
			rig.h.client = ctl
			err := rig.h.afterReplace()(mustGet(t, rig.store, fol.ID), mustGet(t, rig.store, nf.ID))
			rig.h.client = rig.ctl
			if ctl.do != nil {
				break
			}
			steps++
			want := leader.App
			if promoted == nil {
				want = sib.App
				if err != nil && !errors.Is(err, postgres.ErrPrimaryLeft) {
					t.Errorf("same process %v, after %q: %v", sameProcess, ctl.op, err)
				}
			} else if !errors.Is(promoted, pluginkit.ErrLocked) || err != nil {
				t.Errorf("same process %v, after %q: promote %v, replacement %v", sameProcess, ctl.op, promoted, err)
			}
			rel := rig.ctl.releases[rig.ctl.runningRelease(fol.App)]
			if rel == nil || rel.Env["FLYNN_POSTGRES_LEADER"] != want || rig.jobs(fol.App) != 1 || len(rig.primaries()) != 1 {
				t.Errorf("same process %v, after %q: %s has %d jobs and follows %v, want %s; primaries %v", sameProcess, ctl.op, fol.App, rig.jobs(fol.App), rel, want, rig.primaries())
			}
		}
	}
	if steps < 10 {
		t.Fatalf("only %d steps", steps)
	}
}

// The API job and the new primary were on the host that died. What that promote
// left must not hold up the failover of the new primary, and must not make it a
// primary again afterwards.
func TestFailoverOfAPrimaryWhosePromoteIsUnfinished(t *testing.T) {
	for _, deployFails := range []string{"never", "a minute", "always"} {
		rig, two, leader, fol := overlapRig(t, false)
		settleAgain = 20 * time.Second
		auto := rig.addFollower(mustGet(t, rig.store, leader.ID), true)
		rig.ctl.apps[auto.App].Meta = map[string]string{"flynn-system-app": "true"}
		two.adoptFailoverTargets(rig.ctl)
		rig.h.client = &deployCrash{&crashCtl{promoteCtl: rig.ctl, at: -1}}
		if !crashes(func() { _, _ = rig.h.promoteFollower(fol.ID, promoteOptions{}) }) {
			t.Fatal("no crash")
		}
		rig.h.client = rig.ctl
		start, now := time.Now(), time.Now()
		two.clock = func() time.Time { return now }
		var mu sync.Mutex
		var said string
		writeResourceLog = func(_ *handler, app, line string) {
			mu.Lock()
			defer mu.Unlock()
			said += app + " " + line + "\n"
		}
		if deployFails != "never" {
			rig.ctl.failDeploy = map[string]error{"shop": errors.New("no host")}
		}
		term := newFailoverTerm()
		tick := func() {
			two.sampleFailoverPrimaries()
			two.startFailoverTick(term)
			waitForWork(two)
			now = now.Add(autoFailoverTick)
		}
		two.adoptFailoverTargets(rig.ctl)
		two.sampleFailoverPrimaries() // it sees the primary while it runs
		manualVerifyTimeout = 5 * time.Second
		killPrimary(rig, fol)
		died := now
		for now.Sub(died) < 10*time.Minute && !slices.Equal(rig.primaries(), []string{auto.App}) {
			tick()
		}
		if took := now.Sub(died); took > autoFailoverGrace+time.Minute {
			t.Errorf("deploy fails %s: failover after %s; primaries %v stored %v; %v", deployFails, took, rig.primaries(), rig.marked(), term.down.logged)
		}
		if took := time.Since(start); took > manualVerifyTimeout {
			t.Errorf("deploy fails %s: the watch waited %s for a dead primary", deployFails, took)
		}
		for range 3 * finishWait / autoFailoverTick {
			tick()
			if deployFails == "a minute" && now.Sub(died) > autoFailoverGrace+time.Minute {
				rig.ctl.failDeploy = nil
			}
		}
		for app, want := range map[string]string{fol.App: "deposed", leader.App: "deposed", auto.App: "primary"} {
			if role := rig.ctl.currentRelease(t, app).Env["FLYNN_POSTGRES_ROLE"]; role != want {
				t.Errorf("deploy fails %s: %s is %s, want %s", deployFails, app, role, want)
			}
		}
		// The failover kept the name of the primary that died.
		if deployFails == "always" {
			mu.Lock()
			if !strings.Contains(said, "no host") || !strings.Contains(said, "addons:attach") || strings.Contains(said, "pg:promote "+fol.App+" does") {
				t.Errorf("the log says %q", said)
			}
			mu.Unlock()
		} else if on := rig.shopOn(); on != fol.App || mustGet(t, two.store, auto.App).StableService() != fol.App {
			t.Errorf("deploy fails %s: the app is on %s, want %s, served by %s", deployFails, on, fol.App, auto.App)
		}
		if deployFails != "always" {
			for _, r := range rig.ctl.resources {
				if r.ID == "res-1" && (r.Env["FLYNN_POSTGRES"] != auto.App || r.Env["FLYNN_POSTGRES_ROLE"] != "primary" || !usesHost(r.Env, "leader."+fol.App+".")) {
					t.Errorf("deploy fails %s: the resource has %v, want %s behind the name %s", deployFails, r.Env, auto.App, fol.App)
				}
			}
		}
		if len(rig.marked()) != 0 {
			t.Errorf("deploy fails %s: still stored %v", deployFails, rig.marked())
		}
	}
}

type deployCrash struct{ *crashCtl }

func (c *deployCrash) DeployAppRelease(string, string, <-chan struct{}) error { panic(crash{}) }

// Another change of the old follower can still run when its replacement is
// ready. The copy took hours, so the upgrade waits.
func TestFollowerReplacementWaitsForAnotherChange(t *testing.T) {
	for _, busy := range []string{"follower", "primary"} {
		rig, two, leader, fol := overlapRig(t, false)
		nf := rig.addFollower(mustGet(t, rig.store, leader.ID), false)
		rig.ctl.apps[nf.App].Meta = map[string]string{"flynn-system-app": "true"}
		app := fol.App
		if busy == "primary" {
			app = leader.App
		}
		_, release, err := two.lock(app)
		if err != nil {
			t.Fatal(err)
		}
		time.AfterFunc(100*time.Millisecond, release)
		if err := rig.h.afterReplace()(mustGet(t, rig.store, fol.ID), mustGet(t, rig.store, nf.ID)); err != nil {
			t.Errorf("busy %s: %v", busy, err)
		}
		if got, err := rig.ctl.GetApp(fol.App); err != nil || got.ID != "id-"+nf.App {
			t.Errorf("busy %s: %s is %v, %v", busy, fol.App, got, err)
		}
	}
}

// After a failover the followers know their primary by the name that it took over.
func TestFollowerOfTheTakenOverNameIsReplaceable(t *testing.T) {
	rig, _, leader, fol := overlapRig(t, false)
	name := "postgresql-meadow-10001"
	rig.ctl.releases[rig.ctl.current[leader.App]].Env[postgres.EnvServiceAlias] = name
	rig.ctl.releases[rig.ctl.current[fol.App]].Env["FLYNN_POSTGRES_LEADER"] = name
	if err := rig.h.replaceable(mustGet(t, rig.store, fol.ID), mustGet(t, rig.store, leader.ID)); err != nil {
		t.Error(err)
	}
	rig.ctl.releases[rig.ctl.current[fol.App]].Env["FLYNN_POSTGRES_LEADER"] = "postgresql-meadow-10002"
	if err := rig.h.replaceable(mustGet(t, rig.store, fol.ID), mustGet(t, rig.store, leader.ID)); !errors.Is(err, postgres.ErrFollowerLeft) {
		t.Errorf("a follower of another primary: %v", err)
	}
}

// The claim of an image swap keeps the watch from repairing followers. It is in
// the meta of the app, where a switch is stored too, so it needs the lock.
func TestImageSwapClaimTakesTheLockAndGoes(t *testing.T) {
	claim := func(rig *promoteRig, app string) string {
		got, err := rig.ctl.GetApp(app)
		if err != nil {
			t.Fatal(err)
		}
		return got.Meta[imageSwapMetaKey]
	}
	setup := func() (*promoteRig, string, func()) {
		rig, two, leader, _ := overlapRig(t, false)
		_, release, err := two.lock(leader.App)
		if err != nil {
			t.Fatal(err)
		}
		return rig, leader.App, release
	}
	t.Run("claim", func(t *testing.T) {
		rig, app, release := setup()
		defer release()
		rel := rig.ctl.releases[rig.ctl.current[app]]
		rel.ArtifactIDs, rel.Env["ENGINE_VERSION"] = []string{"img-before"}, postgres.EngineVersion()
		if act := imageRefreshAction(mustGet(t, rig.store, app), rel, rig.h.rolloutImageID(), pluginkit.Backfill{Engine: "postgres"}); act != "swap" {
			t.Fatalf("action %s", act)
		}
		rig.h.refreshIsolatedImagesOnly(nil)
		if got := claim(rig, app); got != "" {
			t.Errorf("claimed during a switch: %q", got)
		}
	})
	t.Run("clear", func(t *testing.T) {
		rig, app, release := setup()
		got, _ := rig.ctl.GetApp(app)
		got.Meta = map[string]string{"flynn-system-app": "true", imageSwapMetaKey: "job-a"}
		if err := rig.ctl.UpdateAppMeta(got); err != nil {
			t.Fatal(err)
		}
		rig.h.watchUpgradeTask(app, "a task that is gone")
		time.Sleep(100 * time.Millisecond)
		if claim(rig, app) == "" {
			t.Error("the claim went during a switch")
		}
		release()
		eventually(t, "the claim is gone", func() bool { return claim(rig, app) == "" })
	})
}

// A deploy that hangs takes longer than all tries should. The time counts from
// the start of the first one, so there is one more try and no other.
func TestSettlingCountsTheTimeOfATry(t *testing.T) {
	rig, two, _, fol := overlapRig(t, false)
	settleAgain = 20 * time.Second
	promoteThenCrash(t, rig, fol)
	now := time.Now()
	two.clock = func() time.Time { return now }
	slow := &slowDeployCtl{promoteCtl: rig.ctl, spend: func() { now = now.Add(finishWait) }}
	two.client = slow
	down := newFailoverDowntime()
	two.settleSwitches(down)
	if slow.n != 1 || len(rig.marked()) != 1 {
		t.Fatalf("%d deploys, stored on %v", slow.n, rig.marked())
	}
	now = now.Add(settleAgain / 2)
	two.settleSwitches(down)
	if slow.n != 1 {
		t.Fatal("no pause after a try")
	}
	now = now.Add(settleAgain)
	two.settleSwitches(down)
	if slow.n != 2 || len(rig.marked()) != 0 {
		t.Errorf("%d deploys, still stored on %v", slow.n, rig.marked())
	}
}

type slowDeployCtl struct {
	*promoteCtl
	n     int
	spend func()
}

func (c *slowDeployCtl) DeployAppRelease(string, string, <-chan struct{}) error {
	c.n++
	c.spend()
	return errors.New("the deploy did not end")
}

// moreFollowers adds n followers of leader that both processes know.
func moreFollowers(t *testing.T, rig *promoteRig, two *handler, leader *postgres.Instance, auto bool, n int) (out []*postgres.Instance) {
	t.Helper()
	for range n {
		fol := rig.addFollower(mustGet(t, rig.store, leader.ID), auto)
		rig.ctl.apps[fol.App].Meta = map[string]string{"flynn-system-app": "true"}
		out = append(out, fol)
	}
	two.adoptFailoverTargets(rig.ctl)
	return out
}

// A promote died before the apps moved, and its new primary does not answer for
// a moment. A command that ends old switches first must not give that one up:
// its apps would stay on the stopped primary.
func TestCommandKeepsAPromoteWhosePrimaryDoesNotAnswer(t *testing.T) {
	for _, command := range []string{"promote a sibling", "promote again", "replace"} {
		rig, two, leader, fol := overlapRig(t, false)
		more := moreFollowers(t, rig, two, leader, false, 2)
		promoteThenCrash(t, rig, fol)
		silent := func(yes bool) {
			rig.mu.Lock()
			defer rig.mu.Unlock()
			rig.nodes[fol.App].unreadable = yes
		}
		silent(true)
		var err error
		if command == "replace" {
			time.AfterFunc(300*time.Millisecond, func() { silent(false) })
			// It waits for that, without any lock: the copy took hours. Here fol
			// is the primary then, so there is nothing to replace.
			if err = two.afterReplace()(mustGet(t, two.store, more[0].App), mustGet(t, two.store, more[1].App)); !errors.Is(err, postgres.ErrPrimaryLeft) {
				t.Errorf("%s: %v", command, err)
			}
		} else {
			target := fol.App
			if command == "promote a sibling" {
				target = more[0].App
			}
			if _, err = two.promoteFollower(target, promoteOptions{}); !errors.Is(err, errUnfinished) || len(rig.marked()) != 1 {
				t.Errorf("%s: %v, stored on %v", command, err, rig.marked())
			}
			silent(false)
		}
		two.settleSwitches(newFailoverDowntime())
		if len(rig.marked()) != 0 || rig.shopOn() != fol.App {
			t.Errorf("%s: stored on %v, the app is on %s, want %s", command, rig.marked(), rig.shopOn(), fol.App)
		}
		if t.Failed() {
			return
		}
	}
}

// What is left of a promote stays for the watch, also with --force and when
// something else than the new primary is in the way.
func TestSiblingPromoteKeepsAnUnfinishedPromote(t *testing.T) {
	for _, force := range []bool{false, true} {
		for _, problem := range []string{"silent", "deploy"} {
			rig, two, leader, fol := overlapRig(t, false)
			sib := moreFollowers(t, rig, two, leader, false, 1)[0]
			promoteThenCrash(t, rig, fol)
			set := func(on bool) {
				rig.mu.Lock()
				defer rig.mu.Unlock()
				if problem == "silent" {
					rig.nodes[fol.App].unreadable = on
				} else if rig.ctl.failDeploy = nil; on {
					rig.ctl.failDeploy = map[string]error{"shop": errors.New("no host")}
				}
			}
			set(true)
			_, err := two.promoteFollower(sib.App, promoteOptions{Force: force})
			if err == nil || !force && !errors.Is(err, errUnfinished) || len(rig.marked()) != 1 {
				t.Errorf("force %v, %s: %v, stored on %v", force, problem, err, rig.marked())
			}
			set(false)
			two.settleSwitches(newFailoverDowntime())
			if rig.shopOn() != fol.App || len(rig.marked()) != 0 || !slices.Equal(rig.primaries(), []string{fol.App}) {
				t.Errorf("force %v, %s: the app is on %s, want %s; stored on %v, primaries %v", force, problem, rig.shopOn(), fol.App, rig.marked(), rig.primaries())
			}
		}
	}
}

// Force goes on without a primary that hangs: a promote of that primary itself
// starts it again, and one of its follower replaces it. The switch of the first
// promote is stored meanwhile. What was open once stays, also when it runs on
// another release now: it can have writes that the old primary lacks.
func TestForcedPromoteWithAnUnfinishedOne(t *testing.T) {
	silent := func(rig *promoteRig, app string, yes bool) {
		rig.mu.Lock()
		defer rig.mu.Unlock()
		rig.nodes[app].unreadable = yes
	}
	for _, opens := range []bool{true, false} {
		rig, two, leader, fol := overlapRig(t, false)
		promoteThenCrash(t, rig, fol)
		silent(rig, fol.App, true)
		restarts := 0
		rig.onRestart = func(app string, _ *ct.Release) {
			if app == fol.App {
				restarts++
				silent(rig, app, !opens)
				rig.node(app).stuck = !opens
			}
		}
		if _, err := two.promoteFollower(fol.App, promoteOptions{}); !errors.Is(err, errUnfinished) || restarts != 0 {
			t.Errorf("without force: %v, %d restarts", err, restarts)
		}
		if _, err := two.promoteFollower(fol.App, promoteOptions{Force: true}); (err == nil) != opens || restarts != 1 {
			t.Errorf("opens %v: %v, %d restarts", opens, err, restarts)
		}
		rig.onRestart = nil
		silent(rig, fol.App, false)
		rig.node(fol.App).stuck, rig.node(fol.App).recovery = false, false
		for range 2 {
			two.settleSwitches(newFailoverDowntime())
		}
		if len(rig.marked()) != 0 || rig.shopOn() != fol.App || !slices.Equal(rig.primaries(), []string{fol.App}) || rig.jobs(leader.App) != 0 {
			t.Errorf("opens %v: stored on %v, the app is on %s, want %s; primaries %v, %d jobs of the old one", opens, rig.marked(), rig.shopOn(), fol.App, rig.primaries(), rig.jobs(leader.App))
		}
	}

	rig, two, leader, fol := overlapRig(t, false)
	promoteThenCrash(t, rig, fol)
	next := moreFollowers(t, rig, two, mustGet(t, two.store, fol.App), false, 1)[0]
	silent(rig, fol.App, true)
	if _, err := two.promoteFollower(next.App, promoteOptions{}); !errors.Is(err, errUnfinished) {
		t.Errorf("its follower, without force: %v", err)
	}
	if _, err := two.promoteFollower(next.App, promoteOptions{Force: true}); err != nil {
		t.Errorf("its follower: %v", err)
	}
	for range 3 {
		two.settleSwitches(newFailoverDowntime())
	}
	if rig.shopOn() != next.App || len(rig.marked()) != 0 || !slices.Equal(rig.primaries(), []string{next.App}) || rig.jobs(leader.App) != 0 {
		t.Errorf("its follower: the app is on %s, want %s; stored on %v, primaries %v, first primary has %d jobs", rig.shopOn(), next.App, rig.marked(), rig.primaries(), rig.jobs(leader.App))
	}
}

// When it cannot be stored that the new primary stays, force must not go on: it
// would restart that primary, and then nobody could tell.
func TestForcedPromoteStopsWhenItCannotStoreThatTheOldOneStays(t *testing.T) {
	rig, two, _, fol := overlapRig(t, false)
	promoteThenCrash(t, rig, fol)
	rig.mu.Lock()
	rig.nodes[fol.App].unreadable = true
	rig.mu.Unlock()
	restarts := 0
	rig.onRestart = func(string, *ct.Release) { restarts++ }
	two.client = &noNoteCtl{promoteCtl: rig.ctl, n: 1}
	if _, err := two.promoteFollower(fol.App, promoteOptions{Force: true}); err == nil || restarts != 0 || len(rig.marked()) != 1 {
		t.Errorf("%v, %d restarts, stored on %v", err, restarts, rig.marked())
	}
}

// noNoteCtl fails to store that a new primary stays, n times.
type noNoteCtl struct {
	*promoteCtl
	n int
}

func (c *noNoteCtl) UpdateApp(a *ct.App) error {
	if s, _ := pluginkit.SwitchOf(a); s != nil && s.Note[noteKept] != "" && c.n > 0 {
		c.n--
		return errors.New("controller: 500")
	}
	return c.promoteCtl.UpdateApp(a)
}

// The process of a promote with force dies, while an earlier promote is stored:
// of the primary itself, or of one of its followers. At every step one primary must
// be left that runs, with the app on it, and nothing stored.
func TestCrashOfAForcedPromoteWithAnUnfinishedOne(t *testing.T) {
	for _, successor := range []bool{false, true} {
		for _, then := range []string{"the watch", "the command again", "a command on the first primary"} {
			for _, after := range []bool{false, true} {
				crashed := true
				for at := 1; crashed; at++ {
					rig, two, leader, fol := overlapRig(t, false)
					target := fol
					promoteThenCrash(t, rig, fol)
					if successor {
						target = moreFollowers(t, rig, two, mustGet(t, two.store, fol.App), false, 1)[0]
					}
					silent := func(yes bool) {
						rig.mu.Lock()
						defer rig.mu.Unlock()
						rig.nodes[fol.App].unreadable = yes
					}
					silent(true)
					rig.onRestart = func(app string, _ *ct.Release) {
						if app == fol.App {
							silent(false)
						}
					}
					three := rig.otherProcess()
					three.adoptFailoverTargets(rig.ctl)
					ctl := &crashCtl{promoteCtl: rig.ctl, at: at, after: after}
					three.client = ctl
					if crashed = crashes(func() { _, _ = three.promoteFollower(target.App, promoteOptions{Force: true}) }); !crashed {
						break
					}
					name := fmt.Sprintf("successor %v, then %s, crash at %q, written %v", successor, then, ctl.op, after)
					again := then == "the command again"
					if then == "a command on the first primary" {
						// It looks at the older switch first.
						if app, _ := rig.ctl.GetApp(leader.App); app.Meta[pluginkit.MetaSwitch] != "" {
							_, _ = two.settleSwitch(app, "", nil, keepUnfinished)
						}
					}
					if again {
						rig.node(target.App).replay = 6000 // pg:wait
						if _, err := two.promoteFollower(target.App, promoteOptions{Force: true}); err != nil {
							t.Errorf("%s: the command again: %v", name, err)
						}
					}
					rig.onRestart = nil
					silent(false)
					for range 4 {
						two.settleSwitches(newFailoverDowntime())
					}
					got := rig.primaries()
					if len(got) != 1 || rig.shopOn() != got[0] || rig.jobs(got[0]) != 1 || len(rig.marked()) != 0 || rig.jobs(leader.App) != 0 {
						t.Errorf("%s: primaries %v, the app is on %s, stored on %v, %d jobs of the first primary", name, got, rig.shopOn(), rig.marked(), rig.jobs(leader.App))
					} else if again && got[0] != target.App {
						t.Errorf("%s: the primary is %s, want %s", name, got[0], target.App)
					}
				}
			}
		}
	}
}

// Two switches are stored: a promote with work left, and one of a follower of its
// new primary that died early. A command ends both, or says that it cannot.
func TestCommandSettlesEveryStoredSwitch(t *testing.T) {
	var rig *promoteRig
	var two *handler
	var fol, next *postgres.Instance
	for at := 1; rig == nil || len(rig.marked()) < 2; at++ {
		rig, two, _, fol = overlapRig(t, false)
		promoteThenCrash(t, rig, fol)
		next = moreFollowers(t, rig, two, mustGet(t, two.store, fol.App), false, 1)[0]
		rig.node(next.App).replay = 6000
		rig.ctl.failDeploy = map[string]error{"shop": errors.New("no host")}
		three := rig.otherProcess()
		three.adoptFailoverTargets(rig.ctl)
		three.client = &crashCtl{promoteCtl: rig.ctl, at: at, after: true}
		if !crashes(func() { _, _ = three.promoteFollower(next.App, promoteOptions{Force: true}) }) {
			t.Fatal("two switches are never stored")
		}
	}
	wait := followerLockWait
	followerLockWait = 50 * time.Millisecond
	defer func() { followerLockWait = wait }()
	if _, _, err := two.claimSettled(fol.App); !errors.Is(err, errUnfinished) || !slices.Equal(rig.primaries(), []string{fol.App}) || len(rig.marked()) != 1 {
		t.Errorf("an app does not deploy: %v, primaries %v, stored on %v", err, rig.primaries(), rig.marked())
	}
	rig.ctl.failDeploy = nil
	_, release, err := two.claimSettled(fol.App)
	if err != nil || rig.shopOn() != fol.App || len(rig.marked()) != 0 {
		t.Fatalf("it deploys: %v, the app is on %s, stored on %v", err, rig.shopOn(), rig.marked())
	}
	release()
	if _, err := two.promoteFollower(next.App, promoteOptions{}); err != nil || !slices.Equal(rig.primaries(), []string{next.App}) || rig.shopOn() != next.App {
		t.Errorf("the promote: %v, primaries %v, the app is on %s", err, rig.primaries(), rig.shopOn())
	}
}

// twicePromoted has an unfinished promote of a first follower, which its own
// follower now replaced: the app is on the first primary still. third follows the
// primary now, and other is an API process with other locks than two.
func twicePromoted(t *testing.T) (rig *promoteRig, two, other *handler, now, third *postgres.Instance) {
	t.Helper()
	rig, two, _, fol := overlapRig(t, false)
	promoteThenCrash(t, rig, fol)
	more := moreFollowers(t, rig, two, mustGet(t, two.store, fol.App), false, 2)
	now, third = more[0], more[1]
	rig.node(now.App).replay = 6000
	rig.ctl.failDeploy = map[string]error{"shop": errors.New("no host")}
	if _, err := two.promoteFollower(now.App, promoteOptions{Force: true}); err != nil {
		t.Fatal(err)
	}
	rig.ctl.failDeploy = nil
	rig.node(third.App).replay = 1 << 20
	other = rig.h
	other.adoptFailoverTargets(rig.ctl)
	return rig, two, other, now, third
}

// The apps of a promote move to the primary that came later. That one must stay the
// primary meanwhile: a promote of its follower is refused, or it is seen.
func TestAppsDoNotMoveToAPrimaryThatIsReplaced(t *testing.T) {
	rig, two, other, now, third := twicePromoted(t)
	tried := false
	two.client = &duringDeployCtl{promoteCtl: rig.ctl, do: func() {
		tried = true
		if _, err := other.promoteFollower(third.App, promoteOptions{}); !errors.Is(err, pluginkit.ErrLocked) {
			t.Errorf("a promote while the app moves: %v", err)
		}
	}}
	two.settleSwitches(newFailoverDowntime())
	if !tried || rig.shopOn() != now.App || !slices.Equal(rig.primaries(), []string{now.App}) || len(rig.marked()) != 0 {
		t.Errorf("tried %v; the app is on %s, want %s; primaries %v, stored on %v", tried, rig.shopOn(), now.App, rig.primaries(), rig.marked())
	}

	// The promote comes before that, at each look at the apps. It works, or its
	// process dies at one of its writes.
	crashed := true
	for write := 0; crashed; write++ {
		crashed = write == 0
		for at, did := 1, true; did; at++ {
			rig, two, other, _, third := twicePromoted(t)
			did = false
			two.client = &onListCtl{promoteCtl: rig.ctl, at: at, do: func() {
				did = true
				other.client = &crashCtl{promoteCtl: rig.ctl, at: write, after: true}
				if crashes(func() { _, _ = other.promoteFollower(third.App, promoteOptions{}) }) {
					crashed = true
				}
				other.client = rig.ctl
			}}
			for range 5 {
				two.settleSwitches(newFailoverDowntime())
			}
			if got := rig.primaries(); len(got) != 1 || rig.shopOn() != got[0] || len(rig.marked()) != 0 {
				t.Errorf("dies at write %d, at look %d: primaries %v, the app is on %s, stored on %v", write, at, got, rig.shopOn(), rig.marked())
			}
		}
	}
}

// onListCtl calls do before the at-th list of the apps.
type onListCtl struct {
	*promoteCtl
	at int
	n  atomic.Int64
	do func()
}

func (c *onListCtl) AppList() ([]*ct.App, error) {
	if c.n.Add(1) == int64(c.at) {
		c.do()
	}
	return c.promoteCtl.AppList()
}

// The app of a promote waits for the end of a later switch, which has an app that
// does not deploy. That is no failed try: to give up leaves the app on the stopped
// first primary.
func TestPromoteThatWaitsForALaterSwitchIsNotGivenUp(t *testing.T) {
	for _, skew := range []bool{false, true} {
		rig, two, leader, fol := overlapRig(t, false)
		settleAgain = 20 * time.Second
		now := time.Now()
		two.clock = func() time.Time { return now }
		down := newFailoverDowntime()
		rig.ctl.addApp("blog", map[string]string{"FLYNN_POSTGRES": fol.App})
		rig.ctl.resources[1].Apps = []string{"blog"}
		promoteThenCrash(t, rig, fol)
		next := moreFollowers(t, rig, two, mustGet(t, two.store, fol.App), false, 1)[0]
		rig.node(next.App).replay = 6000
		rig.ctl.failDeploy = map[string]error{"shop": errors.New("no host"), "blog": errors.New("no host")}
		two.settleSwitches(down)
		if len(rig.marked()) != 1 {
			t.Fatalf("stored on %v", rig.marked())
		}
		now = now.Add(finishWait)
		three := rig.otherProcess()
		three.adoptFailoverTargets(rig.ctl)
		ctl := &crashCtl{promoteCtl: rig.ctl, at: -1}
		three.client = ctl
		rig.onRestart = func(app string, rel *ct.Release) {
			if app == next.App && rel.Env["FLYNN_POSTGRES_ROLE"] == "primary" && ctl.at < 0 {
				ctl.at = ctl.n + 1
			}
		}
		if !crashes(func() { _, _ = three.promoteFollower(next.App, promoteOptions{Force: true}) }) || len(rig.marked()) != 2 {
			t.Fatalf("no crash, or stored on %v", rig.marked())
		}
		rig.onRestart = nil
		if skew { // The clock of the first process was fast.
			setSwitchTime(t, rig, leader.App, now.Add(time.Hour))
		}
		delete(rig.ctl.failDeploy, "shop")
		for end := now.Add(finishWait * 3 / 4); now.Before(end); now = now.Add(5 * time.Second) {
			two.settleSwitches(down)
		}
		if !slices.Contains(rig.marked(), leader.App) {
			t.Fatalf("skew %v: given up; the app is on %s", skew, rig.shopOn())
		}
		rig.ctl.failDeploy = nil
		for range 12 {
			now = now.Add(5 * time.Second)
			two.settleSwitches(down)
		}
		if rig.shopOn() != next.App || len(rig.marked()) != 0 {
			t.Errorf("skew %v: the app is on %s, want %s; stored on %v", skew, rig.shopOn(), next.App, rig.marked())
		}
	}
}

// The app of a promote fails for a long time. Then the promote only waits: a change
// of its new primary runs. Neither that nor the first failure after it ends the tries.
func TestWaitingForAChangeThatRunsStartsTheTimeAnew(t *testing.T) {
	rig, two, other, now, _ := twicePromoted(t)
	settleAgain = 20 * time.Second
	clock := time.Now()
	two.clock = func() time.Time { return clock }
	down := newFailoverDowntime()
	tick := func(what string, after time.Duration, deploys, ends bool) {
		t.Helper()
		clock = clock.Add(after)
		rig.ctl.failDeploy = map[string]error{"shop": errors.New("no host")}
		if deploys {
			rig.ctl.failDeploy = nil
		}
		two.settleSwitches(down)
		if (len(rig.marked()) == 0) != ends {
			t.Errorf("%s: stored on %v", what, rig.marked())
		}
	}
	tick("the first failure", 0, false, false)
	_, release, err := other.claim(now.App)
	if err != nil {
		t.Fatal(err)
	}
	tick("a change runs", finishWait, true, false)
	release()
	tick("a failure after it", settleAgain+time.Second, false, false)
	tick("a failure for too long", finishWait, false, true)
}

func setSwitchTime(t *testing.T, rig *promoteRig, name string, at time.Time) {
	t.Helper()
	app, err := rig.ctl.GetApp(name)
	if err != nil {
		t.Fatal(err)
	}
	s, err := pluginkit.SwitchOf(app)
	if err != nil || s == nil {
		t.Fatalf("no switch on %s: %v", name, err)
	}
	s.At = at
	data, err := json.Marshal(s)
	if err != nil {
		t.Fatal(err)
	}
	app.Meta[pluginkit.MetaSwitch] = string(data)
	if err := rig.ctl.UpdateApp(app); err != nil {
		t.Fatal(err)
	}
}

// Every stored switch counts for a failover, not only the one that seems to be the
// newest: the clocks of two API processes can differ.
func TestFailoverLooksAtEveryStoredSwitch(t *testing.T) {
	seen := false
	for at, crashed := 1, true; crashed; at++ {
		rig, two, leader, fol := overlapRig(t, false)
		promoteThenCrash(t, rig, fol)
		auto := moreFollowers(t, rig, two, mustGet(t, two.store, fol.App), true, 1)[0]
		next := moreFollowers(t, rig, two, mustGet(t, two.store, fol.App), false, 1)[0]
		rig.node(next.App).replay, rig.node(auto.App).replay = 6000, 6000
		rig.ctl.failDeploy = map[string]error{"shop": errors.New("no host")}
		three := rig.otherProcess()
		three.adoptFailoverTargets(rig.ctl)
		three.client = &crashCtl{promoteCtl: rig.ctl, at: at, after: true}
		if crashed = crashes(func() { _, _ = three.promoteFollower(next.App, promoteOptions{Force: true}) }); !crashed || len(rig.marked()) < 2 || len(rig.primaries()) != 0 {
			continue
		}
		seen = true
		setSwitchTime(t, rig, leader.App, time.Now().Add(time.Hour))
		killPrimary(rig, fol)
		if _, err := two.promoteFollower(auto.App, promoteOptions{PrimaryDown: true, Target: 5000}); err == nil {
			t.Errorf("crash at write %d: a failover next to a switch that can be undone", at)
		}
	}
	if !seen {
		t.Error("two switches are never stored while no primary runs")
	}
}

// Nobody can tell later that the promote counts, so the failover waits.
func TestFailoverWaitsUntilItCanStoreThatAPromoteStays(t *testing.T) {
	rig, two, _, fol := overlapRig(t, false)
	promoteThenCrash(t, rig, fol)
	auto := moreFollowers(t, rig, two, mustGet(t, two.store, fol.App), true, 1)[0]
	killPrimary(rig, fol)
	two.client = &noNoteCtl{promoteCtl: rig.ctl, n: 1}
	if _, err := two.promoteFollower(auto.App, promoteOptions{PrimaryDown: true, Target: 5000}); err == nil || len(rig.primaries()) != 0 {
		t.Errorf("%v, primaries %v", err, rig.primaries())
	}
	if _, err := two.promoteFollower(auto.App, promoteOptions{PrimaryDown: true, Target: 5000}); err != nil || !slices.Equal(rig.primaries(), []string{auto.App}) {
		t.Errorf("the next time: %v, primaries %v", err, rig.primaries())
	}
}

// While the apps move to a replaced follower, its primary can have a failover.
// That restarts the new follower, so it is stored before that the new one stays.
func TestReplacementStoresThatItStaysBeforeAFailover(t *testing.T) {
	for _, stored := range []bool{true, false} {
		rig, two, leader, fol := overlapRig(t, false)
		nf := moreFollowers(t, rig, two, leader, false, 1)[0]
		rig.ctl.addApp("reports", map[string]string{"FLYNN_POSTGRES": fol.App})
		rig.ctl.resources[1].Apps = []string{"reports"}
		n := 0
		if !stored {
			n = 1
		}
		moved := false
		rig.h.client = &duringDeployCtl{promoteCtl: rig.ctl, note: &noNoteCtl{promoteCtl: rig.ctl, n: n}, do: func() {
			moved = true
			kept := false
			for _, id := range rig.marked() {
				app, _ := rig.ctl.GetApp(id)
				if s, _ := pluginkit.SwitchOf(app); s != nil && s.Note[noteKept] == "true" {
					kept = true
				}
			}
			_, release, err := two.claim(leader.App)
			if err == nil {
				release()
			}
			if kept != stored || (err == nil) != stored {
				t.Errorf("can store it %v: stored %v, claim of the primary: %v", stored, kept, err)
			}
		}}
		if err := rig.h.afterReplace()(mustGet(t, rig.store, fol.ID), mustGet(t, rig.store, nf.ID)); err != nil || !moved {
			t.Errorf("can store it %v: %v, the app moved %v", stored, err, moved)
		}
	}
}

// The new primary of a promote whose apps are not moved yet is upgraded, or gets
// another image. Both restart it, or put another one in its place.
func TestUpgradeOfAPrimaryWhosePromoteIsUnfinished(t *testing.T) {
	setup := func() (*promoteRig, *handler, *postgres.Instance, *postgres.Instance, func(bool)) {
		rig, two, leader, fol := overlapRig(t, false)
		promoteThenCrash(t, rig, fol)
		deploys := func(ok bool) {
			rig.mu.Lock()
			defer rig.mu.Unlock()
			if rig.ctl.failDeploy = nil; !ok {
				rig.ctl.failDeploy = map[string]error{"shop": errors.New("no host")}
			}
		}
		deploys(false)
		return rig, two, leader, fol, deploys
	}
	ends := func(what string, rig *promoteRig, two *handler, primary, app string, old *postgres.Instance) {
		for range 2 {
			two.settleSwitches(newFailoverDowntime())
		}
		if got := rig.primaries(); !slices.Equal(got, []string{primary}) || rig.shopOn() != app || len(rig.marked()) != 0 || rig.jobs("id-"+old.App) != 0 {
			t.Errorf("%s: primaries %v, want %s; the app is on %s, want %s; stored on %v; %d jobs of the first primary", what, got, primary, rig.shopOn(), app, rig.marked(), rig.jobs("id-"+old.App))
		}
	}

	rig, two, leader, fol, deploys := setup()
	if task, err := two.startUpgrade(fol.App, two.upgradeOptions(postgres.ModeLogical, "")); err == nil || !strings.Contains(err.Error(), "not finished") {
		t.Errorf("start of an upgrade: %v, %v", task, err)
	}
	deploys(true)
	ends("start of an upgrade", rig, two, fol.App, fol.App, leader)

	// The promote came while the upgrade copied.
	rig, two, leader, fol, deploys = setup()
	name := fol.App
	next := moreFollowers(t, rig, two, mustGet(t, two.store, fol.App), false, 1)[0]
	rig.node(next.App).replay = 6000
	copied := next.App // It gets the name of fol, and the rig keeps the first one.
	time.AfterFunc(200*time.Millisecond, func() { deploys(true) })
	if err := two.upgradeSwitch(mustGet(t, two.store, next.App), mustGet(t, two.store, fol.App)); err != nil {
		t.Errorf("switch of an upgrade: %v", err)
	}
	ends("switch of an upgrade", rig, two, copied, name, leader)

	rig, two, leader, fol, deploys = setup()
	rel := rig.ctl.releases[rig.ctl.current[rig.ctl.key(fol.App)]]
	rel.ArtifactIDs = []string{"11111111-0000-0000-0000-0000000000aa"}
	if !isolatedImageStale(rel, controllerArtifactID(two.rolloutImageID()), "", pluginkit.Backfill{Engine: "postgres"}) {
		t.Fatal("the image is not stale")
	}
	if err := two.refreshPrimaryInPlace(mustGet(t, two.store, fol.App)); err == nil {
		t.Error("image refresh: no error")
	}
	deploys(true)
	ends("image refresh", rig, two, fol.App, fol.App, leader)
}

// A failover of the new primary goes on while its promote is stored, also when that
// primary ran on a later release by then. When it comes back on one, the promote
// still counts.
func TestFailoverStoresThatAnUnfinishedPromoteStays(t *testing.T) {
	for _, before := range []bool{false, true} {
		rig, two, leader, fol := overlapRig(t, false)
		promoteThenCrash(t, rig, fol)
		auto := moreFollowers(t, rig, two, mustGet(t, two.store, fol.App), true, 1)[0]
		laterRelease := func() {
			rig.change(fol.App, func(rec *postgres.InstanceRecord) {
				*rec = postgres.InstanceRecord{Release: "a-later-one", Closed: rec.Closed}
			})
		}
		if before {
			rig.ctl.failDeploy = map[string]error{"shop": errors.New("no host")}
			two.settleSwitches(newFailoverDowntime())
			rig.ctl.failDeploy = nil
			laterRelease()
		}
		killPrimary(rig, fol)
		if _, err := two.promoteFollower(auto.App, promoteOptions{PrimaryDown: true, Target: 5000}); err != nil {
			t.Errorf("a later release before the failover %v: %v", before, err)
			continue
		}
		laterRelease()
		for range 2 {
			two.settleSwitches(newFailoverDowntime())
		}
		if got := rig.primaries(); !slices.Equal(got, []string{auto.App}) || rig.jobs(leader.App) != 0 || len(rig.marked()) != 0 {
			t.Errorf("a later release before the failover %v: primaries %v, want %s; %d jobs of the first primary; stored on %v", before, got, auto.App, rig.jobs(leader.App), rig.marked())
		}
	}
}

// The API process died while it put a replacement in place of a follower. A
// promote of another follower restarts all of them on the new primary, and has
// to end that first.
func TestSiblingPromoteAfterACrashedReplacement(t *testing.T) {
	steps := 0
	for _, after := range []bool{false, true} {
		for at := 1; ; at++ {
			rig, two, leader, fol := overlapRig(t, false)
			more := moreFollowers(t, rig, two, leader, false, 2)
			sib, nf := more[0], more[1]
			ctl := &crashCtl{promoteCtl: rig.ctl, at: at, after: after}
			rig.h.client = ctl
			if !crashes(func() { _ = rig.h.afterReplace()(mustGet(t, rig.store, fol.ID), mustGet(t, rig.store, nf.ID)) }) {
				break
			}
			rig.h.client = rig.ctl
			steps++
			if _, err := two.promoteFollower(sib.App, promoteOptions{}); err != nil {
				t.Errorf("crash at %q, written=%v: %v", ctl.op, after, err)
			}
			for range 3 {
				two.settleSwitches(newFailoverDowntime())
			}
			for _, name := range []string{fol.App, nf.App} {
				if _, err := rig.ctl.GetApp(name); err != nil {
					continue // One of them took the other's place.
				}
				if follows := rig.follows(name); follows != sib.App || rig.jobs(name) != 1 {
					t.Errorf("crash at %q, written=%v: %s has %d jobs and follows %q, want %s", ctl.op, after, name, rig.jobs(name), rig.follows(name), sib.App)
				}
			}
			if len(rig.marked()) != 0 || len(rig.primaries()) != 1 {
				t.Errorf("crash at %q, written=%v: stored on %v, primaries %v", ctl.op, after, rig.marked(), rig.primaries())
			}
		}
	}
	if steps < 10 {
		t.Fatalf("only %d steps", steps)
	}
}

// The apps of a replaced follower can take minutes to deploy. The primary can
// die then, and its failover does not wait for them. It restarts the new follower
// on another release, which must not look as if the new one never ran.
func TestFailoverDuringTheDeployOfAReplacedFollower(t *testing.T) {
	for _, then := range []string{"works", "fails", "ends the process"} {
		rig, two, leader, fol := overlapRig(t, false)
		auto := moreFollowers(t, rig, two, leader, true, 1)[0]
		nf := moreFollowers(t, rig, two, leader, false, 1)[0]
		url := "postgres://ro@leader." + fol.App + ".discoverd:5432/db"
		rig.ctl.addApp("reports", map[string]string{"DATABASE_URL": url, "FLYNN_POSTGRES": fol.App})
		rig.ctl.resources[1].Apps = []string{"reports"}
		rig.ctl.resources[1].Env["DATABASE_URL"] = url
		rig.h.client = &duringDeployCtl{promoteCtl: rig.ctl, do: func() {
			killPrimary(rig, leader)
			if _, err := two.promoteFollower(auto.App, promoteOptions{PrimaryDown: true, Target: 5000}); err != nil {
				t.Errorf("%s: failover: %v", then, err)
			}
			switch then {
			case "fails":
				rig.ctl.failDeploy = map[string]error{"reports": errors.New("no host")}
			case "ends the process":
				panic(crash{})
			}
		}}
		old, copied := mustGet(t, rig.store, fol.ID), mustGet(t, rig.store, nf.ID)
		var err error
		crashed := crashes(func() { err = rig.h.afterReplace()(old, copied) })
		if crashed != (then == "ends the process") || (err != nil) != (then == "fails") {
			t.Errorf("%s: crashed %v, %v", then, crashed, err)
		}
		rig.ctl.failDeploy = nil
		two.settleSwitches(newFailoverDowntime())
		if got := rig.primaries(); !slices.Equal(got, []string{auto.App}) || len(rig.marked()) != 0 {
			t.Errorf("%s: primaries %v, stored on %v", then, got, rig.marked())
		}
		app, err := rig.ctl.GetApp(fol.App)
		if err != nil || app.ID == "id-"+fol.App {
			t.Errorf("%s: %s is still the old follower, %v", then, fol.App, err)
			continue
		}
		if follows := rig.follows(fol.App); follows != auto.App || rig.jobs(fol.App) != 1 {
			t.Errorf("%s: %s has %d jobs and follows %q, want %s", then, fol.App, rig.jobs(fol.App), follows, auto.App)
		}
	}
}

// follows is the primary that the running job of app copies.
func (r *promoteRig) follows(app string) string {
	if rel := r.ctl.releases[r.ctl.runningRelease(app)]; rel != nil {
		return rel.Env["FLYNN_POSTGRES_LEADER"]
	}
	return ""
}

type duringDeployCtl struct {
	*promoteCtl
	do   func()
	note *noNoteCtl // if set, it does the updates
}

func (c *duringDeployCtl) UpdateApp(a *ct.App) error {
	if c.note != nil {
		return c.note.UpdateApp(a)
	}
	return c.promoteCtl.UpdateApp(a)
}

func (c *duringDeployCtl) DeployAppRelease(app, rel string, stop <-chan struct{}) error {
	if do := c.do; do != nil {
		c.do = nil
		do()
	}
	return c.promoteCtl.DeployAppRelease(app, rel, stop)
}

// The claim of an image swap ends with the API job that made it. Else a job
// that died keeps the watch from repairing followers until the next maintenance.
func TestImageSwapClaimEndsWithItsJob(t *testing.T) {
	t.Setenv("FLYNN_APP_ID", "plugin-app")
	t.Setenv("FLYNN_JOB_ID", "host1-me")
	jobs := []*ct.Job{{ID: "host1-me", State: ct.JobStateUp}, {ID: "host1-other", State: ct.JobStateUp}, {ID: "host1-dead", State: ct.JobStateDown}}
	for _, c := range []struct {
		claim string
		jobs  []*ct.Job
		err   error
		held  bool
	}{
		{"", jobs, nil, false},
		{"host1-me", jobs, nil, true},
		{"host1-other", jobs, nil, true},
		{"host1-dead", jobs, nil, false},
		{"host1-gone", jobs, nil, false},
		{"host1-gone", nil, errors.New("controller unavailable"), true},
		{"host1-gone", jobs[1:], nil, true}, // a list without this job is not to be trusted
	} {
		rig, _, leader, _ := overlapRig(t, false)
		rig.ctl.apps[leader.App].Meta[imageSwapMetaKey] = c.claim
		rig.h.jobs = func(app string) ([]*ct.Job, error) {
			if app != "plugin-app" {
				t.Errorf("jobs of %q", app)
			}
			return c.jobs, c.err
		}
		if held := rig.h.imageSwapClaimed(leader.App); held != c.held {
			t.Errorf("claim %q, %d jobs, %v: held %v", c.claim, len(c.jobs), c.err, held)
		}
	}
}

// The API process died while it unfollowed a follower. When that is undone, the
// follower copies its primary again, so a promote of a sibling ends it first.
func TestSiblingPromoteAfterACrashedUnfollow(t *testing.T) {
	steps := 0
	for _, after := range []bool{false, true} {
		for at := 1; ; at++ {
			rig, two, leader, fol := overlapRig(t, false)
			sib := moreFollowers(t, rig, two, leader, false, 1)[0]
			rig.ctl.releases[rig.ctl.current[fol.App]].Env["POSTGRES_USER"] = "app" // as startIsolatedInstance does
			ctl := &crashCtl{promoteCtl: rig.ctl, at: at, after: after}
			rig.h.client = ctl
			if !crashes(func() { _, _ = rig.h.unfollowFollower(fol.App) }) {
				break
			}
			rig.h.client = rig.ctl
			steps++
			if _, err := two.promoteFollower(sib.App, promoteOptions{}); err != nil {
				t.Errorf("crash at %q, written=%v: %v", ctl.op, after, err)
			}
			for range 3 {
				two.settleSwitches(newFailoverDowntime())
			}
			if follows := rig.follows(fol.App); rig.jobs(fol.App) != 1 || follows != sib.App && follows != "" || len(rig.marked()) != 0 {
				t.Errorf("crash at %q, written=%v: %s has %d jobs and follows %q, want %s or nobody; stored on %v", ctl.op, after, fol.App, rig.jobs(fol.App), follows, sib.App, rig.marked())
			}
		}
	}
	if steps < 6 {
		t.Fatalf("only %d steps", steps)
	}
}

// What another database has unfinished is no reason to refuse a promote, and
// its name is not for the user: it can belong to somebody else.
func TestPromoteWithAnUnfinishedChangeOfAnotherDatabase(t *testing.T) {
	for _, c := range []struct {
		err error
		ok  bool
	}{{ct.ErrNotFound, true}, {errors.New("controller: 500"), false}, {nil, true}} {
		rig, two, _, fol := overlapRig(t, false)
		other := rig.addPrimary("else")
		mark := `{"original":"","temp":"` + other.App + `","old":{},"new":{"app":"id-` + other.App + `"}}`
		rig.ctl.apps[other.App].Meta = map[string]string{"flynn-system-app": "true", pluginkit.MetaSwitch: mark}
		two.client = &noReleaseCtl{promoteCtl: rig.ctl, app: rig.ctl.key(other.App), err: c.err}
		_, err := two.promoteFollower(fol.App, promoteOptions{})
		if (err == nil) != c.ok || err != nil && strings.Contains(err.Error(), other.App) {
			t.Errorf("release of another database: %v; promote: %v", c.err, err)
		}
		if got := rig.ctl.apps[other.App].Meta[pluginkit.MetaSwitch]; got != mark {
			t.Errorf("release of another database: %v; its switch is %q", c.err, got)
		}
	}
}

type noReleaseCtl struct {
	*promoteCtl
	app string
	err error
}

func (c *noReleaseCtl) GetAppRelease(app string) (*ct.Release, error) {
	if c.err != nil && c.key(app) == c.app {
		return nil, c.err
	}
	return c.promoteCtl.GetAppRelease(app)
}

// The watch does not replace the followers of a primary whose image is swapped.
func TestNoFollowerIsReplacedDuringAnImageSwap(t *testing.T) {
	rig, _, leader, fol := overlapRig(t, false)
	before := rig.h.skipFollowerReplace(fol)
	rig.ctl.apps[leader.App].Meta[imageSwapMetaKey] = "host1-other"
	if got := rig.h.skipFollowerReplace(fol); got == before || got == "" {
		t.Errorf("skip %q, without a swap %q", got, before)
	}
}

// A lock that was given back early is not given back again at the end: another
// change in this process can have the mark by then.
func TestReleaseOfAClaimWorksOnce(t *testing.T) {
	rig, _, leader, _ := overlapRig(t, false)
	_, release, err := rig.h.claim(leader.App)
	if err != nil {
		t.Fatal(err)
	}
	release()
	_, again, err := rig.h.claim(leader.App)
	if err != nil {
		t.Fatal(err)
	}
	defer again()
	release()
	if _, marked := rig.h.switching.Load(leader.App); !marked {
		t.Error("the mark of the second claim is gone")
	}
}

// A replacement that died is ended by the watch alone: the follower with the name
// runs on the release that its app has now.
func TestSettledReplacementRunsOnItsOwnRelease(t *testing.T) {
	steps := 0
	for _, after := range []bool{false, true} {
		for at := 1; ; at++ {
			rig, two, leader, fol := overlapRig(t, false)
			nf := moreFollowers(t, rig, two, leader, false, 1)[0]
			ctl := &crashCtl{promoteCtl: rig.ctl, at: at, after: after}
			rig.h.client = ctl
			if !crashes(func() { _ = rig.h.afterReplace()(mustGet(t, rig.store, fol.ID), mustGet(t, rig.store, nf.ID)) }) {
				break
			}
			rig.h.client = rig.ctl
			steps++
			two.settleSwitches(newFailoverDowntime())
			app, err := rig.ctl.GetApp(fol.App)
			if err != nil {
				t.Errorf("crash at %q, written=%v: %v", ctl.op, after, err)
				continue
			}
			if runs, want := rig.ctl.runningRelease(fol.App), rig.ctl.current[rig.ctl.key(fol.App)]; runs != want || rig.jobs(fol.App) != 1 || rig.follows(fol.App) != leader.App || len(rig.marked()) != 0 {
				t.Errorf("crash at %q, written=%v: %s is %s with %d jobs on %s, want %s; stored on %v", ctl.op, after, fol.App, app.ID, rig.jobs(fol.App), runs, want, rig.marked())
			}
		}
	}
	if steps < 10 {
		t.Fatalf("only %d steps", steps)
	}
}

// The new follower runs, and only its apps are left to deploy: a promote of a
// sibling goes on. While the replacement itself runs, it waits.
func TestSiblingPromoteWithAReplacementThatIsNotFinished(t *testing.T) {
	for _, running := range []bool{false, true} {
		rig, two, leader, fol := overlapRig(t, false)
		more := moreFollowers(t, rig, two, leader, false, 2)
		sib, nf := more[0], more[1]
		url := "postgres://ro@leader." + fol.App + ".discoverd:5432/db"
		rig.ctl.addApp("reports", map[string]string{"DATABASE_URL": url, "FLYNN_POSTGRES": fol.App})
		rig.ctl.resources[1].Apps = []string{"reports"}
		rig.ctl.resources[1].Env["DATABASE_URL"] = url
		rig.ctl.failDeploy = map[string]error{"reports": errors.New("no host")}
		if err := rig.h.afterReplace()(mustGet(t, rig.store, fol.ID), mustGet(t, rig.store, nf.ID)); err == nil || len(rig.marked()) != 1 {
			t.Fatalf("%v, stored on %v", err, rig.marked())
		}
		if running {
			_, release, err := rig.h.claim(fol.App)
			if err != nil {
				t.Fatal(err)
			}
			defer release()
		}
		_, err := two.promoteFollower(sib.App, promoteOptions{})
		if running {
			if !errors.Is(err, pluginkit.ErrLocked) || !slices.Equal(rig.primaries(), []string{leader.App}) {
				t.Errorf("while it runs: %v, primaries %v", err, rig.primaries())
			}
			continue
		}
		if err != nil || rig.follows(fol.App) != sib.App {
			t.Errorf("%v, %s follows %q, want %s", err, fol.App, rig.follows(fol.App), sib.App)
		}
		rig.ctl.failDeploy = nil
		two.settleSwitches(newFailoverDowntime())
		if app, err := rig.ctl.GetApp(fol.App); err != nil || app.ID == "id-"+fol.App || len(rig.marked()) != 0 || rig.follows(fol.App) != sib.App {
			t.Errorf("%s is %v, %v; stored on %v, follows %q", fol.App, app, err, rig.marked(), rig.follows(fol.App))
		}
	}
}

// While an upgrade waits for the end of an earlier switch, the watch has the
// locks from time to time. The upgrade has copied for hours, so it waits for that
// too. A change that runs before it began to wait refuses it at once.
func TestClaimSettledWaitsForTheWatch(t *testing.T) {
	rig, two, _, fol := overlapRig(t, false)
	promoteThenCrash(t, rig, fol)
	rig.ctl.failDeploy = map[string]error{"shop": errors.New("no host")}
	_, release, err := rig.h.claim(fol.App)
	if err != nil {
		t.Fatal(err)
	}
	began := time.Now()
	if _, _, err := two.claimSettled(fol.App); !errors.Is(err, pluginkit.ErrLocked) || time.Since(began) >= followerLockWait {
		t.Errorf("a change runs: %v after %s", err, time.Since(began))
	}
	release()
	started, done := make(chan struct{}), make(chan error)
	go func() {
		close(started)
		_, end, err := two.claimSettled(fol.App)
		if err == nil {
			end()
		}
		done <- err
	}()
	<-started
	for end := time.Now().Add(5 * time.Second); ; time.Sleep(time.Millisecond) {
		app, _ := rig.ctl.GetApp(rig.marked()[0])
		if s, _ := pluginkit.SwitchOf(app); s != nil && s.Note[noteKept] == "true" {
			break // it has tried once
		}
		if time.Now().After(end) {
			t.Fatal("it did not try")
		}
	}
	for release = nil; release == nil; {
		_, release, _ = rig.h.claim(fol.App)
	}
	time.Sleep(20 * manualPoll)
	rig.ctl.mu.Lock()
	rig.ctl.failDeploy = nil
	rig.ctl.mu.Unlock()
	release()
	if err := <-done; err != nil || len(rig.marked()) != 0 {
		t.Errorf("%v, stored on %v", err, rig.marked())
	}
}
