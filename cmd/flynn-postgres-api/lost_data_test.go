package main

import (
	"errors"
	"net/http"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/randy-girard/flynn-plugin-postgres"
	controller "github.com/randy-girard/flynn/controller/client"
	ct "github.com/randy-girard/flynn/controller/types"
	"github.com/randy-girard/flynn/pkg/pluginkit"
)

// NEW-223: a primary that came back on an empty volume, and a follower or a copy that has
// the only data.

// lostRig is overlapRig with a follower that has the data. New copies have those of the
// primary.
func lostRig(t *testing.T) (rig *promoteRig, leader, fol *postgres.Instance) {
	t.Helper()
	rig, _, leader, fol = overlapRig(t, false)
	rig.store.SetLiveProgress(nil)
	rig.onRestart = func(app string, rel *ct.Release) { rig.copies(app, rel) }
	return rig, leader, fol
}

// copies gives a new follower the data of its primary.
func (r *promoteRig) copies(app string, rel *ct.Release) {
	if from := r.ctl.serving(rel.Env["FLYNN_POSTGRES_LEADER"]); from != "" && rel.Env["FLYNN_POSTGRES_ROLE"] == "follower" {
		src, n := r.node(from), r.node(app)
		r.mu.Lock()
		n.system, n.replay, n.dataLocks = src.system, src.wal, src.dataLocks
		r.mu.Unlock()
	}
}

// copyOf gives the instance app the data that from has.
func (r *promoteRig) copyOf(app, from string) {
	src, n := r.node(from), r.node(app)
	r.mu.Lock()
	n.system, n.wal = src.system, max(src.wal, src.replay)
	r.mu.Unlock()
}

// losesItsData gives the instance app a new, empty volume.
func (r *promoteRig) losesItsData(app string) {
	n := r.node(app)
	r.mu.Lock()
	n.system, n.wal, n.replay = "-new", 100, 0
	r.mu.Unlock()
}

func (r *promoteRig) upgrades(leader *postgres.Instance, opts postgres.UpgradeOptions) (*postgres.Task, error) {
	r.t.Helper()
	task, err := r.h.startUpgrade(leader.ID, opts)
	if err != nil {
		return nil, err
	}
	eventually(r.t, "the upgrade does not end", func() bool {
		task, err = r.store.GetTask(task.ID)
		return err != nil || task.Status == postgres.TaskDone || task.Status == postgres.TaskFailed
	})
	return task, err
}

func (r *promoteRig) keeps(what, id string) {
	r.t.Helper()
	if _, err := r.ctl.GetApp(id); err != nil {
		r.t.Errorf("%s had the only copy of the data, and is deleted", what)
	}
}

func TestNoUpgradeOfAPrimaryThatLostItsData(t *testing.T) {
	for name, tc := range map[string]struct {
		breaks func(r *promoteRig, leader, fol string)
		want   string
	}{
		"an empty volume":            {func(r *promoteRig, leader, _ string) { r.losesItsData(leader) }, "empty volume"},
		"an empty volume, far ahead": {func(r *promoteRig, leader, _ string) { r.losesItsData(leader); r.node(leader).wal = 90000 }, "empty volume"},
		"an older volume":            {func(r *promoteRig, leader, _ string) { r.node(leader).wal = 4999 }, "lacks changes"},
		"an unreadable primary":      {func(r *promoteRig, leader, _ string) { r.node(leader).unreadable = true }, "not known"},
		"a primary in recovery":      {func(r *promoteRig, leader, _ string) { r.node(leader).recovery = true }, "in recovery"},
		"an unreadable follower":     {func(r *promoteRig, _, fol string) { r.node(fol).unreadable = true }, "not known"},
	} {
		t.Run(name, func(t *testing.T) {
			rig, leader, fol := lostRig(t)
			tc.breaks(rig, leader.App, fol.App)
			before := len(rig.ctl.apps)
			for _, opts := range []postgres.UpgradeOptions{rig.h.imageRefreshOptions(leader), rig.h.upgradeOptions(postgres.ModeLogical, "")} {
				// Twice: the first try gives its lock back.
				for range 2 {
					task, err := rig.upgrades(leader, opts)
					if err == nil || errors.Is(err, postgres.ErrUpgradeInProgress) || !strings.Contains(err.Error(), tc.want) || !strings.Contains(err.Error(), "nothing was changed") {
						t.Fatalf("%+v %v", task, err)
					}
				}
			}
			rig.keeps(fol.App, "id-"+fol.App)
			if len(rig.ctl.apps) != before || rig.jobs(leader.App) != 1 {
				t.Errorf("%d apps, before %d; ops %v", len(rig.ctl.apps), before, rig.ops)
			}
		})
	}
}

// Maintenance says why it leaves the database alone.
func TestMaintenanceKeepsAFollowerThatHasTheOnlyCopy(t *testing.T) {
	rig, leader, fol := lostRig(t)
	rig.ctl.releases[rig.ctl.current[leader.App]].ArtifactIDs = []string{"an older image"}
	rig.losesItsData(leader.App)
	done := rig.h.refreshIsolatedImagesOnly(map[string]struct{}{leader.App: {}})
	swapWatches.Wait()
	if said := strings.Join(done.Skipped(nil), "\n"); !strings.Contains(said, "pg:promote --force "+fol.App) {
		t.Errorf("%q", said)
	}
	rig.keeps(fol.App, "id-"+fol.App)
}

// The user can do what the message says.
func TestPromoteOfTheOnlyCopy(t *testing.T) {
	for _, wal := range []int64{100, 90000} {
		rig, leader, fol := lostRig(t)
		rig.losesItsData(leader.App)
		rig.node(leader.App).wal, rig.node(fol.App).severed = wal, true
		if rec := rig.post("/databases/"+fol.ID+"/promote", `{"force":true}`); rec.Code != http.StatusOK {
			t.Fatalf("%d: %d %s", wal, rec.Code, rec.Body)
		}
		if on := rig.shopOn(); on != fol.App {
			t.Errorf("%d: the app uses %s", wal, on)
		}
	}
}

// These have nothing that the primary lacks.
func TestUpgradeGoesThroughWithAFollowerThatIsWell(t *testing.T) {
	for name, setup := range map[string]func(r *promoteRig, fol string){
		"up to date": func(*promoteRig, string) {},
		"lagging":    func(r *promoteRig, fol string) { n := r.node(fol); n.replay, n.severed = 10, true },
		"has replayed nothing yet": func(r *promoteRig, fol string) {
			n := r.node(fol)
			n.replay, n.severed = 0, true
		},
		// Its base backup runs, and it cannot be read.
		"still being made": func(r *promoteRig, fol string) {
			r.node(fol).unreadable = true
			r.h.jobs = func(app string) ([]*ct.Job, error) {
				jobs, err := r.ctl.JobList(app)
				if app == fol {
					for _, j := range jobs {
						j.State = ct.JobStateStarting
					}
				}
				return jobs, err
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			rig, leader, fol := lostRig(t)
			setup(rig, fol.App)
			task, err := rig.upgrades(leader, rig.h.imageRefreshOptions(leader))
			if err != nil || task.Status != postgres.TaskDone {
				t.Fatalf("%+v %v; ops %v", task, err, rig.ops)
			}
			for _, old := range []string{leader.App, fol.App} {
				if _, err := rig.ctl.GetApp("id-" + old); err == nil {
					t.Errorf("the old %s stays", old)
				}
			}
		})
	}
}

// The primary loses its data while the upgrade runs. The copy was made after that.
func TestAnUpgradeKeepsAFollowerThatHasTheOnlyCopy(t *testing.T) {
	rig, leader, fol := lostRig(t)
	once := true
	rig.onRestart = func(app string, rel *ct.Release) {
		if once && app != leader.App {
			once = false
			rig.losesItsData(leader.App)
		}
		rig.copies(app, rel)
	}
	task, err := rig.upgrades(leader, rig.h.imageRefreshOptions(leader))
	if err != nil {
		t.Fatal(err)
	}
	if task.Status != postgres.TaskFailed || !strings.Contains(task.Error, "only copy") {
		t.Errorf("%+v", task)
	}
	rig.keeps(fol.App, "id-"+fol.App)
}

// The copy of the upgrade is complete, and then the primary loses its data.
func TestAnAbortedUpgradeKeepsTheOnlyCopy(t *testing.T) {
	rig, leader := upgradeRig(t)
	var copied string
	rig.onRestart = func(app string, rel *ct.Release) {
		rig.copies(app, rel)
		if copied == "" {
			copied = app
			rig.losesItsData(leader.App)
		}
	}
	task, err := rig.upgrades(leader, rig.h.imageRefreshOptions(leader))
	if err != nil || copied == "" {
		t.Fatalf("%v, copy %q", err, copied)
	}
	if task.Status != postgres.TaskFailed || !strings.Contains(task.Error, "the copy "+copied+" is not deleted: "+copied+" stays, because it can have the only copy") {
		t.Errorf("%+v", task)
	}
	rig.keeps(copied, copied)
	if rig.jobs(leader.App) != 1 || rig.jobs(copied) != 1 {
		t.Errorf("ops %v", rig.ops)
	}

	// Nothing uses the copy, and the reaper keeps it as long as the primary lacks its data.
	long := time.Now().Add(-2 * orphanFollowerGrace)
	rig.ctl.apps[copied].CreatedAt = &long
	rig.h.reapOrphanInstances(nil)
	rig.keeps(copied, copied)
	rig.node(leader.App).unreadable = true
	rig.h.reapOrphanInstances(nil)
	rig.keeps(copied, copied)
	*rig.node(leader.App) = pgNode{up: true, wal: 5000}
	rig.h.reapOrphanInstances(nil)
	if _, err := rig.ctl.GetApp(copied); err == nil {
		t.Error("the copy stays although the primary has its data")
	}
}

// A copy that did not get far has nothing to lose, whatever the primary says.
func TestAnAbortedUpgradeDeletesAnUnfinishedCopy(t *testing.T) {
	rig, leader := upgradeRig(t)
	rig.h.jobs = func(app string) ([]*ct.Job, error) {
		if app == leader.App {
			return rig.ctl.JobList(app)
		}
		return []*ct.Job{{State: ct.JobStateStarting}}, nil
	}
	var copied string
	rig.onRestart = func(app string, _ *ct.Release) {
		if copied == "" {
			copied = app
			rig.node(app).unreadable = true
			rig.node(leader.App).unreadable = true
		}
	}
	task, err := rig.upgrades(leader, rig.h.imageRefreshOptions(leader))
	if err != nil || task.Status != postgres.TaskFailed {
		t.Fatalf("%+v %v", task, err)
	}
	if _, err := rig.ctl.GetApp(copied); err == nil {
		t.Errorf("%s stays", copied)
	}
}

// The new primary loses its data before the old one is deleted.
func TestAnUpgradeKeepsTheOldPrimaryWhenTheNewOneLostItsData(t *testing.T) {
	for name, lose := range map[string]func(*promoteRig, string){
		"an empty volume": (*promoteRig).losesItsData,
		"an older volume": func(r *promoteRig, app string) { r.node(app).wal = 4000 },
		"unreadable":      func(r *promoteRig, app string) { r.node(app).unreadable = true },
	} {
		t.Run(name, func(t *testing.T) {
			rig, leader := upgradeRig(t)
			opts := rig.h.imageRefreshOptions(leader)
			after := opts.AfterPromote
			opts.AfterPromote = func(res *postgres.PromoteResult) error {
				now, err := rig.ctl.GetApp(res.Promoted.App)
				if err != nil {
					t.Fatal(err)
				}
				lose(rig, rig.ctl.key(now.ID))
				return after(res)
			}
			_, _, err := rig.runUpgrade(leader, opts)
			if err == nil {
				t.Error("no error")
			}
			rig.keeps(leader.App, "id-"+leader.App)
		})
	}
}

// A follower that left recovery is replaced, unless it has the only copy.
func TestReplacementKeepsTheOnlyCopy(t *testing.T) {
	for name, when := range map[string]string{"before": "before", "while the copy runs": "copy", "unreadable": "unreadable"} {
		t.Run(name, func(t *testing.T) {
			rig, ctl, leader, fol := brokenFollowerRig(t)
			ctl.failDeploy = nil
			rig.onRestart = func(app string, rel *ct.Release) {
				rig.copies(app, rel)
				if when == "copy" {
					rig.losesItsData(leader.App)
				}
			}
			switch when {
			case "before":
				rig.losesItsData(leader.App)
			case "unreadable":
				rig.node(leader.App).unreadable = true
			}
			err := rig.h.recreateFollower(nil, fol, leader)
			if !errors.Is(err, errLastCopy) && !errors.Is(err, errDataUnknown) {
				t.Errorf("%v", err)
			}
			if len(ctl.deleted) != 0 {
				t.Errorf("deleted %v", ctl.deleted)
			}
			if want := map[string]int{"copy": 1}[when]; len(ctl.newApps()) != want {
				t.Errorf("made %v", ctl.newApps())
			}
			if on := urlApp(ctl.resource("res-fol").Env); on != fol.App {
				t.Errorf("the resource names %s", on)
			}
		})
	}
}

// The lock ends while the replacement loses its mark, and another process can promote the old
// follower from then on. No app leaves that one.
func TestAReplacementWithoutItsLockMovesNoApp(t *testing.T) {
	for _, lost := range []bool{true, false} {
		rig, ctl, leader, fol := brokenFollowerRig(t)
		ctl.failDeploy = nil
		rig.h.client = marksSeen{rig.h.client, func(app *ct.App, key string) {
			if lost && key == copyMeta && app.Name != fol.App && app.Meta[key] == "" {
				rig.discoverd.Expire(switchLocks, "10.0.0.1:3000")
			}
		}}
		err := rig.h.recreateFollower(nil, fol, leader)
		on := urlApp(ctl.resource("res-fol").Env)
		if (err != nil) != lost || (on == fol.App) != lost || (len(ctl.deleted) == 0) != lost {
			t.Errorf("lost %t: %v, the resource names %s, deleted %v", lost, err, on, ctl.deleted)
		}
	}
}

// The API process died in the switch, and the watch undoes it.
func TestAnUndoneUpgradeKeepsTheOnlyCopy(t *testing.T) {
	for _, lost := range []bool{true, false} {
		rig, leader := upgradeRig(t)
		var copied string
		opts := rig.h.imageRefreshOptions(leader)
		sw := opts.Switch
		opts.Switch = func(fol, leader *postgres.Instance) error {
			copied = fol.App
			_ = sw(fol, leader)
			return postgres.ErrKeepCopy
		}
		rig.onRestart = func(app string, rel *ct.Release) {
			rig.copies(app, rel)
			if app != leader.App && rel.Env["FLYNN_POSTGRES_ROLE"] == "primary" {
				rig.node(app).up = false // it never opens
				rig.records.SetDown(true)
			}
		}
		_, _, _ = rig.runUpgrade(leader, opts)
		if len(rig.marked()) != 1 {
			t.Fatalf("fixture: marked %v", rig.marked())
		}
		rig.records.SetDown(false)
		rig.change(leader.App, func(rec *postgres.InstanceRecord) { rec.Open = false })
		rig.onRestart = func(app string, rel *ct.Release) {
			switch {
			case app != leader.App:
				n := rig.node(app)
				n.system, n.replay = "", 5000
			case lost:
				rig.losesItsData(app)
			}
		}
		rig.h.settleSwitches(newFailoverDowntime())
		if now, err := rig.ctl.GetApp(leader.App); err != nil || now.ID != "id-"+leader.App || len(rig.marked()) != 0 {
			t.Fatalf("fixture: not undone: %+v %v", now, err)
		}
		if _, err := rig.ctl.GetApp("id-" + copied); (err == nil) != lost {
			t.Errorf("the primary lost its data: %v; the copy: %v", lost, err)
		}
	}
}

func TestOnlyTheNewestDataMakeARetiredPrimaryUseless(t *testing.T) {
	for name, tc := range map[string]struct {
		setup func(r *promoteRig, current string, old *ct.App)
		want  bool
	}{
		"the same data":         {func(*promoteRig, string, *ct.App) {}, true},
		"an empty volume":       {func(r *promoteRig, current string, _ *ct.App) { r.losesItsData(current) }, false},
		"put aside before this": {func(_ *promoteRig, _ string, old *ct.App) { delete(old.Meta, dataMeta) }, false},
	} {
		rig, leader := upgradeRig(t)
		if _, _, err := rig.runUpgrade(leader, rig.h.upgradeOptions(postgres.ModeLogical, "")); err != nil {
			t.Fatal(err)
		}
		current, _ := rig.ctl.GetApp(leader.App)
		old := rig.ctl.apps[leader.App]
		if old.Meta[dataMeta] == "" {
			t.Errorf("%s: %v", name, old.Meta)
		}
		tc.setup(rig, strings.TrimPrefix(current.ID, "id-"), old)
		old.Meta[pluginkit.MetaRetiredAt] = time.Now().Add(-pluginkit.RetiredGrace - time.Hour).Format(time.RFC3339)
		rig.h.reapOrphanInstances(nil)
		if _, err := rig.ctl.GetApp(old.ID); (err != nil) != tc.want {
			t.Errorf("%s: deleted %v, want %v", name, err != nil, tc.want)
		}
	}
}

func TestReadDataNeedsAWholeAnswer(t *testing.T) {
	orig := runSQL
	defer func() { runSQL = orig }()
	for _, out := range []string{"", "1|0|0|0", "|0|0|0|9", "1|0|x|0|9", "1|0|0||9", "1|0|0|0|", "1|0|0|0|9|0"} {
		runSQL = func(string, string) (string, error) { return out, nil }
		if d, err := readData(&postgres.Instance{}); err == nil {
			t.Errorf("%q is %+v", out, d)
		}
	}
	runSQL = func(string, string) (string, error) { return "7723840906984800290|1|42|0|9\n", nil }
	if d, err := readData(&postgres.Instance{}); err != nil || d != (serverData{"7723840906984800290", true, 42, 0, 9}) {
		t.Errorf("%+v %v", d, err)
	}
}

// Discoverd has no answer at the end of the switch. The watch finishes it, here or in the other
// process, and does not know what the old primary had.
func TestARetiredPrimaryOfASettledUpgradeIsMarked(t *testing.T) {
	rig, leader := upgradeRig(t)
	rig.onRestart = func(app string, rel *ct.Release) {
		if app != leader.App && rel.Env["FLYNN_POSTGRES_ROLE"] == "primary" {
			rig.records.SetDown(true)
		}
	}
	copied, _, err := rig.runUpgrade(leader, rig.h.upgradeOptions(postgres.ModeLogical, ""))
	if !errors.Is(err, postgres.ErrKeepCopy) || len(rig.marked()) != 1 {
		t.Fatalf("fixture: %v, marked %v", err, rig.marked())
	}
	rig.records.SetDown(false)
	rig.h.settleSwitches(newFailoverDowntime())
	old, err := rig.ctl.GetApp(leader.App + "-retired1")
	if err != nil || len(rig.marked()) != 0 {
		t.Fatalf("fixture: %v, marked %v", err, rig.marked())
	}
	rig.ctl.apps[leader.App].Meta[pluginkit.MetaRetiredAt] = time.Now().Add(-pluginkit.RetiredGrace - time.Hour).Format(time.RFC3339)
	rig.losesItsData(copied)
	rig.h.reapOrphanInstances(nil)
	rig.keeps("the retired primary", old.ID)
	rig.copyOf(copied, leader.App)
	rig.h.reapOrphanInstances(nil)
	if _, err := rig.ctl.GetApp(old.ID); err == nil {
		t.Error("it stays although the new one has its data")
	}
}

// Without the mark nobody could tell later whether the old primary has the only copy.
func TestNoSwitchWithoutTheMark(t *testing.T) {
	rig, leader := upgradeRig(t)
	rig.h.client = noMarks{rig.h.client}
	_, _, err := rig.runUpgrade(leader, rig.h.upgradeOptions(postgres.ModeLogical, ""))
	if err == nil || !strings.Contains(err.Error(), "nothing was changed") || !strings.Contains(err.Error(), "no answer") {
		t.Errorf("%v", err)
	}
	if now, err := rig.ctl.GetApp(leader.App); err != nil || now.ID != "id-"+leader.App || rig.jobs(leader.App) != 1 || len(rig.marked()) != 0 {
		t.Errorf("%+v %v; ops %v", now, err, rig.ops)
	}
}

type noMarks struct{ controller.Client }

func (c noMarks) UpdateAppMeta(app *ct.App) error {
	if app.Meta[dataMeta] != "" {
		return errors.New("no answer")
	}
	return c.Client.UpdateAppMeta(app)
}

// crashes makes the job of the instance app end again and again. It cannot be read then.
func (r *promoteRig) crashes(app string) {
	r.node(app).unreadable = true
	before := r.h.jobs
	r.h.jobs = func(name string) ([]*ct.Job, error) {
		if name == app || name == "id-"+app {
			return []*ct.Job{{State: ct.JobStateDown}, {State: ct.JobStateDown}, {State: ct.JobStatePending}}, nil
		}
		if before != nil {
			return before(name)
		}
		return r.ctl.JobList(name)
	}
}

// A copy that does not run any more, because the new image crashes for example, cannot say what
// it has. What its primary had when the copy began tells it.
func TestACopyThatDoesNotRunIsJudgedByItsNote(t *testing.T) {
	for name, tc := range map[string]struct {
		whole bool // it ran, and what fails is the switch
		lose  func(r *promoteRig, leader string)
		stays string
	}{
		"it never ran":                         {},
		"it ran":                               {whole: true},
		"never, and the primary lost its data": {lose: (*promoteRig).losesItsData, stays: "only copy"},
		"it ran, the primary lost its data":    {whole: true, lose: (*promoteRig).losesItsData, stays: "only copy"},
		"it ran, the primary lost changes":     {whole: true, lose: func(r *promoteRig, leader string) { r.node(leader).wal = 5050 }, stays: "only copy"},
		"it ran, the primary is away":          {whole: true, lose: func(r *promoteRig, leader string) { r.node(leader).unreadable = true }, stays: "not known"},
	} {
		t.Run(name, func(t *testing.T) {
			rig, leader := upgradeRig(t)
			rig.store.SetLiveProgress(nil)
			opts := rig.h.imageRefreshOptions(leader)
			opts.Timeout = 5 * time.Second
			var copied string
			breaks := func() {
				rig.crashes(copied)
				if tc.lose != nil {
					tc.lose(rig, leader.App)
				}
			}
			follow, sw := opts.AfterFollow, opts.Switch
			opts.AfterFollow = func(fol *postgres.Instance) error {
				copied = fol.App
				if err := follow(fol); err != nil {
					return err
				}
				n := rig.node(copied)
				n.recovery, n.replay = true, 5000
				if tc.whole {
					return nil
				}
				breaks()
				return errors.New("it does not start")
			}
			opts.Switch = func(fol, leader *postgres.Instance) error {
				rig.node(leader.App).wal, rig.node(copied).replay = 5100, 5100
				if err := sw(fol, leader); err == nil {
					return errors.New("fixture: it switched")
				}
				breaks()
				return errors.New("no switch")
			}
			rig.ctl.failUpdate = func(app *ct.App) error {
				if app.Meta[pluginkit.MetaSwitch] != "" {
					return errors.New("no switch")
				}
				return nil
			}
			task, err := rig.upgrades(leader, opts)
			if err != nil || task.Status != postgres.TaskFailed || strings.Contains(task.Error, "fixture") || copied == "" {
				t.Fatalf("%+v %v", task, err)
			}
			_, gone := rig.ctl.GetApp("id-" + copied)
			if (gone == nil) != (tc.stays != "") || !strings.Contains(task.Error, tc.stays) {
				t.Errorf("%v; %+v", gone, task)
			}
		})
	}
}

// The reaper of the plugin and the next upgrade meet a copy that stopped running after the
// upgrade that made it.
func TestADeadCopyDoesNotBlockTheNextUpgrade(t *testing.T) {
	rig, leader, _ := lostRig(t)
	rig.ctl.failUpdate = func(app *ct.App) error {
		if app.Meta[pluginkit.MetaSwitch] != "" {
			return errors.New("no switch")
		}
		return nil
	}
	opts := rig.h.imageRefreshOptions(leader)
	opts.AfterDrop = func(*postgres.Instance) error { return errors.New("the API process ended") }
	task, err := rig.upgrades(leader, opts)
	if err != nil || task.Status != postgres.TaskFailed || task.FollowerID == "" {
		t.Fatalf("%+v %v", task, err)
	}
	rig.ctl.failUpdate = nil
	var copied string
	for name, app := range rig.ctl.apps {
		if app.Meta[copyMeta] != "" {
			copied = name
		}
	}
	if copied == "" {
		t.Fatal("no copy is noted")
	}
	rig.crashes(copied)
	if err := rig.h.refuseUpgradeOfLostData(leader); err != nil {
		t.Errorf("the next upgrade: %v", err)
	}
	if err := rig.h.keepOrphan(copied); err != nil {
		t.Errorf("the reaper: %v", err)
	}
	// Another primary or a promote is another release. It can have more than its note says.
	rel, err := rig.ctl.GetAppRelease(copied)
	if err != nil {
		t.Fatal(err)
	}
	rel.ID = ""
	if err := errors.Join(rig.ctl.CreateRelease(copied, rel), rig.ctl.SetAppRelease(copied, rel.ID)); err != nil {
		t.Fatal(err)
	}
	if err := rig.h.keepOrphan(copied); !errors.Is(err, errDataUnknown) {
		t.Errorf("after another release: %v", err)
	}
	// The refusal says what can be done.
	if err := rig.h.refuseUpgradeOfLostData(leader); err == nil || !strings.Contains(err.Error(), "flynn -a "+copied+" apps:destroy") {
		t.Errorf("the next upgrade: %v", err)
	}
	if _, err := rig.ctl.DeleteApp(copied); err != nil {
		t.Fatal(err)
	}
	if err := rig.h.refuseUpgradeOfLostData(leader); err != nil {
		t.Errorf("the upgrade after that: %v", err)
	}
}

// It goes on in its place, so what it had at first says little.
func TestAReplacementInItsPlaceHasNoNote(t *testing.T) {
	rig, ctl, leader, fol := brokenFollowerRig(t)
	ctl.failDeploy, rig.onRestart = nil, rig.copies
	noted, atMove := "", "no move"
	ctl.onCreateApp = func(app *ct.App) { noted = app.Meta[copyMeta] }
	ctl.onPut = func(r *ct.Resource) {
		if app, err := ctl.GetApp(r.Env["FLYNN_POSTGRES"]); err == nil && app.Name != fol.App {
			atMove = app.Meta[copyMeta]
		}
	}
	rig.notesOf()
	if err := rig.h.recreateFollower(nil, fol, leader); err != nil {
		t.Fatal(err)
	}
	made := ctl.newApps()
	if len(made) != 1 || !strings.HasSuffix(noted, " id 5000") || atMove != "" {
		t.Fatalf("made %v, noted %q, then %q", made, noted, atMove)
	}
	if app, err := ctl.GetApp(made[0]); err != nil || app.Meta[copyMeta] != "" {
		t.Errorf("%+v %v", app, err)
	}
}

// failsOnce makes the first read of the data of app fail for which when is true.
func (r *promoteRig) failsOnce(app string, when func() bool) (failed *atomic.Bool) {
	failed = &atomic.Bool{}
	read := runSQL
	runSQL = func(connURL, query string) (string, error) {
		if at, _ := r.at(connURL); query == sqlDataOf && at == app && when() && failed.CompareAndSwap(false, true) {
			return "", errors.New("connection reset")
		}
		return read(connURL, query)
	}
	return failed
}

// The copy is complete when a server does not answer once. The next try goes on with it.
func TestAReplacementThatCannotBeCheckedKeepsTheCopy(t *testing.T) {
	rig, ctl, leader, fol := brokenFollowerRig(t)
	ctl.failDeploy, rig.onRestart = nil, rig.copies
	failed := rig.failsOnce(leader.App, func() bool { return len(ctl.newApps()) == 1 })
	if err := rig.h.recreateFollower(nil, fol, leader); !errors.Is(err, errDataUnknown) || !failed.Load() {
		t.Fatalf("%v", err)
	}
	if len(ctl.deleted) != 0 {
		t.Errorf("deleted %v", ctl.deleted)
	}
	if err := rig.h.recreateFollower(nil, fol, leader); err != nil {
		t.Fatal(err)
	}
	if made := ctl.newApps(); len(made) != 1 || urlApp(ctl.resource("res-fol").Env) != made[0] || !slices.Equal(ctl.deleted, []string{fol.App}) {
		t.Errorf("made %v, deleted %v", made, ctl.deleted)
	}
}

// failsOver makes another follower of leader the primary. leader does not answer then.
func (r *promoteRig) failsOver(leader *postgres.Instance) {
	r.t.Helper()
	next, _, err := r.store.Provision(postgres.ProvisionRequest{App: "shop-a", Follow: leader.App})
	if err != nil {
		r.t.Fatal(err)
	}
	*r.node(next.App) = pgNode{up: true, wal: 5000}
	r.ctl.addApp(next.App, map[string]string{"FLYNN_POSTGRES": next.App, "FLYNN_POSTGRES_ROLE": "primary"})
	if _, err := r.store.PromoteKeepingService(next.ID); err != nil {
		r.t.Fatal(err)
	}
	r.node(leader.App).unreadable = true
	for _, name := range r.store.FollowerApps(next.ID) {
		// Who starts a follower looks at its primary again once it has a release.
		if err := r.h.retargetFollowerJob(r.store.Known(name), ""); err != nil && !isNotFound(err) {
			r.t.Fatal(err)
		}
	}
}

// The primary that is asked is the present one.
func TestAFailoverDuringAReplacement(t *testing.T) {
	t.Run("the copy runs", func(t *testing.T) {
		rig, ctl, leader, fol := brokenFollowerRig(t)
		ctl.failDeploy = nil
		over := false
		rig.onRestart = func(app string, rel *ct.Release) {
			rig.copies(app, rel)
			if made := ctl.newApps(); !over && len(made) == 1 && app == made[0] {
				over = true
				rig.failsOver(leader)
			}
		}
		if err := rig.h.recreateFollower(nil, fol, leader); err != nil {
			t.Fatal(err)
		}
		if made := ctl.newApps(); len(made) != 1 || urlApp(ctl.resource("res-fol").Env) != made[0] {
			t.Errorf("made %v, the resource names %s", made, urlApp(ctl.resource("res-fol").Env))
		}
	})
	t.Run("the apps move, and cannot", func(t *testing.T) {
		rig, ctl, leader, fol := brokenFollowerRig(t)
		ctl.failDeploy, rig.onRestart = nil, rig.copies
		ctl.onPut = func(*ct.Resource) {
			if ctl.failPut == nil {
				ctl.failPut = errors.New("no row")
				rig.failsOver(leader)
			}
		}
		err := rig.h.recreateFollower(nil, fol, leader)
		made := ctl.newApps()
		if err == nil || len(made) != 1 || !slices.Equal(ctl.deleted, made) {
			t.Errorf("%v; made %v, deleted %v", err, made, ctl.deleted)
		}
	})
}

// What stays is still known: the next try, and a promote by the user, need it.
func TestAKeptCopyIsStillKnown(t *testing.T) {
	for name, tc := range map[string]struct {
		breaks func(r *promoteRig, leader string)
		stays  bool
	}{
		"the primary has the data":    {func(*promoteRig, string) {}, false},
		"the primary lost them":       {(*promoteRig).losesItsData, true},
		"the primary does not answer": {func(r *promoteRig, leader string) { r.node(leader).unreadable = true }, true},
	} {
		rig, leader, fol := lostRig(t)
		rig.ctl.resources = rig.ctl.resources[:1]
		tc.breaks(rig, leader.App)
		rig.h.dropReplacement(fol)
		_, err := rig.ctl.GetApp(fol.App)
		if known := rig.store.Known(fol.ID) != nil; known != tc.stays || (err == nil) != tc.stays {
			t.Errorf("%s: known %v, app %v", name, known, err)
		}
	}
}

// Once the primary is away, a copy that is not complete can be all that is left.
func TestAnUnfinishedCopyStaysWhileThePrimaryIsAway(t *testing.T) {
	for _, away := range []bool{true, false} {
		rig, leader, fol := lostRig(t)
		rig.ctl.resources = rig.ctl.resources[:1]
		rig.node(leader.App).unreadable, rig.node(fol.App).unreadable = away, true
		rig.h.jobs = func(string) ([]*ct.Job, error) { return []*ct.Job{{State: ct.JobStateStarting}}, nil }
		cause := errors.New("too slow")
		err := rig.h.dropCopy(fol, leader, cause)
		if !errors.Is(err, cause) || strings.Contains(err.Error(), fol.App+" stays") != away {
			t.Errorf("away %v: %v", away, err)
		}
		if _, err := rig.ctl.GetApp(fol.App); (err == nil) != away {
			t.Errorf("away %v: %v", away, err)
		}
	}
}

// One answer that is lost does not refuse an upgrade.
func TestAnUpgradeAsksAFollowerAgain(t *testing.T) {
	rig, leader, fol := lostRig(t)
	upgradeReadWait = 5 * time.Second // The rig sets it back.
	failed := rig.failsOnce(fol.App, func() bool { return true })
	if err := rig.h.refuseUpgradeOfLostData(leader); err != nil || !failed.Load() {
		t.Errorf("%v", err)
	}
}

// clearFails is a controller that does not answer once when a note is removed.
type clearFails struct {
	*replaceCtl
	failed bool
}

func (c *clearFails) UpdateAppMeta(app *ct.App) error {
	if note, ok := app.Meta[copyMeta]; ok && note == "" && !c.failed {
		c.failed = true
		return errors.New("i/o timeout")
	}
	return c.replaceCtl.UpdateAppMeta(app)
}

// The copy is complete then. The next try goes on with it.
func TestAReplacementWhoseNoteCannotBeRemovedStays(t *testing.T) {
	rig, ctl, leader, fol := brokenFollowerRig(t)
	ctl.failDeploy, rig.onRestart = nil, rig.copies
	c := &clearFails{replaceCtl: ctl}
	rig.h.client = c
	if err := rig.h.recreateFollower(nil, fol, leader); err == nil || !c.failed || len(ctl.deleted) != 0 {
		t.Fatalf("%v; asked %v, deleted %v", err, c.failed, ctl.deleted)
	}
	if on := urlApp(ctl.resource("res-fol").Env); on != fol.App {
		t.Errorf("the resource names %s", on)
	}
	if err := rig.h.recreateFollower(nil, fol, leader); err != nil {
		t.Fatal(err)
	}
	if made := ctl.newApps(); len(made) != 1 || urlApp(ctl.resource("res-fol").Env) != made[0] || !slices.Equal(ctl.deleted, []string{fol.App}) {
		t.Errorf("made %v, deleted %v", made, ctl.deleted)
	}
}

// marksSeen calls on before a mark of an upgrade is written.
type marksSeen struct {
	controller.Client
	on func(app *ct.App, key string)
}

func (c marksSeen) UpdateAppMeta(app *ct.App) error {
	had, err := c.GetApp(app.ID)
	if err != nil {
		return err
	}
	for _, key := range []string{copyMeta, dataMeta} {
		if app.Meta[key] != had.Meta[key] {
			c.on(app, key)
		}
	}
	return c.Client.UpdateAppMeta(app)
}

// A mark writes all metadata of the app. A promote in the other process stores its switch in
// them, so without the lock a mark erases that.
func TestAnUpgradeMarksUnderTheLock(t *testing.T) {
	rig, leader := upgradeRig(t)
	other, seen := rig.otherProcess(), map[string]bool{}
	rig.h.client = marksSeen{rig.h.client, func(app *ct.App, key string) {
		seen[key] = true
		if lock, err := other.locks.Acquire(app.Name); err == nil {
			lock.Release()
			t.Errorf("%s of %s is written without the lock", key, app.Name)
		}
	}}
	if _, _, err := rig.runUpgrade(leader, rig.h.upgradeOptions(postgres.ModeLogical, "")); err != nil {
		t.Fatal(err)
	}
	if !seen[copyMeta] || !seen[dataMeta] {
		t.Errorf("only %v", seen)
	}

	rig, leader = upgradeRig(t)
	rig.h.client = marksSeen{rig.h.client, func(app *ct.App, key string) { t.Errorf("%s of %s is written while a promote runs", key, app.Name) }}
	held, err := rig.otherProcess().locks.Acquire(leader.App)
	if err != nil {
		t.Fatal(err)
	}
	defer held.Release()
	if _, _, err := rig.runUpgrade(leader, rig.h.upgradeOptions(postgres.ModeLogical, "")); !errors.Is(err, pluginkit.ErrLocked) {
		t.Errorf("%v", err)
	}
}

// notesOf has the last note that was written on each app. Each needs the lock.
func (r *promoteRig) notesOf() map[string]string {
	other, notes := r.otherProcess(), map[string]string{}
	r.h.client = marksSeen{r.h.client, func(app *ct.App, key string) {
		if key != copyMeta {
			return
		}
		if lock, err := other.locks.Acquire(app.Name); err == nil {
			lock.Release()
			r.t.Errorf("the note of %s is written without the lock", app.Name)
		}
		notes[app.Name] = app.Meta[copyMeta]
	}}
	return notes
}

// writesDuringCopies makes the primary write while a new follower copies it.
func (r *promoteRig) writesDuringCopies() {
	started := map[string]bool{}
	r.onRestart = func(app string, rel *ct.Release) {
		if from := r.ctl.serving(rel.Env["FLYNN_POSTGRES_LEADER"]); from != "" && rel.Env["FLYNN_POSTGRES_ROLE"] == "follower" && !started[app] {
			started[app] = true
			src := r.node(from)
			r.mu.Lock()
			src.wal += 4000
			r.mu.Unlock()
		}
		r.copies(app, rel)
	}
}

// comesBackOlder is the primary on an older volume of the same database, and the copy app does
// not run any more. The reaper has to keep the copy.
func (r *promoteRig) comesBackOlder(leader, app string) {
	r.t.Helper()
	n := r.node(leader)
	r.mu.Lock()
	n.unreadable, n.wal = false, n.wal-1000
	r.mu.Unlock()
	r.crashes(app)
	if err := r.h.keepOrphan(app); !errors.Is(err, errLastCopy) {
		r.t.Errorf("%s: %v", app, err)
	}
}

// The first note has the position at which the copy began. A long copy has more when it ends.
func TestTheNoteOfALongCopyIsWrittenAgain(t *testing.T) {
	t.Run("when it is complete", func(t *testing.T) {
		rig, ctl, leader, fol := brokenFollowerRig(t)
		ctl.failDeploy = nil
		rig.writesDuringCopies()
		rig.notesOf()
		// Nobody knows then whether the old follower may go.
		failed := rig.failsOnce(fol.App, func() bool { return len(ctl.newApps()) == 1 })
		if err := rig.h.recreateFollower(nil, fol, leader); !errors.Is(err, errDataUnknown) || !failed.Load() || len(ctl.deleted) != 0 {
			t.Fatalf("fixture: %v, deleted %v", err, ctl.deleted)
		}
		rig.comesBackOlder(leader.App, ctl.newApps()[0])
	})
	t.Run("when the primary is lost at its end", func(t *testing.T) {
		was, every := primaryAway, copyLook
		primaryAway, copyLook = 50*time.Millisecond, 5*time.Millisecond
		t.Cleanup(func() { primaryAway, copyLook = was, every })
		rig, ctl, leader, fol := brokenFollowerRig(t)
		ctl.failDeploy = nil
		rig.writesDuringCopies()
		rig.notesOf()
		// It has all the data, and never streams.
		rig.store.SetLiveProgress(func(*postgres.Instance) (*postgres.ReplicaProgress, error) {
			rig.node(leader.App).unreadable = true
			return &postgres.ReplicaProgress{Phase: postgres.PhaseStarting}, nil
		})
		if err := rig.h.recreateFollower(nil, fol, leader); err == nil || len(ctl.newApps()) != 1 || len(ctl.deleted) != 0 {
			t.Fatalf("fixture: %v, made %v, deleted %v", err, ctl.newApps(), ctl.deleted)
		}
		rig.comesBackOlder(leader.App, ctl.newApps()[0])
	})
	t.Run("when the primary comes back older at its end", func(t *testing.T) {
		rig, ctl, leader, fol := brokenFollowerRig(t)
		ctl.failDeploy = nil
		rig.writesDuringCopies()
		rig.notesOf()
		rig.store.SetLiveProgress(func(*postgres.Instance) (*postgres.ReplicaProgress, error) {
			rig.node(leader.App).wal = 8000
			return &postgres.ReplicaProgress{Phase: postgres.PhaseFailed, Error: "it has more than its primary"}, nil
		})
		if err := rig.h.recreateFollower(nil, fol, leader); err == nil || len(ctl.newApps()) != 1 || len(ctl.deleted) != 0 {
			t.Fatalf("fixture: %v, made %v, deleted %v", err, ctl.newApps(), ctl.deleted)
		}
		rig.comesBackOlder(leader.App, ctl.newApps()[0])
	})
	t.Run("when an upgrade ends before the switch", func(t *testing.T) {
		rig, leader, _ := lostRig(t)
		rig.writesDuringCopies()
		rig.notesOf()
		opts, copied := rig.h.imageRefreshOptions(leader), ""
		opts.Switch = func(fol, leader *postgres.Instance) error {
			copied = fol.App
			rig.node(leader.App).unreadable = true
			return errors.New("no switch")
		}
		if task, err := rig.upgrades(leader, opts); err != nil || task.Status != postgres.TaskFailed || copied == "" {
			t.Fatalf("fixture: %+v %v", task, err)
		}
		rig.comesBackOlder(leader.App, copied)
	})
	t.Run("but not one that does not count any more", func(t *testing.T) {
		rig, leader, _ := lostRig(t)
		notes := rig.notesOf()
		opts, copied := rig.h.imageRefreshOptions(leader), ""
		opts.Switch = func(fol, leader *postgres.Instance) error {
			copied = fol.App
			rel, err := rig.ctl.GetAppRelease(copied)
			must(t, err)
			rel.ID = ""
			must(t, errors.Join(rig.ctl.CreateRelease(copied, rel), rig.ctl.SetAppRelease(copied, rel.ID)))
			rig.node(leader.App).unreadable = true
			return errors.New("a failover gave it another primary")
		}
		if task, err := rig.upgrades(leader, opts); err != nil || task.Status != postgres.TaskFailed || copied == "" {
			t.Fatalf("fixture: %+v %v", task, err)
		}
		if len(notes) != 0 {
			t.Errorf("notes %v", notes)
		}
	})
}

// Another process can end one of these copies, or lose the primary, at any time after that.
func TestEachCopyOfAnUpgradeIsNotedWhenItIsComplete(t *testing.T) {
	rig, leader, fol := lostRig(t)
	rig.writesDuringCopies()
	notes := rig.notesOf()
	task, err := rig.upgrades(leader, rig.h.imageRefreshOptions(leader))
	if err != nil || task.Status != postgres.TaskDone {
		t.Fatalf("%+v %v", task, err)
	}
	if len(notes) != 2 {
		t.Errorf("notes %v, of %s and its follower %s", notes, leader.App, fol.App)
	}
}
