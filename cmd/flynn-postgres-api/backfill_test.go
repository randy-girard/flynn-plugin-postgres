package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/randy-girard/flynn-plugin-postgres"
	ct "github.com/randy-girard/flynn/controller/types"
	"github.com/randy-girard/flynn/host/resource"
	"github.com/randy-girard/flynn/pkg/dbruntime"
	"github.com/randy-girard/flynn/pkg/pluginkit"
)

// oldCtl is a cluster whose postgres instances are from before the runtime
// limits: the controller stored the small runtime of an app for them.
type oldCtl struct {
	*promoteCtl
	err error
	// claimed is the job that writes its claim of a swap after each other one.
	claimed string
}

func (c *oldCtl) UpdateAppMeta(app *ct.App) error {
	if c.claimed != "" && app.Meta[imageSwapMetaKey] != "" {
		app.Meta[imageSwapMetaKey] = c.claimed
	}
	return c.promoteCtl.UpdateAppMeta(app)
}

// CreateApp fails: the rest of a swap has its own tests.
func (c *oldCtl) CreateApp(*ct.App) error { return errors.New("no more room") }

// maintain is pg:maintenance for apps, or for all, as the CLI gets it.
func maintain(t *testing.T, h *handler, apps ...string) (tasks int, skipped, notes string) {
	t.Helper()
	body, _ := json.Marshal(map[string]any{"all": len(apps) == 0, "instances": strings.Join(apps, ",")})
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/cluster/maintenance", bytes.NewReader(body)))
	var res struct {
		Tasks             []*postgres.Task
		Skipped, Scrubbed []string
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &res); err != nil || rec.Code != http.StatusAccepted {
		t.Fatalf("%d %s (%v)", rec.Code, rec.Body, err)
	}
	t.Cleanup(swapWatches.Wait) // They post what became of a task.
	return len(res.Tasks), strings.Join(res.Skipped, "\n"), strings.Join(res.Scrubbed, "\n")
}

// swapEnds waits until the swap of app is over, which this rig lets fail.
func (r *promoteRig) swapEnds(app string) {
	r.t.Helper()
	eventually(r.t, "the claim of "+app+" is gone", func() bool {
		a, err := r.ctl.GetApp(app)
		return err == nil && a.Meta[imageSwapMetaKey] == ""
	})
}

func (c *oldCtl) ListDBRuntimes() (*dbruntime.Catalog, error) {
	cat := dbruntime.BuiltinCatalog()
	return &cat, c.err
}

func largeRuntime() dbruntime.Runtime {
	rt, _ := dbruntime.BuiltinCatalog().Find(dbruntime.EnginePostgres, "large")
	return rt
}

func unsizedProcess(disk int64) ct.ProcessType {
	proc := ct.ProcessType{RuntimeProfile: "small", Resources: resource.Defaults(), Volumes: []ct.VolumeReq{{Path: "/data", Size: disk}}}
	resource.ApplyNamedLimits(proc.Resources, 512<<20, 500)
	return proc
}

func newOldRig(t *testing.T, image string) (*promoteRig, *oldCtl, *postgres.Instance, *postgres.Instance) {
	t.Helper()
	rig, _, leader, fol := overlapRig(t, false)
	for _, app := range []string{leader.App, fol.App} {
		rel := rig.ctl.releases[rig.ctl.current[app]]
		rel.ArtifactIDs, rel.Env["ENGINE_VERSION"], rel.Env["MINE"] = []string{image}, postgres.EngineVersion(), "1"
		proc := unsizedProcess(largeRuntime().Disk)
		proc.Service = rel.Processes[postgres.ProcessName].Service
		rel.Processes = map[string]ct.ProcessType{postgres.ProcessName: proc}
	}
	ctl := &oldCtl{promoteCtl: rig.ctl}
	rig.h.client = ctl
	settle, scrub := imageSwapSettle, scrubFollowerAttachmentsFn
	imageSwapSettle, scrubFollowerAttachmentsFn = 0, func(*handler, map[string]struct{}) []string { return nil }
	t.Cleanup(func() { imageSwapSettle, scrubFollowerAttachmentsFn = settle, scrub })
	rig.clearOps()
	return rig, ctl, leader, fol
}

func checkSized(t *testing.T, rig *promoteRig, app string) {
	t.Helper()
	rel := rig.ctl.currentRelease(t, app)
	if got := dbruntime.MemoryLimitOf(rel.Processes[postgres.ProcessName].Resources); got != largeRuntime().Memory || rel.Env[dbruntime.EnvSharedBuffers] == "" {
		t.Errorf("%s: memory %d, want %d; %s=%q", app, got, largeRuntime().Memory, dbruntime.EnvSharedBuffers, rel.Env[dbruntime.EnvSharedBuffers])
	}
	if rel.Env["MINE"] != "1" || rel.ArtifactIDs[0] != controllerArtifactID(rig.h.rolloutImageID()) {
		t.Errorf("%s: image %v MINE=%q", app, rel.ArtifactIDs, rel.Env["MINE"])
	}
}

// A follower stays where it is, so it gets its limits there, also when it is on
// the current image.
func TestMaintenanceGivesAnOldFollowerItsSize(t *testing.T) {
	rig, _, _, _ := newOldRig(t, "x")
	for _, image := range []string{"img-before", controllerArtifactID(rig.h.rolloutImageID())} {
		rig, _, _, fol := newOldRig(t, image)
		rig.h.refreshIsolatedImagesOnly(map[string]struct{}{fol.App: {}})
		checkSized(t, rig, fol.App)
		rig.clearOps()
		rig.h.refreshIsolatedImagesOnly(map[string]struct{}{fol.App: {}})
		if ops := rig.opsWith("scale "); len(ops) != 0 {
			t.Errorf("%s: refreshed again: %v", image, ops)
		}
	}
}

// When a swap does not work, a primary restarts in place.
func TestRefreshInPlaceGivesAnOldPrimaryItsSize(t *testing.T) {
	rig, ctl, leader, _ := newOldRig(t, "img-before")
	if err := rig.h.refreshPrimaryInPlace(leader); err != nil {
		t.Fatal(err)
	}
	checkSized(t, rig, leader.App)

	rig, ctl, leader, _ = newOldRig(t, "img-before")
	ctl.err = errors.New("no answer")
	rig.h.refreshIsolatedImagesOnly(nil)
	err := rig.h.refreshPrimaryInPlace(leader)
	if err == nil || !strings.Contains(err.Error(), "database runtimes") || len(rig.opsWith("scale ")) != 0 {
		t.Fatalf("err %v ops %v", err, rig.opsWith("scale "))
	}
}

func TestImageRefreshActionForWhatIsMissing(t *testing.T) {
	cat := dbruntime.BuiltinCatalog()
	fill := pluginkit.Backfill{Engine: dbruntime.EnginePostgres, Process: postgres.ProcessName, Catalog: &cat}
	primary := &postgres.Instance{App: "postgresql-basin-73690", Role: postgres.RolePrimary}
	rel := &ct.Release{ArtifactIDs: []string{"img"}, Env: map[string]string{"ENGINE_VERSION": postgres.EngineVersion()},
		Processes: map[string]ct.ProcessType{postgres.ProcessName: unsizedProcess(0)}}
	if got := imageRefreshAction(primary, rel, "img", fill); got != "swap" {
		t.Errorf("no limits: %s", got)
	}
	fill.Apply(rel)
	if got := imageRefreshAction(primary, rel, "img", fill); got != "skip" {
		t.Errorf("complete: %s", got)
	}
}

// The replacement of an old primary gets the limits of its runtime, not the
// ones that the controller gave the old one.
func TestAReplacementDoesNotCopyMissingLimits(t *testing.T) {
	_, ctl, leader, _ := newOldRig(t, "img-before")
	res, err := instanceResources(ctl, &postgres.Instance{Runtime: "standard-1"}, leader)
	if err != nil || dbruntime.MemoryLimitOf(res) != largeRuntime().Memory {
		t.Fatalf("%v %v, want the memory of %+v", res, err, largeRuntime())
	}
}

// Without the runtimes no instance restarts: it would need another restart for
// its limits. The answer called them current (review of NEW-75).
func TestMaintenanceStopsWithoutTheRuntimes(t *testing.T) {
	rig, ctl, leader, fol := newOldRig(t, "img-before")
	ctl.err = errors.New("no answer")
	tasks, skipped, _ := maintain(t, rig.h)
	if tasks != 0 || len(rig.opsWith("scale ")) != 0 || strings.Contains(skipped, "current") {
		t.Errorf("%d tasks, skipped %q, ops %v", tasks, skipped, rig.ops)
	}
	for _, app := range []string{leader.App, fol.App} {
		if !strings.Contains(skipped, app+": list database runtimes: no answer") {
			t.Errorf("%s is not in %q", app, skipped)
		}
	}
	// One on the current image may still lack its limits.
	ctl.releases[ctl.current[leader.App]].ArtifactIDs = []string{rig.h.imageID}
	if _, skipped, _ := maintain(t, rig.h, leader.App); skipped != leader.App+": list database runtimes: no answer" {
		t.Errorf("on the current image: skipped %q", skipped)
	}
}

// A follower that was refreshed looked like the copy of a running swap, and the
// primary was never moved (NEW-151).
func TestAFollowerOnTheCurrentImageIsNoSwap(t *testing.T) {
	for _, auto := range []bool{false, true} {
		rig, ctl, leader, fol := newOldRig(t, "img-before")
		rig.change(fol.App, func(rec *postgres.InstanceRecord) { rec.TLSOnly = true })
		_, skipped, notes := maintain(t, rig.h, fol.App)
		if ctl.currentRelease(t, fol.App).ArtifactIDs[0] != rig.h.imageID || skipped != "" || notes != fol.App+" was restarted on the current image" {
			t.Fatalf("the follower: skipped %q, notes %q", skipped, notes)
		}
		if auto { // A failover replica is no resource.
			ctl.releases[ctl.current[fol.App]].Env[postgres.EnvAutoFailover] = "true"
			ctl.resources = ctl.resources[:1]
		}
		if tasks, skipped, _ := maintain(t, rig.h, leader.App); tasks != 1 || skipped != "" {
			t.Errorf("auto %v: %d tasks, skipped %q", auto, tasks, skipped)
		}
		// This swap fails, and then the primary restarts in place.
		rig.swapEnds(leader.App)
		checkSized(t, rig, leader.App)
	}
}

func TestMaintenanceSaysThatASwapRuns(t *testing.T) {
	// Its copy is nobody's resource, and no failover replica.
	rig, ctl, leader, fol := newOldRig(t, "img-before")
	maintain(t, rig.h, fol.App)
	ctl.resources = ctl.resources[:1]
	if tasks, skipped, _ := maintain(t, rig.h, leader.App); tasks != 0 || !strings.Contains(skipped, leader.App+": "+fol.App+", which was made to take its place, is still there. The plugin removes it 30 minutes after it was made, unless something uses it or it can have the only copy of the data. Then try again") {
		t.Errorf("a copy: %d tasks, skipped %q", tasks, skipped)
	}
	// Another process took the swap after the look at the locks.
	rig, ctl, leader, _ = newOldRig(t, "img-before")
	ctl.claimed = "job-b"
	if tasks, skipped, _ := maintain(t, rig.h, leader.App); tasks != 0 || skipped != leader.App+": another API process is making a new primary for it" {
		t.Errorf("a lost claim: %d tasks, skipped %q", tasks, skipped)
	}
	// Another process copies the data, or changes the primary.
	for _, lock := range []string{"upgrade/", ""} {
		rig, ctl, leader, _ := newOldRig(t, "img-before")
		held, err := rig.otherProcess().locks.Acquire(lock + leader.App)
		if err != nil {
			t.Fatal(err)
		}
		tasks, skipped, _ := maintain(t, rig.h, leader.App)
		held.Release()
		if app, _ := ctl.GetApp(leader.App); tasks != 0 || !strings.HasPrefix(skipped, leader.App+": ") || strings.Contains(skipped, "current") || app.Meta[imageSwapMetaKey] != "" {
			t.Errorf("lock %q: %d tasks, skipped %q, meta %v", lock, tasks, skipped, app.Meta)
		}
	}
}

// A switch that did not end keeps its claim to itself: no upgrade starts, and the
// watch can repair the followers again.
func TestMaintenanceLeavesAnUnfinishedSwitch(t *testing.T) {
	rig, _, leader, fol := newOldRig(t, "img-before")
	promoteThenCrash(t, rig, fol)
	rig.clearOps()
	tasks, skipped, _ := maintain(t, rig.h, leader.App, fol.App)
	if tasks != 0 || len(rig.opsWith("scale ")) != 0 || !strings.Contains(skipped, "is not finished") || strings.Contains(skipped, "current\n") {
		t.Errorf("%d tasks, skipped %q, ops %v", tasks, skipped, rig.ops)
	}
	for _, name := range []string{leader.App, fol.App} {
		if app, err := rig.ctl.GetApp(name); err == nil && app.Meta[imageSwapMetaKey] != "" {
			t.Errorf("%s keeps the claim", name)
		}
	}
}

// A follower that may be needed for a failover is not restarted.
func TestMaintenanceDoesNotRestartAFollowerItHasToKeep(t *testing.T) {
	rig, _, leader, fol := newOldRig(t, "img-before")
	app, _ := rig.ctl.GetApp(leader.App)
	app.Meta = map[string]string{"flynn-system-app": "true", imageSwapMetaKey: "job-a"} // Its copy takes over soon.
	if err := rig.ctl.UpdateAppMeta(app); err != nil {
		t.Fatal(err)
	}
	_, skipped, notes := maintain(t, rig.h, fol.App)
	if len(rig.opsWith("scale ")) != 0 || notes != "" || !strings.HasPrefix(skipped, fol.App+": it does not run on the current image yet: ") {
		t.Errorf("skipped %q, notes %q, ops %v", skipped, notes, rig.ops)
	}
}

// A promote moved the resource, and an app stayed on the old primary. A swap of the
// new primary comes before pg:promote again: that still finds the app, because the
// copy has the name that the old primary points at.
func TestAPromoteIsFinishedAfterASwap(t *testing.T) {
	rig, _, _, fol := overlapRig(t, false)
	rig.store.SetLiveProgress(nil) // a copy is complete when its job has started
	rig.ctl.failDeploy = map[string]error{"shop": errors.New("deploy timed out")}
	promote := func() (int, string) {
		rec := rig.post("/databases/"+fol.App+"/promote", "{}")
		return rec.Code, rec.Body.String()
	}
	if code, body := promote(); code == 200 || !strings.Contains(body, "run pg:promote "+fol.App+" again to finish") {
		t.Fatal(code, body)
	}
	rig.ctl.failDeploy = nil
	rig.onRestart = func(app string, rel *ct.Release) {
		rig.copies(app, rel)
	}
	was, _ := rig.ctl.GetApp(fol.App)
	task, err := rig.h.startUpgrade(fol.ID, rig.h.imageRefreshOptions(fol))
	if err != nil {
		t.Fatal(err)
	}
	eventually(t, "the swap ends", func() bool { return !rig.h.upgradeInProgress(fol.ID) })
	if done, err := rig.store.GetTask(task.ID); err != nil || done.Status != postgres.TaskDone {
		t.Fatalf("%+v %v", done, err)
	}
	if app, err := rig.ctl.GetApp(fol.App); err != nil || app.ID == was.ID {
		t.Fatalf("no swap: %v %v", app, err)
	}
	if code, body := promote(); code != 200 || rig.shopOn() != fol.App {
		t.Errorf("%d %s, the app is on %s", code, body, rig.shopOn())
	}
}
