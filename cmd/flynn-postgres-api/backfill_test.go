package main

import (
	"errors"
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
	rig.h.refreshIsolatedImages()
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
	res, err := instanceResources(ctl, dbruntime.EnginePostgres, "standard-1", 0, 0, leader.App)
	if err != nil || dbruntime.MemoryLimitOf(res) != largeRuntime().Memory {
		t.Fatalf("%v %v, want the memory of %+v", res, err, largeRuntime())
	}
}
