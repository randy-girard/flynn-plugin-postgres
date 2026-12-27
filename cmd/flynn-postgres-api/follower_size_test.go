package main

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	postgres "github.com/randy-girard/flynn-plugin-postgres"
	ct "github.com/randy-girard/flynn/controller/types"
	"github.com/randy-girard/flynn/host/resource"
	"github.com/randy-girard/flynn/host/volume"
	"github.com/randy-girard/flynn/pkg/dbruntime"
	"github.com/randy-girard/flynn/pkg/pluginkit"
)

// size is the CPU, the memory and the volume of an instance.
type size struct{ cpu, memory, disk int64 }

// resize gives app the size s, as limit:set and an own runtime do.
func (r *promoteRig) resize(app string, s size) {
	limits := resource.Resources{}
	resource.ApplyNamedLimits(limits, s.memory, s.cpu)
	r.ctl.mu.Lock()
	defer r.ctl.mu.Unlock()
	rel := r.ctl.releases[r.ctl.current[r.ctl.key(app)]]
	proc := rel.Processes[postgres.ProcessName]
	proc.Resources, proc.RuntimeProfile = limits, ""
	proc.Volumes = []ct.VolumeReq{{Path: postgres.VolumePath, Size: s.disk}}
	rel.Processes = map[string]ct.ProcessType{postgres.ProcessName: proc}
	dbruntime.ApplyEngineMemoryEnv(rel.Env, dbruntime.EnginePostgres, limits)
}

// follower is the size of the one follower of the rig.
func (r *promoteRig) followerSize(t *testing.T) (app string, s size) {
	t.Helper()
	apps, err := r.ctl.AppList()
	must(t, err)
	for _, a := range apps {
		rel, err := r.ctl.GetAppRelease(a.Name)
		if err != nil || rel.Env["FLYNN_POSTGRES_ROLE"] != "follower" {
			continue
		}
		if app != "" {
			t.Fatalf("%s and %s are followers", app, a.Name)
		}
		app = a.Name
		s.cpu, s.memory = sizeOf(t, r, app)
		s.disk = pluginkit.FollowerVolume(0, rel)
	}
	return app, s
}

// NEW-215: a follower that broke, or that an upgrade made again, got the size of its
// leader. One with a size of its own keeps it, also when the plugin was started again
// since, and custom sizes are off.
func TestAFollowerThatIsMadeAgainKeepsItsSize(t *testing.T) {
	const gib = 1 << 30
	large := largeRuntime()
	leader := size{700, 3 * gib, 20 * gib}
	upgraded := size{large.CPU, large.Memory, max(large.Disk, leader.disk)}
	for name, tc := range map[string]struct {
		upgrade   bool
		runtime   string // of the upgrade
		fol, want size
	}{
		"replaced, the leader's":        {false, "", leader, leader},
		"replaced, limits of its own":   {false, "", size{300, gib, leader.disk}, size{300, gib, leader.disk}},
		"replaced, a volume of its own": {false, "", size{leader.cpu, leader.memory, 77 * gib}, size{leader.cpu, leader.memory, 77 * gib}},
		// A replica has room for the data of its leader.
		"replaced, a smaller volume":    {false, "", size{300, gib, 10 * gib}, size{300, gib, leader.disk}},
		"maintained, the leader's":      {true, "", leader, leader},
		"upgraded, the leader's":        {true, large.Name, leader, upgraded},
		"upgraded, limits of its own":   {true, large.Name, size{300, gib, leader.disk}, size{300, gib, upgraded.disk}},
		"upgraded, a volume of its own": {true, large.Name, size{leader.cpu, leader.memory, upgraded.disk + gib}, size{leader.cpu, leader.memory, upgraded.disk + gib}},
	} {
		t.Run(name, func(t *testing.T) {
			rig, _, lead, fol := overlapRig(t, false)
			rig.h.client = &builtinCtl{promoteCtl: rig.ctl, rig: rig}
			rig.store.SetLiveProgress(nil) // a copy is complete when its job has started
			rig.onRestart = func(app string, rel *ct.Release) { rig.copies(app, rel) }
			rig.resize(lead.App, leader)
			rig.resize(fol.App, tc.fol)
			as := *fol
			as.Runtime = "medium" // What counts is the size that it has.
			rig.store.Forget(fol.App)
			fol = rig.store.Adopt(&as)
			before, _ := rig.ctl.GetAppRelease(fol.App)
			if tc.upgrade {
				task, err := rig.h.startUpgrade(lead.ID, rig.h.upgradeOptions(postgres.ModeLogical, tc.runtime))
				must(t, err)
				upgradeEnds(t, rig.store, task.ID)
				if got, _ := rig.store.GetTask(task.ID); got.Status != postgres.TaskDone {
					t.Fatalf("%s %s", got.Status, got.Error)
				}
			} else {
				must(t, rig.h.recreateFollower(nil, fol, lead))
			}
			app, got := rig.followerSize(t)
			if rel, err := rig.ctl.GetAppRelease(app); err != nil || rel.ID == before.ID {
				t.Fatalf("the follower was not made again: %v", err)
			}
			if got != tc.want {
				t.Errorf("the new follower has %+v, want %+v", got, tc.want)
			}
			// The runtime says which hosts it may run on.
			if got := rig.store.Known(app).Runtime; (got == large.Name) != (tc.want == upgraded) {
				t.Errorf("its runtime is %s", got)
			}
		})
	}
}

// customSizes is a cluster that lets a request name any disk.
type customSizes struct{ pluginkit.ReleaseGetter }

func (customSizes) ListDBRuntimes() (*dbruntime.Catalog, error) {
	return &dbruntime.Catalog{AllowCustomSizes: true}, nil
}

// A release that says no size has a volume of the host default. A follower has room for
// the data on it.
func TestAFollowerHasRoomForAVolumeOfTheDefaultSize(t *testing.T) {
	const gib = 1 << 30
	rig, _, lead, fol := overlapRig(t, false)
	rig.h.client = &builtinCtl{promoteCtl: rig.ctl, rig: rig}
	rig.store.SetLiveProgress(nil) // a copy is complete when its job has started
	rig.onRestart = func(app string, rel *ct.Release) { rig.copies(app, rel) }
	rig.resize(lead.App, size{700, 3 * gib, 0})
	rig.resize(fol.App, size{300, gib, 10 * gib})
	must(t, rig.h.recreateFollower(nil, fol, lead))
	if _, got := rig.followerSize(t); got != (size{300, gib, volume.DefaultSize}) {
		t.Errorf("the new follower has %+v", got)
	}
	first := &postgres.Instance{App: "postgresql-first-11111", Role: postgres.RoleFollower, Disk: 10 * gib}
	if got, err := instanceVolumeSize(customSizes{rig.h.client}, first, lead.App); err != nil || got != volume.DefaultSize {
		t.Errorf("a first follower has %d: %v", got, err)
	}
}

// An upgrade that cannot read the size of a follower leaves it as it is.
func TestAnUpgradeLeavesAFollowerOfUnknownSize(t *testing.T) {
	rig, _, lead, fol := overlapRig(t, false)
	rig.h.client = &builtinCtl{promoteCtl: rig.ctl, rig: rig}
	rig.store.SetLiveProgress(nil)
	rig.onRestart = func(app string, rel *ct.Release) { rig.copies(app, rel) }
	opts := rig.h.upgradeOptions(postgres.ModeLogical, "")
	opts.OwnSize = func(old, _ *postgres.Instance) (*pluginkit.OwnSize, error) {
		return nil, fmt.Errorf("the size of %s: %w", old.App, errCtl)
	}
	rig.resize(fol.App, size{700, 3 << 30, 20 << 30})
	before, err := rig.ctl.GetAppRelease(fol.App)
	must(t, err)
	task, err := rig.h.startUpgrade(lead.ID, opts)
	must(t, err)
	upgradeEnds(t, rig.store, task.ID)
	if got, _ := rig.store.GetTask(task.ID); got.Status != postgres.TaskFailed || !strings.Contains(got.Error, "the size of "+fol.App) {
		t.Errorf("%s %q", got.Status, got.Error)
	}
	app, _ := rig.followerSize(t)
	if rel, err := rig.ctl.GetAppRelease(app); err != nil || app != fol.App || rel.ID != before.ID {
		t.Errorf("%s follows with another release: %v", app, err)
	}
}

// Its size cannot be read, so the follower stays.
func TestAFollowerOfUnknownSizeIsNotMadeAgain(t *testing.T) {
	rig, _, lead, fol := overlapRig(t, false)
	rig.h.client = &builtinCtl{promoteCtl: rig.ctl, rig: rig, err: errCtl}
	before, _ := rig.ctl.AppList()
	err := rig.h.recreateFollower(nil, fol, lead)
	if after, _ := rig.ctl.AppList(); !errors.Is(err, errControllerUnavailable) || len(after) != len(before) {
		t.Errorf("%v, %d apps and then %d", err, len(before), len(after))
	}
	if _, err := rig.h.ownSize(fol, lead); !errors.Is(err, errControllerUnavailable) {
		t.Error(err)
	}
}
