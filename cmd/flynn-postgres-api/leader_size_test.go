package main

import (
	"errors"
	"fmt"
	"net/http"
	"testing"

	postgres "github.com/randy-girard/flynn-plugin-postgres"
	ct "github.com/randy-girard/flynn/controller/types"
	"github.com/randy-girard/flynn/host/resource"
	"github.com/randy-girard/flynn/pkg/dbruntime"
)

// builtinCtl publishes the builtin runtimes, and asks the plugin for a resource.
type builtinCtl struct {
	*promoteCtl
	rig *promoteRig
	err error
}

func (*builtinCtl) GetProvider(name string) (*ct.Provider, error) {
	return &ct.Provider{ID: name, Name: name}, nil
}

func (c *builtinCtl) ProvisionResource(req *ct.ResourceReq) (*ct.Resource, error) {
	if rec := c.rig.post("/databases", string(*req.Config)); rec.Code != http.StatusOK {
		return nil, fmt.Errorf("%d %s", rec.Code, rec.Body)
	}
	return &ct.Resource{}, nil
}

func (c *builtinCtl) ListDBRuntimes() (*dbruntime.Catalog, error) {
	cat := dbruntime.BuiltinCatalog()
	return &cat, c.err
}

// changedLimits gives the primary, which was made with the runtime small, the limits
// 700 and 3 GiB, as limit:set does.
func changedLimits(t *testing.T, rig *promoteRig, leader *postgres.Instance) (cpu, memory int64) {
	t.Helper()
	cpu, memory = 700, 3<<30
	small, _ := dbruntime.BuiltinCatalog().Find(dbruntime.EnginePostgres, "small")
	limits := resource.Resources{}
	resource.ApplyNamedLimits(limits, memory, cpu)
	rel := rig.ctl.releases[rig.ctl.current[leader.App]]
	proc := rel.Processes[postgres.ProcessName]
	proc.Resources, proc.RuntimeProfile = limits, ""
	proc.Volumes = []ct.VolumeReq{{Path: postgres.VolumePath, Size: small.Disk}}
	rel.Processes = map[string]ct.ProcessType{postgres.ProcessName: proc}
	rel.Env[postgres.ResourceIDEnv] = leader.ID
	dbruntime.ApplyEngineMemoryEnv(rel.Env, dbruntime.EnginePostgres, limits)
	return cpu, memory
}

// sizeOf is the limits of app, and checks that its engine settings fit them.
func sizeOf(t *testing.T, rig *promoteRig, app string) (cpu, memory int64) {
	t.Helper()
	rel, err := rig.ctl.GetAppRelease(app)
	must(t, err)
	cpu, memory = procLimits(t, rel.Processes[postgres.ProcessName])
	for k, v := range dbruntime.EngineMemoryEnv(dbruntime.EnginePostgres, memory) {
		if rel.Env[k] != v {
			t.Errorf("%s: %s is %q, and %q fits its memory", app, k, rel.Env[k], v)
		}
	}
	return cpu, memory
}

// NEW-163: a copy of an instance got the size of its runtime, and not the limits that
// limit:set gave it. An upgrade undid the limit:set without a word.
func TestACopyHasTheLimitsOfItsLeader(t *testing.T) {
	small, _ := dbruntime.BuiltinCatalog().Find(dbruntime.EnginePostgres, "small")
	large := largeRuntime()
	as := func(rig *promoteRig, leader *postgres.Instance, runtime string, cpu, memory int64) *postgres.Instance {
		cp := *leader
		cp.Runtime, cp.CPU, cp.Memory = runtime, cpu, memory
		rig.store.Forget(leader.App)
		return rig.store.Adopt(&cp)
	}
	follow := func(size string) func(*testing.T, *promoteRig, *postgres.Instance) {
		return func(t *testing.T, rig *promoteRig, leader *postgres.Instance) {
			if rec := rig.post("/databases", fmt.Sprintf(`{"app":"shop","follow":%q%s}`, leader.App, size)); rec.Code != http.StatusOK {
				t.Fatalf("%d %s", rec.Code, rec.Body)
			}
		}
	}
	for name, tc := range map[string]struct {
		make        func(*testing.T, *promoteRig, *postgres.Instance)
		cpu, memory int64 // 0 is what the leader has
	}{
		"a follower":                        {make: follow("")},
		"a follower with the leader's name": {make: follow(`,"runtime":"small"`)},
		"a follower with another runtime":   {follow(`,"runtime":"large"`), large.CPU, large.Memory},
		"a follower with cpu and memory":    {follow(fmt.Sprintf(`,"runtime":"small","cpu":%d,"memory":%d`, small.CPU, small.Memory)), small.CPU, small.Memory},
		"a follower of a custom one": {make: func(t *testing.T, rig *promoteRig, leader *postgres.Instance) {
			follow("")(t, rig, as(rig, leader, "custom", 300, 384*mib))
		}},
		"a follower of one with a disk of its own": {make: func(t *testing.T, rig *promoteRig, leader *postgres.Instance) {
			rig.ctl.releases[rig.ctl.current[leader.App]].Processes[postgres.ProcessName].Volumes[0].Size = 7 << 30
			follow("")(t, rig, leader)
		}},
		"the replica of a failover": {make: func(t *testing.T, rig *promoteRig, leader *postgres.Instance) {
			leader.ReplicaPending = true
			must(t, rig.store.SetReplicaPending(leader.ID, true))
			must(t, rig.h.stampIsolatedRole(leader))
			must(t, rig.h.ensureAutoFailoverReplica(nil, leader))
		}},
		"the copy that an upgrade puts there": {make: func(t *testing.T, rig *promoteRig, leader *postgres.Instance) {
			rig.store.SetLiveProgress(nil) // a copy is complete when its job has started
			rig.onRestart = func(app string, _ *ct.Release) { rig.node(app).replay = 6000 }
			task, err := rig.h.startUpgrade(leader.ID, rig.h.upgradeOptions(postgres.ModeLogical, leader.Runtime))
			must(t, err)
			upgradeEnds(t, rig.store, task.ID)
			if got, _ := rig.store.GetTask(task.ID); got.Status != postgres.TaskDone {
				t.Fatalf("%s %s", got.Status, got.Error)
			}
		}},
	} {
		t.Run(name, func(t *testing.T) {
			rig, _, leader, _ := overlapRig(t, false)
			rig.h.client = &builtinCtl{promoteCtl: rig.ctl, rig: rig}
			rig.store.TenantOwns = func(*postgres.Instance, string) bool { return true }
			cpu, memory := changedLimits(t, rig, leader)
			leader = as(rig, leader, small.Name, 0, 0)
			if tc.memory != 0 {
				cpu, memory = tc.cpu, tc.memory
			}
			before := map[string]bool{}
			apps, err := rig.ctl.AppList()
			must(t, err)
			for _, app := range apps {
				before[app.ID] = true
			}
			tc.make(t, rig, leader)
			made := 0
			apps, err = rig.ctl.AppList()
			must(t, err)
			for _, app := range apps {
				if before[app.ID] {
					continue
				}
				made++
				if gotCPU, gotMemory := sizeOf(t, rig, app.Name); gotCPU != cpu || gotMemory != memory {
					t.Errorf("%s has cpu %d and memory %d, want %d and %d", app.Name, gotCPU, gotMemory, cpu, memory)
				}
			}
			if made == 0 {
				t.Fatal("no copy was made")
			}
		})
	}
}

// The follower would have another size, and nothing would say so.
func TestNoFollowerWithoutTheLimitsOfItsLeader(t *testing.T) {
	rig, _, leader, _ := overlapRig(t, false)
	rig.h.client = &builtinCtl{promoteCtl: rig.ctl, rig: rig, err: errCtl}
	rig.store.TenantOwns = func(*postgres.Instance, string) bool { return true }
	before, _ := rig.ctl.AppList()
	rec := rig.post("/databases", fmt.Sprintf(`{"app":"shop","follow":%q}`, leader.App))
	after, _ := rig.ctl.AppList()
	if rec.Code != http.StatusServiceUnavailable || len(after) != len(before) {
		t.Errorf("%d %s, %d apps and then %d", rec.Code, rec.Body, len(before), len(after))
	}
	if _, err := instanceResources(rig.h.client, &postgres.Instance{Runtime: "small"}, leader); !errors.Is(err, errControllerUnavailable) {
		t.Error(err)
	}
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
