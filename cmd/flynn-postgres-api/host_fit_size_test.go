package main

import (
	"testing"

	"github.com/randy-girard/flynn-plugin-postgres"
	ct "github.com/randy-girard/flynn/controller/types"
	"github.com/randy-girard/flynn/host/resource"
)

// runningSizeCtl is a sizeCtl whose apps run on host-a.
type runningSizeCtl struct{ *sizeCtl }

func (runningSizeCtl) JobList(string) ([]*ct.Job, error) {
	return []*ct.Job{{HostID: "host-a", State: ct.JobStateUp}}, nil
}

// NEW-74: the size of a replica was looked up by the name of its runtime. A
// custom leader has none in the catalog, and neither has any leader that this
// process knows only from its release. No host was large enough for an unknown
// size, so the failover target could get the host of its primary, and a platform
// replica was not made at all.
func TestHostFitsUsesCustomLeaderMemory(t *testing.T) {
	const gib = 1 << 30
	leaderApp := "postgresql-lead-11111"
	release := func(memory, disk int64) *ct.Release {
		limits := make(resource.Resources)
		resource.ApplyNamedLimitsWithReserve(limits, memory, 1000, false)
		return &ct.Release{Processes: map[string]ct.ProcessType{postgres.ProcessName: {
			Resources: limits, Volumes: []ct.VolumeReq{{Path: postgres.VolumePath, Size: disk}},
		}}}
	}
	for _, c := range []struct {
		what         string
		inst         postgres.Instance
		leader       *ct.Release
		memory, disk uint64 // free on the other host
		want         bool
	}{
		{"a custom leader fits", postgres.Instance{Runtime: "custom"}, release(3*gib, 10*gib), 3 * gib, 10 * gib, true},
		{"too little memory for a custom leader", postgres.Instance{Runtime: "custom"}, release(3*gib, 10*gib), 3*gib - 1, 100 * gib, false},
		{"too little disk for a custom leader", postgres.Instance{Runtime: "custom"}, release(3*gib, 10*gib), 100 * gib, 10*gib - 1, false},
		{"a leader from its release fits", postgres.Instance{}, release(3*gib, 10*gib), 3 * gib, 10 * gib, true},
		{"a volume of the host's default size fits", postgres.Instance{}, release(3*gib, 0), 3 * gib, 20 * gib, true},
		{"too little disk for the default size", postgres.Instance{}, release(3*gib, 0), 3 * gib, 20*gib - 1, false},
		{"the follower has its own memory", postgres.Instance{Runtime: "custom", CPU: 1000, Memory: 6 * gib}, release(3*gib, 10*gib), 4 * gib, 100 * gib, false},
		{"nothing says how large it is", postgres.Instance{}, &ct.Release{}, 1000 * gib, 1000 * gib, false},
	} {
		ctl := runningSizeCtl{newSizeCtl(t, true)}
		ctl.current[leaderApp] = c.leader
		h := newHandler(postgres.NewStore())
		h.client = ctl
		h.hostFits = func() ([]postgres.HostFit, error) {
			return []postgres.HostFit{
				{ID: "host-a", StatsKnown: true, MemoryAvailable: 1000 * gib, DiskFree: 1000 * gib},
				{ID: "host-b", StatsKnown: true, MemoryAvailable: c.memory, DiskFree: c.disk},
			}, nil
		}
		inst := c.inst
		inst.AutoFailover = true
		tags, err := h.autoFailoverPlacementTags(&inst, &postgres.Instance{App: leaderApp})
		if err != nil {
			t.Fatal(err)
		}
		if got := tags[postgres.ProcessName]["flynn-avoid-host-ids"] == "host-a"; got != c.want {
			t.Errorf("%s: kept off the primary's host %v", c.what, got)
		}
	}
}
