package main

import (
	"errors"
	"testing"
	"time"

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
		{"limits that were changed fit", postgres.Instance{Runtime: "small"}, release(3*gib, 10*gib), 3 * gib, 10 * gib, true},
		{"too little memory for limits that were changed", postgres.Instance{Runtime: "small"}, release(3*gib, 10*gib), 3*gib - 1, 100 * gib, false},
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
		tags, err := h.autoFailoverPlacementTags(&inst, &postgres.Instance{App: leaderApp, Runtime: "small"})
		if err != nil {
			t.Fatal(err)
		}
		if got := tags[postgres.ProcessName]["flynn-avoid-host-ids"] == "host-a"; got != c.want {
			t.Errorf("%s: kept off the primary's host %v", c.what, got)
		}
	}
}

// startingLeaderCtl has a leader whose job is listed only once it is up.
type startingLeaderCtl struct {
	*sizeCtl
	up   *bool
	tags []map[string]map[string]string
}

func (c *startingLeaderCtl) JobList(string) ([]*ct.Job, error) {
	if !*c.up {
		return nil, nil
	}
	return []*ct.Job{{HostID: "host-a", State: ct.JobStateUp}}, nil
}

func (c *startingLeaderCtl) ScaleAppRelease(_, _ string, opts ct.ScaleOptions) error {
	c.tags = append(c.tags, opts.Tags)
	return nil
}

// A follow of a primary that was just created waits for it. Its host is known only
// then, and the failover target must not get the same one (NEW-66).
func TestFailoverTargetOfAStartingPrimaryIsKeptOffItsHost(t *testing.T) {
	fastReaderRetry(t, 5*time.Second)
	sql, wait := runSQL, waitInstanceReady
	t.Cleanup(func() { readerDrops.Wait(); runSQL, waitInstanceReady = sql, wait })
	waitInstanceReady = func(string, time.Duration) error { return nil }
	up, tries := false, 0
	runSQL = func(_, query string) (string, error) {
		if tries++; tries < 3 {
			return "", errors.New("psql: exit status 2: Connection refused")
		}
		up = true
		return "", nil
	}
	leader, fol := readerFollowerPair()
	fol.AutoFailover, fol.LeaderID = true, leader.App
	ctl := &startingLeaderCtl{sizeCtl: newSizeCtl(t, true), up: &up}
	const gib = 1 << 30
	limits := make(resource.Resources)
	resource.ApplyNamedLimitsWithReserve(limits, gib, 1000, false)
	ctl.current[leader.App] = &ct.Release{Processes: map[string]ct.ProcessType{postgres.ProcessName: {
		Resources: limits, Volumes: []ct.VolumeReq{{Path: postgres.VolumePath, Size: gib}},
	}}}
	h := newHandler(postgres.NewStore())
	h.client, h.imageID = ctl, "00000000-0000-0000-0000-0000000000aa"
	h.store.Adopt(leader)
	h.hostFits = func() ([]postgres.HostFit, error) {
		return []postgres.HostFit{{ID: "host-b", StatsKnown: true, MemoryAvailable: 1000 * gib, DiskFree: 1000 * gib}}, nil
	}
	if err := h.startInstance(fol); err != nil {
		t.Fatal(err)
	}
	if len(ctl.tags) != 1 || ctl.tags[0][postgres.ProcessName]["flynn-avoid-host-ids"] != "host-a" {
		t.Errorf("tags %v", ctl.tags)
	}
}

// NEW-74: a platform replica has the size of its primary, which only the release of
// the primary says.
func TestPlatformReplicaFitsTheReleaseOfItsPrimary(t *testing.T) {
	const gib = 1 << 30
	h := newHandler(postgres.NewStore())
	leader, _, err := h.store.Provision(postgres.ProvisionRequest{App: "shop", Runtime: "custom", CPU: 1000, Memory: 4 * gib}) // Before limit:set.
	if err != nil {
		t.Fatal(err)
	}
	limits := make(resource.Resources)
	resource.ApplyNamedLimitsWithReserve(limits, 3*gib, 1000, false)
	ctl := runningSizeCtl{newSizeCtl(t, true)}
	ctl.current[leader.App] = &ct.Release{Processes: map[string]ct.ProcessType{postgres.ProcessName: {
		Resources: limits, Volumes: []ct.VolumeReq{{Path: postgres.VolumePath, Size: gib}},
	}}}
	h.client, h.imageID = ctl, "00000000-0000-0000-0000-0000000000aa"
	h.hostFits = func() ([]postgres.HostFit, error) {
		return []postgres.HostFit{{ID: "host-b", StatsKnown: true, MemoryAvailable: 3 * gib, DiskFree: gib}}, nil
	}
	sql, wait := runSQL, waitInstanceReady
	t.Cleanup(func() { runSQL, waitInstanceReady = sql, wait })
	waitInstanceReady = func(string, time.Duration) error { return nil }
	runSQL = func(string, string) (string, error) { return "", nil }
	h.startMissingPlatformReplicas(termWith(newFailoverDowntime()))
	waitForWork(h)
	if len(h.store.PlatformReplicas()) != 1 {
		t.Error("the watch did not make one")
	}
}
