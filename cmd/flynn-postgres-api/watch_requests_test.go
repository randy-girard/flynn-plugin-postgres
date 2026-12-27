package main

import (
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	ct "github.com/randy-girard/flynn/controller/types"
)

// countedCtl counts what a process asks the controller.
type countedCtl struct {
	*promoteCtl
	mu sync.Mutex
	n  map[string]int
}

func (c *countedCtl) count(what string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.n == nil {
		c.n = map[string]int{}
	}
	c.n[what]++
}

func (c *countedCtl) AppList() ([]*ct.App, error) {
	c.count("GET /apps")
	return c.promoteCtl.AppList()
}

func (c *countedCtl) GetApp(id string) (*ct.App, error) {
	c.count("GET /apps/<instance>")
	return c.promoteCtl.GetApp(id)
}

func (c *countedCtl) GetAppRelease(id string) (*ct.Release, error) {
	c.count("GET /apps/<instance>/release")
	return c.promoteCtl.GetAppRelease(id)
}

func (c *countedCtl) JobList(id string) ([]*ct.Job, error) {
	c.count("GET /apps/<instance>/jobs")
	return c.promoteCtl.JobList(id)
}

func (c *countedCtl) FormationList(id string) ([]*ct.Formation, error) {
	c.count("GET /apps/<instance>/formations")
	return c.promoteCtl.FormationList(id)
}

// A watch asks all the time, so what it asks in each tick is most of what the controller
// does (NEW-210): one list of the apps, and the jobs of each primary once.
func TestTheWatchAsksOncePerTick(t *testing.T) {
	for _, pairs := range []int{1, 10} {
		for _, holder := range []bool{true, false} {
			t.Run(fmt.Sprintf("%d pairs, lease %v", pairs, holder), func(t *testing.T) {
				rig, leader, _ := newPromoteRig(t, true)
				rig.ctl.listApps = true
				rig.addFollower(leader, false)
				for i := range pairs - 1 {
					rig.addFollower(rig.addPrimary(fmt.Sprint("shop-", i)), true)
				}
				ctl := &countedCtl{promoteCtl: rig.ctl}
				rig.h.client = ctl
				now, down := time.Now(), newFailoverDowntime()
				rig.h.clock = func() time.Time { return now }
				rig.h.failoverTick(down, holder) // This one reads the releases, and does what is due once a minute.
				const ticks = 10
				ctl.n = nil
				for range ticks {
					now = now.Add(autoFailoverTick)
					rig.h.failoverTick(down, holder)
				}
				want := map[string]int{"GET /apps": ticks, "GET /apps/<instance>/jobs": ticks * pairs}
				if !maps.Equal(ctl.n, want) {
					t.Errorf("%d ticks asked %v, want %v", ticks, ctl.n, want)
				}
			})
		}
	}
}

// The host of the primary is lost with a follower on it. The watch does not ask that
// follower, which can take long, before it looks at the other ones again.
func TestAnOutageDoesNotWaitForAFollower(t *testing.T) {
	rig, leader, fol := newPromoteRig(t, true)
	now, down := time.Now(), newFailoverDowntime()
	rig.h.clock = func() time.Time { return now }
	rig.h.failoverTick(down, true)
	killPrimary(rig, leader)
	rig.node(fol.App).up = false
	var asked []string
	run := runSQL
	runSQL = func(connURL, query string) (string, error) {
		if query == sqlReplayBytes && strings.Contains(connURL, fol.App) {
			asked = append(asked, connURL)
		}
		return run(connURL, query)
	}
	defer func() { runSQL = run }()
	for range 3 {
		now = now.Add(autoFailoverTick)
		rig.h.failoverTick(down, true)
	}
	if len(asked) != 0 {
		t.Errorf("the follower is asked: %v", asked)
	}
	rig.node(leader.App).up, rig.node(fol.App).up = true, true
	rig.ctl.mu.Lock()
	for id := range rig.ctl.scale[rig.ctl.key(leader.App)] {
		rig.ctl.scale[rig.ctl.key(leader.App)][id] = 1
	}
	rig.ctl.mu.Unlock()
	now = now.Add(autoFailoverTick)
	rig.h.failoverTick(down, true)
	if len(asked) == 0 || slices.ContainsFunc(asked, func(u string) bool { return !strings.Contains(u, "connect_timeout=5") }) {
		t.Errorf("once the primary runs: %v", asked)
	}
}
