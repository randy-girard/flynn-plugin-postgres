package main

import (
	"sync/atomic"
	"testing"
	"time"

	"github.com/randy-girard/flynn-plugin-postgres"
	controller "github.com/randy-girard/flynn/controller/client"
	ct "github.com/randy-girard/flynn/controller/types"
)

// halfReplaced is a follower whose replacement stopped at the deploy of shop-b. It follows its
// primary again, and shop-b still uses it. watch is another process, with the lease.
func halfReplaced(t *testing.T) (rig *promoteRig, ctl *replaceCtl, fol *postgres.Instance, watch func(client controller.Client, wait time.Duration)) {
	t.Helper()
	rig, ctl, _, fol = brokenFollowerRig(t)
	delete(ctl.releases[ctl.current[fol.App]].Env, postgres.EnvAutoFailover)
	plain := *fol
	plain.AutoFailover = false
	rig.store.Forget(fol.ID)
	rig.store.Adopt(&plain)
	rig.h.replaceBrokenFollowers()
	if len(ctl.created) != 1 || urlApp(ctl.currentRelease(t, "shop-b").Env) != fol.App {
		t.Fatalf("not the state to test: created %v", ctl.created)
	}
	n := rig.node(fol.App)
	n.recovery, n.stuck, n.replay = true, false, 5000
	h := rig.otherProcess()
	now := time.Now()
	h.clock = func() time.Time { return now }
	down := newFailoverDowntime()
	return rig, ctl, fol, func(client controller.Client, wait time.Duration) {
		h.client = client
		now = now.Add(wait)
		h.failoverTick(down, true)
		waitForWork(h)
	}
}

// The first replacement broke, and its own replacement took its place. No app says any more
// that it replaces the old follower, so shop-b stayed on that for ever.
func TestAReplacementThatIsReplacedIsFinished(t *testing.T) {
	rig, ctl, fol, watch := halfReplaced(t)
	first := rig.node(ctl.created[0])
	first.recovery, first.stuck = false, true
	// In a tick the work on the old follower and on its first replacement can be in each
	// other's way. Then the next tick does it.
	done := func() bool {
		return len(ctl.created) == 2 && urlApp(ctl.currentRelease(t, "shop-b").Env) == ctl.created[1]
	}
	for i := 0; i < 6 || i < 50 && !done(); i++ {
		if i == 2 {
			ctl.failDeploy = nil
		}
		watch(ctl, replaceRetryMax)
	}
	if len(ctl.created) != 2 {
		t.Fatalf("not the state to test: created %v", ctl.created)
	}
	for _, app := range []string{"shop-a", "shop-b"} {
		if got := urlApp(ctl.currentRelease(t, app).Env); got != ctl.created[1] {
			t.Errorf("%s uses %s, want %s (the old follower is %s)", app, got, ctl.created[1], fol.App)
		}
	}
}

type countResources struct {
	*replaceCtl
	lists atomic.Int32
}

func (c *countResources) ResourceListAll() ([]*ct.Resource, error) {
	c.lists.Add(1)
	return c.replaceCtl.ResourceListAll()
}

// Until the next try is due, the watch does not read all resources of the cluster in each tick.
func TestAReplacementThatWaitsAsksForNoResources(t *testing.T) {
	_, ctl, _, watch := halfReplaced(t)
	c := &countResources{replaceCtl: ctl}
	watch(c, autoFailoverTick)
	watch(c, autoFailoverTick)
	c.lists.Store(0)
	for range 10 {
		watch(c, autoFailoverTick)
	}
	if n := c.lists.Load(); n != 0 {
		t.Errorf("10 ticks read the resources %d times", n)
	}
}

// pg:upgrade of the other process copies the new primary for each follower. The watch made
// another copy of its own for a follower that was cut off meanwhile.
func TestNoReplacementDuringAnUpgradeOfTheOtherProcess(t *testing.T) {
	rig, two, _, fol, nf, finish := upgradeAtReplacement(t, false)
	rig.onRestart = func(app string, rel *ct.Release) {
		if rel.Env["FLYNN_POSTGRES_ROLE"] == "follower" {
			rig.copies(app, rel)
		}
	}
	n := rig.node(fol.App)
	n.recovery, n.stuck = false, true
	now := time.Now()
	two.clock = func() time.Time { return now }
	down := newFailoverDowntime()
	for range 200 {
		now = now.Add(autoFailoverTick)
		two.failoverTick(down, true)
	}
	waitForWork(two)
	for name, app := range rig.ctl.apps {
		if app.Meta[replacesFollowerMeta] == fol.App && name != nf {
			t.Errorf("%s replaces %s, and so does %s of the upgrade", name, fol.App, nf)
		}
	}
	if task := finish(); task.Status != postgres.TaskDone {
		t.Errorf("the upgrade: %s %s", task.Status, task.Error)
	}
}
