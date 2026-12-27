package main

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/randy-girard/flynn-plugin-postgres"
	ct "github.com/randy-girard/flynn/controller/types"
	"github.com/randy-girard/flynn/pkg/pluginkit"
)

// DATA-21: a follower that is removed during its promote took the only other
// copy with it, and the primary stayed stopped.
func TestDeprovisionWaitsForASwitch(t *testing.T) {
	for _, target := range []string{"follower", "primary"} {
		rig, leader, fol := newPromoteRig(t, false)
		rig.ctl.listApps = true
		inst := fol
		if target == "primary" {
			// A primary with a follower cannot be removed at all.
			rig.store.Forget(fol.ID)
			delete(rig.ctl.apps, fol.App)
			delete(rig.ctl.current, fol.App)
			inst = leader
		}
		refused := func(why, want string) {
			t.Helper()
			rec := rig.del("/databases?id=" + inst.ID)
			if rec.Code == 200 || !strings.Contains(rec.Body.String(), want) {
				t.Fatalf("%s, %s: %d %s", target, why, rec.Code, rec.Body)
			}
			if _, err := rig.ctl.GetApp(inst.App); err != nil {
				t.Fatalf("%s, %s: the app is gone", target, why)
			}
			if _, err := rig.store.Get(inst.ID); err != nil {
				t.Fatalf("%s, %s: the store forgot it", target, why)
			}
		}

		_, release, err := rig.otherProcess().claim(inst.App)
		if err != nil {
			t.Fatal(err)
		}
		refused("a switch runs", "already running")
		release()

		// The process of the switch died.
		rig.ctl.apps[leader.App].Meta = map[string]string{"flynn-system-app": "true", pluginkit.MetaSwitch: fmt.Sprintf(`{"original":%q,"temp":%q}`, leader.App, fol.App)}
		refused("a switch is stored", "not finished")
		rig.ctl.apps[leader.App].Meta = metaOf(leader.App)

		rig.ctl.failList = errors.New("controller unavailable")
		refused("the switches cannot be read", "controller unavailable")
		rig.ctl.failList = nil

		rig.discoverd.SetDown(true)
		refused("discoverd is down", "nothing was changed")
		rig.discoverd.SetDown(false)

		if rec := rig.del("/databases?id=" + inst.ID); rec.Code != 200 {
			t.Fatalf("%s: %d %s", target, rec.Code, rec.Body)
		}
		if a, err := rig.ctl.GetApp(inst.App); err == nil && !instanceDeleting(a) {
			t.Fatalf("%s: the app is still there", target)
		}
		if _, release, err = rig.otherProcess().lock(leader.App, fol.App); err != nil {
			t.Fatalf("%s: the lock stays: %v", target, err)
		}
		release()
	}
}

// The controller deletes an app in the background, after the removal has let the
// lock go. The other process still has it in its store.
func TestPromoteRefusesAFollowerThatIsBeingRemoved(t *testing.T) {
	rig, leader, fol := newPromoteRig(t, false)
	other := rig.otherProcess()
	l, f := *leader, *fol
	other.store.Adopt(&l)
	other.store.Adopt(&f)
	rig.ctl.slowDelete = true
	if rec := rig.del("/databases?id=" + fol.ID); rec.Code != 200 {
		t.Fatalf("%d %s", rec.Code, rec.Body)
	}
	_, err := other.promoteFollower(fol.ID, promoteOptions{})
	uerr := other.upgradeSwitch(&f, &l)
	if err == nil || uerr == nil || !strings.Contains(uerr.Error(), "being removed") {
		t.Fatalf("promote: %v, upgrade: %v", err, uerr)
	}
	if ops := rig.opsWith("scale " + leader.App); len(ops) != 0 {
		t.Fatalf("stopped the primary: %v", ops)
	}
}

// failScaleDown refuses to stop app once.
type failScaleDown struct {
	*promoteCtl
	app  string
	done bool
}

func (c *failScaleDown) ScaleAppRelease(app, r string, o ct.ScaleOptions) error {
	if !c.done && c.key(app) == c.key(c.app) && o.Processes[postgres.ProcessName] == 0 {
		c.done = true
		return errors.New("controller: 503 service unavailable")
	}
	return c.promoteCtl.ScaleAppRelease(app, r, o)
}

// A failover stamps the new primary without a restart, so its job is on an
// older release than the current one. A switch that ended early ran both.
func TestSwitchOfAStampedPrimaryLeavesOneJob(t *testing.T) {
	for _, fault := range []string{"one refused stop", "crash before the stop", "crash after the stop"} {
		var rig *promoteRig
		var leader *postgres.Instance
		var id string
		setup := func() {
			rig, leader = upgradeRig(t)
			_ = rig.store.SetReplicaPending(leader.ID, true)
			if err := rig.h.stampIsolatedRole(mustGet(t, rig.store, leader.ID)); err != nil {
				t.Fatal(err)
			}
			id = rig.ctl.key(leader.App)
		}
		setup()
		jobs := func() (n int) {
			rig.ctl.mu.Lock()
			defer rig.ctl.mu.Unlock()
			for _, count := range rig.ctl.scale[id] {
				n += count
			}
			return n
		}
		upgrade := func() error {
			_, _, err := rig.runUpgrade(leader, rig.h.upgradeOptions(postgres.ModeLogical, ""))
			return err
		}
		if fault == "one refused stop" {
			rig.h.client = &failScaleDown{promoteCtl: rig.ctl, app: leader.App}
			if err := upgrade(); err != nil || jobs() != 0 {
				t.Fatalf("%s: %v, %d jobs of the old primary", fault, err, jobs())
			}
			continue
		}
		for at := 1; ; at++ {
			ctl := &crashCtl{promoteCtl: rig.ctl, at: at, after: fault == "crash after the stop"}
			rig.h.client = ctl
			func() {
				defer func() { _ = recover() }()
				if err := upgrade(); err != nil {
					t.Fatalf("%s: %v", fault, err)
				}
			}()
			if strings.HasPrefix(ctl.op, "scale ") && strings.HasSuffix(ctl.op, id+" to 0") {
				break
			}
			if ctl.op == "" {
				t.Fatalf("%s: the primary was never stopped", fault)
			}
			setup()
		}
		rig.h.client = rig.ctl
		rig.otherProcess().settleSwitches(newFailoverDowntime())
		if jobs() != 1 || len(rig.marked()) != 0 {
			t.Fatalf("%s: %d jobs of the primary, stored %v", fault, jobs(), rig.marked())
		}
	}
}
