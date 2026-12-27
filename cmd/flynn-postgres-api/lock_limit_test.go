package main

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/randy-girard/flynn-plugin-postgres"
	ct "github.com/randy-girard/flynn/controller/types"
	"github.com/randy-girard/flynn/pkg/pluginkit"
)

// lockRig is an old primary with 64 locks and its follower, and checks at each start that no
// running follower has less than its primary: postgres does not replay there then (DATA-80).
func lockRig(t *testing.T) (rig *promoteRig, leader, fol *postgres.Instance) {
	t.Helper()
	rig, _, leader, fol = overlapRig(t, false)
	rig.store.SetLiveProgress(nil)
	rig.onRestart = func(app string, rel *ct.Release) {
		rig.copies(app, rel)
		rig.enoughLocks("start of " + app)
	}
	return rig, leader, fol
}

func (r *promoteRig) enoughLocks(when string) {
	r.t.Helper()
	all, err := r.h.liveInstances()
	if err != nil {
		r.t.Fatal(err)
	}
	for _, l := range all {
		from := r.ctl.serving(l.LeaderID)
		if l.Role != postgres.RoleFollower || from == "" {
			continue
		}
		app := r.ctl.serving(l.App)
		if app == "" {
			continue
		}
		primary, fol := r.node(from), r.node(app)
		r.mu.Lock()
		if primary.up && fol.up && max(fol.locks, 64) < max(primary.locks, 64) {
			r.t.Errorf("%s: %s has %d locks and its primary %s has %d", when, l.App, fol.locks, from, primary.locks)
		}
		r.mu.Unlock()
	}
}

func (r *promoteRig) wantLocks(what, app string, want int) {
	r.t.Helper()
	n := r.node(r.ctl.serving(app))
	r.mu.Lock()
	defer r.mu.Unlock()
	if got := max(n.locks, 64); got != want || !n.up {
		r.t.Errorf("%s: %s has %d locks, want %d, up %v", what, app, got, want, n.up)
	}
}

// starts is how often the instance that serves as app started.
func (r *promoteRig) starts(app string) (n int) {
	for _, op := range r.opsWith("scale " + r.ctl.serving(app) + " ") {
		if strings.HasSuffix(op, "=1") {
			n++
		}
	}
	return n
}

// The primary gets the locks when its followers have them: with a follower in one more
// restart at the end of the upgrade, and alone in the restart that it needs anyway.
func TestAnUpgradeRaisesTheLocksOfThePrimaryLast(t *testing.T) {
	for _, alone := range []bool{false, true} {
		rig, leader, fol := lockRig(t)
		if alone {
			if _, err := rig.ctl.DeleteApp(fol.App); err != nil {
				t.Fatal(err)
			}
			rig.store.Forget(fol.ID)
		}
		task, err := rig.upgrades(leader, rig.h.imageRefreshOptions(leader))
		if err != nil || task.Status != postgres.TaskDone {
			t.Fatalf("alone %v: %v %+v", alone, err, task)
		}
		rig.enoughLocks("the end")
		rig.wantLocks(fmt.Sprintf("alone %v", alone), leader.App, postgres.MaxLocks)
		extra := 0
		if !alone {
			extra = 1
			rig.wantLocks("the follower", fol.App, postgres.MaxLocks)
		}
		if n := rig.starts(leader.App); n != 2+extra { // as a copy, and in the switch
			t.Errorf("alone %v: the new primary started %d times", alone, n)
		}
	}
}

// A follower that was not replaced keeps 64, so the primary does too. The next maintenance
// goes on when it has them.
func TestTheNextMaintenanceRaisesTheLocks(t *testing.T) {
	rig, leader, fol := lockRig(t)
	maintain := func() string { return rig.post("/cluster/maintenance", `{"all":true}`).Body.String() }
	image := controllerArtifactID(rig.h.rolloutImageID())
	for _, app := range []string{leader.App, fol.App} {
		rel := rig.ctl.releases[rig.ctl.current[app]]
		rel.ArtifactIDs, rel.Env["ENGINE_VERSION"] = []string{image}, postgres.EngineVersion()
	}
	settle, scrub := imageSwapSettle, scrubFollowerAttachmentsFn
	imageSwapSettle, scrubFollowerAttachmentsFn = 0, func(*handler, map[string]struct{}) []string { return nil }
	t.Cleanup(func() { imageSwapSettle, scrubFollowerAttachmentsFn = settle, scrub })

	out := maintain()
	rig.wantLocks("a follower with 64", leader.App, 64)
	if len(rig.opsWith("scale ")) > 0 {
		t.Errorf("restarted: %v", rig.opsWith("scale "))
	}
	if !strings.Contains(out, "max_locks_per_transaction") || !strings.Contains(out, fol.App) {
		t.Errorf("the answer does not say what the primary waits for: %s", out)
	}
	rig.node(fol.App).locks = postgres.MaxLocks
	rig.node(fol.App).unreadable = true
	maintain()
	rig.wantLocks("a follower that does not answer", leader.App, 64)
	rig.node(fol.App).unreadable = false

	// Neither does it restart while it is copied, here or in the other process.
	_, release, err := rig.h.lock("upgrade/" + leader.App)
	if err != nil {
		t.Fatal(err)
	}
	maintain()
	release()
	copying, end := make(chan struct{}), make(chan struct{})
	if _, err := rig.store.StartUpgrade(leader.ID, postgres.UpgradeOptions{
		AfterFollow: func(*postgres.Instance) error { close(copying); <-end; return errors.New("no copy") },
	}); err != nil {
		t.Fatal(err)
	}
	<-copying
	maintain()
	close(end)
	eventually(t, "the upgrade ends", func() bool { return !rig.h.upgradeInProgress(leader.ID) })
	rig.wantLocks("a primary that is copied", leader.App, 64)

	rig.h.refreshIsolatedImagesOnly(nil)
	rig.wantLocks("the start of the plugin", leader.App, 64)
	rig.post("/cluster/maintenance", fmt.Sprintf(`{"instances":%q}`, fol.App))
	rig.wantLocks("the maintenance of the follower", leader.App, 64)

	maintain()
	rig.enoughLocks("the end")
	rig.wantLocks("the next maintenance", leader.App, postgres.MaxLocks)
	if rel := rig.ctl.currentRelease(t, leader.App); rel.Env[postgres.EnvMaxLocks] != fmt.Sprint(postgres.MaxLocks) {
		t.Errorf("the release asks for %q", rel.Env[postgres.EnvMaxLocks])
	}
	rig.clearOps()
	maintain()
	// It has asked for them once. When that did not help, another restart does not either.
	rig.node(leader.App).locks = 64
	maintain()
	if ops := rig.opsWith("scale "); len(ops) > 0 {
		t.Errorf("restarted again: %v", ops)
	}
}

// The new role can come while the other followers have 64, so it does not bring the value of
// the old primary along.
func TestAFollowerDoesNotKeepTheLocksInItsRelease(t *testing.T) {
	_, leader, fol := newPromoteRig(t, false)
	env := map[string]string{postgres.EnvMaxLocks: "1024"}
	if got := isolatedRoleEnv(fol, env, leader)[postgres.EnvMaxLocks]; got != "" {
		t.Errorf("a follower asks for %q", got)
	}
	if got := isolatedRoleEnv(leader, env, nil)[postgres.EnvMaxLocks]; got != "1024" {
		t.Errorf("a primary asks for %q", got)
	}
}

// A primary whose restart fails is back on its old release, and serves.
func TestAPrimaryServesWhenTheRestartForTheLocksFails(t *testing.T) {
	rig, leader, fol := lockRig(t)
	rig.node(fol.App).locks = postgres.MaxLocks
	before := rig.ctl.current[leader.App]
	rig.onRestart = func(app string, rel *ct.Release) {
		if rel.Env[postgres.EnvMaxLocks] != "" {
			n := rig.node(app)
			rig.mu.Lock()
			n.up = false
			rig.mu.Unlock()
			rig.change(rel.Processes[postgres.ProcessName].Service, func(rec *postgres.InstanceRecord) { rec.Open = false })
		}
	}
	if err := rig.h.raiseLocks(leader); err == nil {
		t.Fatal("no error")
	}
	if got := rig.ctl.current[leader.App]; got != before || !slices.Equal(rig.primaries(), []string{leader.App}) {
		t.Errorf("on %s, was %s; primaries %v", got, before, rig.primaries())
	}
}

// Its follower was promoted before the lock was taken, and the store does not know it yet.
func TestTheLocksRestartNoFormerPrimary(t *testing.T) {
	rig, leader, fol := lockRig(t)
	rig.node(fol.App).locks = postgres.MaxLocks
	rig.ctl.releases[rig.ctl.current[leader.App]].Env["FLYNN_POSTGRES_ROLE"] = "deposed"
	if err := rig.h.raiseLocks(leader); err == nil || len(rig.opsWith("scale ")) > 0 {
		t.Errorf("%v: %v", err, rig.opsWith("scale "))
	}
}

// The image of a primary is old when its upgrade cannot start. start.sh there does not know
// the value, so a restart would not help.
func TestTheLocksWaitForTheImage(t *testing.T) {
	rig, leader, fol := lockRig(t)
	rig.node(fol.App).locks = postgres.MaxLocks
	rel := rig.ctl.releases[rig.ctl.current[leader.App]]
	rel.ArtifactIDs, rel.Env["ENGINE_VERSION"] = []string{"img-before"}, postgres.EngineVersion()
	var done pluginkit.Refreshed
	rig.h.raiseLocksOf(nil, &done)
	if ops := rig.opsWith("scale "); len(ops) > 0 {
		t.Errorf("restarted: %v", ops)
	}
	// A primary that was made with the value needs nothing.
	rel.ArtifactIDs = []string{controllerArtifactID(rig.h.rolloutImageID())}
	rig.node(leader.App).locks = postgres.MaxLocks
	rig.h.raiseLocksOf(nil, &done)
	if ops := rig.opsWith("scale "); len(ops) > 0 {
		t.Errorf("restarted with enough: %v", ops)
	}
}
