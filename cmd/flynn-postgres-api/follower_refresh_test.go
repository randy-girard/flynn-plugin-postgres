package main

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/randy-girard/flynn-plugin-postgres"
	ct "github.com/randy-girard/flynn/controller/types"
)

// staleFollower is a rig whose follower runs on an image from before.
func staleFollower(t *testing.T) (rig *promoteRig, two *handler, fol *postgres.Instance) {
	t.Helper()
	rig, two, _, fol = overlapRig(t, false)
	rel := rig.ctl.releases[rig.ctl.current[fol.App]]
	rel.ArtifactIDs, rel.Env["ENGINE_VERSION"] = []string{"img-before"}, postgres.EngineVersion()
	return rig, two, fol
}

// wantRunning checks that the follower fol has one job, on its current release, and
// returns the image of that.
func (r *promoteRig) wantRunning(what string, fol *postgres.Instance) string {
	r.t.Helper()
	run := r.ctl.runningRelease(fol.App)
	if rel := r.ctl.currentRelease(r.t, fol.App); r.jobs(fol.App) != 1 || run != rel.ID || !r.node(fol.App).up || !r.node(fol.App).recovery {
		r.t.Errorf("%s: %d jobs, on %q, current %s: %+v", what, r.jobs(fol.App), run, rel.ID, r.node(fol.App))
		return ""
	}
	if got := r.marked(); len(got) != 0 {
		r.t.Errorf("%s: a record is left on %v", what, got)
	}
	return r.ctl.releases[run].ArtifactIDs[0]
}

// The API process dies at every step of the refresh of a follower. It was stopped
// then, until somebody ran the next maintenance (NEW-201).
func TestTheWatchStartsAFollowerWhoseRefreshStopped(t *testing.T) {
	for at, crashed := 1, true; crashed; at++ {
		for _, after := range []bool{false, true} {
			rig, two, fol := staleFollower(t)
			ctl := &crashCtl{promoteCtl: rig.ctl, at: at, after: after}
			rig.h.client = ctl
			crashed = crashes(func() {
				if err := rig.h.refreshInstanceImage(mustGet(t, rig.store, fol.ID)); err != nil {
					t.Fatal(err)
				}
			})
			if !crashed {
				if at < 4 {
					t.Fatalf("only %d steps", at-1)
				}
				if got := rig.wantRunning("without a crash", fol); got != rig.h.rolloutImageID() {
					t.Errorf("without a crash: on %s", got)
				}
				break
			}
			rig.h.client = rig.ctl
			what := fmt.Sprintf("crash at %q, written=%v", ctl.op, after)
			// A failover to a follower that starts need not wait for the watch.
			run := rig.ctl.releases[rig.ctl.runningRelease(fol.App)]
			moved := run != nil && slices.Contains(run.ArtifactIDs, rig.h.rolloutImageID())
			if err := two.refuseUndecided(fol.App); len(rig.marked()) != 0 && (err == nil) != moved {
				t.Errorf("%s: a failover: %v", what, err)
			}
			two.settleSwitches(newFailoverDowntime())
			rig.wantRunning(what, fol)
			if err := two.refreshInstanceImage(mustGet(t, two.store, fol.App)); err != nil {
				t.Errorf("%s: the next maintenance: %v", what, err)
			}
			if got := rig.wantRunning(what+", next maintenance", fol); got != rig.h.rolloutImageID() {
				t.Errorf("%s: on %s after the next maintenance", what, got)
			}
		}
	}
}

// noScaleCtl is a controller that does not answer to a scale-up on image.
type noScaleCtl struct {
	*promoteCtl
	image string
	done  bool // It did its part.
}

func (c *noScaleCtl) ScaleAppRelease(app, id string, opts ct.ScaleOptions) error {
	c.mu.Lock()
	fails := opts.Processes[postgres.ProcessName] > 0 && slices.Contains(c.releases[id].ArtifactIDs, c.image)
	c.mu.Unlock()
	if !fails {
		return c.promoteCtl.ScaleAppRelease(app, id, opts)
	}
	if c.done {
		_ = c.promoteCtl.ScaleAppRelease(app, id, opts)
	}
	return errors.New("the controller does not answer")
}

// When the controller does not start the follower on the new image, it runs on the
// old one again, and the answer says why.
func TestAFollowerThatCannotMoveRunsAgain(t *testing.T) {
	for _, done := range []bool{false, true} {
		rig, _, fol := staleFollower(t)
		image, want := rig.h.rolloutImageID(), "img-before"
		rig.h.client = &noScaleCtl{promoteCtl: rig.ctl, image: image, done: done}
		_, skipped, _ := maintain(t, rig.h, fol.App)
		if done {
			want = image
		} else if !strings.Contains(skipped, fol.App+": the controller does not answer") {
			t.Errorf("skipped %q", skipped)
		}
		if got := rig.wantRunning(fmt.Sprintf("done %v", done), fol); got != want {
			t.Errorf("done %v: on %q, skipped %q", done, got, skipped)
		}
	}
}
