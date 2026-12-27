package main

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/randy-girard/flynn-plugin-postgres"
	controller "github.com/randy-girard/flynn/controller/client"
	ct "github.com/randy-girard/flynn/controller/types"
	"github.com/randy-girard/flynn/pkg/datastoreguard"
)

// DATA-98: a destroy takes every app that exists only because of the resource.

// workerCtl deletes an app as the controller's worker does: not while another
// app still points at it, and it tries again.
type workerCtl struct {
	*promoteCtl
	asked []string
	gone  []string
}

func (c *workerCtl) DeleteApp(ref string) (*ct.AppDeletion, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	a := c.apps[c.key(ref)]
	if a == nil {
		return nil, controller.ErrNotFound
	}
	c.asked = append(c.asked, a.Name)
	return nil, nil
}

// worker waits for the n apps to be asked for and deletes what it can. It
// returns what is gone by now.
func (c *workerCtl) worker(t *testing.T, n int) []string {
	t.Helper()
	asked := func() []string {
		c.mu.Lock()
		defer c.mu.Unlock()
		return slices.Clone(c.asked)
	}
	for end := time.Now().Add(2 * time.Second); len(c.gone)+len(asked()) < n && time.Now().Before(end); {
		time.Sleep(time.Millisecond)
	}
	for again := true; again; {
		again = false
		for _, name := range asked() {
			if datastoreguard.RefuseIfReferenced(datastoreguard.NewControllerSource(c), name) != nil {
				continue
			}
			c.mu.Lock()
			c.asked = slices.DeleteFunc(c.asked, func(s string) bool { return s == name })
			c.mu.Unlock()
			if _, err := c.promoteCtl.DeleteApp(name); err == nil {
				c.gone = append(c.gone, name)
			}
			again = true
		}
	}
	return slices.Clone(c.gone)
}

type removalRig struct {
	*promoteRig
	two         *handler
	leader, fol *postgres.Instance
	deletes     *workerCtl
	now         time.Time
}

// removals is an overlapRig with a controller that deletes apps.
func removals(t *testing.T, auto bool) *removalRig {
	t.Helper()
	gone := httptest.NewServer(http.NotFoundHandler())
	t.Cleanup(gone.Close)
	t.Setenv("CONTROLLER_URL", gone.URL)
	t.Setenv("BLOBSTORE_URL", gone.URL)
	rig, two, leader, fol := overlapRig(t, auto)
	r := &removalRig{promoteRig: rig, two: two, leader: leader, fol: fol, deletes: &workerCtl{promoteCtl: rig.ctl}, now: time.Now()}
	for i, inst := range []*postgres.Instance{leader, fol} {
		rig.ctl.resources[i].ExternalID = inst.ID
		rig.ctl.releases[rig.ctl.current[inst.App]].Env[postgres.ResourceIDEnv] = inst.ID
	}
	for _, h := range []*handler{rig.h, two} {
		h.client = r.deletes
		h.store.TenantOwns = func(*postgres.Instance, string) bool { return true }
		h.clock = func() time.Time { return r.now }
	}
	return r
}

// destroy is a DELETE of the resource, as the controller sends it: it drops the
// resource only after the answer.
func (r *removalRig) destroy(t *testing.T, h *handler, resource string) {
	t.Helper()
	id := r.ctl.resource(resource).ExternalID
	if rec := call(h, http.MethodDelete, "/databases?id="+id, ""); rec.Code != http.StatusOK {
		t.Fatalf("destroy %s: %d %s", resource, rec.Code, rec.Body)
	}
	r.ctl.mu.Lock()
	defer r.ctl.mu.Unlock()
	r.ctl.resources = slices.DeleteFunc(r.ctl.resources, func(res *ct.Resource) bool { return res.ID == resource })
}

// detach is what the CLI does before it destroys the last resource of the app.
func (r *removalRig) detach() {
	r.ctl.mu.Lock()
	defer r.ctl.mu.Unlock()
	r.ctl.releases[r.ctl.current["shop"]].Env = map[string]string{}
}

// left is the instance apps on the cluster.
func (r *removalRig) left() (names []string) {
	apps, _ := r.ctl.AppList()
	for _, a := range apps {
		if a.Name != "shop" {
			names = append(names, a.Name)
		}
	}
	return names
}

// marked is whether app is being destroyed.
func (r *removalRig) marked(t *testing.T, app string) bool {
	t.Helper()
	a, err := r.ctl.GetApp(app)
	if err != nil {
		t.Fatal(err)
	}
	return instanceDeleting(a)
}

func (r *removalRig) isUp(t *testing.T, app string) {
	t.Helper()
	a, err := r.ctl.GetApp(app)
	if err != nil || instanceDeleting(a) || r.jobs(app) != 1 {
		t.Fatalf("%s does not run any more: %v %v, %d jobs", app, a, err, r.jobs(app))
	}
}

func (r *removalRig) promote(t *testing.T, h *handler, fol *postgres.Instance) {
	t.Helper()
	if rec := call(h, http.MethodPost, "/databases/"+fol.App+"/promote", "{}"); rec.Code != http.StatusOK {
		t.Fatalf("promote %s: %d %s", fol.App, rec.Code, rec.Body)
	}
}

// follow adds a follower with a resource.
func (r *removalRig) follow(leader *postgres.Instance, resource string) *postgres.Instance {
	leader.Tenant = "shop"
	fol := r.addFollower(leader, false)
	r.node(fol.App).replay = r.node(r.ctl.serving(leader.App)).wal
	r.ctl.mu.Lock()
	defer r.ctl.mu.Unlock()
	r.ctl.releases[r.ctl.current[fol.App]].Env[postgres.ResourceIDEnv] = fol.ID
	r.ctl.apps[fol.App].Meta = map[string]string{"flynn-system-app": "true"}
	r.ctl.resources = append(r.ctl.resources, &ct.Resource{ID: resource, ExternalID: fol.ID, Env: map[string]string{"FLYNN_POSTGRES": fol.App}})
	return fol
}

func (r *removalRig) wantAllGone(t *testing.T, n int) {
	t.Helper()
	if gone := r.deletes.worker(t, n); len(r.left()) != 0 {
		t.Fatalf("deleted %v, asked for %v, left %v", gone, r.deletes.asked, r.left())
	}
}

// What was seen on the dev cluster: an upgrade, three promotes, and then a
// destroy of every resource, in any order.
func TestDestroyAfterAnUpgradeAndPromotesDeletesEveryApp(t *testing.T) {
	for _, order := range [][]string{
		{"res-1", "res-2", "res-3", "res-4"},
		{"res-4", "res-3", "res-2", "res-1"},
		{"res-2", "res-4", "res-1", "res-3"},
	} {
		r := removals(t, false)
		r.store.SetLiveProgress(nil)
		r.destroy(t, r.h, "res-2")
		r.deletes.worker(t, 1)
		if _, _, err := r.runUpgrade(r.leader, r.h.upgradeOptions(postgres.ModeLogical, "")); err != nil {
			t.Fatal(err)
		}
		apps := []string{r.leader.App + "-retired1", r.leader.App}
		at := mustGet(t, r.store, r.leader.App)
		for _, resource := range []string{"res-2", "res-3", "res-4"} {
			fol := r.follow(at, resource)
			r.promote(t, r.h, fol)
			at = mustGet(t, r.store, fol.App)
			apps = append(apps, fol.App)
		}
		slices.Sort(apps)
		if left := r.left(); len(left) != len(apps) {
			t.Fatalf("setup: apps %v, want %v", left, apps)
		}
		if on := r.shopOn(); on != at.App {
			t.Fatalf("setup: the app is on %s", on)
		}
		for i, resource := range order {
			r.deletes.worker(t, 0)
			r.isUp(t, at.App)
			if resource == "res-1" || i == len(order)-1 {
				r.detach() // The app has only this one.
			}
			r.destroy(t, []*handler{r.h, r.two}[i%2], resource)
		}
		r.wantAllGone(t, len(apps)+1)
	}
}

// After a failover the follower serves the old primary's name. It stays for the
// resource that is left, and goes with that one.
func TestAFailedOverPrimaryGoesWithItsLastResource(t *testing.T) {
	for _, order := range [][]string{{"res-1", "res-2"}, {"res-2", "res-1"}} {
		r := removals(t, true)
		r.promote(t, r.h, r.fol)
		if order[0] == "res-1" {
			r.detach()
		}
		r.destroy(t, r.two, order[0])
		r.deletes.worker(t, 0)
		r.isUp(t, r.fol.App)
		r.detach()
		r.destroy(t, r.h, order[1])
		r.wantAllGone(t, 2)
	}
}

// NEW-124: the app of the old primary is gone already. The resource of that
// primary names the promoted instance, which has its own resource and stays. The
// controller also asks with the name in the resource when it gets a "not found".
func TestDestroyWithoutTheOldPrimaryKeepsThePromotedOne(t *testing.T) {
	r := removals(t, false)
	r.promote(t, r.h, r.fol)
	if _, err := r.ctl.DeleteApp(r.leader.App); err != nil {
		t.Fatal(err)
	}
	if rec := call(r.two, http.MethodDelete, "/databases?id="+r.fol.App, ""); rec.Code != http.StatusOK {
		t.Fatalf("by name: %d %s", rec.Code, rec.Body)
	}
	r.deletes.worker(t, 0)
	r.isUp(t, r.fol.App)
	r.detach()
	r.destroy(t, r.two, "res-1")
	r.deletes.worker(t, 0)
	r.isUp(t, r.fol.App)
	r.destroy(t, r.h, "res-2")
	r.wantAllGone(t, 1)
}

// A DELETE that comes twice: the controller has read the resource twice, and the
// first one drops it. The second one must not count for the one that is left.
func TestTheSameDestroyTwiceTakesOnlyItsOwnResource(t *testing.T) {
	for _, auto := range []bool{false, true} {
		r := removals(t, auto)
		r.promote(t, r.h, r.fol)
		row := r.ctl.resource("res-1")
		ids := []string{row.ExternalID, row.Env["FLYNN_POSTGRES"]}
		r.detach()
		r.destroy(t, r.h, "res-1")
		r.deletes.worker(t, 0)
		for _, id := range ids {
			if rec := call(r.two, http.MethodDelete, "/databases?id="+id, ""); rec.Code >= 500 {
				t.Fatalf("%s: %d %s", id, rec.Code, rec.Body)
			}
		}
		r.isUp(t, r.fol.App)
		r.destroy(t, r.h, "res-2")
		r.wantAllGone(t, 2)
	}
}

// The promote stands, but the resource of the old primary did not move. It still
// needs the new one, which has the only current copy.
func TestDestroyAfterAPromoteThatDidNotMoveTheResource(t *testing.T) {
	r := removals(t, false)
	r.ctl.failPut = errors.New("controller: 500")
	if rec := call(r.h, http.MethodPost, "/databases/"+r.fol.App+"/promote", "{}"); rec.Code == http.StatusOK {
		t.Fatalf("setup: %s", rec.Body)
	}
	r.ctl.failPut = nil
	r.destroy(t, r.two, "res-2")
	if r.marked(t, r.fol.App) || r.marked(t, r.leader.App) {
		t.Fatal("the database of the other resource is deleted")
	}
	r.promote(t, r.two, r.fol)
	if on := r.shopOn(); on != r.fol.App {
		t.Fatalf("the app is on %s", on)
	}
	r.detach()
	r.destroy(t, r.h, "res-1")
	r.wantAllGone(t, 2)
}

// An older version stopped the primary, marked it as retired and died before the
// follower was one. The primary has the only copy that is known to be complete.
func TestDestroyOfAFollowerLeavesItsHalfRetiredPrimary(t *testing.T) {
	r := removals(t, false)
	r.ctl.mu.Lock()
	env := r.ctl.releases[r.ctl.current[r.leader.App]].Env
	env["FLYNN_POSTGRES_ROLE"], env["FLYNN_POSTGRES_LEADER"] = "deposed", r.fol.App
	r.ctl.mu.Unlock()
	if err := r.two.removeFollower(r.fol.App); err == nil || !strings.Contains(err.Error(), "pg:promote") {
		t.Errorf("removed in the dashboard: %v", err)
	}
	r.destroy(t, r.h, "res-2")
	if r.marked(t, r.leader.App) {
		t.Error("the only primary goes with its follower")
	}
}

// Three resources are on one chain of failovers. The last primary stays until the
// last of them goes, whichever it is, and takes all the others with it.
func TestDestroyAfterTwoFailovers(t *testing.T) {
	for _, order := range [][]string{{"res-3", "res-1", "res-2"}, {"res-1", "res-2", "res-3"}, {"res-2", "res-3", "res-1"}} {
		r := removals(t, true)
		r.promote(t, r.h, r.fol)
		at := mustGet(t, r.store, r.fol.App)
		at.Tenant = "shop"
		last := r.addFollower(at, true)
		r.node(last.App).replay = r.node(r.ctl.serving(at.App)).wal
		r.ctl.mu.Lock()
		r.ctl.releases[r.ctl.current[last.App]].Env[postgres.ResourceIDEnv] = last.ID
		r.ctl.apps[last.App].Meta = map[string]string{"flynn-system-app": "true"}
		r.ctl.resources = append(r.ctl.resources, &ct.Resource{ID: "res-3", ExternalID: last.ID, Env: map[string]string{"FLYNN_POSTGRES": last.App}})
		r.ctl.mu.Unlock()
		r.promote(t, r.h, last)
		for i, resource := range order {
			r.isUp(t, last.App)
			if i == 2 || resource == "res-1" {
				r.detach() // The app is on the name of the first primary.
			}
			r.destroy(t, []*handler{r.two, r.h}[i%2], resource)
			r.deletes.worker(t, 0)
		}
		r.wantAllGone(t, 3)
	}
}

// NEW-64: the primary died and the watch promoted its follower. Both resources
// need the new primary, which serves both names, so either can go first. The old
// primary stays stopped, because it can have writes that the follower never got.
// It goes with its own resource, or with the new primary.
func TestFailoverRetiresDeposedPrimary(t *testing.T) {
	for _, order := range [][]string{{"res-1", "res-2"}, {"res-2", "res-1"}} {
		t.Run(order[0]+" first", func(t *testing.T) {
			r := removals(t, true)
			primary := jobHistory{}
			primary.start("job-1", "")
			for _, h := range []*handler{r.h, r.two} {
				h.jobs = func(app string) ([]*ct.Job, error) {
					if app == r.leader.App {
						return primary.jobs, nil
					}
					return r.ctl.JobList(app)
				}
			}
			down := newFailoverDowntime()
			r.h.failoverTick(down, true)
			killPrimary(r.promoteRig, r.leader)
			primary.end(r.now)
			for end := r.now.Add(autoFailoverGrace + 2*autoFailoverTick); r.now.Before(end); r.now = r.now.Add(autoFailoverTick) {
				r.h.failoverTick(down, true)
			}
			serves := func() {
				t.Helper()
				env := r.ctl.currentRelease(t, r.fol.App).Env
				if names := postgres.LeaderServices(env["FLYNN_POSTGRES_ROLE"], r.fol.App, env[postgres.EnvServiceAlias]); !slices.Equal(names, []string{r.fol.App, r.leader.App}) {
					t.Fatalf("the new primary serves %v", names)
				}
				r.isUp(t, r.fol.App)
			}
			serves()
			if r.marked(t, r.leader.App) || r.jobs(r.leader.App) != 0 {
				t.Fatalf("the old primary is deleted, or it runs: %d jobs", r.jobs(r.leader.App))
			}
			if order[0] == "res-1" {
				r.detach()
			}
			r.destroy(t, r.two, order[0])
			r.deletes.worker(t, 0)
			serves()
			if order[0] == "res-2" {
				if on := r.shopOn(); on != r.leader.App {
					t.Fatalf("the app is on %s", on)
				}
				if r.marked(t, r.leader.App) {
					t.Fatal("the old primary goes before its resource")
				}
			}
			r.detach()
			r.destroy(t, r.h, order[1])
			r.wantAllGone(t, 2)
		})
	}
}

// The controller keeps the resource when its DELETE fails. The next destroy of
// another one must not take it for destroyed.
func TestAFailedDestroyDoesNotCountAsOne(t *testing.T) {
	r := removals(t, false)
	r.promote(t, r.h, r.fol)
	_, release, err := r.two.lock(r.leader.App)
	if err != nil {
		t.Fatal(err)
	}
	rec := call(r.h, http.MethodDelete, "/databases?id="+r.ctl.resource("res-1").ExternalID, "")
	release()
	if rec.Code == http.StatusOK {
		t.Fatal("setup: the old primary was locked")
	}
	r.destroy(t, r.h, "res-2")
	r.isUp(t, r.fol.App)
	r.detach()
	r.destroy(t, r.h, "res-1")
	r.wantAllGone(t, 2)
}

// readOnlyCtl is a controller that takes no change.
type readOnlyCtl struct{ *workerCtl }

func (readOnlyCtl) UpdateAppMeta(*ct.App) error { return errors.New("controller: 503") }
func (readOnlyCtl) DeleteApp(string) (*ct.AppDeletion, error) {
	return nil, errors.New("controller: 503")
}

// The controller drops the resource after a 200. Then nobody can destroy the
// instance any more, so the answer is an error when it was not marked.
func TestDestroyFailsWhenNothingIsDeleted(t *testing.T) {
	r := removals(t, false)
	r.h.client = readOnlyCtl{r.deletes}
	rec := call(r.h, http.MethodDelete, "/databases?id="+r.fol.ID, "")
	if rec.Code != http.StatusServiceUnavailable || !strings.Contains(rec.Body.String(), `"retry":true`) {
		t.Fatalf("%d %s", rec.Code, rec.Body)
	}
	r.h.client = r.deletes
	r.destroy(t, r.h, "res-2")
	if gone := r.deletes.worker(t, 1); !slices.Equal(gone, []string{r.fol.App}) {
		t.Errorf("deleted %v", gone)
	}
}

// The page was made before another process promoted the follower.
func TestDashboardRemoveLeavesAPrimary(t *testing.T) {
	r := removals(t, false)
	getInfo(t, r.two, r.fol.App)
	r.promote(t, r.h, r.fol)
	for _, h := range []*handler{r.two, r.h} {
		if err := h.removeFollower(r.fol.App); err == nil || !strings.Contains(err.Error(), "only a follower") {
			t.Errorf("remove: %v", err)
		}
	}
	if r.marked(t, r.leader.App) {
		t.Error("the old primary goes")
	}
	r.isUp(t, r.fol.App)
}

type dyingWorker struct {
	*crashCtl
	w *workerCtl
}

func (c *dyingWorker) DeleteApp(app string) (*ct.AppDeletion, error) { return c.w.DeleteApp(app) }

// A destroy dies at each of its writes. The user runs it again, in the other
// process, and later destroys the other resource.
func TestDestroyThatDiesLeavesNothing(t *testing.T) {
	for _, order := range [][2]string{{"res-1", "res-2"}, {"res-2", "res-1"}} {
		for _, after := range []bool{false, true} {
			for at := 1; ; at++ {
				r := removals(t, false)
				r.promote(t, r.h, r.fol)
				if order[0] == "res-1" {
					r.detach() // The app has only this one.
				}
				ctl := &crashCtl{promoteCtl: r.ctl, at: at, after: after}
				r.h.client = &dyingWorker{ctl, r.deletes}
				died := crashes(func() {
					call(r.h, http.MethodDelete, "/databases?id="+r.ctl.resource(order[0]).ExternalID, "")
				})
				r.h.client = r.deletes
				r.destroy(t, r.two, order[0])
				r.isUp(t, r.fol.App)
				r.detach()
				r.destroy(t, r.two, order[1])
				r.now = r.now.Add(time.Hour)
				r.h.reapOrphanInstances(nil)
				if r.deletes.worker(t, 2); len(r.left()) != 0 {
					t.Errorf("%v, dead at %d %s: left %v", order, at, ctl.op, r.left())
				}
				if !died {
					break
				}
			}
		}
	}
}

// Two destroys at the same time: the controller has not dropped the first
// resource yet when the second request comes.
func TestDestroysAtTheSameTimeLeaveNoInstance(t *testing.T) {
	r := removals(t, false)
	r.promote(t, r.h, r.fol)
	r.detach()
	for i, res := range []string{"res-1", "res-2"} {
		if rec := call([]*handler{r.h, r.two}[i], http.MethodDelete, "/databases?id="+r.ctl.resource(res).ExternalID, ""); rec.Code != http.StatusOK {
			t.Fatalf("destroy %s: %d %s", res, rec.Code, rec.Body)
		}
	}
	r.wantAllGone(t, 2)
}

// A process that died, or a controller that did not answer, leaves apps that are
// marked and still there. The watch asks again. The version before this one
// marked only some of them: the primary, and not what it replaced.
func TestTheWatchAsksAgainForADestroyedInstance(t *testing.T) {
	for name, mark := range map[string]string{"this version": time.Now().UTC().Format(time.RFC3339), "the one before": "true"} {
		r := removals(t, false)
		r.promote(t, r.h, r.fol)
		r.detach()
		r.ctl.mu.Lock()
		r.ctl.resources = []*ct.Resource{{ID: "other", ExternalID: "other", Env: map[string]string{"FLYNN_POSTGRES": "postgresql-other-00001"}}}
		r.ctl.apps[r.fol.App].Meta[deletingMeta] = mark
		if name == "this version" {
			r.ctl.apps[r.leader.App].Meta[deletingMeta] = mark
			r.ctl.mu.Unlock()
			r.two.reapOrphanInstances(nil)
			if gone := r.deletes.worker(t, 0); len(gone) != 0 {
				t.Fatalf("asked again at once: %v", gone)
			}
			r.ctl.mu.Lock()
		}
		r.ctl.mu.Unlock()
		r.now = r.now.Add(redeleteAfter + time.Minute)
		r.two.reapOrphanInstances(nil)
		if gone := r.deletes.worker(t, 2); len(r.left()) != 0 {
			t.Errorf("%s: deleted %v, left %v", name, gone, r.left())
		}
	}
}

// A primary and what it replaced stay while a resource names it, also when an
// earlier destroy was noted, and nothing is marked.
func TestTheWatchLeavesAPromotedInstance(t *testing.T) {
	r := removals(t, false)
	r.promote(t, r.h, r.fol)
	r.now = r.now.Add(time.Hour)
	r.h.reapOrphanInstances(nil)
	if gone := r.deletes.worker(t, 0); len(gone) != 0 {
		t.Fatalf("deleted %v", gone)
	}
	r.isUp(t, r.fol.App)
}

// An instance that is being destroyed is gone for every process: a promote,
// unfollow or upgrade would bring it back, and a new follower would follow it.
func TestNothingUsesAnInstanceThatIsBeingDeleted(t *testing.T) {
	for _, known := range []bool{false, true} {
		nothingUses(t, known)
	}
}

func nothingUses(t *testing.T, known bool) {
	r := removals(t, false)
	if known {
		getInfo(t, r.two, r.fol.App)
	}
	r.destroy(t, r.h, "res-2")
	for _, req := range [][3]string{
		{http.MethodPost, "/databases/" + r.fol.App + "/promote", `{"force":true}`},
		{http.MethodPost, "/databases/" + r.fol.App + "/unfollow", "{}"},
		{http.MethodPost, "/databases", `{"app":"shop","follow":"` + r.fol.App + `"}`},
		{http.MethodGet, "/databases/" + r.fol.App, ""},
	} {
		if rec := call(r.two, req[0], req[1], req[2]); rec.Code < 400 || rec.Code >= 500 {
			t.Errorf("%s %s: %d %.200s", req[0], req[1], rec.Code, rec.Body)
		}
	}
	if gone := r.deletes.worker(t, 1); !slices.Equal(gone, []string{r.fol.App}) {
		t.Errorf("deleted %v", gone)
	}
	r.isUp(t, r.leader.App)
}

// The controller removes the resource after the answer. When it cannot say which
// resources there are, the instance could be somebody's.
func TestDestroyNeedsTheResourceList(t *testing.T) {
	r := removals(t, false)
	r.h.backupResources = func() ([]*ct.Resource, error) { return nil, http.ErrServerClosed }
	rec := call(r.h, http.MethodDelete, "/databases?id="+r.fol.ID, "")
	if rec.Code != http.StatusServiceUnavailable || !strings.Contains(rec.Body.String(), `"retry":true`) {
		t.Fatalf("%d %s", rec.Code, rec.Body)
	}
	if gone := r.deletes.worker(t, 0); len(gone) != 0 {
		t.Fatalf("deleted %v", gone)
	}
}

// NEW-130: a failover before v20260726 scaled only the current release of the old
// primary to 0. The formation of an older one still asks for a job, and starts a
// second primary as soon as the host is back.
func TestWatchStopsARetiredPrimaryThatCanStartAgain(t *testing.T) {
	r := removals(t, false)
	r.promote(t, r.h, r.fol)
	r.ctl.mu.Lock()
	for id := range r.ctl.scale[r.leader.App] {
		r.ctl.scale[r.leader.App][id] = 1
	}
	n := len(r.ctl.scale[r.leader.App])
	r.ctl.mu.Unlock()
	if n == 0 {
		t.Fatal("setup: no formation")
	}
	term := newFailoverTerm()
	noReaper(r.two)
	r.two.startFailoverWork(term, listedApps(r.two))
	waitForWork(r.two)
	if jobs := r.jobs(r.leader.App); jobs != 0 {
		t.Fatalf("the retired primary has %d jobs", jobs)
	}
	r.isUp(t, r.fol.App)
}

// Two instances belong to the resource. One stays for another resource, and the
// other one is locked, so the destroy fails: the first may not count it as gone.
func TestAFailedDestroyLeavesNoNote(t *testing.T) {
	r := removals(t, false)
	other := r.follow(r.leader, "res-3")
	r.ctl.mu.Lock()
	r.ctl.resources[1].Env["FLYNN_POSTGRES"] = other.App // res-2 names one and records the other.
	r.ctl.resources[2] = &ct.Resource{ID: "res-3", ExternalID: r.fol.App, Env: map[string]string{"FLYNN_POSTGRES": r.fol.App}}
	r.ctl.mu.Unlock()
	_, release, err := r.two.claim(other.App)
	if err != nil {
		t.Fatal(err)
	}
	rec := call(r.h, http.MethodDelete, "/databases?id="+r.fol.ID, "")
	release()
	if rec.Code == http.StatusOK {
		t.Fatalf("setup: %s was locked: %s", other.App, rec.Body)
	}
	r.destroy(t, r.h, "res-3")
	if r.marked(t, r.fol.App) {
		t.Error("res-2 is still on the deleted instance")
	}
}

// A failover has retired the primary and got no further: each of the two still
// depends on the other. A removal of the old one may not take the new one as its
// platform replica.
func TestRemoveWaitsForAHalfFailover(t *testing.T) {
	r := removals(t, false)
	r.ctl.mu.Lock()
	r.ctl.releases[r.ctl.current[r.fol.App]].Env[postgres.EnvPlatformReplica] = "true"
	env := r.ctl.releases[r.ctl.current[r.leader.App]].Env
	env["FLYNN_POSTGRES_ROLE"], env["FLYNN_POSTGRES_LEADER"] = "deposed", r.fol.App
	r.ctl.resources = r.ctl.resources[:1]
	r.ctl.mu.Unlock()
	d, err := r.h.destroyOf(r.leader.ID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.h.removeInstance(r.leader, d, nil, false); err == nil || !strings.Contains(err.Error(), "is not finished") || r.marked(t, r.leader.App) || r.marked(t, r.fol.App) {
		t.Fatalf("%v; deletes the old one %v, the new one %v", err, r.marked(t, r.leader.App), r.marked(t, r.fol.App))
	}
}
