package main

import (
	"fmt"
	"strings"
	"testing"

	"github.com/randy-girard/flynn-plugin-postgres"
	ct "github.com/randy-girard/flynn/controller/types"
)

func (r *procRig) env(t *testing.T, app string) map[string]string {
	t.Helper()
	rel, err := r.ctl.GetAppRelease(app)
	if err != nil {
		t.Fatal(err)
	}
	return rel.Env
}

// jobs is the number of running jobs of app, on its current release and on
// older ones.
func (r *procRig) jobs(t *testing.T, app string) (current, older int) {
	t.Helper()
	rel, err := r.ctl.GetAppRelease(app)
	if err != nil {
		t.Fatal(err)
	}
	jobs, _ := r.ctl.JobList(app)
	for _, j := range jobs {
		if j.ReleaseID == rel.ID {
			current++
		} else {
			older++
		}
	}
	return current, older
}

// sibling adds another follower of the old primary, with a job.
func (r *procRig) sibling(t *testing.T) *postgres.Instance {
	t.Helper()
	sib, _, err := r.h.store.Provision(postgres.ProvisionRequest{App: "shop-a", Follow: r.leader.App})
	if err != nil {
		t.Fatal(err)
	}
	r.ctl.addApp(sib.App, map[string]string{"FLYNN_POSTGRES": sib.App, "FLYNN_POSTGRES_ROLE": "follower", "FLYNN_POSTGRES_LEADER": r.leader.App, "FLYNN_POSTGRES_PRIMARY_URL": r.leader.ReplicationURL()})
	*r.node(sib.App) = pgNode{up: true, recovery: true, replay: 5000}
	return sib
}

// process gives the API the store of another process, or of this one after a
// restart. before says what the other process knew: the old roles.
func (r *procRig) process(where string, before ...*postgres.Instance) {
	switch where {
	case "after a restart":
		r.h.store = postgres.NewStore()
		r.h.store.LoadMissing = func(name string) *postgres.Instance { return loadLivePostgres(r.flaky, name) }
	case "other process":
		r.otherProcess(before...)
	}
}

// The process of a promote dies before and after each of its writes in turn.
// Promote again finishes it, without --force. It never answers 200 with an app
// on the stopped primary.
func TestPromoteAgainAfterItsProcessDiedAnywhere(t *testing.T) {
	for _, auto := range []bool{false, true} {
		for _, where := range []string{"same process", "after a restart", "other process"} {
			at := 1
			for whole := false; !whole; at++ {
				for _, after := range []bool{false, true} {
					t.Run(fmt.Sprintf("auto-failover %v, %s, write %d, written %v", auto, where, at, after), func(t *testing.T) {
						r := newProcRig(t, "", auto)
						r.ctl.listApps = true
						sib := r.sibling(t)
						leader, fol, other := *r.leader, *r.fol, *sib
						ctl := &crashCtl{promoteCtl: r.ctl, at: at, after: after}
						r.h.client = ctl
						whole = !crashes(func() {
							if code, body := r.promote(); code != 200 {
								t.Fatalf("promote %d %s", code, body)
							}
						})
						t.Logf("died at %q", ctl.op)
						r.h.client = r.flaky
						r.process(where, &leader, &fol, &other)
						if code, body := r.promote(); code != 200 {
							t.Fatalf("promote again %d %s", code, body)
						}
						r.promoted(t, sib, auto)
					})
				}
				if at > 60 {
					t.Fatal("the promote never ends")
				}
			}
			if at < 12 {
				t.Errorf("auto-failover %v, %s: only %d writes", auto, where, at)
			}
		}
	}
}

// promoted checks everything that a whole promote leaves behind.
func (r *procRig) promoted(t *testing.T, sib *postgres.Instance, auto bool) {
	t.Helper()
	if old, promoted := r.node(r.leader.App), r.node(r.fol.App); old.up || !promoted.up || promoted.recovery {
		t.Fatalf("old primary up: %v, the promoted one %+v", old.up, promoted)
	}
	if left := r.marked(); len(left) != 0 {
		t.Errorf("a switch is stored on %v", left)
	}
	env := r.env(t, r.fol.App)
	if env["FLYNN_POSTGRES_ROLE"] != "primary" {
		t.Errorf("the promoted one's release: %v", env["FLYNN_POSTGRES_ROLE"])
	}
	if auto && (env[postgres.EnvServiceAlias] != r.leader.App || r.appURL(t) != r.url) {
		t.Errorf("it serves %q, the app is on %s", env[postgres.EnvServiceAlias], r.appURL(t))
	}
	if !auto && !strings.Contains(r.appURL(t), "@"+r.fol.ServiceHost+":") {
		t.Errorf("answered 200 with the app on %s", r.appURL(t))
	}
	if env := r.env(t, r.leader.App); env["FLYNN_POSTGRES_ROLE"] != "deposed" || env["FLYNN_POSTGRES_LEADER"] != r.fol.App {
		t.Errorf("the old primary's release: %v of %v", env["FLYNN_POSTGRES_ROLE"], env["FLYNN_POSTGRES_LEADER"])
	}
	if env := r.env(t, sib.App); env["FLYNN_POSTGRES_LEADER"] != r.fol.App {
		t.Errorf("the other follower replicates from %s", env["FLYNN_POSTGRES_LEADER"])
	}
	if cur, older := r.jobs(t, sib.App); cur != 1 || older != 0 {
		t.Errorf("the other follower has %d jobs on its release and %d on older ones", cur, older)
	}
	// Its release can change without a restart: the replacement replica is
	// there.
	if cur, older := r.jobs(t, r.fol.App); cur+older != 1 {
		t.Errorf("the promoted one has %d jobs", cur+older)
	}
	replicas := 0
	for app, id := range r.ctl.current {
		if env := r.ctl.releases[id].Env; app != sib.App && env["FLYNN_POSTGRES_LEADER"] == r.fol.App && env["FLYNN_POSTGRES_ROLE"] == "follower" {
			replicas++
		}
	}
	// The watch makes one while the release asks for it.
	if pending := env["FLYNN_POSTGRES_REPLICA_PENDING"] == "true"; replicas > 1 || auto != (replicas == 1 || pending) {
		t.Errorf("%d replacement replicas, one is wanted: %v", replicas, pending)
	}
	got, prev := storeGet(t, r.h.store, r.fol.App), storeGet(t, r.h.store, r.leader.App)
	if got.Role != postgres.RolePrimary || prev.Role != postgres.RoleDeposed || prev.LeaderID != got.ID {
		t.Errorf("the store has the promoted one as %s and the old primary as %s of %s", got.Role, prev.Role, prev.LeaderID)
	}
}

// A promote of an older plugin version stored no switch. What it left half done
// may still run there, so promote again needs --force, which finishes it.
func TestPromoteAgainAfterAnOlderPluginDied(t *testing.T) {
	for _, auto := range []bool{false, true} {
		for _, at := range []string{"old primary stopped", "old primary marked", "new role recorded", "new role recorded, follower runs", "started"} {
			for _, where := range []string{"same process", "after a restart", "other process"} {
				t.Run(fmt.Sprintf("auto-failover %v, %s, %s", auto, at, where), func(t *testing.T) {
					r := newProcRig(t, "", auto)
					sib := r.sibling(t)
					leader, fol, other := *r.leader, *r.fol, *sib
					next := map[string]string{"FLYNN_POSTGRES_ROLE": "primary", "FLYNN_POSTGRES_LEADER": "", "FLYNN_POSTGRES_PRIMARY_URL": "", postgres.EnvAutoFailover: ""}
					if auto {
						next[postgres.EnvServiceAlias] = r.leader.App
						next["FLYNN_POSTGRES_REPLICA_PENDING"] = "true"
					}
					run := r.ctl.current[r.leader.App]
					if err := r.ctl.ScaleAppRelease(r.leader.App, run, ct.ScaleOptions{Processes: map[string]int{postgres.ProcessName: 0}}); err != nil {
						t.Fatal(err)
					}
					if at != "old primary stopped" {
						r.stamp(t, r.leader.App, map[string]string{"FLYNN_POSTGRES_ROLE": "deposed", "FLYNN_POSTGRES_LEADER": r.fol.App})
						r.ctl.scale[r.leader.App] = nil
						r.node(r.leader.App).up = false
					}
					folRun := r.ctl.current[r.fol.App]
					switch at {
					case "new role recorded":
						r.stamp(t, r.fol.App, next)
						r.ctl.scale[r.fol.App] = nil
						r.node(r.fol.App).up = false
					case "new role recorded, follower runs":
						r.stamp(t, r.fol.App, next)
						r.ctl.scale[r.fol.App] = map[string]int{folRun: 1}
					case "started":
						r.stamp(t, r.fol.App, next)
						r.node(r.fol.App).recovery = false
					}
					r.process(where, &leader, &fol, &other)
					// Nothing says that the primary was stopped for a promote. It
					// starts again first, so nothing is lost.
					force := at != "started" && at != "old primary stopped"
					if force {
						before := fmt.Sprint(r.ctl.current, r.ctl.scale)
						if code, body := r.promote(); code == 200 || !strings.Contains(body, "--force") || fmt.Sprint(r.ctl.current, r.ctl.scale) != before {
							t.Fatalf("without --force: %d %s", code, body)
						}
					}
					if rec := r.post("/databases/"+r.fol.App+"/promote", fmt.Sprintf(`{"force":%v}`, force)); rec.Code != 200 {
						t.Fatalf("promote %d %s", rec.Code, rec.Body.String())
					}
					r.promoted(t, sib, auto)
				})
			}
		}
	}
}

// startHook runs up before a job of app starts.
type startHook struct {
	*flakyCtl
	app string
	up  func()
}

func (c *startHook) ScaleAppRelease(app, id string, o ct.ScaleOptions) error {
	n := 0
	for _, v := range o.Processes {
		n += v
	}
	if got, _ := c.GetApp(app); n > 0 && c.up != nil && got != nil && got.Name == c.app {
		up := c.up
		c.up = nil
		up()
	}
	return c.flakyCtl.ScaleAppRelease(app, id, o)
}

// Another process asks while a promote runs that is then rolled back. It
// refuses, moves no app, and still has both instances as what they are.
func TestPromoteRefusedDuringAnotherProcessesPromote(t *testing.T) {
	for _, auto := range []bool{false, true} {
		for _, when := range []string{"old primary stopped", "job starting", "job runs"} {
			t.Run(fmt.Sprintf("%s, auto-failover %v", when, auto), func(t *testing.T) {
				r := newProcRig(t, "", auto)
				two := r.promoteRig.otherProcess()
				two.client = r.flaky
				for _, inst := range r.h.store.All() {
					cp := *inst
					two.store.Adopt(&cp)
				}
				asked := false
				ask := func() {
					asked = true
					if rec := (&promoteRig{h: two}).post("/databases/"+r.fol.App+"/promote", "{}"); rec.Code == 200 {
						t.Errorf("the other process answered 200: %s", rec.Body.String())
					}
				}
				// The promoted server takes no writes.
				r.node(r.fol.App).stuck = true
				switch when {
				case "old primary stopped":
					r.h.client = &stopHook{flakyCtl: r.flaky, app: r.leader.App, stopped: ask}
				case "job starting":
					r.h.client = &startHook{flakyCtl: r.flaky, app: r.fol.App, up: ask}
				case "job runs":
					r.onRestart = func(app string, rel *ct.Release) {
						if app == r.fol.App && releaseIsPrimary(rel) {
							ask()
						}
					}
				}
				if code, body := r.promote(); code == 200 || !strings.Contains(body, "rolled back") || !asked {
					t.Fatalf("promote %d %s", code, body)
				}
				l, f := storeGet(t, two.store, r.leader.App), storeGet(t, two.store, r.fol.App)
				if l.Role != postgres.RolePrimary || f.Role != postgres.RoleFollower || f.AutoFailover != auto {
					t.Errorf("the other process has the live primary as %s and its follower as %s, auto-failover %v", l.Role, f.Role, f.AutoFailover)
				}
				if got := r.appURL(t); got != r.url {
					t.Errorf("the app was moved to %s", hostOnlyURL(got))
				}
			})
		}
	}
}

// stopHook runs stopped after the job of app has ended.
type stopHook struct {
	*flakyCtl
	app     string
	stopped func()
}

func (c *stopHook) ScaleAppRelease(app, id string, o ct.ScaleOptions) error {
	err := c.flakyCtl.ScaleAppRelease(app, id, o)
	if got, _ := c.GetApp(app); o.Processes[postgres.ProcessName] == 0 && c.stopped != nil && got != nil && got.Name == c.app {
		stopped := c.stopped
		c.stopped = nil
		stopped()
	}
	return err
}

func hostOnlyURL(raw string) string {
	_, host, _ := strings.Cut(raw, "@")
	return host
}

// slowCtl deploys apps like the controller: the deployment goes on after the
// caller stopped to wait for it.
type slowCtl struct {
	*flakyCtl
	slow    bool
	running string // the release of the unfinished deployment
	app     string // of the unfinished deployment
}

func (c *slowCtl) DeployAppRelease(app, id string, s <-chan struct{}) error {
	if c.slow {
		c.running, c.app = id, c.key(app)
		return errCtl
	}
	return c.flakyCtl.DeployAppRelease(app, id, s)
}
func (c *slowCtl) DeploymentList(app string) ([]*ct.Deployment, error) {
	if c.running == "" || c.app != "" && c.key(app) != c.app {
		return nil, nil
	}
	return []*ct.Deployment{{ID: "d1", AppID: app, NewReleaseID: c.running}}, nil
}

// An app deploy that goes on after the promote gave up is not a finished
// move: when it fails later, promote again has to move the app.
func TestPromoteAgainWhileAnAppDeployRuns(t *testing.T) {
	r := newProcRig(t, "", false)
	ctl := &slowCtl{flakyCtl: r.flaky, slow: true}
	r.h.client = ctl
	if code, body := r.promote(); code == 200 {
		t.Fatalf("the deploy did not finish, promote says %s", body)
	}
	ctl.slow = false
	if code, body := r.promote(); code == 200 || !strings.Contains(body, "still running") {
		t.Errorf("the deploy still runs, promote says %d %.300s", code, body)
	}
	ctl.running = "" // it failed
	if code, body := r.promote(); code != 200 || r.appURL(t) == r.url {
		t.Errorf("promote %d %.300s; the app is on %s", code, body, r.appURL(t))
	}
}

// lostHost has the jobs of app as the scheduler has them when the host with
// its volume is gone.
type lostHost struct {
	*flakyCtl
	app string
}

func (c *lostHost) JobList(app string) ([]*ct.Job, error) {
	jobs, err := c.flakyCtl.JobList(app)
	if app == c.app {
		for _, j := range jobs {
			j.State = ct.JobStateBlocked
		}
	}
	return jobs, err
}

// A primary whose host is lost has no running job. Its job starts again with
// the host, on whatever release its formation is.
func TestFenceStopsAPrimaryWhoseHostIsLost(t *testing.T) {
	r := newProcRig(t, "", false)
	run, err := r.ctl.GetAppRelease(r.leader.App)
	if err != nil {
		t.Fatal(err)
	}
	stamped := *run // the job stays on run
	if err := r.ctl.CreateRelease(r.leader.App, &stamped); err != nil {
		t.Fatal(err)
	}
	if err := r.ctl.SetAppRelease(r.leader.App, stamped.ID); err != nil {
		t.Fatal(err)
	}
	r.h.client = &lostHost{flakyCtl: r.flaky, app: r.leader.App}
	if err := r.h.fenceIsolatedApp(r.leader.App); err != nil {
		t.Fatal(err)
	}
	list, err := r.ctl.FormationList(r.leader.App)
	if err != nil || len(list) == 0 {
		t.Fatal(list, err)
	}
	for _, f := range list {
		if n := f.Processes[postgres.ProcessName]; n > 0 {
			t.Errorf("the formation of release %s still asks for %d jobs", f.ReleaseID, n)
		}
	}
}

// Another app does not wait for the deploy of the first one, nor for one that
// fails: it is on a stopped primary.
func TestPromoteMovesTheOtherAppsWhenOneDoesNotMove(t *testing.T) {
	r := newProcRig(t, "", false)
	r.ctl.addApp("blog", map[string]string{"DATABASE_URL": r.url})
	r.ctl.resources[0].Apps = []string{"shop", "blog"}
	ctl := &slowCtl{flakyCtl: r.flaky, slow: true}
	r.h.client = ctl
	r.promote()
	ctl.slow, ctl.app = false, "shop"
	code, body := r.promote()
	if code == 200 || !strings.Contains(body, "shop") || strings.Contains(body, "blog") {
		t.Errorf("promote %d %.300s", code, body)
	}
	if env := r.env(t, "blog"); env["DATABASE_URL"] == r.url {
		t.Error("the other app stays on the stopped primary")
	}
}
