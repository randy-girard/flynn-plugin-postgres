package main

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/randy-girard/flynn-plugin-postgres"
	ct "github.com/randy-girard/flynn/controller/types"
)

// dyingCtl answers no call after the first `left` writes, like the
// controller of a process that died there.
type dyingCtl struct {
	*promoteCtl
	left int
	dead bool
}

func (c *dyingCtl) write(f func() error) error {
	if c.left--; c.left < 0 {
		c.dead = true
	}
	if c.dead {
		return errCtl
	}
	return f()
}

func dyingRead[T any](c *dyingCtl, f func() (T, error)) (T, error) {
	var none T
	if c.dead {
		return none, errCtl
	}
	return f()
}

func (c *dyingCtl) CreateApp(app *ct.App) error {
	return c.write(func() error { return c.promoteCtl.CreateApp(app) })
}
func (c *dyingCtl) CreateRelease(app string, rel *ct.Release) error {
	return c.write(func() error { return c.promoteCtl.CreateRelease(app, rel) })
}
func (c *dyingCtl) SetAppRelease(app, id string) error {
	return c.write(func() error { return c.promoteCtl.SetAppRelease(app, id) })
}
func (c *dyingCtl) ScaleAppRelease(app, id string, o ct.ScaleOptions) error {
	return c.write(func() error { return c.promoteCtl.ScaleAppRelease(app, id, o) })
}
func (c *dyingCtl) PutResource(r *ct.Resource) error {
	return c.write(func() error { return c.promoteCtl.PutResource(r) })
}
func (c *dyingCtl) DeployAppRelease(app, id string, s <-chan struct{}) error {
	return c.write(func() error { return c.promoteCtl.DeployAppRelease(app, id, s) })
}
func (c *dyingCtl) GetApp(app string) (*ct.App, error) {
	return dyingRead(c, func() (*ct.App, error) { return c.promoteCtl.GetApp(app) })
}
func (c *dyingCtl) GetAppRelease(app string) (*ct.Release, error) {
	return dyingRead(c, func() (*ct.Release, error) { return c.promoteCtl.GetAppRelease(app) })
}
func (c *dyingCtl) JobList(app string) ([]*ct.Job, error) {
	return dyingRead(c, func() ([]*ct.Job, error) { return c.promoteCtl.JobList(app) })
}
func (c *dyingCtl) AppList() ([]*ct.App, error) { return dyingRead(c, c.promoteCtl.AppList) }
func (c *dyingCtl) ResourceListAll() ([]*ct.Resource, error) {
	return dyingRead(c, c.promoteCtl.ResourceListAll)
}
func (c *dyingCtl) FormationList(app string) ([]*ct.Formation, error) {
	return dyingRead(c, func() ([]*ct.Formation, error) { return c.promoteCtl.FormationList(app) })
}
func (c *dyingCtl) GetFormation(app, rel string) (*ct.Formation, error) {
	return dyingRead(c, func() (*ct.Formation, error) { return c.promoteCtl.GetFormation(app, rel) })
}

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

// The process of a promote dies after each of its writes in turn. Promote
// again finishes it, or says that it needs --force, which finishes it. It
// never answers 200 with an app on the stopped primary.
func TestPromoteAgainAfterItsProcessDiedAnywhere(t *testing.T) {
	for _, auto := range []bool{false, true} {
		for _, where := range []string{"same process", "after a restart", "other process"} {
			finished, forced := 0, 0
			for left, whole := 0, false; !whole; left++ {
				t.Run(fmt.Sprintf("auto-failover %v, %s, %d writes", auto, where, left), func(t *testing.T) {
					r := newProcRig(t, "", auto)
					sib := r.sibling(t)
					leader, fol, other := *r.leader, *r.fol, *sib
					ctl := &dyingCtl{promoteCtl: r.ctl, left: left}
					r.h.client = ctl
					code, body := r.promote()
					if whole = !ctl.dead; whole && code != 200 {
						t.Fatalf("promote %d %s", code, body)
					}
					r.h.client = r.flaky
					r.process(where, &leader, &fol, &other)

					before := fmt.Sprint(r.ctl.current, r.ctl.scale)
					if code, body = r.promote(); code != 200 {
						forced++
						if !strings.Contains(body, "--force") || r.appURL(t) != r.url || fmt.Sprint(r.ctl.current, r.ctl.scale) != before {
							t.Fatalf("refused with %s", body)
						}
						rec := r.post("/databases/"+r.fol.App+"/promote", `{"force":true}`)
						code, body = rec.Code, rec.Body.String()
					} else {
						finished++
					}
					old, promoted := r.node(r.leader.App), r.node(r.fol.App)
					if code != 200 || old.up || !promoted.up || promoted.recovery {
						t.Fatalf("promote %d %s; old primary up: %v, the promoted one %+v", code, body, old.up, promoted)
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
					// Its release can change without a restart: the replacement
					// replica is there.
					if cur, older := r.jobs(t, r.fol.App); cur+older != 1 {
						t.Errorf("the promoted one has %d jobs", cur+older)
					}
					replicas := 0
					for name := range r.ctl.releases {
						if env := r.ctl.releases[name].Env; env["FLYNN_POSTGRES_LEADER"] == r.fol.App && env["FLYNN_POSTGRES_ROLE"] == "follower" && env["FLYNN_POSTGRES"] != sib.App {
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
				})
				if left > 60 {
					t.Fatal("the promote never ends")
				}
			}
			if finished < 5 || forced < 3 {
				t.Errorf("auto-failover %v, %s: %d finished, %d forced", auto, where, finished, forced)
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
		for _, when := range []string{"old primary marked", "job starting", "job writable"} {
			t.Run(fmt.Sprintf("%s, auto-failover %v", when, auto), func(t *testing.T) {
				r := newProcRig(t, "", auto)
				two := newHandler(postgres.NewStore())
				two.client, two.imageID, two.hostFits, two.availability = r.flaky, r.h.imageID, r.h.hostFits, r.h.availability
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
				sql := runSQL
				runSQL = func(url, query string) (string, error) {
					if query != sqlWriteProbe {
						return sql(url, query)
					}
					if when == "job writable" && !asked {
						ask()
					}
					return "", errors.New("could not extend file: no space left on device")
				}
				switch when {
				case "old primary marked":
					r.h.client = &markHook{flakyCtl: r.flaky, app: r.leader.App, marked: ask}
				case "job starting":
					r.h.client = &startHook{flakyCtl: r.flaky, app: r.fol.App, up: ask}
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

// markHook runs marked after app got a new release.
type markHook struct {
	*flakyCtl
	app    string
	marked func()
}

func (c *markHook) SetAppRelease(app, id string) error {
	err := c.flakyCtl.SetAppRelease(app, id)
	if app == c.app && c.marked != nil {
		marked := c.marked
		c.marked = nil
		marked()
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
		c.running, c.app = id, app
		return errCtl
	}
	return c.flakyCtl.DeployAppRelease(app, id, s)
}
func (c *slowCtl) DeploymentList(app string) ([]*ct.Deployment, error) {
	if c.running == "" || c.app != "" && app != c.app {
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
