package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/randy-girard/flynn-plugin-postgres"
	"github.com/randy-girard/flynn-plugin-postgres/internal/fakerecords"
	controller "github.com/randy-girard/flynn/controller/client"
	ct "github.com/randy-girard/flynn/controller/types"
	"github.com/randy-girard/flynn/pkg/dbruntime"
	"github.com/randy-girard/flynn/pkg/pluginkit"
	"github.com/randy-girard/flynn/pkg/pluginkit/pluginkittest"
)

// DATA-03: manual promote and unfollow must restart (re-role) the job, in
// order: check the follower is caught up, fence (auto-failover only),
// restart, verify writable, and only then record the new role.

// pgNode is one fake running postgres.
type pgNode struct {
	up         bool
	recovery   bool
	wal        int64 // pg_current_wal_lsn on a primary
	replay     int64 // pg_last_wal_replay_lsn on a standby
	received   int64 // pg_last_wal_receive_lsn, when that is more
	torn       bool  // received ends in a part of a record, which is never replayed
	fresh      bool  // it started without its primary: postgres knows no received position
	unreadable bool  // SQL fails (unreachable)
	// stuck keeps the node in recovery whatever role the release says.
	stuck bool
	// killed: the next stop of this primary is not a clean shutdown.
	killed bool
	// severed: this standby receives nothing more.
	severed bool
	// waits: this standby is connected, and its primary is on a timeline that began before what
	// it has replayed. It asks again and again, and gets nothing.
	waits bool
	// connects is how often it has connected to its primary, and starts how often it started.
	connects, starts int
	// full: the tenants use every connection.
	full bool
	// hung: it takes connections and answers nothing.
	hung bool
	// recovers: it runs, and says that it starts.
	recovers bool
	// unnamed: discoverd does not have the node. It still runs at its address.
	unnamed bool
	// system is the identifier of its data. initdb gives another one.
	system string
	// locks is its max_locks_per_transaction, 0 for the default of 64, and dataLocks what
	// its data has as a primary.
	locks, dataLocks int
	// unsaved: its data directory still names the timeline before the one that it follows.
	unsaved bool
	// timeline is the one that it writes or replays, 0 for the first, and history where it left
	// the ones before, as the file of postgres has it.
	timeline uint32
	history  string
}

func (n pgNode) on() uint32 { return max(n.timeline, 1) }

// shutdownWAL is what a primary writes while it shuts down.
const shutdownWAL = 100

// oldImage is an image from before the instance records.
const oldImage = "img-old"

type promoteRig struct {
	t     *testing.T
	h     *handler
	store *postgres.Store
	ctl   *promoteCtl
	mu    sync.Mutex
	nodes map[string]*pgNode // by app
	ops   []string
	// onRestart runs when a job starts on a release (scale > 0).
	onRestart func(app string, rel *ct.Release)
	records   *fakerecords.Records
	discoverd *pluginkittest.Discoverd
	// syncs, when it is there, is what the jobs do about synchronous replication.
	syncs *syncJobs
	// clock, when it is there, is that of the controller.
	clock func() time.Time
}

// connect gives h the locks and records of the cluster. addr is its API job.
func (r *promoteRig) connect(h *handler, addr string) {
	h.records = r.records
	h.sightings.Store = r.discoverd.Meta(failoverServiceName)
	h.sightings.Later = laterWAL
	h.sightings.Resolve = func(_ context.Context, host string) ([]string, error) {
		return []string{"ip-of-" + host}, nil
	}
	h.sightings.Dial = func(_ context.Context, _, addr string) (net.Conn, error) {
		if app, _ := r.at(postgres.ProbeURL("postgres://name/", addr)); app == "" || !r.node(app).up || r.node(app).unreadable {
			return nil, errors.New("no route to host")
		}
		c, _ := net.Pipe()
		return c, nil
	}
	h.locks = pluginkit.NewLocksWith(switchLocks, r.discoverd, addr, 200*time.Millisecond, time.Millisecond)
}

// otherProcess is the second API process: its own store and locks, and the same
// controller and discoverd.
func (r *promoteRig) otherProcess() *handler {
	h := newHandler(postgres.NewStore())
	h.client, h.imageID, h.availability, h.hostFits = r.h.client, r.h.imageID, r.h.availability, r.h.hostFits
	h.store.LoadMissing = func(ref string) *postgres.Instance { return loadLivePostgres(r.ctl, ref) }
	r.connect(h, "10.0.0.2:3000")
	return h
}

// start is what an instance does when its job starts, and stop when it ends
// (cmd/flynn-postgres/instance.go).
func (r *promoteRig) start(app string, rel *ct.Release) {
	node := r.node(app)
	service, role := rel.Processes[postgres.ProcessName].Service, rel.Env["FLYNN_POSTGRES_ROLE"]
	records := len(rel.ArtifactIDs) == 0 || rel.ArtifactIDs[0] != oldImage
	rec, _, _ := r.records.Get(service)
	r.mu.Lock()
	node.up = role != "deposed" && !(records && rec.IsClosed(rel.ID))
	if node.up && !node.stuck {
		if node.recovery && role != "follower" && records { // DATA-112
			node.history += fmt.Sprintf("%d\t%X/%X\tno recovery target specified\n", node.on(), node.replay>>32, uint32(node.replay))
			node.timeline = node.on() + 1
		}
		node.recovery = role == "follower"
		if !node.recovery && node.wal < node.replay {
			// A promoted standby writes from where it replayed.
			node.wal = node.replay
		}
	}
	if records { // apply_lock_limit in start.sh
		want, _ := strconv.Atoi(rel.Env[postgres.EnvMaxLocks])
		if node.locks = max(node.dataLocks, postgres.MaxLocks); role != "follower" {
			node.dataLocks = max(node.dataLocks, want)
			node.locks = node.dataLocks
		}
	}
	up, open := node.up, node.recovery == (role == "follower")
	r.mu.Unlock()
	if !up || !records {
		return
	}
	r.change(service, func(rec *postgres.InstanceRecord) {
		was := *rec
		*rec = postgres.InstanceRecord{Release: rel.ID, Role: role, Open: open, Closed: rec.Closed, NewTimeline: true}
		r.syncs.start(app, rel, was, rec)
	})
	if open {
		r.op("open %s", app)
	}
}

func (r *promoteRig) stop(app string, rel *ct.Release) {
	node := r.node(app)
	r.mu.Lock()
	clean := node.up && !node.recovery && !node.killed && (len(rel.ArtifactIDs) == 0 || rel.ArtifactIDs[0] != oldImage)
	node.up = false
	end, system, timeline := node.wal, "id"+node.system, uint32(node.on())
	if clean {
		node.wal += shutdownWAL
		for _, n := range r.nodes {
			if n.up && n.recovery && !n.severed && n.replay < node.wal {
				n.replay = node.wal
			}
		}
	}
	r.mu.Unlock()
	if clean {
		r.change(rel.Processes[postgres.ProcessName].Service, func(rec *postgres.InstanceRecord) {
			rec.Stopped, rec.WAL, rec.System, rec.Timeline = true, end, system, timeline
		})
	}
}

func (r *promoteRig) change(service string, change func(*postgres.InstanceRecord)) {
	_, _ = postgres.UpdateInstanceRecord(r.records, service, 0, func(rec *postgres.InstanceRecord) error { change(rec); return nil })
}

// made is when the controller makes a release: its own clock, which is that of the test when
// it has one.
func (r *promoteRig) made() *time.Time {
	now := time.Now()
	if r.clock != nil {
		now = r.clock()
	}
	return &now
}

func (r *promoteRig) op(format string, args ...any) {
	r.mu.Lock()
	r.ops = append(r.ops, fmt.Sprintf(format, args...))
	r.mu.Unlock()
}

func (r *promoteRig) node(app string) *pgNode {
	r.mu.Lock()
	defer r.mu.Unlock()
	n := r.nodes[app]
	if n == nil {
		n = &pgNode{up: true}
		r.nodes[app] = n
	}
	return n
}

// at is the app that a connection to connURL reaches, or "". The address of a
// server is "ip-of-" and its host name.
func (r *promoteRig) at(connURL string) (app string, byName bool) {
	u, err := url.Parse(connURL)
	if err != nil {
		return "", false
	}
	host, byAddr := strings.CutPrefix(u.Query().Get("hostaddr"), "ip-of-")
	if !byAddr {
		host = u.Hostname()
	}
	return r.ctl.serving(strings.TrimSuffix(strings.TrimPrefix(host, "leader."), ".discoverd")), !byAddr
}

// answersFollowers lets the nodes answer connections for replication (askIdentity) too.
func (r *promoteRig) answersFollowers() {
	ask, history := askIdentity, askHistory
	r.t.Cleanup(func() { askIdentity, askHistory = ask, history })
	askHistory = func(connURL string, timeline uint32) (string, error) {
		app, _ := r.at(connURL)
		n := r.look(app)
		if app == "" || !n.up || n.unreadable || timeline != n.on() || n.history == "" {
			return "", errors.New("no such file")
		}
		return fmt.Sprintf("%08X.history|%s", timeline, n.history), nil
	}
	askIdentity = func(connURL string) (string, error) {
		app, byName := r.at(connURL)
		if app == "" || byName && r.look(app).unnamed {
			return "", errors.New("no such host")
		}
		switch n := r.look(app); {
		case !n.up || n.unreadable:
			return "", errors.New("connection refused")
		case n.hung:
			return "", os.ErrDeadlineExceeded
		case n.recovers:
			return "", errors.New("FATAL:  the database system is starting up")
		case n.recovery:
			return fmt.Sprintf("id%s|%d|%X/%X|\non\n", n.system, n.on(), n.replay>>32, uint32(n.replay)), nil
		default:
			return fmt.Sprintf("id%s|%d|%X/%X|\noff\n", n.system, n.on(), n.wal>>32, uint32(n.wal)), nil
		}
	}
}

// receives is whether the standby app has a connection to its primary.
func (r *promoteRig) receives(app string) bool {
	rel, err := r.ctl.GetAppRelease(app)
	if err != nil || r.look(app).severed {
		return false
	}
	primary := r.ctl.serving(rel.Env["FLYNN_POSTGRES_LEADER"])
	return primary != "" && r.look(primary).up
}

// look is a copy of the node app, and set changes it, while other goroutines use it.
func (r *promoteRig) look(app string) pgNode {
	n := r.node(app)
	r.mu.Lock()
	defer r.mu.Unlock()
	return *n
}

func (r *promoteRig) set(app string, change func(*pgNode)) {
	n := r.node(app)
	r.mu.Lock()
	defer r.mu.Unlock()
	change(n)
}

func (r *promoteRig) opsWith(prefix string) []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []string
	for _, o := range r.ops {
		if strings.HasPrefix(o, prefix) {
			out = append(out, o)
		}
	}
	return out
}

func (r *promoteRig) index(op string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	for i, o := range r.ops {
		if strings.HasPrefix(o, op) {
			return i
		}
	}
	return -1
}

// promoteCtl is the controller: apps, releases, formations and jobs. The maps
// have the first name of the app as key; its ID is id-<key>.
type promoteCtl struct {
	deployments    []*ct.Deployment
	deploymentsErr error
	controller.Client
	rig      *promoteRig
	mu       sync.Mutex
	apps     map[string]*ct.App
	releases map[string]*ct.Release
	current  map[string]string
	scale    map[string]map[string]int // app -> release -> count
	n        int
	// failRelease makes CreateRelease fail for these apps.
	failRelease map[string]error
	// listApps makes AppList return the rig's apps (with release IDs).
	listApps bool
	// resources are the controller resource rows (tenant attachments).
	resources []*ct.Resource
	// failDeploy makes DeployAppRelease fail for these apps.
	failDeploy map[string]error
	// failScale is the answer of the next scale to 0, which did its work.
	failScale map[string]error
	// failUpdate is asked before each update of an app.
	failUpdate func(app *ct.App) error
	// failPut, failGetRelease and failList make PutResource, GetAppRelease
	// and AppList fail.
	failPut, failGetRelease, failList error
	// slowDelete leaves a deleted app in the list, as the controller does
	// until its background job has run.
	slowDelete bool
	// onCreateApp and onDeleteApp run before an app is created or deleted.
	onCreateApp func(*ct.App)
	onDeleteApp func(string)
	// onDeploy runs during a deploy.
	onDeploy     func(string)
	releaseReads atomic.Int64
}

func (c *promoteCtl) ListDBRuntimes() (*dbruntime.Catalog, error) { return &dbruntime.Catalog{}, nil }

func (c *promoteCtl) CreateApp(app *ct.App) error {
	if c.onCreateApp != nil {
		c.onCreateApp(app)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	app.ID = "id-" + app.Name
	c.apps[app.Name] = copyApp(app)
	return nil
}

func (c *promoteCtl) addApp(name string, env map[string]string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.n++
	app := &ct.App{ID: "id-" + name, Name: name, Meta: metaOf(name)}
	rel := &ct.Release{ID: "rel-" + name + "-" + strconv.Itoa(c.n), AppID: name, Env: env, Processes: map[string]ct.ProcessType{postgres.ProcessName: {Service: name}}, CreatedAt: c.rig.made()}
	c.apps[name] = app
	c.releases[rel.ID] = rel
	c.current[name] = rel.ID
	c.scale[name] = map[string]int{rel.ID: 1}
	if postgres.IsolatedInstanceApp(name) {
		c.rig.node(name)
		c.rig.change(name, func(rec *postgres.InstanceRecord) {
			was := *rec
			*rec = postgres.InstanceRecord{Release: rel.ID, Role: env["FLYNN_POSTGRES_ROLE"], Open: true, NewTimeline: true}
			c.rig.syncs.start(name, rel, was, rec)
		})
	}
}

// key finds an app by its ID or its current name.
func (c *promoteCtl) key(ref string) string {
	for key, a := range c.apps {
		if a.ID == ref || a.Name == ref {
			return key
		}
	}
	return ref
}

func (c *promoteCtl) DeploymentList(string) ([]*ct.Deployment, error) {
	return c.deployments, c.deploymentsErr
}

// serving is the key of the app whose job registers as service name.
func (c *promoteCtl) serving(name string) string {
	c.mu.Lock()
	defer c.mu.Unlock()
	var found []string
	for app, rels := range c.scale {
		for rel, n := range rels {
			if n > 0 && c.releases[rel].Processes[postgres.ProcessName].Service == name {
				found = append(found, app)
			}
		}
	}
	if len(found) > 1 {
		c.rig.t.Errorf("%v all serve as %s", found, name)
	}
	if len(found) == 1 {
		return found[0]
	}
	return ""
}

func copyApp(a *ct.App) *ct.App {
	cp := *a
	cp.Meta = cloneEnv(a.Meta)
	return &cp
}

func (c *promoteCtl) GetApp(ref string) (*ct.App, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if a := c.apps[c.key(ref)]; a != nil {
		app := copyApp(a)
		app.ReleaseID = c.current[c.key(ref)]
		return app, nil
	}
	return nil, controller.ErrNotFound
}

func (c *promoteCtl) UpdateApp(app *ct.App) error {
	if c.failUpdate != nil {
		if err := c.failUpdate(app); err != nil {
			return err
		}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, a := range c.apps {
		if a.ID != app.ID && a.Name == app.Name {
			return errors.New("name taken")
		}
	}
	c.apps[c.key(app.ID)] = copyApp(app)
	return nil
}

func (c *promoteCtl) UpdateAppMeta(app *ct.App) error {
	if c.failUpdate != nil {
		if err := c.failUpdate(app); err != nil {
			return err
		}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	a := c.apps[c.key(app.ID)]
	if a == nil {
		return controller.ErrNotFound
	}
	a.Meta = cloneEnv(app.Meta)
	return nil
}

func (c *promoteCtl) GetFormation(app, rel string) (*ct.Formation, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if n, ok := c.scale[c.key(app)][rel]; ok {
		return &ct.Formation{Processes: map[string]int{postgres.ProcessName: n}}, nil
	}
	return nil, controller.ErrNotFound
}

func (c *promoteCtl) FormationList(app string) (out []*ct.Formation, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for rel, n := range c.scale[c.key(app)] {
		out = append(out, &ct.Formation{ReleaseID: rel, Processes: map[string]int{postgres.ProcessName: n}})
	}
	return out, nil
}

func (c *promoteCtl) GetAppRelease(app string) (*ct.Release, error) {
	c.releaseReads.Add(1)
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.failGetRelease != nil {
		return nil, c.failGetRelease
	}
	id := c.current[c.key(app)]
	if id == "" {
		return nil, controller.ErrNotFound
	}
	rel := *c.releases[id]
	env := map[string]string{}
	for k, v := range rel.Env {
		env[k] = v
	}
	rel.Env = env
	return &rel, nil
}

func (c *promoteCtl) CreateRelease(app string, rel *ct.Release) error {
	c.mu.Lock()
	app = c.key(app)
	if err := c.failRelease[app]; err != nil {
		c.mu.Unlock()
		return err
	}
	c.n++
	if rel.ID == "" { // The controller keeps one that is given.
		rel.ID = "rel-" + app + "-" + strconv.Itoa(c.n)
	}
	rel.AppID = app
	rel.CreatedAt = c.rig.made()
	cp := *rel
	c.releases[rel.ID] = &cp
	c.mu.Unlock()
	c.rig.op("release %s role=%s alias=%s", app, rel.Env["FLYNN_POSTGRES_ROLE"], rel.Env[postgres.EnvServiceAlias])
	return nil
}

// AppReleaseList is the releases that were made for the app, the newest first.
func (c *promoteCtl) AppReleaseList(app string) (out []*ct.Release, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	app = c.key(app)
	for _, rel := range c.releases {
		if rel.AppID == app {
			cp := *rel
			cp.Env = cloneEnv(rel.Env)
			out = append(out, &cp)
		}
	}
	slices.SortFunc(out, func(a, b *ct.Release) int { return b.CreatedAt.Compare(*a.CreatedAt) })
	return out, nil
}

func (c *promoteCtl) SetAppRelease(app, id string) error {
	c.mu.Lock()
	c.current[c.key(app)] = id
	c.mu.Unlock()
	return nil
}

func (c *promoteCtl) ScaleAppRelease(app, id string, opts ct.ScaleOptions) error {
	n := opts.Processes[postgres.ProcessName]
	c.mu.Lock()
	app = c.key(app)
	if c.scale[app] == nil {
		c.scale[app] = map[string]int{}
	}
	was := c.scale[app][id]
	c.scale[app][id] = n
	rel := c.releases[id]
	err := c.failScale[app]
	if n == 0 {
		delete(c.failScale, app)
	} else {
		err = nil
	}
	c.mu.Unlock()
	c.rig.op("scale %s %s=%d", app, id, n)
	if n == 0 && was > 0 {
		c.rig.stop(app, rel)
	} else if n > 0 && was == 0 {
		c.rig.start(app, rel)
	}
	if err != nil {
		return err
	}
	if n > 0 && c.rig.onRestart != nil && rel != nil {
		c.rig.onRestart(app, rel)
	}
	return nil
}

func (c *promoteCtl) JobList(app string) ([]*ct.Job, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []*ct.Job
	for id, n := range c.scale[c.key(app)] {
		if n > 0 {
			out = append(out, &ct.Job{ReleaseID: id, State: ct.JobStateUp})
		}
	}
	return out, nil
}

func (c *promoteCtl) AppResourceList(app string) ([]*ct.Resource, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []*ct.Resource
	for _, r := range c.resources {
		for _, a := range r.Apps {
			if a == app {
				cp := *r
				cp.Env = cloneEnv(r.Env)
				out = append(out, &cp)
				break
			}
		}
	}
	return out, nil
}
func (c *promoteCtl) ResourceListAll() ([]*ct.Resource, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]*ct.Resource, 0, len(c.resources))
	for _, r := range c.resources {
		cp := *r
		cp.Env = cloneEnv(r.Env)
		out = append(out, &cp)
	}
	return out, nil
}
func (c *promoteCtl) ResourceList(string) ([]*ct.Resource, error) { return c.ResourceListAll() }
func (c *promoteCtl) DeleteApp(ref string) (*ct.AppDeletion, error) {
	if c.onDeleteApp != nil {
		c.onDeleteApp(ref)
	}
	c.mu.Lock()
	id := c.key(ref)
	app := c.apps[id]
	if app != nil {
		if !c.slowDelete {
			delete(c.apps, id)
			delete(c.current, id)
		}
		delete(c.scale, id)
	}
	c.mu.Unlock()
	if app == nil {
		return nil, controller.ErrNotFound
	}
	c.rig.op("delete %s", app.Name)
	return nil, nil
}
func (c *promoteCtl) PutResource(r *ct.Resource) error {
	c.mu.Lock()
	if err := c.failPut; err != nil {
		c.mu.Unlock()
		return err
	}
	for i, have := range c.resources {
		if have.ID == r.ID {
			cp := *r
			cp.Env = cloneEnv(r.Env)
			c.resources[i] = &cp
		}
	}
	c.mu.Unlock()
	c.rig.op("put resource %s", r.ID)
	return nil
}
func (c *promoteCtl) GetRelease(id string) (*ct.Release, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if rel := c.releases[id]; rel != nil {
		cp := *rel
		return &cp, nil
	}
	return nil, controller.ErrNotFound
}
func (c *promoteCtl) DeployAppRelease(app, id string, _ <-chan struct{}) error {
	c.mu.Lock()
	app = c.key(app)
	err := c.failDeploy[app]
	if err == nil {
		c.current[app] = id
	}
	c.mu.Unlock()
	if err != nil {
		c.rig.op("deploy %s failed", app)
		return err
	}
	c.rig.op("deploy %s", app)
	if c.onDeploy != nil {
		c.onDeploy(app)
	}
	return nil
}
func (c *promoteCtl) resource(id string) *ct.Resource {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, r := range c.resources {
		if r.ID == id {
			cp := *r
			cp.Env = cloneEnv(r.Env)
			return &cp
		}
	}
	return nil
}
func (c *promoteCtl) AppList() ([]*ct.App, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.failList != nil {
		return nil, c.failList
	}
	if !c.listApps {
		return nil, nil
	}
	var out []*ct.App
	for id, a := range c.apps {
		cp := copyApp(a)
		cp.ReleaseID = c.current[id]
		out = append(out, cp)
	}
	return out, nil
}
func (c *promoteCtl) GetProvider(string) (*ct.Provider, error) { return nil, controller.ErrNotFound }

func (c *promoteCtl) runningRelease(app string) string {
	c.mu.Lock()
	defer c.mu.Unlock()
	for id, n := range c.scale[c.key(app)] {
		if n > 0 {
			return id
		}
	}
	return ""
}

func (c *promoteCtl) currentRelease(t *testing.T, app string) *ct.Release {
	t.Helper()
	rel, err := c.GetAppRelease(app)
	if err != nil {
		t.Fatal(err)
	}
	return rel
}

func appFromURL(raw string) string {
	u, err := url.Parse(raw)
	if err != nil {
		return ""
	}
	host := strings.TrimSuffix(strings.TrimPrefix(u.Hostname(), "leader."), ".discoverd")
	return host
}

// newPromoteRig is a live handler with a leader and one follower, both
// running, follower caught up.
func newPromoteRig(t *testing.T, autoFailover bool) (*promoteRig, *postgres.Instance, *postgres.Instance) {
	t.Helper()
	s := postgres.NewStore()
	leader, _, err := s.Provision(postgres.ProvisionRequest{App: "shop-a", Tenant: "shop-a"})
	if err != nil {
		t.Fatal(err)
	}
	fol, _, err := s.Provision(postgres.ProvisionRequest{App: "shop-a", Follow: leader.App, AutoFailover: autoFailover})
	if err != nil {
		t.Fatal(err)
	}
	rig := &promoteRig{t: t, store: s, nodes: map[string]*pgNode{}, records: &fakerecords.Records{}, discoverd: &pluginkittest.Discoverd{}}
	ctl := &promoteCtl{rig: rig, apps: map[string]*ct.App{}, releases: map[string]*ct.Release{}, current: map[string]string{}, scale: map[string]map[string]int{}}
	rig.ctl = ctl
	ctl.addApp(leader.App, map[string]string{"FLYNN_POSTGRES": leader.App, "FLYNN_POSTGRES_ROLE": "primary"})
	folEnv := map[string]string{"FLYNN_POSTGRES": fol.App, "FLYNN_POSTGRES_ROLE": "follower", "FLYNN_POSTGRES_LEADER": leader.App, "FLYNN_POSTGRES_PRIMARY_URL": leader.ReplicationURL()}
	if autoFailover {
		folEnv[postgres.EnvAutoFailover] = "true"
	}
	ctl.addApp(fol.App, folEnv)
	*rig.node(leader.App) = pgNode{up: true, wal: 5000}
	*rig.node(fol.App) = pgNode{up: true, recovery: true, replay: 5000}

	h := newHandler(s)
	h.client = ctl
	h.imageID = "00000000-0000-0000-0000-0000000000aa"
	h.availability = func() (string, error) { return postgres.AvailabilityManual, nil }
	h.hostFits = func() ([]postgres.HostFit, error) { return nil, nil }
	rig.h = h
	rig.connect(h, "10.0.0.1:3000")

	events := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusAccepted) }))
	t.Cleanup(events.Close)
	t.Setenv("DASHBOARD_EVENTS_URL", events.URL)
	origLog := writeResourceLog
	t.Cleanup(func() { writeResourceLog = origLog })
	writeResourceLog = func(*handler, string, string) {}
	readerDrops.Wait() // of the rig before, in a test that has more than one
	origSQL, origWait := runSQL, waitInstanceReady
	origCatch, origVerify, origPoll := manualCatchupTimeout, manualVerifyTimeout, manualPoll
	origStop, origRecord, origBack := stopRecordWait, recordTimeout, settleBackWait
	origLost, origRead, origOthers := lostDataWait, upgradeReadWait, othersWait
	t.Cleanup(func() {
		readerDrops.Wait()
		runSQL, waitInstanceReady = origSQL, origWait
		manualCatchupTimeout, manualVerifyTimeout, manualPoll = origCatch, origVerify, origPoll
		stopRecordWait, recordTimeout, settleBackWait = origStop, origRecord, origBack
		lostDataWait, upgradeReadWait, othersWait = origLost, origRead, origOthers
	})
	manualCatchupTimeout = 150 * time.Millisecond
	manualVerifyTimeout = 150 * time.Millisecond
	manualPoll = 10 * time.Millisecond
	stopRecordWait, recordTimeout, settleBackWait = 50*time.Millisecond, 50*time.Millisecond, 50*time.Millisecond
	lostDataWait, upgradeReadWait, othersWait = 50*time.Millisecond, 20*time.Millisecond, 100*time.Millisecond
	waitInstanceReady = func(string, time.Duration) error { return nil }
	runSQL = func(connURL, query string) (string, error) {
		app, byName := rig.at(connURL)
		if app == "" || byName && rig.node(app).unnamed {
			return "", errors.New("no such host")
		}
		n, receives := rig.node(app), (query == sqlReceivers || query == sqlFollower || query == sqlReceiveReplay) && rig.receives(app)
		rig.mu.Lock()
		defer rig.mu.Unlock()
		if !n.up || n.unreadable {
			return "", errors.New("connection refused")
		}
		if n.hung {
			return "", os.ErrDeadlineExceeded
		}
		if n.full {
			return "", errors.New("FATAL: too many connections for role")
		}
		if n.recovers {
			return "", errors.New("FATAL:  the database system is starting up")
		}
		switch query {
		case sqlWalBytes:
			rig.ops = append(rig.ops, "sql "+app+" wal")
			if n.recovery {
				return "", errors.New("recovery is in progress")
			}
			return strconv.FormatInt(n.wal, 10), nil
		case sqlReplayBytes:
			rig.ops = append(rig.ops, "sql "+app+" replay")
			if n.recovery {
				return "1|" + strconv.FormatInt(n.replay, 10), nil
			}
			return "0|" + strconv.FormatInt(n.replay, 10), nil
		case sqlFollower:
			recovery, receiver := 0, 0
			if n.recovery {
				recovery = 1
			}
			if receives {
				receiver = 71 + n.connects
			}
			waits := 0
			if receives && n.waits {
				waits = 1
			}
			return fmt.Sprintf("%d|%d|%d|%d", recovery, receiver, waits, n.replay), nil
		case sqlDataOf:
			replayed, written, recovery := n.replay, n.wal, 0
			if n.recovery {
				written, recovery = 0, 1
			}
			return fmt.Sprintf("id%s|%d|%d|%d|%d", n.system, recovery, replayed, written, 1000+n.starts), nil
		case postgres.TimelinesSQL:
			if n.unsaved {
				return "1|00000002", nil
			}
			return "2|00000002", nil
		case sqlMaxLocks:
			return strconv.Itoa(max(n.locks, 64)), nil
		case sqlReceivers:
			if receives {
				return "1", nil
			}
			return "0", nil
		case sqlReceiveReplay:
			rig.ops = append(rig.ops, "sql "+app+" receive")
			waits := 0
			if (n.torn || n.received <= n.replay) && !receives {
				waits = 1
			}
			if n.fresh {
				return fmt.Sprintf("0|%d|%d", n.replay, waits), nil
			}
			return fmt.Sprintf("%d|%d|%d", max(n.received, n.replay), n.replay, waits), nil
		case sqlWriteProbe:
			rig.ops = append(rig.ops, "sql "+app+" probe")
			if n.recovery {
				return "", errors.New("ERROR: cannot execute CREATE TABLE in a read-only transaction")
			}
			return "", nil
		}
		rig.ops = append(rig.ops, "sql "+app+" other")
		return "", nil
	}
	return rig, leader, fol
}

func (r *promoteRig) post(path, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	r.h.ServeHTTP(rec, req)
	return rec
}

func TestManualPromoteBouncesFollowerJob(t *testing.T) {
	rig, leader, fol := newPromoteRig(t, false)
	// The store must still say follower while the job restarts: the new
	// role is recorded only after the job is verified writable.
	rig.onRestart = func(app string, rel *ct.Release) {
		if app != fol.App || rel.Env["FLYNN_POSTGRES_ROLE"] != "primary" {
			return
		}
		if got, _ := rig.store.Get(fol.ID); got.Role != postgres.RoleFollower {
			t.Errorf("store role %s before the promoted job was verified", got.Role)
		}
	}
	before := rig.ctl.runningRelease(fol.App)
	rec := rig.post("/databases/"+fol.ID+"/promote", "{}")
	if rec.Code != 200 {
		t.Fatalf("promote %d %s", rec.Code, rec.Body.String())
	}
	after := rig.ctl.runningRelease(fol.App)
	if after == "" || after == before {
		t.Fatalf("follower job was not restarted: running %q before, %q after; ops %v", before, after, rig.ops)
	}
	if rel := rig.ctl.currentRelease(t, fol.App); rel.Env["FLYNN_POSTGRES_ROLE"] != "primary" || rel.Env["FLYNN_POSTGRES_PRIMARY_URL"] != "" {
		t.Fatalf("follower release env %v", rel.Env)
	}
	// Order: caught-up check, restart, write probe.
	caught := rig.index("sql " + fol.App + " replay")
	stop := rig.index("scale " + fol.App + " " + before + "=0")
	probe := rig.index("open " + fol.App)
	if caught < 0 || stop < 0 || probe < 0 || !(caught < stop && stop < probe) {
		t.Fatalf("want replay check < stop old job < write probe; ops %v", rig.ops)
	}
	// NEW-51: a switchover stops the old primary before the restart.
	if fence := rig.index("scale " + leader.App); fence < 0 || fence > stop {
		t.Fatalf("a plain follower's promote must stop the primary first; ops %v", rig.ops)
	}
	got, _ := rig.store.Get(fol.ID)
	if got.Role != postgres.RolePrimary {
		t.Fatalf("role %s", got.Role)
	}
	if rig.node(fol.App).recovery {
		t.Fatal("promoted node still in recovery")
	}
}

func TestManualPromoteRefusesLaggingFollower(t *testing.T) {
	rig, leader, fol := newPromoteRig(t, true)
	rig.node(fol.App).replay = 1000 // 4000 bytes behind, never catches up
	before := rig.ctl.runningRelease(fol.App)
	rec := rig.post("/databases/"+fol.ID+"/promote", "{}")
	if rec.Code == 200 {
		t.Fatalf("promoted a lagging follower: %s", rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "behind") {
		t.Fatalf("error does not say the follower is behind: %s", rec.Body.String())
	}
	if got := rig.opsWith("scale "); len(got) != 0 {
		t.Fatalf("refused promote scaled jobs: %v", got)
	}
	if got := rig.opsWith("release "); len(got) != 0 {
		t.Fatalf("refused promote wrote releases: %v", got)
	}
	if rig.ctl.runningRelease(fol.App) != before || !rig.node(leader.App).up {
		t.Fatal("refused promote changed a running job")
	}
	if got, _ := rig.store.Get(fol.ID); got.Role != postgres.RoleFollower {
		t.Fatalf("follower role %s", got.Role)
	}
	if got, _ := rig.store.Get(leader.ID); got.Role != postgres.RolePrimary {
		t.Fatalf("leader role %s", got.Role)
	}
}

func TestManualPromoteRefusesUnreachablePrimaryUnlessForced(t *testing.T) {
	rig, _, fol := newPromoteRig(t, false)
	rig.node(rig.mustLeaderApp(fol)).unreadable = true
	rec := rig.post("/databases/"+fol.ID+"/promote", "{}")
	if rec.Code == 200 || !strings.Contains(rec.Body.String(), "--force") {
		t.Fatalf("unforced promote with an unreachable primary: %d %s", rec.Code, rec.Body.String())
	}
	if got := rig.opsWith("scale "); len(got) != 0 {
		t.Fatalf("refused promote scaled jobs: %v", got)
	}
	rec = rig.post("/databases/"+fol.ID+"/promote", `{"force":true}`)
	if rec.Code != 200 {
		t.Fatalf("forced promote %d %s", rec.Code, rec.Body.String())
	}
	if got, _ := rig.store.Get(fol.ID); got.Role != postgres.RolePrimary {
		t.Fatalf("role %s", got.Role)
	}
}

// mustFollowAgain: fol started as a primary, so it has WAL of its own and must
// copy its primary again.
func (r *promoteRig) mustFollowAgain(fol *postgres.Instance) {
	r.t.Helper()
	cur := r.ctl.currentRelease(r.t, fol.App)
	if cur.Env["FLYNN_POSTGRES_ROLE"] != "follower" || cur.Env["FLYNN_POSTGRES_PRIMARY_URL"] == "" || cur.Env[envReseed] == "" || r.ctl.runningRelease(fol.App) != cur.ID {
		r.t.Fatalf("follower release %s %v, running %s", cur.ID, cur.Env, r.ctl.runningRelease(fol.App))
	}
}

func (r *promoteRig) mustLeaderApp(fol *postgres.Instance) string {
	l, err := r.store.Get(fol.LeaderID)
	if err != nil {
		r.t.Fatal(err)
	}
	return l.App
}

func TestManualPromoteOfAutoFailoverKeepsServiceAlias(t *testing.T) {
	rig, leader, fol := newPromoteRig(t, true)
	rec := rig.post("/databases/"+fol.ID+"/promote", "{}")
	if rec.Code != 200 {
		t.Fatalf("promote %d %s", rec.Code, rec.Body.String())
	}
	// The old primary is stopped before the follower restarts writable.
	fence := rig.index("scale " + leader.App)
	restart := rig.index("release " + fol.App + " role=primary")
	if fence < 0 || restart < 0 || fence > restart {
		t.Fatalf("want leader fenced before the follower restarts as primary; ops %v", rig.ops)
	}
	if rig.node(leader.App).up {
		t.Fatal("old primary still running")
	}
	rel := rig.ctl.currentRelease(t, fol.App)
	if rel.Env[postgres.EnvServiceAlias] != leader.App || rel.Env["FLYNN_POSTGRES_ROLE"] != "primary" {
		t.Fatalf("promoted release env %v, want alias %s", rel.Env, leader.App)
	}
	if lrel := rig.ctl.currentRelease(t, leader.App); lrel.Env["FLYNN_POSTGRES_ROLE"] != "deposed" {
		t.Fatalf("old primary release role %s, want deposed", lrel.Env["FLYNN_POSTGRES_ROLE"])
	}
	got, _ := rig.store.Get(fol.ID)
	if got.Role != postgres.RolePrimary || got.ServiceAlias != leader.App {
		t.Fatalf("promoted %s alias %q", got.Role, got.ServiceAlias)
	}
	if rig.node(fol.App).recovery {
		t.Fatal("promoted node still in recovery")
	}
}

func TestManualPromoteRollsBackWhenPromotedJobStaysReadOnly(t *testing.T) {
	rig, leader, fol := newPromoteRig(t, true)
	rig.node(fol.App).stuck = true
	prevLeader := rig.ctl.currentRelease(t, leader.App).ID
	rec := rig.post("/databases/"+fol.ID+"/promote", "{}")
	if rec.Code == 200 {
		t.Fatalf("promote succeeded with a read-only job: %s", rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "rolled back") {
		t.Fatalf("error does not say it rolled back: %s", rec.Body.String())
	}
	rig.mustFollowAgain(fol)
	if cur := rig.ctl.currentRelease(t, leader.App).ID; cur != prevLeader || rig.ctl.runningRelease(leader.App) != prevLeader || !rig.node(leader.App).up {
		t.Fatalf("old primary not restored: release %s running %s up %v", cur, rig.ctl.runningRelease(leader.App), rig.node(leader.App).up)
	}
	if got, _ := rig.store.Get(fol.ID); got.Role != postgres.RoleFollower {
		t.Fatalf("follower role %s", got.Role)
	}
	if got, _ := rig.store.Get(leader.ID); got.Role != postgres.RolePrimary {
		t.Fatalf("leader role %s", got.Role)
	}
}

func TestManualPromoteRetryAfterSuccessIsANoOp(t *testing.T) {
	rig, _, fol := newPromoteRig(t, false)
	if rec := rig.post("/databases/"+fol.ID+"/promote", "{}"); rec.Code != 200 {
		t.Fatalf("promote %d %s", rec.Code, rec.Body.String())
	}
	n := len(rig.opsWith("scale "))
	if rec := rig.post("/databases/"+fol.ID+"/promote", "{}"); rec.Code != 200 {
		t.Fatalf("retry %d %s", rec.Code, rec.Body.String())
	}
	if got := len(rig.opsWith("scale ")); got != n {
		t.Fatalf("retry restarted jobs again: %v", rig.ops)
	}
}

func TestUnfollowBouncesJob(t *testing.T) {
	rig, leader, fol := newPromoteRig(t, false)
	rig.onRestart = func(app string, rel *ct.Release) {
		if app == fol.App && rel.Env["FLYNN_POSTGRES_ROLE"] == "primary" {
			if got, _ := rig.store.Get(fol.ID); got.Role != postgres.RoleFollower {
				t.Errorf("store role %s before the job was verified", got.Role)
			}
		}
	}
	before := rig.ctl.runningRelease(fol.App)
	rec := rig.post("/databases/"+fol.ID+"/unfollow", "{}")
	if rec.Code != 200 {
		t.Fatalf("unfollow %d %s", rec.Code, rec.Body.String())
	}
	if after := rig.ctl.runningRelease(fol.App); after == "" || after == before {
		t.Fatalf("job not restarted: %q -> %q; ops %v", before, after, rig.ops)
	}
	rel := rig.ctl.currentRelease(t, fol.App)
	if rel.Env["FLYNN_POSTGRES_ROLE"] != "primary" || rel.Env["FLYNN_POSTGRES_PRIMARY_URL"] != "" || rel.Env["FLYNN_POSTGRES_LEADER"] != "" {
		t.Fatalf("unfollowed release still names the leader: %v", rel.Env)
	}
	if rig.index("open "+fol.App) < 0 {
		t.Fatalf("it never accepted a write: %v", rig.ops)
	}
	if got := rig.opsWith("scale " + leader.App); len(got) != 0 {
		t.Fatalf("unfollow touched the upstream: %v", got)
	}
	if got, _ := rig.store.Get(fol.ID); got.Role != postgres.RoleStandalone {
		t.Fatalf("role %s", got.Role)
	}
	if rig.node(fol.App).recovery {
		t.Fatal("unfollowed node still in recovery")
	}
}

func TestUnfollowRollsBackWhenJobStaysReadOnly(t *testing.T) {
	rig, _, fol := newPromoteRig(t, false)
	rig.node(fol.App).stuck = true
	rec := rig.post("/databases/"+fol.ID+"/unfollow", "{}")
	if rec.Code == 200 {
		t.Fatalf("unfollow succeeded with a read-only job: %s", rec.Body.String())
	}
	rig.mustFollowAgain(fol)
	if got, _ := rig.store.Get(fol.ID); got.Role != postgres.RoleFollower {
		t.Fatalf("role %s", got.Role)
	}
}

func TestDashPromoteAndUnfollowUseTheVerifiedPath(t *testing.T) {
	t.Setenv("DASHBOARD_SSO_OPTIONAL", "1")
	rig, _, fol := newPromoteRig(t, false)
	rig.node(fol.App).replay = 10 // lagging
	dash := func(action string) string {
		form := strings.NewReader("action=" + action + "&instance=" + fol.App)
		req := httptest.NewRequest(http.MethodPost, "/dashboard/replication", form)
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		req.Header.Set("X-Flynn-Dashboard-App", "shop-a")
		req.Header.Set("X-Flynn-Dashboard-Permissions", "app:resources:write")
		rec := httptest.NewRecorder()
		rig.h.ServeHTTP(rec, req)
		return rec.Body.String()
	}
	if body := dash("promote"); strings.Contains(body, "Follower promoted") {
		t.Fatalf("dashboard promoted a lagging follower: %s", body)
	}
	if got, _ := rig.store.Get(fol.ID); got.Role != postgres.RoleFollower {
		t.Fatalf("role %s", got.Role)
	}
	before := rig.ctl.runningRelease(fol.App)
	if body := dash("unfollow"); !strings.Contains(body, "Replication stopped") {
		t.Fatalf("dashboard unfollow: %s", body)
	}
	if after := rig.ctl.runningRelease(fol.App); after == before {
		t.Fatalf("dashboard unfollow did not restart the job: %v", rig.ops)
	}
}

func TestPromoteTaskSendsForceOnlyWhenAsked(t *testing.T) {
	var bodies []string
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		bodies = append(bodies, r.URL.Path+" "+string(raw))
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(ts.Close)
	t.Setenv("POSTGRES_PLUGIN_URL", ts.URL)
	if err := runPluginTask([]string{"promote", "postgresql-reef-55266"}); err != nil {
		t.Fatal(err)
	}
	if err := runPluginTask([]string{"promote", "postgresql-reef-55266", "--force"}); err != nil {
		t.Fatal(err)
	}
	if err := runPluginTask([]string{"unfollow", "postgresql-reef-55266", "--force"}); err == nil {
		t.Fatal("unfollow accepted --force")
	}
	want := []string{"/databases/postgresql-reef-55266/promote {}", `/databases/postgresql-reef-55266/promote {"force":true}`}
	if strings.Join(bodies, "\n") != strings.Join(want, "\n") {
		t.Fatalf("bodies %q, want %q", bodies, want)
	}
}

// The other API process still has the follower in its store after a
// promote or unfollow finished elsewhere. A retry there must not restart
// the job again; it records what the release and the server already say.
func TestPromoteAndUnfollowRetryOnStaleProcessDoNotRestart(t *testing.T) {
	for _, action := range []string{"promote", "unfollow"} {
		t.Run(action, func(t *testing.T) {
			rig, _, fol := newPromoteRig(t, false)
			// Done elsewhere: the release says primary and the job left recovery.
			rel := rig.ctl.currentRelease(t, fol.App)
			rel.Env["FLYNN_POSTGRES_ROLE"] = "primary"
			delete(rel.Env, "FLYNN_POSTGRES_PRIMARY_URL")
			delete(rel.Env, "FLYNN_POSTGRES_LEADER")
			if err := rig.ctl.CreateRelease(fol.App, rel); err != nil {
				t.Fatal(err)
			}
			_ = rig.ctl.SetAppRelease(fol.App, rel.ID)
			rig.node(fol.App).recovery = false
			rig.ops = nil
			rec := rig.post("/databases/"+fol.ID+"/"+action, "{}")
			if rec.Code != 200 {
				t.Fatalf("%s retry %d %s", action, rec.Code, rec.Body.String())
			}
			if got := rig.opsWith("scale "); len(got) != 0 {
				t.Fatalf("%s retry restarted jobs: %v", action, got)
			}
			got, _ := rig.store.Get(fol.ID)
			if got.Role == postgres.RoleFollower {
				t.Fatalf("store still says follower after %s retry", action)
			}
		})
	}
}

// A second promote or unfollow of the same instance on this process while
// the first is restarting it is refused, not run on top of it.
func TestPromoteRefusesWhileAnotherRunsOnTheSameInstance(t *testing.T) {
	rig, _, fol := newPromoteRig(t, false)
	release := make(chan struct{})
	entered := make(chan struct{})
	var once sync.Once
	rig.onRestart = func(string, *ct.Release) {
		once.Do(func() { close(entered); <-release })
	}
	done := make(chan int)
	go func() { done <- rig.post("/databases/"+fol.ID+"/promote", "{}").Code }()
	<-entered
	rec := rig.post("/databases/"+fol.ID+"/unfollow", "{}")
	close(release)
	if code := <-done; code != 200 {
		t.Fatalf("first promote %d", code)
	}
	if rec.Code == 200 || !strings.Contains(rec.Body.String(), "already running") {
		t.Fatalf("concurrent unfollow: %d %s", rec.Code, rec.Body.String())
	}
}
