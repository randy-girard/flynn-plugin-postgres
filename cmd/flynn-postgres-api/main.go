package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/randy-girard/flynn/pkg/tenantbackup"
	"io"
	"net"
	"net/http"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/inconshreveable/log15"
	"github.com/julienschmidt/httprouter"
	"github.com/randy-girard/flynn-plugin-postgres"
	"github.com/randy-girard/flynn-plugin-postgres/internal/dashui"
	"github.com/randy-girard/flynn/controller/client"
	ct "github.com/randy-girard/flynn/controller/types"
	discoverd "github.com/randy-girard/flynn/discoverd/client"
	"github.com/randy-girard/flynn/pkg/httphelper"
	"github.com/randy-girard/flynn/pkg/pluginkit"
	"github.com/randy-girard/flynn/pkg/shutdown"
)

func main() {
	if len(os.Args) > 1 && os.Args[1] == "task" {
		if err := runPluginTask(os.Args[2:]); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		return
	}
	if err := unknownSubcommand(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	if dashui.DevEnabled() {
		runDashboardDev()
		return
	}
	log := log15.New("app", "postgres-api")
	store := postgres.NewStore()
	h := newHandler(store)
	h.log = log
	store.TenantOwns = func(leader *postgres.Instance, app string) bool {
		if leader == nil || leader.App == "" {
			return false
		}
		resources, err := h.appResources(app)
		if err != nil {
			return false
		}
		for _, r := range resources {
			if r != nil && r.Env != nil && strings.TrimSpace(r.Env["FLYNN_POSTGRES"]) == leader.App {
				return true
			}
		}
		return false
	}
	store.AccountOwns = func(leader *postgres.Instance, account string) bool {
		if leader == nil || h.client == nil {
			return false
		}
		lister, _ := h.client.(resourceLister)
		return accountOwnsLeader(lister, leader.App, account)
	}
	h.imageID = os.Getenv("POSTGRES_IMAGE_ID")
	if key := os.Getenv("CONTROLLER_KEY"); key != "" && h.imageID != "" {
		client, err := pluginkit.NewControllerClient("", key)
		if err != nil {
			shutdown.Fatal(err)
		}
		h.client = client
		h.useDiscoverd(postgres.NewDiscoverdClient())
		store.NameTaken = func(name string) bool {
			_, err := client.GetApp(name)
			return err == nil
		}
		store.LoadMissing = func(name string) *postgres.Instance {
			return loadLivePostgres(client, name)
		}
	}
	addr := ":3000"
	if port := os.Getenv("PORT"); port != "" {
		addr = ":" + port
	}
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		shutdown.Fatal(err)
	}
	log.Info("listening", "addr", addr, "provider", postgres.ProviderURL())
	h.autoStartClusterUpgrades()
	go h.metricsLoop()
	h.startFailoverWatch()
	if h.client != nil {
		h.backupScheduler().Start()
	}
	if err := http.Serve(ln, withRequestLog(h)); err != nil && !errors.Is(err, http.ErrServerClosed) {
		shutdown.Fatal(err)
	}
}

// withRequestLog logs requests, and gives the errors of one its req_id.
func withRequestLog(h http.Handler) http.Handler {
	return httphelper.ContextInjector("postgres-api", httphelper.NewRequestLogger(h))
}

type handler struct {
	store            *postgres.Store
	router           *httprouter.Router
	client           controller.Client
	imageID          string
	imageResolved    string
	imageResolve     sync.Once
	log              log15.Logger
	listResources    func(app string) ([]*ct.Resource, error)
	listAllResources func() ([]*ct.Resource, error)
	appDisplayName   func(string) string
	appReleaseEnv    func(string) map[string]string
	liveApps         followerAppLister
	backupAPI        backupAPI
	backupResources  func() ([]*ct.Resource, error)
	backupStatuses   func() (map[string]tenantbackup.Status, error)
	backupHost       func(*ct.Resource) string
	backupSched      *tenantbackup.Scheduler
	backupSchedOnce  sync.Once
	// locks and records are shared by all API processes, through discoverd.
	// Without them nothing changes a primary.
	locks   *pluginkit.Locks
	records postgres.InstanceRecords
	// switching holds the apps that this process has claimed (claim).
	switching sync.Map
	// replacing holds the apps of a follower that is being replaced (value
	// leaving) and of the new one (value joining).
	replacing    sync.Map
	releases     pluginkit.Releases
	availability func() (string, error)
	// work runs what the failover watch does. checks is for work that takes
	// seconds, promotes for failovers, copies for new replicas.
	work         instanceWork
	checks       workSlots
	promotes     workSlots
	copies       workSlots
	lastReap     atomic.Int64
	lastFence    atomic.Int64
	lastLogins   atomic.Int64
	lastLeft     atomic.Int64
	leftApps     pluginkit.Backoff // for moveLeftApps only
	jobs         func(string) ([]*ct.Job, error)
	formations   func(string) ([]*ct.Formation, error)
	scaleRelease func(app, release string, opts ct.ScaleOptions) error
	getRelease   func(string) (*ct.Release, error)
	hostFits     func() ([]postgres.HostFit, error)
	// hostFitMu guards the host-fit cache. Both API processes read it from
	// request handlers and the watch (DATA-25).
	hostFitMu sync.Mutex
	hostFit   []postgres.HostFit
	hostFitAt time.Time
	// clock replaces time.Now in tests.
	clock func() time.Time
	// sightings is the last time each primary was seen running, with its
	// WAL position then (NEW-33, NEW-62).
	sightings pluginkit.Sightings
	// replaceRetries spaces out the replacements of a follower that fail.
	replaceRetries replaceRetries
	// loginLooks has a loginLook for each follower whose login waits.
	loginLooks sync.Map
	// unsaid is for syncOrders only.
	unsaid unsaidSync
	// cut is for replaceIfBroken only.
	cut cutFollowers
	// adoptSeen is the release each instance app was last adopted from.
	adoptSeen map[string]string
	adoptMu   sync.Mutex
}

// useDiscoverd gives h what the API processes share: the locks, the records of the
// instances, and the last sightings of the primaries.
func (h *handler) useDiscoverd(dc *discoverd.Client) {
	h.locks = pluginkit.NewLocks(switchLocks, dc)
	h.records = postgres.NewInstanceRecords(dc)
	h.sightings.Store = dc.Service(failoverServiceName)
	h.sightings.Resolve = net.DefaultResolver.LookupHost
	h.sightings.Later = laterWAL
}

func newHandler(store *postgres.Store) *handler {
	h := &handler{
		store: store, router: httprouter.New(),
		checks: make(workSlots, 8), promotes: make(workSlots, 8), copies: make(workSlots, 4),
	}
	if store != nil {
		store.SetLiveProgress(h.liveReplicaProgress)
	}
	h.router.GET("/ping", func(w http.ResponseWriter, _ *http.Request, _ httprouter.Params) {
		w.WriteHeader(http.StatusOK)
	})
	h.router.POST("/databases", h.provision)
	h.router.DELETE("/databases", h.deprovision)
	h.router.GET("/databases/:id", h.info)
	h.router.POST("/databases/:id/users", h.addUser)
	h.router.GET("/databases/:id/users", h.listUsers)
	h.router.POST("/databases/:id/databases", h.addDatabase)
	h.router.POST("/databases/:id/write", h.write)
	h.router.POST("/databases/:id/wait", h.wait)
	h.router.GET("/databases/:id/progress", h.progress)
	h.router.POST("/databases/:id/follow", h.follow)
	h.router.POST("/databases/:id/promote", h.promote)
	h.router.POST("/databases/:id/unfollow", h.unfollow)
	h.router.POST("/databases/:id/sync", h.sync)
	h.router.POST("/databases/:id/attach", h.attach)
	h.router.POST("/databases/:id/detach", h.detach)
	h.router.POST("/databases/:id/env-set", pluginkit.EnvSetHandler(func(id, app string, updates map[string]*string) error {
		return h.store.CheckEnvSet(id, app, updates)
	}, writeAPIError))
	h.router.POST("/databases/:id/upgrade", h.upgrade)
	h.router.GET("/databases/:id/backups", h.listBackups)
	h.router.POST("/databases/:id/backups", h.createBackup)
	h.router.POST("/databases/:id/backups/restore", h.restoreBackup)
	h.router.GET("/databases/:id/upgrade", h.getUpgrade)
	h.router.GET("/tasks", h.listTasks)
	h.router.GET("/tasks/:id", h.getTask)
	h.router.POST("/cluster/upgrades", h.clusterUpgrades)
	h.router.POST("/cluster/maintenance", h.maintain)
	h.router.GET("/cluster/upgrades", h.listTasks)
	h.router.GET("/version", h.version)
	h.mountDashboard()
	return h
}

func (h *handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if h.rejectUnauthenticatedAPI(w, r) {
		return
	}
	h.router.ServeHTTP(w, r)
}

type provisionBody struct {
	Platform     bool   `json:"platform"`
	App          string `json:"app"`
	Tenant       string `json:"tenant"`
	As           string `json:"as"`
	Follow       string `json:"follow"`
	Runtime      string `json:"runtime"`
	Disk         int64  `json:"disk,omitempty"`
	CPU          int64  `json:"cpu,omitempty"`
	Memory       int64  `json:"memory,omitempty"`
	Replication  string `json:"replication"`
	AutoFailover bool   `json:"auto_failover"`
	// OwnerAccount is stamped by the controller (never the caller's value).
	OwnerAccount string `json:"owner_account"`
}

func (h *handler) provision(w http.ResponseWriter, r *http.Request, _ httprouter.Params) {
	var body provisionBody
	if err := decode(r, &body); err != nil {
		writeAPIError(w, err)
		return
	}
	if body.Platform || strings.Contains(postgres.ProviderURL(), postgres.PlatformApplianceHost) {
		writeAPIError(w, postgres.ErrPlatformAppliance)
		return
	}
	// The controller stamps "app" with the requesting app. A caller-supplied
	// "tenant" must never name a different tenant than that app.
	if strings.TrimSpace(body.App) != "" {
		body.Tenant = body.App
	}
	if strings.TrimSpace(body.Follow) != "" {
		// The other API process may have promoted this leader, or made or
		// deleted a follower of it.
		leader, err := h.refreshInstance(body.Follow)
		if err == nil {
			_, err = h.refreshFollowers(leader)
		}
		if err != nil {
			writeAPIError(w, err)
			return
		}
	}
	inst, env, err := h.store.Provision(postgres.ProvisionRequest{
		Starting:     h.live(),
		Tenant:       body.Tenant,
		App:          body.App,
		As:           body.As,
		Follow:       body.Follow,
		Mode:         postgres.ReplicationMode(body.Replication),
		Runtime:      body.Runtime,
		Disk:         body.Disk,
		CPU:          body.CPU,
		Memory:       body.Memory,
		AutoFailover: body.AutoFailover,
		OwnerAccount: body.OwnerAccount,
	})
	if err != nil {
		writeAPIError(w, err)
		return
	}
	if h.live() {
		if err := h.startInstance(inst); err != nil {
			h.store.Forget(inst.ID)
			writeAPIError(w, err)
			return
		}
	}
	if len(env) == 0 {
		env = postgres.AttachmentKeys(body.As, "", "", inst.ConnectionURL(), nil, true)
	}
	var leader *postgres.Instance
	if inst.LeaderID != "" {
		leader, _ = h.store.Get(inst.LeaderID)
	}
	applyPostgresResourceEnv(inst, env, leader)
	stripTenantPostgresCredentials(env)
	h.watchCopyProgress(inst)
	httphelper.JSON(w, 200, map[string]any{
		"id":   inst.ID,
		"env":  env,
		"plan": inst.NodePlan(),
		"host": inst.ServiceHost,
	})
}

func (h *handler) deprovision(w http.ResponseWriter, r *http.Request, _ httprouter.Params) {
	id := strings.TrimSpace(r.URL.Query().Get("id"))
	id = strings.TrimPrefix(id, "/databases/")
	if id == "" {
		writeAPIError(w, postgres.ErrNotFound)
		return
	}
	known := h.store.Known(id)
	inst, err := h.instanceToRemove(id)
	if errors.Is(err, postgres.ErrNotFound) {
		// Its app is gone already. Its login on the leader may not be.
		inst, err = known, nil
	}
	if errors.Is(err, pluginkit.ErrNoInstance) {
		// After a failover the resource is on another instance, and a tenant can have
		// taken the name of its first one. destroyResource refuses when it is on that app.
		if d, derr := h.destroyOf(id); derr == nil && d.Instance() != "" {
			err = nil
		}
	}
	found := false
	if err == nil {
		found, err = h.destroyResource(id, inst)
	}
	if err == nil && !found && !postgres.IsolatedInstanceApp(id) {
		// The controller asks again with the name of the instance.
		err = postgres.ErrNotFound
	}
	if err != nil {
		writeAPIError(w, err)
		return
	}
	w.WriteHeader(http.StatusOK)
}

type followerAppLister interface {
	AppList() ([]*ct.App, error)
	GetAppRelease(string) (*ct.Release, error)
}

func (h *handler) followerLister() followerAppLister {
	if h == nil {
		return nil
	}
	if h.liveApps != nil {
		return h.liveApps
	}
	if h.client != nil {
		return h.client
	}
	return nil
}

func (h *handler) followerApps(inst *postgres.Instance) []string {
	if inst == nil || h.store == nil {
		return nil
	}
	if names, err := h.refreshFollowers(inst); err == nil {
		return names
	}
	return h.store.FollowerApps(inst.ID)
}

func liveFollowerAppNames(c followerAppLister, inst *postgres.Instance) ([]string, error) {
	live, err := liveFollowers(c, inst)
	names := make([]string, 0, len(live))
	for _, fol := range live {
		names = append(names, fol.App)
	}
	return names, err
}

// liveFollowers is the instances whose release names inst as their leader. A
// release that cannot be read is an error: its instance may be a follower.
func liveFollowers(c followerAppLister, inst *postgres.Instance) ([]*postgres.Instance, error) {
	if c == nil || inst == nil {
		return nil, nil
	}
	apps, err := c.AppList()
	if err != nil {
		return nil, err
	}
	leader := strings.TrimSpace(inst.App)
	leaderID := strings.TrimSpace(inst.ID)
	var out []*postgres.Instance
	for _, app := range apps {
		// Only isolated instance apps replicate. A tenant app attached to a
		// follower carries FLYNN_POSTGRES_LEADER too (an attachment key); it
		// is not a replica. Filtering by name first also means only instance
		// apps' releases are read, not one release per app in the cluster
		// (NEW-36).
		if !pluginkit.IsInstance(app, postgres.IsolatedInstanceApp) || app.Meta["flynn-plugin"] == "true" || app.Name == leader || instanceDeleting(app) {
			continue
		}
		rel, err := c.GetAppRelease(app.ID)
		if err != nil && !appGone(err) {
			return nil, err
		}
		if err != nil || rel == nil || rel.Env == nil {
			continue
		}
		pointsAt := strings.TrimSpace(rel.Env["FLYNN_POSTGRES_LEADER"])
		if pointsAt == "" {
			continue
		}
		// A deposed old primary names the promoted one as its leader after
		// a failover; it is not a follower (NEW-33).
		if strings.EqualFold(strings.TrimSpace(rel.Env["FLYNN_POSTGRES_ROLE"]), "deposed") {
			continue
		}
		if !strings.EqualFold(pointsAt, leader) && !strings.EqualFold(pointsAt, leaderID) {
			continue
		}
		fol := postgres.InstanceFromEnv(app.ID, app.Name, cloneEnv(rel.Env))
		if fol == nil {
			fol = &postgres.Instance{ID: app.ID, Role: postgres.RoleFollower, ReadOnly: true, LeaderID: pointsAt}
		}
		fol.App = app.Name
		out = append(out, fol)
	}
	return out, nil
}

func (h *handler) info(w http.ResponseWriter, _ *http.Request, p httprouter.Params) {
	id := p.ByName("id")
	inst, err := h.refreshInstance(id)
	if err == nil && inst.Role != postgres.RoleFollower {
		_, err = h.refreshFollowers(inst)
	}
	if err != nil {
		writeAPIError(w, err)
		return
	}
	info, err := h.store.Info(inst.ID)
	if err != nil {
		writeAPIError(w, err)
		return
	}
	if views := h.controllerAttachmentViews(id, info.App, info.ID); len(views) > 0 {
		info.Attachments = views
	}
	info.ImageStatus = h.images().Of(info.App)
	info.CrashLoop = h.crashNote(info.App)
	info.TLS = h.tlsState(inst)
	info.CutOff = h.cutOffState(inst, info.Followers)
	info.Synchronous = h.syncInfo(inst)
	if info.Failovers, err = h.lostWrites(inst); err != nil {
		writeAPIError(w, err)
		return
	}
	if info.OldPrimaries, err = h.oldPrimaries(inst); err != nil {
		writeAPIError(w, err)
		return
	}
	httphelper.JSON(w, 200, info)
}

func (h *handler) addUser(w http.ResponseWriter, r *http.Request, p httprouter.Params) {
	var body struct {
		Name     string `json:"name"`
		Password string `json:"password"`
		Database string `json:"database"`
	}
	if err := decode(r, &body); err != nil {
		writeAPIError(w, err)
		return
	}
	if err := h.createUserOnInstance(p.ByName("id"), body.Name, body.Password, body.Database); err != nil {
		writeAPIError(w, err)
		return
	}
	h.notifyInstance(p.ByName("id"), "resources", body.Name)
	w.WriteHeader(http.StatusOK)
}

func (h *handler) listUsers(w http.ResponseWriter, _ *http.Request, p httprouter.Params) {
	users, err := h.store.Users(p.ByName("id"))
	if err != nil {
		writeAPIError(w, err)
		return
	}
	httphelper.JSON(w, 200, users)
}

func (h *handler) addDatabase(w http.ResponseWriter, r *http.Request, p httprouter.Params) {
	var body struct {
		Name string `json:"name"`
	}
	if err := decode(r, &body); err != nil {
		writeAPIError(w, err)
		return
	}
	if err := h.createLogicalDatabase(p.ByName("id"), body.Name); err != nil {
		writeAPIError(w, err)
		return
	}
	h.notifyInstance(p.ByName("id"), "resources", body.Name)
	w.WriteHeader(http.StatusOK)
}

func (h *handler) write(w http.ResponseWriter, r *http.Request, p httprouter.Params) {
	var body struct {
		DB    string `json:"db"`
		Key   string `json:"key"`
		Value string `json:"value"`
	}
	if err := decode(r, &body); err != nil {
		writeAPIError(w, err)
		return
	}
	if err := h.store.Write(p.ByName("id"), body.DB, body.Key, body.Value); err != nil {
		writeAPIError(w, err)
		return
	}
	w.WriteHeader(http.StatusOK)
}

func (h *handler) wait(w http.ResponseWriter, r *http.Request, p httprouter.Params) {
	ctx := r.Context()
	if ctx == nil {
		ctx = context.Background()
	}
	ctx, cancel := context.WithTimeout(ctx, postgres.DefaultUpgradeTimeout)
	defer cancel()
	if err := h.store.Wait(ctx, p.ByName("id")); err != nil {
		writeAPIError(w, err)
		return
	}
	w.WriteHeader(http.StatusOK)
}

func (h *handler) follow(w http.ResponseWriter, r *http.Request, p httprouter.Params) {
	var body struct {
		App          string `json:"app"`
		Runtime      string `json:"runtime"`
		AutoFailover bool   `json:"auto_failover"`
	}
	if err := decode(r, &body); err != nil {
		writeAPIError(w, err)
		return
	}
	if err := h.checkRuntime(body.Runtime); err != nil {
		writeAPIError(w, err)
		return
	}
	env, err := h.provisionFollow(strings.TrimSpace(body.App), "", strings.TrimSpace(p.ByName("id")), strings.TrimSpace(body.Runtime), body.AutoFailover)
	if err != nil {
		writeAPIError(w, err)
		return
	}
	httphelper.JSON(w, 200, map[string]any{"env": env})
}

// provisionFollow creates a streaming replica the same way the dashboard does:
// controller ProvisionResource so flynn pg / flynn resource list the follower.
func (h *handler) provisionFollow(appName, appRef, leader, runtime string, autoFailover bool) (map[string]string, error) {
	appName = strings.TrimSpace(appName)
	leader = strings.TrimSpace(leader)
	if appName == "" || leader == "" {
		return nil, fmt.Errorf("follow requires a postgres resource and app name")
	}
	if strings.TrimSpace(appRef) == "" {
		appRef = appName
	}
	if h.store != nil {
		if inst, err := h.store.Get(leader); err == nil && inst != nil {
			leader = firstNonEmptyLocal(inst.App, inst.ID, leader)
		}
	}
	if h.client != nil {
		p, err := h.client.GetProvider("postgres")
		if err != nil {
			return nil, err
		}
		cfg, err := json.Marshal(provisionBody{
			App:          appName,
			Follow:       leader,
			Runtime:      runtime,
			Replication:  string(postgres.ModeStreaming),
			AutoFailover: autoFailover,
		})
		if err != nil {
			return nil, err
		}
		raw := json.RawMessage(cfg)
		res, err := h.client.ProvisionResource(&ct.ResourceReq{
			ProviderID: p.ID,
			Apps:       []string{appRef},
			Config:     &raw,
		})
		if err != nil {
			return nil, err
		}
		if res == nil {
			return nil, fmt.Errorf("follow: empty resource")
		}
		return res.Env, nil
	}
	inst, env, err := h.store.Provision(postgres.ProvisionRequest{
		App:          appName,
		Follow:       leader,
		Mode:         postgres.ModeStreaming,
		Runtime:      runtime,
		AutoFailover: autoFailover,
	})
	if err != nil {
		return nil, err
	}
	if env == nil {
		env = map[string]string{}
	}
	var leaderInst *postgres.Instance
	if inst != nil && inst.LeaderID != "" {
		leaderInst, _ = h.store.Get(inst.LeaderID)
	}
	applyPostgresResourceEnv(inst, env, leaderInst)
	stripTenantPostgresCredentials(env)
	return env, nil
}

// promoteFenced promotes a follower. When the promotion will depose the old
// leader (auto-failover followers), the leader is fenced first and a fence
// failure refuses the promotion, so two writable primaries never run.
func (h *handler) promoteFenced(id string, keepService bool) (*postgres.PromoteResult, error) {
	fol, err := h.store.Get(id)
	// A plain follower's promote is a switchover and stops the primary too;
	// without a controller (local runs) there is no job to stop.
	failover := fol != nil && (fol.AutoFailover || fol.PlatformReplica)
	canStop := h.client != nil || h.jobs != nil
	if err == nil && fol != nil && fol.Role == postgres.RoleFollower && fol.LeaderID != "" && (failover || canStop) {
		leader, lerr := h.store.Get(fol.LeaderID)
		if lerr != nil || leader == nil {
			return nil, fmt.Errorf("promote: cannot find the current primary to fence")
		}
		if err := h.fenceIsolatedApp(leader.App); err != nil {
			return nil, fmt.Errorf("promote refused: could not fence the current primary: %w", err)
		}
	}
	if keepService {
		return h.store.PromoteKeepingService(id)
	}
	return h.store.Switchover(id)
}

func (h *handler) promote(w http.ResponseWriter, r *http.Request, p httprouter.Params) {
	var body struct {
		Force bool `json:"force"`
	}
	if err := decode(r, &body); err != nil {
		writeAPIError(w, err)
		return
	}
	res, err := h.promoteFollower(p.ByName("id"), promoteOptions{Force: body.Force})
	if err != nil {
		writeAPIError(w, err)
		return
	}
	httphelper.JSON(w, 200, res)
}

func (h *handler) unfollow(w http.ResponseWriter, _ *http.Request, p httprouter.Params) {
	inst, err := h.unfollowFollower(p.ByName("id"))
	if err != nil {
		writeAPIError(w, err)
		return
	}
	httphelper.JSON(w, 200, inst)
}

func (h *handler) attach(w http.ResponseWriter, r *http.Request, p httprouter.Params) {
	var body struct {
		App string `json:"app"`
		As  string `json:"as"`
	}
	if err := decode(r, &body); err != nil {
		writeAPIError(w, err)
		return
	}
	env, err := h.store.Attach(p.ByName("id"), body.App, body.As)
	if err != nil {
		writeAPIError(w, err)
		return
	}
	httphelper.JSON(w, 200, map[string]any{"env": env})
}

func (h *handler) detach(w http.ResponseWriter, r *http.Request, p httprouter.Params) {
	var body struct {
		App string `json:"app"`
	}
	if err := decode(r, &body); err != nil {
		writeAPIError(w, err)
		return
	}
	if err := h.store.Detach(p.ByName("id"), body.App); err != nil {
		writeAPIError(w, err)
		return
	}
	w.WriteHeader(http.StatusOK)
}

// libpqCredentialKeys are split PG* pieces that belong on neither the tenant
// resource nor the isolated instance (the instance uses POSTGRES_USER/DB).
var libpqCredentialKeys = []string{
	"PGHOST", "PGPORT", "PGUSER", "PGPASSWORD", "PGDATABASE", "PGSSLMODE",
}

// tenantPostgresCredentialKeys are extra POSTGRES_* login pieces the attached
// app does not need. The isolated instance release still has POSTGRES_USER/DB.
var tenantPostgresCredentialKeys = []string{
	"POSTGRES_USER", "POSTGRES_PASSWORD", "POSTGRES_DB", "POSTGRES_HOST", "POSTGRES_PORT",
	// The replication URL logs in as the leader's app role, and the reader
	// pair is the follower's own release bookkeeping (NEW-06). A tenant
	// attached to a follower gets only its own *_URL.
	"FLYNN_POSTGRES_PRIMARY_URL", "POSTGRES_PRIMARY_URL",
	postgres.EnvReaderUser, postgres.EnvReaderPassword,
}

// applyPostgresResourceEnv is the controller resource env the dashboard lists.
// Connection strings stay on DATABASE_URL or FLYNN_POSTGRESQL_<COLOR>_URL
// (or --as NAME_URL). POSTGRES_URL is an interpolation alias for pg:psql, not
// a stored env var. POSTGRES_ROLE/POSTGRES_LEADER mark --follow replicas so
// the Followers tab can find them after the API restarts.
func applyPostgresResourceEnv(inst *postgres.Instance, env map[string]string, leader *postgres.Instance) {
	if inst == nil || env == nil {
		return
	}
	env["FLYNN_POSTGRES"] = inst.App
	for _, k := range libpqCredentialKeys {
		delete(env, k)
	}
	delete(env, "POSTGRES_URL")
	if inst.Role == postgres.RoleFollower {
		delete(env, "POSTGRES_PRIMARY_URL")
	}
	setPostgresRoleEnv(inst, env, leader)
}

// setPostgresRoleEnv sets the FLYNN_POSTGRES_* markers of inst's role and
// removes those of its former role. It touches no other variable, so it is
// safe on a tenant's release.
func setPostgresRoleEnv(inst *postgres.Instance, env map[string]string, leader *postgres.Instance) {
	if inst.Role == postgres.RoleFollower {
		env["FLYNN_POSTGRES_ROLE"] = "follower"
		// No FLYNN_POSTGRES_PRIMARY_URL here: it carries the leader's app
		// role login. Only the follower's own release has it
		// (applyPostgresIsolatedEnv).
		delete(env, "FLYNN_POSTGRES_PRIMARY_URL")
		leaderApp := ""
		if leader != nil {
			leaderApp = strings.TrimSpace(leader.App)
		}
		if leaderApp == "" && postgres.IsolatedInstanceApp(inst.LeaderID) {
			leaderApp = strings.TrimSpace(inst.LeaderID)
		}
		if leaderApp != "" {
			env["FLYNN_POSTGRES_LEADER"] = leaderApp
		}
		if inst.AutoFailover {
			env[postgres.EnvAutoFailover] = "true"
		}
		return
	}
	if inst.Role == postgres.RoleDeposed {
		env["FLYNN_POSTGRES_ROLE"] = "deposed"
		if leader != nil && strings.TrimSpace(leader.App) != "" {
			env["FLYNN_POSTGRES_LEADER"] = leader.App
		} else if strings.TrimSpace(inst.LeaderID) != "" {
			env["FLYNN_POSTGRES_LEADER"] = inst.LeaderID
		}
		delete(env, "FLYNN_POSTGRES_PRIMARY_URL")
		delete(env, postgres.EnvAutoFailover)
		return
	}
	env["FLYNN_POSTGRES_ROLE"] = "primary"
	delete(env, "FLYNN_POSTGRES_LEADER")
	delete(env, "FLYNN_POSTGRES_PRIMARY_URL")
	delete(env, postgres.EnvAutoFailover)
	if inst.ReplicaPending {
		env["FLYNN_POSTGRES_REPLICA_PENDING"] = "true"
	} else {
		delete(env, "FLYNN_POSTGRES_REPLICA_PENDING")
	}
}

// applyPostgresIsolatedEnv is applyPostgresResourceEnv for the instance's
// own (plugin-owned) release: a follower keeps the replication URL there, from
// the current leader when known, else the one it already had.
func applyPostgresIsolatedEnv(inst *postgres.Instance, env map[string]string, leader *postgres.Instance) {
	if inst == nil || env == nil {
		return
	}
	prev := strings.TrimSpace(env["FLYNN_POSTGRES_PRIMARY_URL"])
	if prev == "" {
		prev = strings.TrimSpace(env["POSTGRES_PRIMARY_URL"])
	}
	legacy, hadLegacy := env["POSTGRES_PRIMARY_URL"]
	applyPostgresResourceEnv(inst, env, leader)
	if inst.Role != postgres.RoleFollower {
		postgres.SetPrimaryCA(env, nil)
		return
	}
	if hadLegacy {
		env["POSTGRES_PRIMARY_URL"] = legacy
	}
	if leader != nil {
		if u := strings.TrimSpace(leader.ReplicationURL()); u != "" {
			env["FLYNN_POSTGRES_PRIMARY_URL"] = u
			postgres.SetPrimaryCA(env, leader)
			return
		}
	}
	if prev != "" {
		env["FLYNN_POSTGRES_PRIMARY_URL"] = prev
	}
}

func stripTenantPostgresCredentials(env map[string]string) {
	if env == nil {
		return
	}
	for _, k := range libpqCredentialKeys {
		delete(env, k)
	}
	for _, k := range tenantPostgresCredentialKeys {
		delete(env, k)
	}
	delete(env, "POSTGRES_URL")
}

// writeAPIError answers most failures as a 400 validation error. A leader or a
// controller that stayed unreachable, or a retryable error relayed by the controller
// (pg:follow provisions through it), stays a retryable 503 so callers retry
// instead of reporting a bad request.
func writeAPIError(w http.ResponseWriter, err error) {
	if errors.Is(err, errLeaderUnavailable) || errors.Is(err, errControllerUnavailable) {
		httphelper.Error(w, httphelper.JSONError{Code: httphelper.ServiceUnavailableErrorCode, Message: err.Error(), Retry: true})
		return
	}
	if used := (*pluginkit.InUseError)(nil); errors.As(err, &used) {
		httphelper.ConflictError(w, err.Error())
		return
	}
	var relayed httphelper.JSONError
	if errors.As(err, &relayed) && relayed.Retry && relayed.Code == httphelper.ServiceUnavailableErrorCode {
		httphelper.Error(w, relayed)
		return
	}
	httphelper.ValidationError(w, "postgres", err.Error())
}

func decode(r *http.Request, dest any) error {
	defer r.Body.Close()
	dec := json.NewDecoder(io.LimitReader(r.Body, 1<<20))
	if err := dec.Decode(dest); err != nil && !errors.Is(err, io.EOF) {
		return err
	}
	return nil
}
