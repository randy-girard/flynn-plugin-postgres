package main

import (
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/randy-girard/flynn-plugin-postgres"
	controller "github.com/randy-girard/flynn/controller/client"
	ct "github.com/randy-girard/flynn/controller/types"
	"github.com/randy-girard/flynn/pkg/datastoreguard"
	"github.com/randy-girard/flynn/pkg/dbruntime"
	"github.com/randy-girard/flynn/pkg/httphelper"
	"github.com/randy-girard/flynn/pkg/pluginkit"
	"github.com/randy-girard/flynn/pkg/random"
)

// instanceReadyTimeout is how long pg:wait will poll for the new postgres
// process to register in discoverd after initdb and TLS setup.
const instanceReadyTimeout = 5 * time.Minute

type appReleaseClient interface {
	GetApp(string) (*ct.App, error)
	GetAppRelease(string) (*ct.Release, error)
}

func loadLivePostgres(c appReleaseClient, name string) *postgres.Instance {
	if inst := loadLivePostgresDepth(c, name, 0); inst != nil {
		return inst
	}
	return loadLivePostgresByScan(c, name)
}

func loadLivePostgresDepth(c appReleaseClient, name string, depth int) *postgres.Instance {
	name = strings.TrimSpace(name)
	if c == nil || name == "" || depth > 2 {
		return nil
	}
	app, err := c.GetApp(name)
	if err != nil || app == nil || instanceDeleting(app) {
		return nil
	}
	rel, err := c.GetAppRelease(app.ID)
	if err != nil || rel == nil || rel.Env == nil {
		return nil
	}
	ident := strings.TrimSpace(rel.Env["FLYNN_POSTGRES"])
	if ident != "" && ident != app.Name && ident != name {
		if inst := loadLivePostgresDepth(c, ident, depth+1); inst != nil {
			return inst
		}
	}
	if !pluginkit.IsInstance(app, postgres.IsolatedInstanceApp) {
		return nil
	}
	return postgres.InstanceFromEnv(app.ID, app.Name, rel.Env)
}

func loadLivePostgresByScan(c appReleaseClient, idOrApp string) *postgres.Instance {
	idOrApp = strings.TrimSpace(idOrApp)
	if idOrApp == "" {
		return nil
	}
	if inst := loadLivePostgresByResourceID(c, idOrApp); inst != nil {
		return inst
	}
	lister, ok := c.(interface {
		AppList() ([]*ct.App, error)
	})
	if !ok {
		return nil
	}
	apps, err := lister.AppList()
	if err != nil {
		return nil
	}
	for _, app := range apps {
		if !pluginkit.IsInstance(app, postgres.IsolatedInstanceApp) {
			continue
		}
		if app.Name == idOrApp || app.ID == idOrApp {
			return loadLivePostgresDepth(c, app.Name, 0)
		}
		rel, err := c.GetAppRelease(app.ID)
		if err != nil || rel == nil || rel.Env == nil {
			continue
		}
		if rel.Env[postgres.ResourceIDEnv] == idOrApp || rel.Env["FLYNN_POSTGRES"] == idOrApp {
			return loadLivePostgresDepth(c, app.Name, 0)
		}
	}
	return nil
}

func loadLivePostgresByResourceID(c appReleaseClient, idOrApp string) *postgres.Instance {
	lister, ok := c.(interface {
		ResourceListAll() ([]*ct.Resource, error)
	})
	if !ok {
		return nil
	}
	list, err := lister.ResourceListAll()
	if err != nil {
		return nil
	}
	for _, r := range list {
		if !resourceMatchesInstance(r, idOrApp) {
			continue
		}
		name := ""
		if r.Env != nil {
			name = strings.TrimSpace(r.Env["FLYNN_POSTGRES"])
		}
		if name == "" {
			name = strings.TrimSpace(r.ExternalID)
		}
		if inst := loadLivePostgresDepth(c, name, 0); inst != nil {
			return inst
		}
	}
	return nil
}

func (h *handler) live() bool {
	return h != nil && h.client != nil && h.rolloutImageID() != ""
}

// artifactRefIsURI is the string `flynn release:show` prints (`type+uri`).
// The controller stores that string's artifact_id column as a uuid, so using
// the display form as ArtifactIDs fails the image roll.
func artifactRefIsURI(id string) bool {
	id = strings.TrimSpace(id)
	return strings.Contains(id, "://") || strings.Contains(id, "+http")
}

func controllerArtifactID(id string) string {
	id = strings.TrimSpace(id)
	if id == "" || artifactRefIsURI(id) {
		return ""
	}
	return id
}

// resolvePluginImageID returns the artifact id to roll onto isolated
// databases. An explicit controller id wins. A release:show URI or an empty
// POSTGRES_IMAGE_ID uses the artifact the plugin process itself is running.
func resolvePluginImageID(imageID, pluginArtifact string) string {
	if id := controllerArtifactID(imageID); id != "" {
		return id
	}
	return controllerArtifactID(pluginArtifact)
}

func (h *handler) rolloutImageID() string {
	if h == nil {
		return ""
	}
	if id := controllerArtifactID(h.imageID); id != "" {
		return id
	}
	h.imageResolve.Do(func() {
		h.imageResolved = pluginReleaseArtifact(h.client)
	})
	return h.imageResolved
}

func pluginReleaseArtifact(c appReleaseClient) string {
	if c == nil {
		return ""
	}
	refs := make([]string, 0, 3)
	for _, key := range []string{"FLYNN_APP_ID", "FLYNN_APP_NAME"} {
		if v := strings.TrimSpace(os.Getenv(key)); v != "" {
			refs = append(refs, v)
		}
	}
	refs = append(refs, "postgres-plugin")
	seen := map[string]bool{}
	for _, ref := range refs {
		if seen[ref] {
			continue
		}
		seen[ref] = true
		rel, err := c.GetAppRelease(ref)
		if err != nil || rel == nil || len(rel.ArtifactIDs) == 0 {
			continue
		}
		if id := controllerArtifactID(rel.ArtifactIDs[0]); id != "" {
			return id
		}
	}
	return ""
}

// applyImageSwapResult bounces the existing database when a follower swap
// fails. The swap is what picks up a new squashfs without downtime; if it
// never promotes, the primary stays on the previous image and will not claim
// its discoverd leader after the next reboot.
func applyImageSwapResult(status string, inplace func() error) error {
	if status != postgres.TaskFailed || inplace == nil {
		return nil
	}
	return inplace()
}

// instanceControl is the controller subset startInstance needs. Tests fake it.
type instanceControl interface {
	CreateApp(*ct.App) error
	CreateRelease(string, *ct.Release) error
	ScaleAppRelease(string, string, ct.ScaleOptions) error
	SetAppRelease(string, string) error
	DeleteApp(string) (*ct.AppDeletion, error)
	GetApp(string) (*ct.App, error)
	GetAppRelease(string) (*ct.Release, error)
	JobList(string) ([]*ct.Job, error)
	JobListActive() ([]*ct.Job, error)
}

// waitInstanceReady waits until the postgres service has a discoverd
// instance. Tests replace it so provision does not talk to a cluster.
var waitInstanceReady = func(service string, timeout time.Duration) error {
	if os.Getenv("DISCOVERD_AUTH_KEY") == "" {
		return fmt.Errorf("DISCOVERD_AUTH_KEY is not set on the postgres plugin job; reinstall the plugin so discoverd Auth-Key is injected")
	}
	c := postgres.NewDiscoverdClient()
	_, err := c.Instances(service, timeout)
	return postgres.WrapDiscoverdAuth(err)
}

// peekDiscoverdInstances is a non-blocking ready check for pg:wait and
// dashboard progress. Tests replace it so they do not talk to a cluster.
var peekDiscoverdInstances = func(service string) bool {
	service = strings.TrimSpace(service)
	if service == "" {
		return false
	}
	insts, err := postgres.NewDiscoverdClient().Service(service).Instances()
	return err == nil && len(insts) > 0
}

// copyClusterDiscoverdEnv copies discoverd address/key from the plugin API
// process onto an isolated instance so RegisterInstance can authenticate
// (SEC-003). flynn-host also injects the key when the daemon has it.
func copyClusterDiscoverdEnv(env map[string]string) {
	if env == nil {
		return
	}
	for _, k := range []string{"DISCOVERD_AUTH_KEY", "DISCOVERD"} {
		if env[k] == "" {
			if v := os.Getenv(k); v != "" {
				env[k] = v
			}
		}
	}
}

// stampInstanceMetricsPort sets FLYNN_METRICS_PORT on an isolated instance
// release env so flynn-host can scrape GET /metrics/log. Every path that
// creates an instance release calls it. The port is not a process Port.
func stampInstanceMetricsPort(env map[string]string) {
	if env == nil {
		return
	}
	env[postgres.MetricsPortEnv] = postgres.DefaultMetricsPort
}

// instanceScaleOptions places the postgres process without waiting for job
// "up". The process type sets Service, so the scheduler keeps the job in
// starting until discoverd registration. That happens after initdb,
// bootstrap, and TLS — longer than ScaleStartingStuckTimeout (30s). A 5m
// ScaleAppRelease wait enables stall probes (timeout > DefaultDeployTimeout)
// and fails while postgres is still starting. resource:add returns after
// scale; pg:wait and the dashboard poll discoverd.
func instanceScaleOptions() ct.ScaleOptions {
	return instanceScaleOptionsWithTags(nil)
}

func instanceScaleOptionsWithTags(tags map[string]map[string]string) ct.ScaleOptions {
	timeout := instanceReadyTimeout
	return ct.ScaleOptions{
		Processes: map[string]int{postgres.ProcessName: postgres.DefaultNodes},
		Tags:      tags,
		Timeout:   &timeout,
		NoWait:    true,
	}
}

// startInstance creates one app, one volume, and one postgres process.
// Followers run pg_basebackup against the leader, then stream WAL.
func (h *handler) startInstance(inst *postgres.Instance) error {
	if h == nil {
		return fmt.Errorf("missing handler")
	}
	if inst != nil && h.store != nil {
		defer h.store.Started(inst.ID)
	}
	var leader *postgres.Instance
	if inst != nil && inst.LeaderID != "" && h.store != nil {
		leader, _ = h.store.Get(inst.LeaderID)
	}
	if inst != nil && inst.Role == postgres.RoleFollower && (leader == nil || strings.TrimSpace(leader.ConnectionURL()) == "") {
		return fmt.Errorf("follow requires a running primary")
	}
	if leader != nil && inst.Role == postgres.RoleFollower {
		inst.LoginCanWait = h.writesWait(leader.App)
	}
	place := func() (map[string]map[string]string, error) {
		tags, err := h.autoFailoverPlacementTags(inst, leader)
		return dbruntime.MergeProcessTags(h.runtimePlacementTags(inst), tags), err
	}
	err := startIsolatedInstance(h.client, h.rolloutImageID(), inst, leader, place, waitInstanceReady)
	if err != nil && inst != nil && inst.Role == postgres.RoleFollower {
		h.dropFollowerReader(inst, leader)
	}
	if err == nil && inst != nil && inst.Role == postgres.RoleFollower {
		leaderApp := ""
		if leader != nil {
			leaderApp = leader.App
		}
		h.emitTopology(postgres.CodeFollowerStarted, inst, leaderApp, inst.App, "")
	}
	return err
}

// startIsolatedInstance starts inst on the hosts that place says, if it is not nil.
func startIsolatedInstance(c instanceControl, imageID string, inst *postgres.Instance, leader *postgres.Instance, place func() (map[string]map[string]string, error), wait func(string, time.Duration) error) error {
	if c == nil {
		return fmt.Errorf("missing controller")
	}
	if controllerArtifactID(imageID) == "" {
		return fmt.Errorf("plugin image id must be a controller artifact id, not a release:show URI")
	}
	imageID = controllerArtifactID(imageID)
	if inst == nil {
		return fmt.Errorf("missing instance")
	}
	if !postgres.IsolatedInstanceApp(inst.App) {
		return fmt.Errorf("postgres plugin must not start tenant app %q as a datastore instance", inst.App)
	}
	leaderApp := ""
	if leader != nil {
		leaderApp = leader.App
	} else if inst.Role == postgres.RoleFollower {
		leaderApp = inst.LeaderID
	}
	volSize, err := instanceVolumeSize(c, inst, leaderApp)
	if err != nil {
		return err
	}
	loginLater := false
	reader := inst.Role == postgres.RoleFollower && leader != nil && strings.TrimSpace(inst.ReaderUser) != "" && strings.TrimSpace(inst.ReaderPassword) != ""
	if reader {
		// NEW-06: the follower's own login must exist on the leader before
		// pg_basebackup copies the role table.
		err := createFollowerReader(leader, inst)
		if loginLater = errors.Is(err, errLoginLater); err != nil && !loginLater {
			return err
		}
	}
	var tags map[string]map[string]string
	if place != nil {
		// After the wait for the leader: one that was just created has no host before.
		if tags, err = place(); err != nil {
			return err
		}
	}
	db := "postgres"
	if len(inst.Databases) > 0 && inst.Databases[0].Name != "" {
		db = inst.Databases[0].Name
	}
	service := inst.App
	// Each instance has its own CA. The plugin's own connections verify the
	// server against it (verify-full); the CA key is not kept.
	bundle, err := postgres.GenerateTLSBundle(postgres.TLSHosts(service))
	if err != nil {
		return err
	}
	inst.TLSCA = bundle.CACert
	env := map[string]string{
		postgres.EnvTLSCACert:     bundle.CACert,
		postgres.EnvTLSServerCert: bundle.ServerCert,
		postgres.EnvTLSServerKey:  bundle.ServerKey,
		"FLYNN_POSTGRES":          service,
		"POSTGRES_USER":           inst.AppUser,
		"POSTGRES_PASSWORD":       inst.AppPassword,
		"POSTGRES_DB":             db,
		"ENGINE_VERSION":          postgres.EngineVersion(),
		"POSTGRES_VERSION":        postgres.EngineVersion(),
	}
	if inst.ID != "" {
		env[postgres.ResourceIDEnv] = inst.ID
	}
	if reader {
		env[postgres.EnvReaderUser] = inst.ReaderUser
		env[postgres.EnvReaderPassword] = inst.ReaderPassword
	}
	copyClusterDiscoverdEnv(env)
	stampInstanceMetricsPort(env)
	if leader != nil && inst.Role == postgres.RoleFollower {
		env["FLYNN_POSTGRES_PRIMARY_URL"] = leader.ReplicationURL()
		env["FLYNN_POSTGRES_ROLE"] = "follower"
		if leader.App != "" {
			env["FLYNN_POSTGRES_LEADER"] = leader.App
		}
		now, err := withCurrentCA(c, leader)
		if err != nil {
			return err
		}
		postgres.SetPrimaryCA(env, now)
	} else {
		env["FLYNN_POSTGRES_ROLE"] = "primary"
	}
	if inst.AutoFailover {
		env[postgres.EnvAutoFailover] = "true"
	}
	if inst.PlatformReplica {
		env[postgres.EnvPlatformReplica] = "true"
	}
	if strings.TrimSpace(inst.ServiceAlias) != "" && inst.Role == postgres.RolePrimary {
		env[postgres.EnvServiceAlias] = inst.ServiceAlias
	}
	if inst.ReplicaPending {
		env["FLYNN_POSTGRES_REPLICA_PENDING"] = "true"
	}
	proc := ct.ProcessType{
		Args:    []string{"/bin/start-flynn-postgres", "postgres"},
		Service: service,
		Ports:   []ct.Port{{Port: 5432, Proto: "tcp"}},
		Volumes: []ct.VolumeReq{{Path: postgres.VolumePath, Size: volSize}},
	}
	from := leader
	if from == nil && leaderApp != "" {
		from = &postgres.Instance{App: leaderApp}
	}
	if proc.Resources, err = instanceResources(c, inst, from); err != nil {
		return err
	}
	dbruntime.ApplyEngineMemoryEnv(env, dbruntime.EnginePostgres, proc.Resources)
	release := &ct.Release{
		ArtifactIDs: []string{imageID},
		Meta:        map[string]string{},
		Env:         env,
		Processes: map[string]ct.ProcessType{
			postgres.ProcessName: proc,
		},
	}
	app := &ct.App{
		Name:     service,
		Strategy: "one-down-one-up",
		Meta: map[string]string{
			"flynn-system-app":  "true",
			"flynn-datastore":   "true",
			"flynn-expose-port": "5432",
			"flynn-expose-tls":  "required",
		},
	}
	if inst.PlatformReplica {
		app.Meta["flynn-postgres-platform-replica"] = "true"
		if leader != nil && leader.App != "" {
			app.Meta["flynn-postgres-leader"] = leader.App
		}
	}
	if loginLater {
		app.Meta[loginLaterMeta] = "true"
	}
	if inst.CopyOf != "" {
		// It is there before the job is: this process can end at any time.
		release.ID = random.UUID()
		app.Meta[copyMeta] = release.ID + " " + inst.CopyOf
	}
	if err := c.CreateApp(app); err != nil {
		return err
	}
	if err := c.CreateRelease(app.ID, release); err != nil {
		_, _ = c.DeleteApp(app.ID)
		return err
	}
	if err := c.ScaleAppRelease(app.ID, release.ID, instanceScaleOptionsWithTags(tags)); err != nil {
		_, _ = c.DeleteApp(app.ID)
		return err
	}
	if err := c.SetAppRelease(app.ID, release.ID); err != nil {
		_, _ = c.DeleteApp(app.ID)
		return err
	}
	// Return after the job is scheduled. pg:wait and the dashboard poll
	// discoverd; resource:add must not block on initdb.
	_ = wait
	return nil
}

type isolatedReleaseClient interface {
	GetApp(string) (*ct.App, error)
	GetAppRelease(string) (*ct.Release, error)
	CreateRelease(string, *ct.Release) error
	SetAppRelease(string, string) error
}

func (h *handler) stampIsolatedRole(inst *postgres.Instance) error {
	if h == nil || h.client == nil || inst == nil {
		return nil
	}
	var leader *postgres.Instance
	if (inst.Role == postgres.RoleFollower || inst.Role == postgres.RoleDeposed) && inst.LeaderID != "" && h.store != nil {
		leader, _ = h.store.Get(inst.LeaderID)
	}
	leader, err := withCurrentCA(h.client, leader)
	if err != nil {
		return err
	}
	return stampIsolatedRole(h.client, inst, leader)
}

// withCurrentCA is leader with the CA that its release has now. The store of this process can
// have the one of an earlier certificate, and a follower that gets that one cannot connect.
func withCurrentCA(c appReleaseClient, leader *postgres.Instance) (*postgres.Instance, error) {
	if leader == nil || leader.App == "" {
		return leader, nil
	}
	rel, err := c.GetAppRelease(leader.App)
	if isNotFound(err) || err == nil && rel == nil {
		return leader, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read the release of primary %s: %w", leader.App, err)
	}
	now := *leader
	now.TLSCA = rel.Env[postgres.EnvTLSCACert]
	return &now, nil
}

// stampIsolatedRole rewrites the isolated postgres app release so the
// dashboard does not keep treating an unfollowed copy as a replica of its
// former leader (POSTGRES_LEADER / POSTGRES_PRIMARY_URL on that app).
func stampIsolatedRole(c isolatedReleaseClient, inst *postgres.Instance, leader *postgres.Instance) error {
	if c == nil || inst == nil || strings.TrimSpace(inst.App) == "" {
		return nil
	}
	if !postgres.IsolatedInstanceApp(inst.App) {
		return fmt.Errorf("postgres plugin must not rewrite tenant app %q", inst.App)
	}
	app, err := pluginkit.InstanceApp(c, inst.App, postgres.IsolatedInstanceApp)
	if err != nil {
		return err
	}
	rel, err := c.GetAppRelease(app.ID)
	if err != nil || rel == nil {
		return err
	}
	env := isolatedRoleEnv(inst, rel.Env, leader)
	if envEqual(rel.Env, env) {
		return nil
	}
	next := *rel
	next.ID = ""
	next.Env = env
	if err := c.CreateRelease(app.ID, &next); err != nil {
		return err
	}
	return c.SetAppRelease(app.ID, next.ID)
}

// isolatedRoleEnv is a copy of an instance's release env with the markers of
// inst's role.
func isolatedRoleEnv(inst *postgres.Instance, relEnv map[string]string, leader *postgres.Instance) map[string]string {
	env := map[string]string{}
	for k, v := range relEnv {
		env[k] = v
	}
	applyPostgresIsolatedEnv(inst, env, leader)
	stampInstanceMetricsPort(env)
	if inst.Role == postgres.RolePrimary && strings.TrimSpace(inst.ServiceAlias) != "" {
		env[postgres.EnvServiceAlias] = inst.ServiceAlias
	} else if inst.Role != postgres.RoleDeposed {
		// A deposed primary keeps it: only a primary claims the name, and the
		// promote that retired it moves the apps on it (finishPromote).
		delete(env, postgres.EnvServiceAlias)
	}
	if inst.PlatformReplica {
		env[postgres.EnvPlatformReplica] = "true"
	} else {
		delete(env, postgres.EnvPlatformReplica)
	}
	if inst.NextPassword != "" {
		env[postgres.EnvNextPassword] = inst.NextPassword
	}
	if inst.Role != postgres.RolePrimary {
		delete(env, postgres.EnvMaxLocks) // The others can have less when it is promoted.
	}
	if inst.Role != postgres.RoleFollower {
		delete(env, postgres.EnvHadMore)
	} else if inst.HadMore != "" {
		env[postgres.EnvHadMore] = inst.HadMore
	}
	if inst.Role != postgres.RoleDeposed {
		delete(env, postgres.EnvLostAfter)
	} else if inst.LostAfter != "" {
		env[postgres.EnvLostAfter] = inst.LostAfter
	}
	// A primary that serves again has writes that the value does not know. So one in a release
	// that was not that of a replaced primary says nothing about this switch.
	if inst.Role != postgres.RoleDeposed || relEnv["FLYNN_POSTGRES_ROLE"] != string(postgres.RoleDeposed) {
		delete(env, postgres.EnvDeposed)
	}
	if inst.Role == postgres.RoleDeposed && inst.Deposed != "" {
		env[postgres.EnvDeposed] = inst.Deposed
	}
	return env
}

func envEqual(a, b map[string]string) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if b[k] != v {
			return false
		}
	}
	for k := range b {
		if _, ok := a[k]; !ok {
			return false
		}
	}
	return true
}

func missingApp(err error) bool {
	if err == nil {
		return true
	}
	if httphelper.IsObjectNotFoundError(err) {
		return true
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "not found") || strings.Contains(msg, "404")
}

type orphanReaper interface {
	AppList() ([]*ct.App, error)
	GetAppRelease(string) (*ct.Release, error)
	DeleteApp(string) (*ct.AppDeletion, error)
	ResourceListAll() ([]*ct.Resource, error)
	JobList(string) ([]*ct.Job, error)
}

func resourceKeepsInstance(res *ct.Resource, keep map[string]bool) {
	if res == nil || keep == nil {
		return
	}
	add := func(s string) {
		s = strings.TrimSpace(s)
		if s != "" {
			keep[s] = true
		}
	}
	add(res.ExternalID)
	if res.Env == nil {
		return
	}
	add(res.Env["FLYNN_POSTGRES"])
	add(res.Env[postgres.ResourceIDEnv])
}

// orphanFollowerGrace is how long an unreferenced follower may exist while
// an image refresh or follower replace is still copying. After that the
// replica is finished leftover and the reaper deletes it.
const orphanFollowerGrace = postgres.DefaultUpgradeTimeout

// keepNewestFollower marks one unreferenced follower of each kept primary
// while that copy is still inside orphanFollowerGrace. CreatedAt wins; a
// missing timestamp is not in progress. Equal timestamps break ties by name.
func keepNewestFollower(apps []*ct.App, releases map[string]*ct.Release, keep map[string]bool, isolated func(string) bool, leaderEnv string) {
	type cand struct {
		app     *ct.App
		created time.Time
	}
	groups := map[string][]cand{}
	for _, app := range apps {
		if app == nil || !isolated(app.Name) || keep[app.Name] || keep[app.ID] {
			continue
		}
		rel := releases[app.ID]
		if rel == nil || rel.Env == nil {
			continue
		}
		leader := strings.TrimSpace(rel.Env[leaderEnv])
		if leader == "" || !keep[leader] {
			continue
		}
		var created time.Time
		if app.CreatedAt != nil {
			created = app.CreatedAt.UTC()
		}
		groups[leader] = append(groups[leader], cand{app, created})
	}
	newer := func(a, b cand) bool {
		switch {
		case !a.created.IsZero() && b.created.IsZero():
			return true
		case a.created.IsZero() && !b.created.IsZero():
			return false
		case !a.created.Equal(b.created):
			return a.created.After(b.created)
		default:
			return a.app.Name > b.app.Name
		}
	}
	for _, group := range groups {
		best := 0
		for i := 1; i < len(group); i++ {
			if newer(group[i], group[best]) {
				best = i
			}
		}
		created := group[best].created
		if created.IsZero() || time.Since(created) > orphanFollowerGrace {
			continue
		}
		keep[group[best].app.Name] = true
		keep[group[best].app.ID] = true
	}
}

// reapOrphanPostgresApps deletes the followers that nothing uses. An error of keep keeps the
// one with that name.
func reapOrphanPostgresApps(c orphanReaper, keepIf ...func(app string) error) ([]string, error) {
	if c == nil {
		return nil, nil
	}
	resources, err := c.ResourceListAll()
	if err != nil {
		return nil, err
	}
	keep := map[string]bool{}
	for _, res := range resources {
		resourceKeepsInstance(res, keep)
	}
	apps, err := c.AppList()
	if err != nil {
		return nil, err
	}
	for _, app := range apps {
		if app == nil || app.Meta[pluginkit.MetaSwitch] == "" || !postgresApp(app) {
			continue
		}
		// Which of the two apps has the data is open until the switch is
		// settled.
		s, err := pluginkit.SwitchOf(app)
		if err != nil {
			return nil, err
		}
		keep[s.New.App], keep[s.Old.App] = true, true
	}
	releases := map[string]*ct.Release{}
	for _, app := range apps {
		if !pluginkit.IsInstance(app, postgres.IsolatedInstanceApp) {
			continue
		}
		rel, relErr := c.GetAppRelease(app.ID)
		if relErr != nil || rel == nil {
			continue
		}
		releases[app.ID] = rel
		if rel.Env == nil {
			rel.Env = map[string]string{}
		}
		if keep[app.Name] || keep[app.ID] || keep[rel.Env[postgres.ResourceIDEnv]] || keep[rel.Env["FLYNN_POSTGRES"]] {
			keep[app.Name] = true
			if leader := strings.TrimSpace(rel.Env["FLYNN_POSTGRES_LEADER"]); leader != "" {
				keep[leader] = true
			}
		}
	}
	// An image refresh or a broken-follower replace creates one replica that is
	// not a Resource yet. Keep it only while that copy is still in progress.
	// A finished leftover is deleted, including one left behind by a failed run.
	keepNewestFollower(apps, releases, keep, postgres.IsolatedInstanceApp, "FLYNN_POSTGRES_LEADER")
	// An empty resource list is not proof that every database is unused.
	if len(resources) == 0 && len(releases) > 0 {
		return nil, errors.New("no resources listed while postgres instance apps exist")
	}
	var deleted []string
	for _, app := range apps {
		if !pluginkit.IsInstance(app, postgres.IsolatedInstanceApp) {
			continue
		}
		if app.Meta["flynn-plugin"] == "true" || instanceDeleting(app) {
			continue
		}
		rel := releases[app.ID]
		if keep[app.Name] || keep[app.ID] {
			continue
		}
		if rel != nil && rel.Env != nil && (keep[rel.Env["FLYNN_POSTGRES"]] || keep[rel.Env[postgres.ResourceIDEnv]]) {
			continue
		}
		// A primary holds the data. Only a finished follower may be reaped, and
		// only while its primary runs: else it can be the last copy.
		if !orphanFollowerRelease(rel) || platformReplica(rel, apps) || !primaryRuns(c, rel) {
			continue
		}
		if who, refErr := datastoreguard.ReferencingApp(datastoreguard.NewControllerSource(c), app.Name); refErr != nil {
			return deleted, refErr
		} else if who != "" {
			continue
		}
		if slices.ContainsFunc(keepIf, func(keep func(string) error) bool { return keep(app.Name) != nil }) {
			continue
		}
		if _, err := c.DeleteApp(app.ID); err != nil && !missingApp(err) {
			return deleted, err
		}
		deleted = append(deleted, app.Name)
	}
	return deleted, nil
}

func primaryRuns(c orphanReaper, rel *ct.Release) bool {
	jobs, err := c.JobList(strings.TrimSpace(rel.Env["FLYNN_POSTGRES_LEADER"]))
	if err != nil {
		// A primary that a user destroyed does not come back.
		return missingApp(err)
	}
	return upRelease(jobs) != ""
}

// platformReplica is whether rel is that of a replica that the watch made for one of
// apps. No resource names it. It goes with its primary.
func platformReplica(rel *ct.Release, apps []*ct.App) bool {
	return rel.Env[postgres.EnvPlatformReplica] == "true" && slices.ContainsFunc(apps, func(app *ct.App) bool {
		return pluginkit.IsInstance(app, postgres.IsolatedInstanceApp) && app.Name == strings.TrimSpace(rel.Env["FLYNN_POSTGRES_LEADER"])
	})
}

func orphanFollowerRelease(rel *ct.Release) bool {
	if rel == nil || rel.Env == nil {
		return false
	}
	return rel.Env["FLYNN_POSTGRES_ROLE"] == string(postgres.RoleFollower) || strings.TrimSpace(rel.Env["FLYNN_POSTGRES_LEADER"]) != ""
}

// leasedClient asks the task before each change that a reaper makes.
type leasedClient struct {
	controller.Client
	task *workTask
}

func (c leasedClient) DeleteApp(id string) (*ct.AppDeletion, error) {
	if err := c.task.mayChange(); err != nil {
		return nil, err
	}
	return c.Client.DeleteApp(id)
}

func (c leasedClient) UpdateAppMeta(app *ct.App) error {
	if err := c.task.mayChange(); err != nil {
		return err
	}
	return c.Client.UpdateAppMeta(app)
}

func (h *handler) reapOrphanInstances(t *workTask) {
	if h == nil || h.client == nil {
		return
	}
	c := leasedClient{h.client, t}
	deleted, err := reapOrphanPostgresApps(c, h.keepOrphan)
	reaper := retiredReaper
	reaper.Serving = h.retiredReplaced
	retired, rerr := reaper.Reap(c)
	deleted = append(deleted, retired...)
	old, oerr := h.reapDeposed(t)
	deleted = append(deleted, old...)
	err = errors.Join(err, rerr, oerr)
	if t.mayChange() == nil {
		err = errors.Join(err, h.redeleteInstances())
	}
	if h.log != nil {
		if err != nil {
			h.log.Error("reap orphan postgres apps", "err", err, "deleted", len(deleted))
			return
		}
		if len(deleted) > 0 {
			h.log.Info("reaped orphan postgres instance apps", "count", len(deleted), "apps", strings.Join(deleted, ","))
		}
	}
}

func (h *handler) runtimePlacementTags(inst *postgres.Instance) map[string]map[string]string {
	if h == nil || h.client == nil || inst == nil {
		return nil
	}
	cat, err := h.client.ListDBRuntimes()
	if err != nil {
		return nil
	}
	return dbruntime.CatalogProcessTags(cat, dbruntime.EnginePostgres, inst.Runtime, postgres.ProcessName)
}

func (h *handler) autoFailoverPlacementTags(inst, leader *postgres.Instance) (map[string]map[string]string, error) {
	if inst == nil || leader == nil || strings.TrimSpace(leader.App) == "" {
		return nil, nil
	}
	if !inst.AutoFailover && !inst.PlatformReplica {
		return nil, nil
	}
	if h == nil || h.client == nil {
		if inst.PlatformReplica {
			return nil, postgres.ErrAutoFailoverNoHost
		}
		return nil, nil
	}
	host, err := runningAppHost(h.client, leader.App)
	if err != nil {
		return nil, err
	}
	if host == "" || !h.otherHostFits(host, inst, leader) {
		if inst.PlatformReplica {
			return nil, postgres.ErrAutoFailoverNoHost
		}
		return nil, nil
	}
	return map[string]map[string]string{
		postgres.ProcessName: {"flynn-avoid-host-ids": host},
	}, nil
}

// isolatedImageStale is whether an instance has to move to imageID, also when
// it is there but lacks what a new instance gets (fill). On another engine line
// it is an upgrade that does that.
func isolatedImageStale(rel *ct.Release, imageID, storedEngine string, fill pluginkit.Backfill) bool {
	if rel == nil || strings.TrimSpace(imageID) == "" || len(rel.ArtifactIDs) == 0 {
		return false
	}
	if strings.TrimSpace(rel.ArtifactIDs[0]) == strings.TrimSpace(imageID) && len(fill.Missing(rel)) == 0 {
		return false
	}
	return clusterUpgradeSkip(rel, nil, storedEngine)
}

// imageRefreshAction is swap (follower promote) for a stale primary, inplace
// bounce for a leftover replica, or skip when the squashfs already matches and
// nothing is missing (fill).
func imageRefreshAction(inst *postgres.Instance, rel *ct.Release, imageID string, fill pluginkit.Backfill) string {
	if inst == nil || !isolatedImageStale(rel, imageID, inst.EngineVersion, fill) {
		return "skip"
	}
	if inst.Role == postgres.RoleFollower {
		return "inplace"
	}
	return "swap"
}

// backfill is what an instance made by an older plugin can lack: the limits of
// its runtime (NEW-75). It has no admin HTTP, so it needs no key.
func (h *handler) backfill() (pluginkit.Backfill, error) {
	return pluginkit.NewBackfill(h.client, dbruntime.EnginePostgres, postgres.ProcessName)
}

// refreshIsolatedImagesOnly moves the instances to the plugin's image.
func (h *handler) refreshIsolatedImagesOnly(only map[string]struct{}) (done pluginkit.Refreshed) {
	if h == nil || !h.live() {
		return done
	}
	// Without the runtimes no instance is moved, because it would restart again
	// for its limits.
	fill, noRuntimes := h.backfill()
	failed := func(app string, err error) {
		if err == nil || isNotFound(err) || errors.Is(err, postgres.ErrNotFound) {
			return // Or it is being destroyed.
		}
		done.Failed(app, err)
		if h.log != nil {
			h.log.Error("image refresh", "app", app, "err", err)
		}
	}
	// action is what inst needs, "skip" also when that is not possible.
	action := func(inst *postgres.Instance) string {
		rel, err := h.client.GetAppRelease(inst.App)
		if err != nil {
			failed(inst.App, fmt.Errorf("read its release: %w", err))
			return "skip"
		}
		do := imageRefreshAction(inst, rel, h.rolloutImageID(), fill)
		if noRuntimes != nil && (do != "skip" || fill.Unknown(rel) != nil) && clusterUpgradeSkip(rel, nil, inst.EngineVersion) {
			failed(inst.App, noRuntimes)
			return "skip"
		}
		return do
	}
	swapping := map[string]bool{}
	for _, inst := range h.imageRefreshCandidates() {
		if inst == nil || inst.Role == postgres.RoleFollower || !pluginkit.MaintenanceSelected(only, inst.App, inst.ID) {
			continue
		}
		done.Saw(inst.App, inst.ID)
		if h.upgradeInProgress(inst.ID) || h.upgradeInProgress(inst.App) {
			markImageSwap(swapping, inst) // The answer has its task.
			continue
		}
		if action(inst) != "swap" {
			continue
		}
		markImageSwap(swapping, inst)
		notice := h.tlsNotice(inst)
		err := h.startImageSwap(inst, h.imageRefreshOptions(inst))
		if err == nil {
			done.Note(notice)
		}
		failed(inst.App, err)
	}
	for _, inst := range h.imageRefreshCandidates() {
		if inst == nil || inst.Role != postgres.RoleFollower || !pluginkit.MaintenanceSelected(only, inst.App, inst.ID) {
			continue
		}
		done.Saw(inst.App, inst.ID)
		if swapping[inst.ID] || swapping[inst.App] || swapping[inst.LeaderID] {
			continue
		}
		skip, do := h.skipFollowerReplace(inst), action(inst)
		if skip != "" {
			if do == "inplace" {
				failed(inst.App, fmt.Errorf("it does not run on the current image yet: %s", skip))
			}
			continue
		}
		// A crash-looping replica is not streaming, so recreate waits until
		// it times out and the stale image never gets replaced. Bounce
		// onto the current image first; start.sh restores standby.signal.
		if do == "inplace" {
			notice := h.tlsNotice(inst)
			err := h.refreshInstanceImage(inst)
			if err == nil {
				done.Note(notice)
				done.Moved(inst.App)
			}
			failed(inst.App, err)
			continue
		}
		if h.followerRecovers(inst) {
			continue // The watch replaces one that stays without a connection.
		}
		if primary, err := h.store.Get(inst.LeaderID); err == nil && primary != nil {
			if err := h.recreateFollower(nil, inst, primary); err != nil {
				failed(inst.App, fmt.Errorf("replace it, because it does not stream: %w", err))
			}
		}
	}
	return done
}

// startImageSwap starts the upgrade that makes a new primary on the plugin's
// image in the place of inst, which goes on meanwhile. Nothing else may be done to
// its followers then, and not when it cannot start: another change is running.
func (h *handler) startImageSwap(inst *postgres.Instance, opts postgres.UpgradeOptions) error {
	if h.locks != nil {
		held, err := h.locks.Held()
		if err != nil {
			return err
		}
		if held["upgrade/"+inst.App] {
			return errors.New("another API process is upgrading it or making a new primary for it")
		}
	}
	left, err := h.swapCopies().Of(h.client, inst.App)
	if err != nil {
		return err
	}
	if left != "" {
		return fmt.Errorf("%s, which was made to take its place, is still there. The plugin removes it %d minutes after it was made, unless something uses it or it can have the only copy of the data. Then try again. When it stays and its data are not needed, a cluster admin can remove it: flynn -a %s apps:destroy", left, int(orphanFollowerGrace.Minutes()), left)
	}
	claimed := false
	if err := h.locked(inst.App, func() { claimed = claimImageSwap(h.client, inst.App, imageSwapClaimToken()) }); err != nil {
		return err
	}
	if !claimed {
		return errors.New("another API process is making a new primary for it")
	}
	h.emitTopology(postgres.CodeSwapStarted, inst, inst.App, "", "reason=image-refresh action=create-replica")
	task, err := h.startUpgrade(inst.ID, opts)
	if err == nil {
		h.watchUpgradeTask(inst.App, task.ID)
		return nil
	}
	if !errors.Is(err, postgres.ErrUpgradeInProgress) { // Its claim can be the same one.
		h.emitTopology(postgres.CodeSwapFailed, inst, inst.App, "", "reason=image-refresh err="+err.Error())
		h.endImageSwap(inst.App)
	}
	return err
}

// swapCopies finds what startImageSwap made. Only a copy on the current image
// counts, so that one that a failed swap left behind does not stop a later image.
func (h *handler) swapCopies() pluginkit.SwapCopy {
	return pluginkit.SwapCopy{
		AddOns: addOns, LeaderEnv: "FLYNN_POSTGRES_LEADER", RoleEnv: "FLYNN_POSTGRES_ROLE", Image: controllerArtifactID(h.rolloutImageID()), Instance: postgres.IsolatedInstanceApp,
		Failover: func(env map[string]string) bool {
			return env[postgres.EnvAutoFailover] == "true" || env[postgres.EnvPlatformReplica] == "true"
		},
	}
}

// locked runs change, which writes the whole meta of app, while no switch can
// store itself there.
func (h *handler) locked(app string, change func()) error {
	_, release, err := h.lock(app)
	if err != nil {
		return err
	}
	defer release()
	change()
	return nil
}

func markImageSwap(swapping map[string]bool, inst *postgres.Instance) {
	if swapping == nil || inst == nil {
		return
	}
	swapping[inst.ID] = true
	swapping[inst.App] = true
	for _, fid := range inst.Followers {
		swapping[fid] = true
	}
}

type appListReleaser interface {
	AppList() ([]*ct.App, error)
	GetAppRelease(string) (*ct.Release, error)
}

const imageSwapMetaKey = "flynn-pg-image-swap"

var imageSwapSettle = 500 * time.Millisecond

type appMetaClient interface {
	GetApp(string) (*ct.App, error)
	UpdateAppMeta(*ct.App) error
}

func imageSwapClaimToken() string {
	if id := strings.TrimSpace(os.Getenv("FLYNN_JOB_ID")); id != "" {
		return id
	}
	host, _ := os.Hostname()
	if host = strings.TrimSpace(host); host != "" {
		return host
	}
	return "postgres-api"
}

func claimImageSwap(c appMetaClient, appName, token string) bool {
	if c == nil {
		return true
	}
	appName = strings.TrimSpace(appName)
	token = strings.TrimSpace(token)
	if appName == "" || token == "" {
		return false
	}
	app, err := c.GetApp(appName)
	if err != nil || app == nil {
		return false
	}
	if app.Meta == nil {
		app.Meta = map[string]string{}
	}
	app.Meta[imageSwapMetaKey] = token
	if err := c.UpdateAppMeta(app); err != nil {
		return false
	}
	if imageSwapSettle > 0 {
		time.Sleep(imageSwapSettle)
	}
	app, err = c.GetApp(appName)
	if err != nil || app == nil || app.Meta == nil {
		return false
	}
	return strings.TrimSpace(app.Meta[imageSwapMetaKey]) == token
}

func clearImageSwapClaim(c appMetaClient, appName string) error {
	if c == nil {
		return nil
	}
	app, err := c.GetApp(appName)
	if isNotFound(err) {
		return nil
	}
	if err != nil || app == nil || strings.TrimSpace(app.Meta[imageSwapMetaKey]) == "" {
		return err
	}
	delete(app.Meta, imageSwapMetaKey)
	return c.UpdateAppMeta(app)
}

// endImageSwap gives up the claim of app. As long as it stays, the watch repairs
// no follower of app, so this waits for another change that has the lock.
func (h *handler) endImageSwap(app string) {
	for deadline := time.Now().Add(followerLockWait); ; time.Sleep(manualPoll) {
		_, release, err := h.lock(app)
		if err == nil {
			err = clearImageSwapClaim(h.client, app)
			release()
		}
		if err == nil {
			return
		}
		if time.Now().After(deadline) {
			if h.log != nil {
				h.log.Error("image refresh follower-swap: the claim stays until the next maintenance", "app", app, "err", err)
			}
			return
		}
	}
}

// swapWatches counts the watches that watchUpgradeTask started. They end up to a
// second after their task, and a test waits for them.
var swapWatches sync.WaitGroup

func (h *handler) watchUpgradeTask(app, taskID string) {
	if h == nil || h.store == nil || strings.TrimSpace(taskID) == "" {
		return
	}
	if h.log != nil {
		h.log.Info("image refresh follower-swap started", "app", app, "task", taskID)
	}
	var src *postgres.Instance
	if h.store != nil {
		src, _ = h.store.Get(app)
	}
	swapWatches.Add(1)
	go func() {
		defer swapWatches.Done()
		defer h.endImageSwap(app)
		for {
			task, err := h.store.GetTask(taskID)
			if err != nil || task == nil || task.Status == postgres.TaskDone || task.Status == postgres.TaskFailed {
				if h.log != nil {
					if task != nil && task.Status == postgres.TaskFailed {
						h.log.Error("image refresh follower-swap failed", "app", app, "task", taskID, "err", task.Error)
					} else if task != nil {
						h.log.Info("image refresh follower-swap done", "app", app, "task", taskID)
					}
				}
				if task != nil && (task.Status == postgres.TaskDone || task.Status == postgres.TaskFailed) {
					promoted := ""
					if task.Status == postgres.TaskDone && src != nil {
						if cur, gerr := h.store.Get(src.ID); gerr == nil && cur != nil {
							promoted = cur.App
						}
					}
					code := postgres.CodeSwapDone
					extra := "task=" + taskID
					if task.Status == postgres.TaskFailed {
						code = postgres.CodeSwapFailed
						if task.Error != "" {
							extra += " err=" + task.Error
						}
						inst := src
						if inst == nil {
							inst = &postgres.Instance{App: app, EngineVersion: postgres.EngineVersion()}
						}
						if err := applyImageSwapResult(task.Status, func() error {
							return h.refreshPrimaryInPlace(inst)
						}); err != nil && h.log != nil {
							h.log.Error("image refresh inplace after failed swap", "app", app, "err", err)
						}
					}
					h.emitTopology(code, src, app, promoted, extra)
				}
				return
			}
			time.Sleep(time.Second)
		}
	}()
}

func (h *handler) imageRefreshCandidates() []*postgres.Instance {
	seen := map[string]bool{}
	var out []*postgres.Instance
	add := func(inst *postgres.Instance) {
		if inst == nil || !postgres.IsolatedInstanceApp(inst.App) {
			return
		}
		key := inst.ID
		if key == "" {
			key = inst.App
		}
		if key == "" || seen[key] {
			return
		}
		seen[key] = true
		if inst.App != "" {
			seen[inst.App] = true
		}
		out = append(out, inst)
	}
	if h.store != nil {
		for _, inst := range h.store.All() {
			if h.client != nil {
				if _, err := pluginkit.InstanceApp(h.client, inst.App, postgres.IsolatedInstanceApp); errors.Is(err, pluginkit.ErrNoInstance) {
					continue // A tenant's app has the name now.
				}
			}
			add(inst)
		}
	}
	if h.client == nil {
		return out
	}
	apps, err := h.client.AppList()
	if err != nil {
		return out
	}
	for _, app := range apps {
		if app == nil {
			continue
		}
		add(loadLivePostgres(h.client, app.Name))
	}
	return out
}

// refreshPrimaryInPlace restarts a primary on the current image when a swap did
// not work. It does nothing while a switch of the primary is not settled.
func (h *handler) refreshPrimaryInPlace(inst *postgres.Instance) error {
	fill, err := h.backfill()
	if err != nil {
		return err
	}
	check, release, err := h.claim(inst.App)
	if err != nil {
		return err
	}
	defer release()
	if err := h.refuseStored(inst.App); err != nil {
		return err
	}
	rel, err := h.client.GetAppRelease(inst.App)
	if err != nil || !isolatedImageStale(rel, controllerArtifactID(h.rolloutImageID()), inst.EngineVersion, fill) {
		return err
	}
	if role := postgres.Role(rel.Env["FLYNN_POSTGRES_ROLE"]); role == postgres.RoleFollower || role == postgres.RoleDeposed {
		return nil // Another instance was promoted in its place, so it stays stopped.
	}
	return h.restartOnImage(inst, fill, false, check)
}

// refreshInstanceImage is refreshIsolatedPluginImage of a follower, with the engine
// version of the release recorded in the store. It does nothing during a switch of
// inst.
func (h *handler) refreshInstanceImage(inst *postgres.Instance) error {
	fill, err := h.backfill()
	if err != nil {
		return err
	}
	check, release, err := h.claim(inst.App)
	if err != nil {
		return err
	}
	defer release()
	if err := h.refuseStored(inst.App); err != nil {
		return err
	}
	if why, err := h.ownData(inst); err != nil {
		return fmt.Errorf("it is not known whether it has data that its primary lacks: %w", err)
	} else if why != "" {
		return fmt.Errorf("it is not restarted on the current image: %s", why)
	}
	leader, err := h.primaryNow(inst)
	if err != nil {
		return err
	}
	if err := refreshIsolatedPluginImage(h.client, h.settleAdoption(check), h.rolloutImageID(), inst, leader, fill); err != nil {
		return err
	}
	h.store.SetEngineVersion(inst.App, inst.EngineVersion)
	return nil
}

// primaryNow is the primary that the release of fol names, as its own release has it, or nil
// when it is gone.
func (h *handler) primaryNow(fol *postgres.Instance) (*postgres.Instance, error) {
	rel, err := h.instanceRelease(fol)
	if err != nil {
		return nil, err
	}
	name := strings.TrimSpace(rel.Env["FLYNN_POSTGRES_LEADER"])
	if name == "" {
		return nil, nil
	}
	leader, err := h.liveInstance(name)
	if isNotFound(err) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read the primary %s of %s: %w", name, fol.App, err)
	}
	return leader, nil
}

// refreshIsolatedPluginImage moves an existing isolated postgres app, a follower of leader
// (or nil), onto the current plugin squashfs without a logical engine upgrade, with what it
// lacks (fill). plugin:update
// --rebuild only restarts postgres-plugin; this is what picks up
// the GET /metrics/log endpoint in already-provisioned databases. When it does not
// start there it runs on its old release again, and the watch ends a restart whose
// process died (switchRefresh).
func refreshIsolatedPluginImage(c pluginkit.AppController, ad pluginkit.Adoption, imageID string, inst, leader *postgres.Instance, fill pluginkit.Backfill) error {
	if c == nil || inst == nil || strings.TrimSpace(imageID) == "" {
		return nil
	}
	if controllerArtifactID(imageID) == "" {
		return fmt.Errorf("plugin image id must be a controller artifact id, not a release:show URI")
	}
	imageID = controllerArtifactID(imageID)
	if !postgres.IsolatedInstanceApp(inst.App) {
		return fmt.Errorf("postgres plugin must not rewrite tenant app %q", inst.App)
	}
	app, err := pluginkit.InstanceApp(c, inst.App, postgres.IsolatedInstanceApp)
	if err != nil {
		return err
	}
	rel, err := c.GetAppRelease(app.ID)
	if err != nil || rel == nil {
		return err
	}
	if !isolatedImageStale(rel, imageID, inst.EngineVersion, fill) {
		return nil
	}
	ad.Note = map[string]string{noteKind: switchRefresh}
	ad.Prepare = func(rel *ct.Release, _ pluginkit.Identity) error {
		rel.ArtifactIDs = []string{imageID}
		rel.Env["ENGINE_VERSION"] = postgres.EngineVersion()
		rel.Env["POSTGRES_VERSION"] = postgres.EngineVersion()
		stampInstanceMetricsPort(rel.Env)
		postgres.SetPrimaryCA(rel.Env, leader)
		fill.Apply(rel)
		return nil
	}
	err = ad.Promote(c, pluginkit.Identity{}, pluginkit.Identity{App: inst.App})
	if err != nil && !errors.Is(err, pluginkit.ErrKept) {
		return err
	}
	inst.EngineVersion = postgres.EngineVersion()
	return ad.Done(c, app.ID)
}
