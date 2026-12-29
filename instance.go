package postgres

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"net/url"
	"regexp"
	"strings"
	"sync"

	"github.com/randy-girard/flynn/pkg/pluginkit"
)

// ResourceIDEnv is stamped on the isolated instance release so deprovision can
// find the Flynn app after the plugin API restarts (in-memory store is empty).
const ResourceIDEnv = "FLYNN_RESOURCE_ID"

// Role is the replication role of one resource. A follower is its own resource,
// not an extra node inside the leader's app.
type Role string

const (
	RolePrimary    Role = "primary"
	RoleFollower   Role = "follower"
	RoleStandalone Role = "standalone"
	RoleDeposed    Role = "deposed"
)

// ReplicationMode is stored on the follower. Streaming is same-major.
// Logical is the major-upgrade path. Neither resizes the leader in place.
type ReplicationMode string

const (
	ModeStreaming ReplicationMode = "streaming"
	ModeLogical   ReplicationMode = "logical"
)

var (
	ErrNotFound              = errors.New("postgres instance not found")
	ErrReadOnly              = errors.New("follower is read-only")
	ErrFollowFollower        = errors.New("a follower cannot follow another follower")
	ErrNotFollower           = errors.New("only a follower can be promoted or unfollowed")
	ErrNoResize              = errors.New("no in-place resize or upgrade; pg:upgrade follows, waits until caught up, then promotes")
	ErrHasFollowers          = errors.New("cannot remove a resource while it still has followers")
	ErrNotPrimary            = errors.New("only a primary can be upgraded")
	ErrUpgradeInProgress     = errors.New("an upgrade is already running for this instance")
	ErrUpgradeFollower       = errors.New("followers are recreated after the new primary is promoted; do not upgrade a follower")
	ErrFollowLogical         = errors.New("followers use streaming replication on the same engine version; use pg:upgrade for a major-version swap")
	ErrFollowVersion         = errors.New("a follower must run the same engine version as its primary; use pg:upgrade to swap to a new version")
	ErrAutoFailoverNoHost    = errors.New("auto-failover followers need another live node; this cluster has only the primary's host")
	ErrAutoFailoverExists    = errors.New("this primary already has an auto-failover follower")
	ErrAutoFailoverFollow    = errors.New("auto-failover requires a follower (--follow)")
	ErrPlatformReplicaExists = errors.New("this primary already has a platform replica")
)

const EnvAutoFailover = "FLYNN_POSTGRES_AUTO_FAILOVER"

// EnvReaderUser and EnvReaderPassword are a follower's own tenant login in
// its isolated (plugin-owned) release, so the API can rebuild it after a
// restart. They never go to the tenant resource env.
const (
	EnvReaderUser     = "FLYNN_POSTGRES_READER_USER"
	EnvReaderPassword = "FLYNN_POSTGRES_READER_PASSWORD"
)

// EnvNextPassword is, in an instance's own release, the password its app role
// is about to get after an unfollow (DATA-53). It is gone once POSTGRES_PASSWORD
// has it.
const EnvNextPassword = "FLYNN_POSTGRES_NEXT_PASSWORD"

// EnvHadMore is in the release of a follower that had more than the follower that a promote or a
// failover made its primary: the WAL position of that one then, and its own. What is between
// them is lost with the promote, and the follower gets a new copy.
const EnvHadMore = "FLYNN_POSTGRES_HAD_MORE"

// MaxLocks is the max_locks_per_transaction that an instance gets, and EnvMaxLocks asks
// start.sh for it on a primary whose data has less. A follower gets it at each start, and
// has to have it first: with less than its primary it stops replaying (DATA-80).
const (
	MaxLocks    = 1024
	EnvMaxLocks = "FLYNN_POSTGRES_MAX_LOCKS"
)

// User is a role that exists only in one instance's state.
type User struct {
	Name     string `json:"name"`
	Password string `json:"-"`
	Database string `json:"database,omitempty"`
}

// Database is a database name inside one instance.
type Database struct {
	Name string
}

// Row is a replicated data change. Tests use it instead of a live server.
type Row struct {
	DB    string
	Key   string
	Value string
}

// Attachment binds one app to this resource. Env holds every *_URL injected
// for the app. Those keys cannot be changed with env:set while attached.
type Attachment struct {
	App string
	As  string
	URL string
	Env map[string]string
}

// AttachmentInfo is one tenant app using this database, for pg:info and the
// dashboard overview. As is the primary env name (FLYNN_POSTGRESQL_AMBER_URL
// or --as ANALYTICS_URL). Keys lists every matching *_URL on that app.
type AttachmentInfo struct {
	App   string   `json:"app"`
	ID    string   `json:"id,omitempty"`
	As    string   `json:"as,omitempty"`
	Keys  []string `json:"keys,omitempty"`
	Owner bool     `json:"owner,omitempty"`
}

// Instance is one Postgres resource: one Flynn app, one volume, one node.
type Instance struct {
	ID                string
	Tenant            string
	App               string
	Volume            string
	Superuser         string
	SuperuserPassword string
	AppUser           string
	AppPassword       string
	// ReaderUser and ReaderPassword are a follower's own read-only login.
	// Tenants attached to the follower use it; AppUser stays the replicated
	// leader app role the plugin and replication use. Empty for primaries,
	// upgrade copies, and followers made before NEW-06.
	ReaderUser     string
	ReaderPassword string
	// NextPassword goes into the instance's release as EnvNextPassword.
	NextPassword string `json:"-"`
	// HadMore is EnvHadMore in the instance's release.
	HadMore string `json:"-"`
	// LostAfter is EnvLostAfter in the release of a deposed primary.
	LostAfter string `json:"-"`
	// Deposed is EnvDeposed in the release of a deposed primary.
	Deposed string `json:"-"`
	// Starting is set while this process creates the instance's app. Until
	// then a missing app does not mean that the instance was deleted.
	Starting bool `json:"-"`
	// LoginCanWait is for a follower that is needed although its primary may not take its login
	// now: writes wait for it.
	LoginCanWait bool `json:"-"`
	// CopyOf goes into the metadata of the instance's app: which data it copies.
	CopyOf  string `json:"-"`
	Nodes   int
	Runtime string
	// Disk is the data volume size in bytes from the provider config
	// (addons:create --disk or the runtime's disk). Zero sizes the volume
	// from the published runtime, or the leader's volume for a follower.
	Disk int64
	// CPU (milliCPU) and Memory (bytes) are the provider config cpu and
	// memory (addons:create --cpu/--memory or the runtime's). Zero sizes
	// the job from the published runtime, or the leader's limits for a
	// follower of an unpublished (custom) runtime.
	CPU    int64
	Memory int64
	// Own is the size that a follower keeps from the one that it replaces, nil when
	// it takes that of its leader. Then Runtime, Disk, CPU and Memory do not count.
	Own             *pluginkit.OwnSize `json:"-"`
	EngineVersion   string
	Role            Role
	LeaderID        string
	Mode            ReplicationMode
	ReadOnly        bool
	LagBytes        int64
	BackupCopied    int64
	BackupTotal     int64
	CatchupMax      int64
	ServiceHost     string
	Databases       []Database
	Users           []User
	Rows            []Row
	Attachments     []Attachment
	Followers       []string
	AutoFailover    bool
	PlatformReplica bool
	ReplicaPending  bool
	// ServiceAlias is an extra discoverd name the promoted job registers
	// (the previous primary's app) so existing DATABASE_URL hosts keep resolving.
	ServiceAlias string
	// TLSCA is this instance's CA PEM (POSTGRES_TLS_CA_CERT). The plugin's
	// own connections verify the server against it (sslmode=verify-full).
	TLSCA   string
	seq     int64
	applied int64
}

// Info is the pg:info view.
type Info struct {
	ID              string           `json:"id"`
	Role            Role             `json:"role"`
	LeaderID        string           `json:"leader_id,omitempty"`
	Followers       []string         `json:"followers,omitempty"`
	LagBytes        int64            `json:"lag_bytes"`
	ReadOnly        bool             `json:"read_only"`
	Nodes           int              `json:"nodes"`
	Runtime         string           `json:"runtime"`
	EngineVersion   string           `json:"engine_version,omitempty"`
	Mode            ReplicationMode  `json:"replication,omitempty"`
	App             string           `json:"app"`
	Volume          string           `json:"volume"`
	Host            string           `json:"host"`
	Follows         string           `json:"follows,omitempty"`
	AutoFailover    bool             `json:"auto_failover,omitempty"`
	PlatformReplica bool             `json:"platform_replica,omitempty"`
	ReplicaPending  bool             `json:"replica_pending,omitempty"`
	Attachments     []AttachmentInfo `json:"attachments,omitempty"`
	// CrashLoop says that the instance ends again and again.
	CrashLoop string `json:"crash_loop,omitempty"`
	// TLS says whether it refuses clients without TLS, and else which are connected.
	TLS string `json:"tls,omitempty"`
	// CutOff says what a primary with followers does when its host is cut off.
	CutOff string `json:"cut_off,omitempty"`
	// Synchronous says whether each commit of a primary waits for a follower, and since when writes
	// wait because that one is not there.
	Synchronous string `json:"synchronous,omitempty"`
	// Failovers says what the failovers that led to this primary can have lost, each one that
	// can (LostWrites). It is there as long as the volume with these writes is.
	Failovers []string `json:"failovers,omitempty"`
	// OldPrimaries says of each primary that a promote or a failover replaced on the way to this
	// one when the plugin removes it, or why it stays (DATA-144).
	OldPrimaries []string `json:"old_primaries,omitempty"`
	*pluginkit.ImageStatus
}

// ProvisionRequest creates a primary, or a follower when Follow is set.
type ProvisionRequest struct {
	// OwnerAccount is the account the controller stamped on an unattached
	// provision (no App). AccountOwns authorizes its follow.
	OwnerAccount    string
	Tenant          string
	App             string
	As              string
	Follow          string
	Mode            ReplicationMode
	Runtime         string
	Disk            int64
	CPU             int64
	Memory          int64
	Own             *pluginkit.OwnSize // Instance.Own
	ForUpgrade      bool
	AutoFailover    bool
	PlatformReplica bool
	// Replaces is the failover target whose place the new one takes. Both are
	// targets until it is gone: the copy can take long.
	Replaces string
	// ReaderUser and ReaderPassword, when set, are kept as the follower's
	// login instead of a new one: a replacement follower inherits the login
	// its predecessor's tenants already use.
	ReaderUser     string
	ReaderPassword string
	// Starting says that the caller creates the app next and then calls
	// Started, or Forget when that fails.
	Starting bool
}

// PromoteResult is a promoted follower plus the previous leader, which remains.
type PromoteResult struct {
	Promoted       *Instance
	PreviousLeader *Instance
	Rewritten      []Attachment
	// Warning is what the user has to check.
	Warning string `json:",omitempty"`
}

// Store is the in-memory state machine. It does not start Postgres.
type Store struct {
	mu          sync.Mutex
	byID        map[string]*Instance
	providerURL string
	contacts    []string
	// NameTaken reports app names that already exist outside this process.
	NameTaken func(name string) bool
	// LoadMissing loads a live instance (postgresql-concave-48291) after this
	// process restarts. Follow looks up by app name; the in-memory map is empty.
	LoadMissing func(idOrApp string) *Instance
	forgets     int // how often Forget ran
	// TenantOwns, when set, is the second opinion on a follow request when
	// the in-memory leader does not name the requester (an instance adopted
	// after a restart has no Tenant or Attachments). It must answer from the
	// controller's records of the requesting app's own resources.
	TenantOwns func(leader *Instance, app string) bool
	// AccountOwns, when set, authorizes a follow with no requesting app
	// (addons:create --unattached --follow): the controller resource of the
	// leader must be owned by account.
	AccountOwns func(leader *Instance, account string) bool

	tasks           map[string]*Task
	upgradeByLeader map[string]string
	liveProgress    LiveProgressFunc
}

// Primaries are isolated instances that are not followers.
func (s *Store) Primaries() []*Instance {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []*Instance
	for _, inst := range s.byID {
		if inst == nil || inst.Role == RoleFollower {
			continue
		}
		out = append(out, inst.snapshot())
	}
	return out
}

// All returns every isolated instance, including followers.
func (s *Store) All() []*Instance {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []*Instance
	for _, inst := range s.byID {
		if inst == nil {
			continue
		}
		out = append(out, inst.snapshot())
	}
	return out
}

// NewStore returns a store aimed at this plugin's discoverd host.
func NewStore() *Store {
	return &Store{
		byID:            map[string]*Instance{},
		providerURL:     ProviderURL(),
		tasks:           map[string]*Task{},
		upgradeByLeader: map[string]string{},
	}
}

// SetProviderURL overrides the provider endpoint. The platform appliance host is rejected.
func (s *Store) SetProviderURL(raw string) error {
	if err := EndpointAllowed(raw); err != nil {
		return err
	}
	s.mu.Lock()
	s.providerURL = raw
	s.mu.Unlock()
	return nil
}

// Contacts lists provider endpoints used by provision. Tests assert the appliance is absent.
func (s *Store) Contacts() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]string, len(s.contacts))
	copy(out, s.contacts)
	return out
}

// Provision creates an isolated instance. Follow copies the leader, then stays caught up.
//
// A follow request is tenant-scoped: the leader must be visible to the
// requesting tenant (req.Tenant, else req.App) or Provision returns
// ErrNotFound, the same answer as an unknown leader. Plugin-internal flows
// (upgrade, failover, replica replacement) use ProvisionTrusted.
func (s *Store) Provision(req ProvisionRequest) (*Instance, map[string]string, error) {
	return s.provision(req, false)
}

// ProvisionTrusted is Provision for flows the plugin itself drives against a
// leader it already owns (upgrade follower, failover re-follow, platform
// replica). It skips the tenant visibility check. Never call it with a
// follow target taken from a request body.
func (s *Store) ProvisionTrusted(req ProvisionRequest) (*Instance, map[string]string, error) {
	return s.provision(req, true)
}

func (s *Store) provision(req ProvisionRequest, trusted bool) (*Instance, map[string]string, error) {
	if err := EndpointAllowed(s.providerURL); err != nil {
		return nil, nil, err
	}
	if !trusted && strings.TrimSpace(req.Follow) != "" {
		leader := s.leaderFor(req)
		if leader == nil {
			return nil, nil, ErrNotFound
		}
		req.Follow = leader.ID // The one that was checked, whatever the name means later.
	}
	app := s.uniqueApp()
	s.lockCluster(&req.Follow, &req.Replaces)
	defer s.mu.Unlock()
	return s.provisionLocked(app, req)
}

func (s *Store) provisionLocked(app string, req ProvisionRequest) (*Instance, map[string]string, error) {
	s.contacts = append(s.contacts, s.providerURL)

	var leader *Instance
	if req.Follow != "" {
		leader = s.lookupLocked(req.Follow)
		if leader == nil {
			return nil, nil, ErrNotFound
		}
		if leader.Role == RoleFollower || leader.ReadOnly {
			return nil, nil, ErrFollowFollower
		}
	}
	if req.AutoFailover && leader == nil {
		return nil, nil, ErrAutoFailoverFollow
	}
	if req.PlatformReplica && leader == nil {
		return nil, nil, ErrAutoFailoverFollow
	}
	replaces := s.isTargetOf(req.Replaces, leader)
	if req.AutoFailover && autoFailoverFollowerLocked(s, leader) != nil && !replaces {
		return nil, nil, ErrAutoFailoverExists
	}
	if req.PlatformReplica && platformReplicaLocked(s, leader) != nil && !replaces {
		return nil, nil, ErrPlatformReplicaExists
	}

	id := newID()
	inst := &Instance{
		ID:                id,
		Tenant:            firstNonEmpty(req.Tenant, req.App),
		App:               app,
		Volume:            "vol-" + id,
		Superuser:         "su_" + id,
		SuperuserPassword: "supw_" + newID(),
		AppUser:           "app_" + id,
		AppPassword:       NewAppPassword(),
		Nodes:             DefaultNodes,
		Runtime:           defaultRuntime(req.Runtime),
		Disk:              req.Disk,
		CPU:               req.CPU,
		Memory:            req.Memory,
		Own:               req.Own,
		EngineVersion:     EngineVersion(),
		Role:              RolePrimary,
		Starting:          req.Starting,
	}
	inst.ServiceHost = "leader." + inst.App + ".discoverd"
	if hostOf(inst.ServiceHost) == PlatformApplianceHost {
		return nil, nil, ErrPlatformAppliance
	}
	inst.Databases = []Database{{Name: DefaultDatabaseName()}}

	if leader != nil {
		mode := req.Mode
		if req.ForUpgrade {
			if mode == "" {
				mode = ModeLogical
			}
		} else {
			if mode != "" && mode != ModeStreaming {
				return nil, nil, ErrFollowLogical
			}
			mode = ModeStreaming
			if !SameEngineVersion(leader.EngineVersion, inst.EngineVersion) {
				return nil, nil, ErrFollowVersion
			}
		}
		if mode != ModeStreaming && mode != ModeLogical {
			return nil, nil, fmt.Errorf("replication mode %q must be streaming or logical", mode)
		}
		inst.Role = RoleFollower
		inst.ReadOnly = true
		inst.LeaderID = leader.ID
		inst.Mode = mode
		// Replication copies pg_authid, so the instance login stays the
		// leader's app role. A follower tenants can attach to also gets its
		// own read-only login (NEW-06), created on the leader before the
		// follower starts. An upgrade copy is promoted with an attachment
		// rewrite and is never attached as a follower, and a platform
		// replica is not an add-on, so neither needs one.
		inst.AppUser = leader.AppUser
		inst.AppPassword = leader.AppPassword
		if !req.ForUpgrade && !req.PlatformReplica {
			inst.ReaderUser = "ro_" + id
			inst.ReaderPassword = "ropw_" + newID()
			if ru, rp := strings.TrimSpace(req.ReaderUser), strings.TrimSpace(req.ReaderPassword); ru != "" && rp != "" {
				inst.ReaderUser = ru
				inst.ReaderPassword = rp
			}
		}
		inst.Databases = append([]Database(nil), leader.Databases...)
		inst.Users = append([]User(nil), leader.Users...)
		inst.Rows = append([]Row(nil), leader.Rows...)
		inst.applied = leader.seq
		leader.Followers = append(leader.Followers, inst.ID)
		if strings.TrimSpace(req.Runtime) == "" {
			inst.Runtime = leader.Runtime
		}
		inst.AutoFailover = req.AutoFailover
		inst.PlatformReplica = req.PlatformReplica
	}

	s.byID[inst.ID] = inst
	var env map[string]string
	if req.App != "" {
		env = s.attachLocked(inst, req.App, req.As, true)
	}
	return inst.snapshot(), env, nil
}

// lock takes the lock, with the instances refs in the store. It asks the controller
// for those that are missing (LoadMissing) before: every other request waits for the
// lock, and the controller can be slow (NEW-168). The controller also knows an instance
// by names that the store does not have: such a ref becomes the ID in the store.
func (s *Store) lock(refs ...*string) { s.lockLoaded(false, refs) }

// lockCluster is lock for refs, for their leaders, and for the followers of them all.
func (s *Store) lockCluster(refs ...*string) { s.lockLoaded(true, refs) }

func (s *Store) lockLoaded(cluster bool, refs []*string) {
	ids, leaders := make([]string, len(refs)), make([]string, len(refs))
	for i, ref := range refs {
		inst := s.load(*ref)
		if inst == nil {
			continue
		}
		ids[i] = inst.ID
		if !cluster {
			continue
		}
		followers := inst.Followers
		if leader := s.load(inst.LeaderID); leader != nil {
			leaders[i] = leader.ID
			followers = append(followers, leader.Followers...)
		}
		for _, id := range followers {
			s.load(id)
		}
	}
	s.mu.Lock()
	for i, ref := range refs {
		if ids[i] != "" && s.lookupLocked(*ref) == nil {
			*ref = ids[i]
		}
		if inst := s.lookupLocked(*ref); inst != nil && leaders[i] != "" && s.lookupLocked(inst.LeaderID) == nil {
			inst.LeaderID = leaders[i]
		}
	}
}

// load returns a copy of the instance ref, nil when there is none. It asks the
// controller, without the lock, for one that is not in the store, and keeps it.
func (s *Store) load(ref string) *Instance {
	ref = strings.TrimSpace(ref)
	for {
		inst, forgets := s.known(ref)
		if inst != nil || ref == "" || s.LoadMissing == nil {
			return inst
		}
		live := s.LoadMissing(ref)
		if live == nil {
			return nil
		}
		if inst := s.keep(ref, live, forgets); inst != nil {
			return inst
		}
	}
}

func (s *Store) known(ref string) (inst *Instance, forgets int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if inst = s.lookupLocked(ref); inst != nil {
		inst = inst.snapshot()
	}
	return inst, s.forgets
}

// keep puts the instance live, which the controller has for ref, in the store. Nil
// when the store forgot one since forgets: it can be this one, and is deleted then.
func (s *Store) keep(ref string, live *Instance, forgets int) *Instance {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.forgets != forgets {
		return nil
	}
	if inst := s.lookupLocked(ref); inst != nil {
		return inst.snapshot() // Another request was faster.
	}
	if strings.TrimSpace(live.ID) == "" {
		live.ID = firstNonEmpty(live.App, ref)
	}
	if inst := s.lookupLocked(live.App); inst != nil {
		mergeLiveInstance(inst, live)
		return inst.snapshot()
	}
	s.byID[live.ID] = live
	return live.snapshot()
}

// followerRefs is what the primaries in the store call their followers.
func (s *Store) followerRefs() (refs []string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, inst := range s.byID {
		if inst != nil && inst.Role == RolePrimary {
			refs = append(refs, inst.Followers...)
		}
	}
	return refs
}

// leaderFor returns the instance that req follows, nil when there is none or when the
// tenant of req may not copy it. It asks the controller, so call it without the lock.
func (s *Store) leaderFor(req ProvisionRequest) *Instance {
	leader := s.load(req.Follow)
	if leader == nil {
		return nil
	}
	if requester := firstNonEmpty(req.Tenant, req.App); requester != "" {
		if leader.visibleTo(requester) || s.TenantOwns != nil && s.TenantOwns(leader, requester) {
			return leader
		}
		return nil
	}
	if account := strings.TrimSpace(req.OwnerAccount); account != "" && s.AccountOwns != nil && s.AccountOwns(leader, account) {
		return leader
	}
	return nil
}

// lookupLocked finds a resource by id or by isolated app name (postgresql-concave-48291).
func (s *Store) lookupLocked(idOrApp string) *Instance {
	if idOrApp = strings.TrimSpace(idOrApp); idOrApp == "" {
		return nil
	}
	return s.findLocked(idOrApp)
}

func (s *Store) findLocked(idOrApp string) *Instance {
	if inst := s.byID[idOrApp]; inst != nil {
		return inst
	}
	var found *Instance
	for _, inst := range s.byID {
		if inst == nil || inst.App != idOrApp {
			continue
		}
		if found == nil || len(inst.Users) > len(found.Users) || len(inst.Databases) > len(found.Databases) {
			found = inst
		}
	}
	return found
}

func mergeLiveInstance(dst, src *Instance) {
	if dst == nil || src == nil || dst == src {
		return
	}
	if dst.AppUser == "" {
		dst.AppUser = src.AppUser
	}
	if dst.AppPassword == "" {
		dst.AppPassword = src.AppPassword
	}
	if dst.ReaderUser == "" && src.ReaderUser != "" {
		dst.ReaderUser = src.ReaderUser
		dst.ReaderPassword = src.ReaderPassword
	}
	if dst.ServiceHost == "" {
		dst.ServiceHost = src.ServiceHost
	}
	if src.TLSCA != "" {
		dst.TLSCA = src.TLSCA
	}
	if dst.App == "" {
		dst.App = src.App
	}
	if src.EngineVersion != "" {
		dst.EngineVersion = src.EngineVersion
	}
	if dst.Tenant == "" {
		dst.Tenant = src.Tenant
	}
	// Another API process may have run the failover that gave it the name.
	if src.ServiceAlias != "" {
		dst.ServiceAlias = src.ServiceAlias
	}
	if len(dst.Databases) == 0 && len(src.Databases) > 0 {
		dst.Databases = append([]Database(nil), src.Databases...)
	}
	if len(dst.Users) == 0 && len(src.Users) > 0 {
		dst.Users = append([]User(nil), src.Users...)
	}
	if len(dst.Attachments) == 0 && len(src.Attachments) > 0 {
		dst.Attachments = append([]Attachment(nil), src.Attachments...)
	}
}

// SetServiceAlias records the service name the instance took over in a
// failover, "" for its own name, and returns the instance as it is now. It
// does nothing for an instance the store does not have.
func (s *Store) SetServiceAlias(id, alias string) *Instance {
	s.mu.Lock()
	defer s.mu.Unlock()
	inst := s.findLocked(id)
	if inst == nil {
		return nil
	}
	inst.ServiceAlias = strings.TrimSpace(alias)
	return inst.snapshot()
}

// SyncLiveRole records the role and the leader an instance's release has. The
// other API process, with its own store, may have changed them.
func (s *Store) SyncLiveRole(id string, role Role, leaderID string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	inst := s.findLocked(id)
	if inst == nil || role == "" || (inst.Role == role && inst.LeaderID == leaderID) {
		return
	}
	if old := s.findLocked(inst.LeaderID); old != nil {
		old.Followers = removeID(removeID(old.Followers, inst.ID), inst.App)
	}
	inst.Role = role
	inst.LeaderID = leaderID
	inst.ReadOnly = role == RoleFollower || role == RoleDeposed
	if role == RoleFollower {
		inst.ServiceAlias = ""
		s.linkFollowerLocked(inst)
		return
	}
	inst.Mode = ""
	inst.LagBytes = 0
	inst.AutoFailover = false
}

// Get returns a copy of the instance.
func (s *Store) Get(id string) (*Instance, error) {
	s.lock(&id)
	defer s.mu.Unlock()
	inst := s.lookupLocked(id)
	if inst == nil {
		return nil, ErrNotFound
	}
	return inst.snapshot(), nil
}

// Adopt inserts a live isolated instance discovered from the controller after
// this process restarted. Existing IDs are merged, not replaced.
func (s *Store) Adopt(inst *Instance) *Instance {
	if s == nil || inst == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	live := inst.snapshot()
	if strings.TrimSpace(live.ID) == "" {
		live.ID = firstNonEmpty(live.App)
	}
	if live.ID == "" {
		return nil
	}
	if existing := s.findLocked(firstNonEmpty(live.App, live.ID)); existing != nil {
		mergeLiveInstance(existing, live)
		if existing.LeaderID == "" {
			existing.LeaderID = live.LeaderID
		}
		if existing.Role == "" {
			existing.Role = live.Role
		}
		if live.Role == RoleFollower && existing.Role == RoleFollower {
			existing.ReadOnly = true
			if live.AutoFailover {
				existing.AutoFailover = true
			}
		}
		s.linkFollowerLocked(existing)
		return existing.snapshot()
	}
	s.byID[live.ID] = live
	s.linkFollowerLocked(live)
	return live.snapshot()
}

// Known is the instance this store has, without asking the controller.
func (s *Store) Known(ref string) *Instance {
	ref = strings.TrimSpace(ref)
	s.mu.Lock()
	defer s.mu.Unlock()
	inst := s.findLocked(ref)
	if ref == "" || inst == nil {
		return nil
	}
	return inst.snapshot()
}

// Started records that the instance's app exists.
func (s *Store) Started(id string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if inst := s.findLocked(id); inst != nil {
		inst.Starting = false
	}
}

// Refresh makes the store say what live, read from the instance's release,
// says about the role, the leader and the logins (DATA-55). Adopt only fills
// gaps. What a release does not have stays: the ID, the tenant, the
// attachments, the users, and that a primary is an unfollowed copy.
func (s *Store) Refresh(live *Instance) *Instance {
	s.mu.Lock()
	defer s.mu.Unlock()
	inst := s.findLocked(live.App)
	if inst == nil {
		if inst = s.byID[live.ID]; inst == nil {
			inst = live.snapshot()
			s.byID[inst.ID] = inst
		}
	}
	mergeLiveInstance(inst, live)
	if live.ServiceHost != "" {
		inst.ServiceHost = live.ServiceHost
	}
	if live.AppUser != "" && live.AppPassword != "" {
		inst.AppUser, inst.AppPassword = live.AppUser, live.AppPassword
	}
	if live.ReaderUser != "" {
		inst.ReaderUser, inst.ReaderPassword = live.ReaderUser, live.ReaderPassword
	}
	if live.EngineVersion != "" {
		inst.EngineVersion = live.EngineVersion
	}
	if live.Role != RolePrimary || inst.Role != RoleStandalone {
		inst.Role = live.Role
	}
	inst.ReadOnly = live.ReadOnly
	inst.AutoFailover = live.AutoFailover
	inst.PlatformReplica = live.PlatformReplica
	inst.HadMore, inst.LostAfter, inst.Deposed = live.HadMore, live.LostAfter, live.Deposed
	inst.ServiceAlias = ""
	if live.Role == RolePrimary {
		// A retired primary keeps the name in its release, for the promote that
		// retired it, but does not serve it any more.
		inst.ServiceAlias = live.ServiceAlias
	}
	// The watch also sets it for a primary that waits for a host.
	inst.ReplicaPending = inst.ReplicaPending || live.ReplicaPending
	leaderID := live.LeaderID
	if leader := s.findLocked(leaderID); leader != nil {
		leaderID = leader.ID
	}
	if inst.Role != RoleFollower || inst.LeaderID != leaderID {
		for _, other := range s.byID {
			if other != nil {
				other.Followers = removeFollowerRef(other.Followers, inst)
			}
		}
	}
	inst.LeaderID = leaderID
	if inst.Role != RoleFollower {
		inst.Mode = ""
		inst.LagBytes, inst.BackupCopied, inst.BackupTotal, inst.CatchupMax = 0, 0, 0, 0
	} else if inst.Mode == "" {
		inst.Mode = ModeStreaming
	}
	s.linkFollowerLocked(inst)
	return inst.snapshot()
}

func (s *Store) linkFollowerLocked(fol *Instance) {
	if fol == nil || fol.Role != RoleFollower || strings.TrimSpace(fol.LeaderID) == "" {
		return
	}
	leader := s.findLocked(fol.LeaderID)
	if leader == nil {
		return
	}
	for _, fid := range leader.Followers {
		if fid == fol.ID || fid == fol.App {
			return
		}
	}
	leader.Followers = append(leader.Followers, fol.ID)
}

// FollowerApps is the isolated app names still replicating from id (NAME or ID).
func (s *Store) FollowerApps(id string) []string {
	s.lock(&id)
	defer s.mu.Unlock()
	inst := s.lookupLocked(id)
	if inst == nil {
		return nil
	}
	seen := map[string]bool{}
	var names []string
	add := func(name string) {
		name = strings.TrimSpace(name)
		if name == "" || name == inst.App || name == inst.ID || seen[name] {
			return
		}
		seen[name] = true
		names = append(names, name)
	}
	kept := inst.Followers[:0]
	for _, fid := range inst.Followers {
		fol := s.findLocked(fid)
		if fol == nil {
			continue
		}
		kept = append(kept, fid)
		add(firstNonEmpty(fol.App, fol.ID))
	}
	inst.Followers = kept
	for _, other := range s.byID {
		// A retired primary names the one that replaced it.
		if other == nil || other.ID == inst.ID || other.Role == RoleDeposed {
			continue
		}
		if other.LeaderID == inst.ID || other.LeaderID == inst.App {
			add(firstNonEmpty(other.App, other.ID))
		}
	}
	return names
}

// ReconcileFollowers drops in-memory replica records that are no longer on
// the cluster (the other web job may have deprovisioned them). liveApps is
// isolated instance names still pointing at this primary.
func (s *Store) ReconcileFollowers(id string, liveApps []string) {
	s.lock(&id)
	defer s.mu.Unlock()
	inst := s.lookupLocked(id)
	if inst == nil {
		return
	}
	keep := map[string]bool{}
	for _, name := range liveApps {
		name = strings.TrimSpace(name)
		if name != "" {
			keep[name] = true
		}
	}
	liveFollower := func(fol *Instance, fid string) bool {
		if keep[strings.TrimSpace(fid)] {
			return true
		}
		if fol == nil {
			return false
		}
		return fol.Starting || keep[fol.App] || keep[fol.ID]
	}
	kept := inst.Followers[:0]
	for _, fid := range inst.Followers {
		fol := s.findLocked(fid)
		if !liveFollower(fol, fid) {
			if fol != nil {
				delete(s.byID, fol.ID)
			}
			continue
		}
		kept = append(kept, fid)
	}
	inst.Followers = kept
	var gone []string
	for _, other := range s.byID {
		if other == nil || other.ID == inst.ID {
			continue
		}
		if other.Role == RoleDeposed || other.LeaderID != inst.ID && other.LeaderID != inst.App {
			continue
		}
		if liveFollower(other, other.App) {
			continue
		}
		gone = append(gone, other.ID)
	}
	for _, gid := range gone {
		delete(s.byID, gid)
	}
}

// DeleteBlockedBy is the follower instance names that prevent deleting inst.
// Followers can always be deleted. A primary or standalone copy cannot while
// those names are still replicating from it.
func DeleteBlockedBy(inst *Instance, followerApps []string) []string {
	if inst == nil || inst.Role == RoleFollower {
		return nil
	}
	out := make([]string, 0, len(followerApps))
	for _, name := range followerApps {
		name = strings.TrimSpace(name)
		if name == "" {
			continue
		}
		out = append(out, name)
	}
	return out
}

// CanDeleteResource is nil when inst may be deprovisioned: a follower, or a
// primary/standalone with no remaining followers.
func CanDeleteResource(inst *Instance, followerApps []string) error {
	if inst == nil {
		return ErrNotFound
	}
	blocked := DeleteBlockedBy(inst, followerApps)
	if len(blocked) == 0 {
		return nil
	}
	return fmt.Errorf("%w: %s", ErrHasFollowers, strings.Join(blocked, ", "))
}

// Forget drops an instance from the in-memory store after deprovision.
func (s *Store) Forget(id string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.forgets++
	inst := s.findLocked(id)
	if inst == nil {
		return
	}
	for _, other := range s.byID {
		if other == nil || other == inst {
			continue
		}
		other.Followers = removeFollowerRef(other.Followers, inst)
	}
	delete(s.byID, inst.ID)
}

// Info is pg:info for one resource.
func (s *Store) Info(id string) (Info, error) {
	s.lockCluster(&id)
	defer s.mu.Unlock()
	inst := s.lookupLocked(id)
	if inst == nil {
		return Info{}, ErrNotFound
	}
	followers := append([]string(nil), inst.Followers...)
	follows := ""
	if inst.Role == RoleFollower && inst.LeaderID != "" {
		if leader := s.lookupLocked(inst.LeaderID); leader != nil {
			follows = firstNonEmpty(leader.App, leader.ID)
		} else {
			follows = inst.LeaderID
		}
	}
	return Info{
		ID:              inst.ID,
		Role:            inst.Role,
		LeaderID:        inst.LeaderID,
		Followers:       followers,
		LagBytes:        inst.LagBytes,
		ReadOnly:        inst.ReadOnly,
		Nodes:           inst.Nodes,
		Runtime:         inst.Runtime,
		EngineVersion:   inst.EngineVersion,
		Mode:            inst.Mode,
		App:             inst.App,
		Volume:          inst.Volume,
		Host:            inst.ServiceHost,
		Follows:         follows,
		AutoFailover:    inst.AutoFailover,
		PlatformReplica: inst.PlatformReplica,
		ReplicaPending:  inst.ReplicaPending,
		Attachments:     attachmentInfos(inst),
	}, nil
}

// AddDatabase creates a database that exists only on this instance.
func (s *Store) AddDatabase(id, name string) error {
	name = strings.TrimSpace(name)
	if err := ValidDatabaseName(name); err != nil {
		return err
	}
	s.lock(&id)
	defer s.mu.Unlock()
	inst := s.lookupLocked(id)
	if inst == nil {
		return ErrNotFound
	}
	if inst.ReadOnly {
		return ErrReadOnly
	}
	for _, db := range inst.Databases {
		if db.Name == name {
			return fmt.Errorf("database %s already exists", name)
		}
	}
	inst.Databases = append(inst.Databases, Database{Name: name})
	s.replicateMetaLocked(inst)
	return nil
}

// AddUser creates a user that exists only on this instance.
func (s *Store) AddUser(id, name, password, database string) error {
	name = strings.TrimSpace(name)
	if err := ValidUserName(name); err != nil {
		return err
	}
	if ReservedReaderName(name) {
		return fmt.Errorf("%s is reserved for a follower's login", name)
	}
	if strings.TrimSpace(password) == "" {
		return errors.New("password is required")
	}
	database = strings.TrimSpace(database)
	if database != "" {
		if err := ValidDatabaseName(database); err != nil {
			return err
		}
	}
	s.lock(&id)
	defer s.mu.Unlock()
	inst := s.lookupLocked(id)
	if inst == nil {
		return ErrNotFound
	}
	if inst.ReadOnly {
		return ErrReadOnly
	}
	for _, u := range inst.Users {
		if u.Name == name {
			return fmt.Errorf("user %s already exists", name)
		}
	}
	inst.Users = append(inst.Users, User{Name: name, Password: password, Database: database})
	s.replicateMetaLocked(inst)
	return nil
}

// DropUser removes a login created on this instance. The instance PGUSER stays.
func (s *Store) DropUser(id, name string) error {
	name = strings.TrimSpace(name)
	if err := ValidUserName(name); err != nil {
		return err
	}
	s.lock(&id)
	defer s.mu.Unlock()
	inst := s.lookupLocked(id)
	if inst == nil {
		return ErrNotFound
	}
	if inst.ReadOnly {
		return ErrReadOnly
	}
	if inst.AppUser != "" && strings.EqualFold(inst.AppUser, name) {
		return fmt.Errorf("cannot drop the instance login %s", name)
	}
	if s.followerReaderLocked(name) {
		return fmt.Errorf("cannot drop %s: it is a follower's login", name)
	}
	kept := inst.Users[:0]
	found := false
	for _, u := range inst.Users {
		if strings.EqualFold(u.Name, name) {
			found = true
			continue
		}
		kept = append(kept, u)
	}
	if !found {
		return fmt.Errorf("user %s not found", name)
	}
	inst.Users = kept
	s.replicateMetaLocked(inst)
	return nil
}

// Users returns roles stored on this instance. Superuser is not included.
func (s *Store) Users(id string) ([]User, error) {
	s.lock(&id)
	defer s.mu.Unlock()
	inst := s.lookupLocked(id)
	if inst == nil {
		return nil, ErrNotFound
	}
	return append([]User(nil), inst.Users...), nil
}

// Databases returns database names stored on this instance.
func (s *Store) Databases(id string) ([]Database, error) {
	s.lock(&id)
	defer s.mu.Unlock()
	inst := s.lookupLocked(id)
	if inst == nil {
		return nil, ErrNotFound
	}
	return append([]Database(nil), inst.Databases...), nil
}

// Write changes data on a writable instance and replicates to caught-up followers.
func (s *Store) Write(id, db, key, val string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	inst := s.byID[id]
	if inst == nil {
		return ErrNotFound
	}
	if inst.ReadOnly {
		return ErrReadOnly
	}
	inst.seq++
	row := Row{DB: db, Key: key, Value: val}
	inst.Rows = append(inst.Rows, row)
	for _, fid := range inst.Followers {
		fol := s.byID[fid]
		if fol == nil || fol.Role != RoleFollower || fol.LeaderID != inst.ID {
			continue
		}
		if fol.LagBytes > 0 {
			continue
		}
		fol.Rows = append(fol.Rows, row)
		fol.applied = inst.seq
	}
	return nil
}

// Rows returns a copy of replicated rows.
func (s *Store) Rows(id string) ([]Row, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	inst := s.byID[id]
	if inst == nil {
		return nil, ErrNotFound
	}
	return append([]Row(nil), inst.Rows...), nil
}

// SetLag installs a fake follower lag. Zero catches the follower up to the leader.
func (s *Store) SetLag(id string, bytes int64) error {
	if bytes < 0 {
		return errors.New("lag must be >= 0")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	inst := s.byID[id]
	if inst == nil {
		return ErrNotFound
	}
	if inst.Role != RoleFollower {
		return ErrNotFollower
	}
	inst.LagBytes = bytes
	if bytes > inst.CatchupMax {
		inst.CatchupMax = bytes
	}
	if bytes == 0 {
		s.catchUpLocked(inst)
	}
	return nil
}

// Promote makes the follower writable, ends the follow, and rewrites the
// previous leader's attachment URLs. pg:upgrade uses it for its copy; the
// old leader is handled by the upgrade.
func (s *Store) Promote(id string) (*PromoteResult, error) {
	return s.promote(id, false, false)
}

// Switchover is a manual promote of a plain follower (NEW-51): the follower
// becomes the primary, the previous leader's attachment URLs are rewritten
// to it (Rewritten), the leader's other followers follow it, and the
// previous leader is deposed (stopped, never writable again). The caller
// stops the old job and moves the tenant env in the controller.
func (s *Store) Switchover(id string) (*PromoteResult, error) {
	return s.promote(id, false, true)
}

// PromoteKeepingService promotes without rewriting attachment URLs. The
// promoted instance registers the previous primary's discoverd name so
// DATABASE_URL keeps leader.<original>.discoverd.
func (s *Store) PromoteKeepingService(id string) (*PromoteResult, error) {
	return s.promote(id, true, true)
}

func (s *Store) promote(id string, keepService, retire bool) (*PromoteResult, error) {
	s.lockCluster(&id)
	defer s.mu.Unlock()
	fol := s.lookupLocked(id)
	if fol == nil {
		return nil, ErrNotFound
	}
	if fol.Role != RoleFollower || fol.LeaderID == "" {
		return nil, ErrNotFollower
	}
	leader := s.lookupLocked(fol.LeaderID)
	if leader == nil {
		return nil, ErrNotFound
	}
	s.catchUpLocked(fol)
	var rewritten []Attachment
	if !keepService {
		newURL := fol.appURL()
		for i := range leader.Attachments {
			leader.Attachments[i].URL = newURL
			leader.Attachments[i].Env = envTo(leader.Attachments[i].Env, newURL)
			rewritten = append(rewritten, leader.Attachments[i])
		}
	} else if name := leader.StableService(); name != "" {
		fol.ServiceAlias = name
	}
	leader.Followers = removeFollowerRef(leader.Followers, fol)
	failover := fol.AutoFailover || fol.PlatformReplica
	fol.Role = RolePrimary
	fol.ReadOnly = false
	fol.LeaderID = ""
	fol.Mode = ""
	fol.LagBytes = 0
	fol.AutoFailover = false
	fol.PlatformReplica = false
	if retire {
		s.retargetUserFollowersLocked(leader, fol)
	}
	if retire || failover {
		leader.Role = RoleDeposed
		leader.ReadOnly = true
		leader.LeaderID = fol.ID
	}
	if failover {
		fol.ReplicaPending = true
	}
	return &PromoteResult{
		Promoted:       fol.snapshot(),
		PreviousLeader: leader.snapshot(),
		Rewritten:      rewritten,
	}, nil
}

// Unfollow stops replication and leaves a standalone writable copy.
func (s *Store) Unfollow(id string) (*Instance, error) {
	s.lock(&id)
	defer s.mu.Unlock()
	fol := s.lookupLocked(id)
	if fol == nil {
		return nil, ErrNotFound
	}
	if fol.Role != RoleFollower || fol.LeaderID == "" {
		return nil, ErrNotFollower
	}
	if leader := s.byID[fol.LeaderID]; leader != nil {
		leader.Followers = removeFollowerRef(leader.Followers, fol)
	}
	fol.Role = RoleStandalone
	fol.ReadOnly = false
	fol.LeaderID = ""
	fol.Mode = ""
	fol.LagBytes = 0
	fol.AutoFailover, fol.PlatformReplica = false, false
	return fol.snapshot(), nil
}

// Attach adds one env var for app. A second app can use a different name.
func (s *Store) Attach(id, app, as string) (map[string]string, error) {
	app = strings.TrimSpace(app)
	if app == "" {
		return nil, errors.New("app is required")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	inst := s.byID[id]
	if inst == nil {
		return nil, ErrNotFound
	}
	return cloneEnv(s.attachLocked(inst, app, as, false)), nil
}

// Detach removes the app's attachment and its env var.
func (s *Store) Detach(id, app string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	inst := s.byID[id]
	if inst == nil {
		return ErrNotFound
	}
	next := inst.Attachments[:0]
	found := false
	for _, a := range inst.Attachments {
		if a.App == app {
			found = true
			continue
		}
		next = append(next, a)
	}
	if !found {
		return fmt.Errorf("app %s is not attached", app)
	}
	inst.Attachments = next
	return nil
}

// EnvForApp is the single *_URL injected into app, or an empty map.
func (s *Store) EnvForApp(id, app string) (map[string]string, error) {
	s.lock(&id)
	defer s.mu.Unlock()
	inst := s.lookupLocked(id)
	if inst == nil {
		return nil, ErrNotFound
	}
	for _, a := range inst.Attachments {
		if a.App == app {
			if len(a.Env) > 0 {
				return cloneEnv(a.Env), nil
			}
			return AttachmentEnv(a.As, a.URL), nil
		}
	}
	return map[string]string{}, nil
}

// ForApp returns instances visible to one tenant app. Other tenants are omitted.
func (s *Store) ForApp(app string) []*Instance {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []*Instance
	for _, inst := range s.byID {
		if inst.visibleTo(app) {
			out = append(out, inst.snapshot())
		}
	}
	return out
}

// Resize is rejected. The supported path is follow, wait, promote.
func (s *Store) Resize(string, string) error {
	return ErrNoResize
}

// CheckEnvSet applies pluginkit.RejectAttachedEnvChange for the app's
// current attachment: its keys can be neither set nor unset until detach.
func (s *Store) CheckEnvSet(id, app string, updates map[string]*string) error {
	env, err := s.EnvForApp(id, app)
	if err != nil {
		return err
	}
	return pluginkit.RejectAttachedEnvChange(env, updates)
}

func (s *Store) attachLocked(inst *Instance, app, as string, newProvision bool) map[string]string {
	for i := range inst.Attachments {
		if inst.Attachments[i].App == app {
			url := inst.attachURL()
			inst.Attachments[i].URL = url
			inst.Attachments[i].Env = envTo(inst.Attachments[i].Env, url)
			if len(inst.Attachments[i].Env) > 0 {
				return cloneEnv(inst.Attachments[i].Env)
			}
			return AttachmentEnv(inst.Attachments[i].As, url)
		}
	}
	env := AttachmentKeys(as, "DATABASE_URL", inst.App, inst.attachURL(), func(k string) bool {
		return s.urlKeyTaken(app, k)
	}, newProvision)
	stem := ""
	for k := range env {
		if postgresColorURLKey(k) || (strings.HasSuffix(k, "_URL") && k != "DATABASE_URL") {
			stem = strings.TrimSuffix(k, "_URL")
			break
		}
	}
	if stem == "" {
		stem = attachmentName(as)
	}
	inst.Attachments = append(inst.Attachments, Attachment{App: app, As: stem, URL: inst.attachURL(), Env: env})
	return cloneEnv(env)
}

func (s *Store) urlKeyTaken(app, key string) bool {
	for _, inst := range s.byID {
		if inst == nil {
			continue
		}
		for _, a := range inst.Attachments {
			if a.App != app {
				continue
			}
			if a.As+"_URL" == key {
				return true
			}
			if _, ok := a.Env[key]; ok {
				return true
			}
		}
	}
	return false
}

func (s *Store) catchUpLocked(fol *Instance) {
	if fol.LeaderID == "" {
		fol.LagBytes = 0
		return
	}
	leader := s.byID[fol.LeaderID]
	if leader == nil {
		return
	}
	fol.Databases = append([]Database(nil), leader.Databases...)
	fol.Users = append([]User(nil), leader.Users...)
	fol.Rows = append([]Row(nil), leader.Rows...)
	fol.applied = leader.seq
	fol.LagBytes = 0
}

func (s *Store) replicateMetaLocked(inst *Instance) {
	for _, fid := range inst.Followers {
		fol := s.byID[fid]
		if fol == nil || fol.Role != RoleFollower || fol.LeaderID != inst.ID || fol.LagBytes > 0 {
			continue
		}
		fol.Databases = append([]Database(nil), inst.Databases...)
		fol.Users = append([]User(nil), inst.Users...)
	}
}

func (i *Instance) visibleTo(app string) bool {
	if app == "" {
		return false
	}
	if i.Tenant == app || i.App == app {
		return true
	}
	for _, a := range i.Attachments {
		if a.App == app {
			return true
		}
	}
	return false
}

// ConnectionURL is the URL a tenant attachment gets: the follower's own
// reader login while it follows, otherwise the instance login.
func (i *Instance) ConnectionURL() string { return i.attachURL() }

func (i *Instance) attachURL() string {
	if i != nil && i.Role == RoleFollower && strings.TrimSpace(i.ReaderUser) != "" && strings.TrimSpace(i.ReaderPassword) != "" {
		clone := *i
		clone.AppUser = i.ReaderUser
		clone.AppPassword = i.ReaderPassword
		return clone.appURL()
	}
	return i.appURL()
}

// MaintenanceURL is the TCP URL the plugin API uses for CREATE DATABASE,
// CREATE ROLE, and DROP ROLE. Isolated instances revoke CONNECT on the
// postgres catalog database, so this is the tenant database — not /postgres.
func (i *Instance) MaintenanceURL() string {
	return VerifyFullURL(i.appURL(), i.TLSCA)
}

// InstanceFromEnv rebuilds a live isolated instance from its Flynn app release.
// Follow uses this when the API process no longer has the in-memory leader.
// Tenant apps (app-one, shop) are not instances even when they carry
// DATABASE_URL or FLYNN_POSTGRES pointing at the datastore.
func InstanceFromEnv(id, app string, env map[string]string) *Instance {
	if env == nil {
		return nil
	}
	promoteAttachmentEnv(env)
	if strings.TrimSpace(env["FLYNN_POSTGRES"]) == "" && strings.TrimSpace(env["POSTGRES_URL"]) == "" && strings.TrimSpace(env["DATABASE_URL"]) == "" && strings.TrimSpace(env["POSTGRES_USER"]) == "" && strings.TrimSpace(env["PGUSER"]) == "" {
		return nil
	}
	name := firstNonEmpty(env["FLYNN_POSTGRES"], app)
	if !IsolatedInstanceApp(name) {
		return nil
	}
	if strings.TrimSpace(app) != "" && !IsolatedInstanceApp(app) {
		return nil
	}
	resourceID := strings.TrimSpace(env[ResourceIDEnv])
	db := firstNonEmpty(env["POSTGRES_DB"], env["PGDATABASE"])
	user := firstNonEmpty(env["POSTGRES_USER"], env["PGUSER"])
	pass := firstNonEmpty(env["POSTGRES_PASSWORD"], env["PGPASSWORD"])
	host := strings.TrimSpace(env["PGHOST"])
	for _, key := range []string{"POSTGRES_URL", "DATABASE_URL"} {
		raw := strings.TrimSpace(env[key])
		if raw == "" {
			continue
		}
		u, err := url.Parse(raw)
		if err != nil {
			continue
		}
		if key == "DATABASE_URL" && !strings.HasPrefix(strings.ToLower(u.Scheme), "postgres") {
			continue
		}
		if user == "" && u.User != nil {
			user = u.User.Username()
			if pass == "" {
				pass, _ = u.User.Password()
			}
		} else if pass == "" && u.User != nil {
			pass, _ = u.User.Password()
		}
		if host == "" {
			host = u.Hostname()
		}
		if db == "" {
			db = strings.Trim(u.Path, "/")
		}
	}
	if host == "" && name != "" {
		host = "leader." + name + ".discoverd"
	}
	inst := &Instance{
		ID:            firstNonEmpty(resourceID, id, name),
		App:           name,
		AppUser:       user,
		AppPassword:   pass,
		Nodes:         DefaultNodes,
		Role:          RolePrimary,
		ServiceHost:   host,
		EngineVersion: firstNonEmpty(env["ENGINE_VERSION"], env["POSTGRES_VERSION"]),
		TLSCA:         strings.TrimSpace(env[EnvTLSCACert]),
	}
	if db != "" {
		inst.Databases = []Database{{Name: db}}
	}
	role := strings.TrimSpace(env["FLYNN_POSTGRES_ROLE"])
	if strings.EqualFold(role, "primary") || strings.EqualFold(role, "standalone") {
		inst.Role = RolePrimary
		inst.ReadOnly = false
		inst.LeaderID = ""
	} else if strings.EqualFold(role, "deposed") {
		inst.Role = RoleDeposed
		inst.ReadOnly = true
		inst.LeaderID = firstNonEmpty(env["FLYNN_POSTGRES_LEADER"], inst.LeaderID)
		inst.LostAfter = strings.TrimSpace(env[EnvLostAfter])
		inst.Deposed = strings.TrimSpace(env[EnvDeposed])
	} else if strings.TrimSpace(env["FLYNN_POSTGRES_PRIMARY_URL"]) != "" || strings.EqualFold(role, "follower") || strings.TrimSpace(env["FLYNN_POSTGRES_LEADER"]) != "" {
		inst.Role = RoleFollower
		inst.ReadOnly = true
		inst.LeaderID = firstNonEmpty(env["FLYNN_POSTGRES_LEADER"], inst.LeaderID)
		inst.AutoFailover = envBool(env[EnvAutoFailover])
		inst.PlatformReplica = envBool(env[EnvPlatformReplica])
		inst.HadMore = strings.TrimSpace(env[EnvHadMore])
	}
	inst.PlatformReplica = inst.PlatformReplica || envBool(env[EnvPlatformReplica])
	inst.ServiceAlias = strings.TrimSpace(env[EnvServiceAlias])
	inst.ReplicaPending = envBool(env["FLYNN_POSTGRES_REPLICA_PENDING"])
	if ru, rp := strings.TrimSpace(env[EnvReaderUser]), strings.TrimSpace(env[EnvReaderPassword]); ru != "" && rp != "" {
		inst.ReaderUser = ru
		inst.ReaderPassword = rp
	}
	if inst.Role == RolePrimary {
		inst.AutoFailover = false
	}
	return inst
}

// promoteAttachmentEnv copies pre-prefix keys (POSTGRES_ROLE) onto
// FLYNN_POSTGRES_ROLE so a release written before the rename still loads.
func promoteAttachmentEnv(env map[string]string) {
	if env == nil {
		return
	}
	pairs := [][2]string{
		{"FLYNN_POSTGRES_ROLE", "POSTGRES_ROLE"},
		{"FLYNN_POSTGRES_LEADER", "POSTGRES_LEADER"},
		{"FLYNN_POSTGRES_PRIMARY_URL", "POSTGRES_PRIMARY_URL"},
		{"FLYNN_POSTGRES_REPLICA_PENDING", "REPLICA_PENDING"},
		{"FLYNN_POSTGRES_AUTO_FAILOVER", "AUTO_FAILOVER"},
	}
	for _, p := range pairs {
		if strings.TrimSpace(env[p[0]]) == "" && strings.TrimSpace(env[p[1]]) != "" {
			env[p[0]] = env[p[1]]
		}
	}
}

func envBool(v string) bool {
	switch strings.ToLower(strings.TrimSpace(v)) {
	case "1", "true", "yes":
		return true
	}
	return false
}

// StableService is the discoverd service apps and followers keep using.
// A promoted primary inherits the previous stable name, not only the
// immediate predecessor's own app name.
func (i *Instance) StableService() string {
	if i == nil {
		return ""
	}
	if a := strings.TrimSpace(i.ServiceAlias); a != "" {
		return a
	}
	return strings.TrimSpace(i.App)
}

// StableServiceHost is leader.<stable>.discoverd. Without an alias this is
// the instance's own service host.
func (i *Instance) StableServiceHost() string {
	if i == nil {
		return ""
	}
	if strings.TrimSpace(i.ServiceAlias) == "" {
		if h := strings.TrimSpace(i.ServiceHost); h != "" {
			return h
		}
	}
	name := i.StableService()
	if name == "" {
		return ""
	}
	return "leader." + name + ".discoverd"
}

// ReplicationURL is the primary URL a follower should use. It stays on the
// stable discoverd name after failover.
func (i *Instance) ReplicationURL() string {
	if i == nil {
		return ""
	}
	host := i.StableServiceHost()
	if host == "" || host == strings.TrimSpace(i.ServiceHost) {
		return i.appURL()
	}
	clone := *i
	clone.ServiceHost = host
	return clone.appURL()
}

func (i *Instance) appURL() string {
	db := "postgres"
	if len(i.Databases) > 0 && i.Databases[0].Name != "" {
		db = i.Databases[0].Name
	}
	u := url.URL{
		Scheme:   "postgres",
		User:     url.UserPassword(i.AppUser, i.AppPassword),
		Host:     i.ServiceHost + ":5432",
		Path:     "/" + db,
		RawQuery: "sslmode=require",
	}
	return u.String()
}

func (i *Instance) snapshot() *Instance {
	out := *i
	out.Databases = append([]Database(nil), i.Databases...)
	out.Users = append([]User(nil), i.Users...)
	out.Rows = append([]Row(nil), i.Rows...)
	out.Attachments = append([]Attachment(nil), i.Attachments...)
	out.Followers = append([]string(nil), i.Followers...)
	return &out
}

func (i *Instance) HasCredential(secret string) bool {
	if secret == "" {
		return false
	}
	if i.SuperuserPassword == secret || i.AppPassword == secret || i.ReaderPassword == secret {
		return true
	}
	for _, u := range i.Users {
		if u.Password == secret {
			return true
		}
	}
	for _, a := range i.Attachments {
		if strings.Contains(a.URL, secret) {
			return true
		}
	}
	return false
}

func defaultRuntime(name string) string {
	name = strings.TrimSpace(name)
	if name == "" {
		return "standard-1"
	}
	return name
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if strings.TrimSpace(v) != "" {
			return v
		}
	}
	return ""
}

func hostOf(hostport string) string {
	if i := strings.IndexByte(hostport, ':'); i >= 0 {
		return hostport[:i]
	}
	return hostport
}

func removeID(ids []string, id string) []string {
	out := ids[:0]
	for _, cur := range ids {
		if cur != id {
			out = append(out, cur)
		}
	}
	return out
}

func removeFollowerRef(ids []string, fol *Instance) []string {
	if fol == nil {
		return ids
	}
	out := ids[:0]
	for _, cur := range ids {
		if cur == "" {
			continue
		}
		if cur == fol.ID || cur == fol.App {
			continue
		}
		out = append(out, cur)
	}
	return out
}

// envTo is the keys of env with the value url. The snapshots of an instance
// share env, so it stays as it is.
func envTo(env map[string]string, url string) map[string]string {
	out := make(map[string]string, len(env))
	for k := range env {
		out[k] = url
	}
	return out
}

func cloneEnv(env map[string]string) map[string]string {
	out := make(map[string]string, len(env))
	for k, v := range env {
		out[k] = v
	}
	return out
}

// NewAppPassword is a new password for an instance's app role.
func NewAppPassword() string { return "apppw_" + newID() }

func newID() string {
	b := make([]byte, 8)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

var readerNameRE = regexp.MustCompile(`(?i)^ro_[0-9a-f]{16}$`)

// ReservedReaderName reports whether name has the form of a generated
// follower login (ro_<instance id>). No other user may take such a name.
func ReservedReaderName(name string) bool {
	return readerNameRE.MatchString(strings.TrimSpace(name))
}

// IsFollowerReader reports whether name is the login of a follower in this
// store (NEW-06). The role lives on the leader too, so the dashboard must not
// drop it there.
func (s *Store) IsFollowerReader(name string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.followerReaderLocked(name)
}

func (s *Store) followerReaderLocked(name string) bool {
	name = strings.TrimSpace(name)
	if name == "" {
		return false
	}
	for _, inst := range s.byID {
		if inst != nil && strings.EqualFold(inst.ReaderUser, name) {
			return true
		}
	}
	return false
}

// SetAppPassword records the password of the instance's app role.
func (s *Store) SetAppPassword(id, password string) error {
	s.lock(&id)
	defer s.mu.Unlock()
	inst := s.lookupLocked(id)
	if inst == nil {
		return ErrNotFound
	}
	inst.AppPassword = strings.TrimSpace(password)
	return nil
}

// SetReaderLogin records a follower's own read-only login (NEW-52: a
// follower made before NEW-06 gets one at maintenance). Empty values clear it.
func (s *Store) SetReaderLogin(id, user, password string) error {
	s.lock(&id)
	defer s.mu.Unlock()
	inst := s.lookupLocked(id)
	if inst == nil {
		return ErrNotFound
	}
	inst.ReaderUser = strings.TrimSpace(user)
	inst.ReaderPassword = strings.TrimSpace(password)
	return nil
}
