package postgres

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/randy-girard/flynn/pkg/pluginkit"
)

// TaskKindUpgrade is follow → wait → promote for the primary, then recreate each follower.
const TaskKindUpgrade = "upgrade"

// Task status values for a background upgrade.
const (
	TaskPending            = "pending"
	TaskFollowing          = "following"
	TaskWaiting            = "waiting"
	TaskPromoting          = "promoting"
	TaskReplacingFollowers = "replacing_followers"
	TaskDone               = "done"
	TaskFailed             = "failed"
)

// DefaultUpgradeTimeout bounds one automated upgrade step (basebackup + catch-up).
const DefaultUpgradeTimeout = 30 * time.Minute

// Task is one background plugin job. Upgrade walks the whole topology.
type Task struct {
	ID         string           `json:"id"`
	Kind       string           `json:"kind"`
	Target     string           `json:"target"`
	FollowerID string           `json:"follower_id,omitempty"`
	Mode       ReplicationMode  `json:"replication,omitempty"`
	Status     string           `json:"status"`
	Error      string           `json:"error,omitempty"`
	StartedAt  time.Time        `json:"started_at"`
	UpdatedAt  time.Time        `json:"updated_at"`
	Progress   *ReplicaProgress `json:"progress,omitempty"`
}

// UpgradeOptions selects replication mode and optional hooks after a follower
// resource exists (live clusters start the isolated job) or an old follower is dropped.
type UpgradeOptions struct {
	Mode        ReplicationMode
	Runtime     string
	Timeout     time.Duration
	AfterFollow func(*Instance) error
	// Switch moves the running jobs: it stops leader, makes fol the primary
	// under leader's name and verifies it. It then changes App, ServiceHost
	// and TLSCA of both. After an error leader serves as before, and the
	// upgrade drops fol, except with ErrKeepCopy (DATA-21).
	Switch func(fol, leader *Instance) error
	// Finished runs when the upgrade is over.
	Finished func()
	// AfterPromote runs when the new primary is recorded. Its error fails the
	// task, but the new primary stays and the followers are still recreated.
	AfterPromote func(*PromoteResult) error
	AfterDrop    func(*Instance) error
	// Replaceable runs before a follower is copied again for the new primary.
	// Its errors are ErrFollowerLeft, ErrPrimaryLeft, or that it cannot tell.
	Replaceable func(old, primary *Instance) error
	// OwnSize is the size of a follower that is not that of leader, its primary
	// before the upgrade, and nil when it has the same one. Its replacement keeps
	// that size (Instance.Own) and its runtime, else it gets those of the new primary.
	OwnSize func(old, leader *Instance) (*pluginkit.OwnSize, error)
	// AfterReplace rewrites tenant attachments from an old follower onto the
	// new replica, then drops the old isolated app. If nil, AfterDrop is used.
	// After an error old is as before, except when nf has its name by then, and
	// the upgrade drops nf, except with ErrKeepCopy. It has the errors of
	// Replaceable too: the copy takes long, and the roles can change meanwhile.
	AfterReplace func(old, nf *Instance) error
	// Replaced runs at the end, when the followers were replaced or stay as they are.
	Replaced func(primary *Instance)
	// DropPrevious deletes the old primary after the new one is serving and
	// attachments have been rewritten. Image refresh uses this. An engine
	// upgrade leaves the old app, stopped and renamed <name>-retired1, for the
	// reaper (pluginkit.RetiredGrace).
	DropPrevious bool
}

// ErrKeepCopy is part of an error of UpgradeOptions.Switch when leader does not
// serve again: the copy may be all there is.
var ErrKeepCopy = errors.New("the copy stays")

var (
	// ErrFollowerLeft says that somebody unfollowed or destroyed a follower
	// during the upgrade. It is not replaced, and that is no failure.
	ErrFollowerLeft = errors.New("it is not a follower of the upgraded database any more")
	// ErrPrimaryLeft says that another instance was promoted in place of the new
	// primary during the upgrade. The followers are those of that one now.
	ErrPrimaryLeft = errors.New("another instance was promoted in its place")
)

// FollowerReplace is one old follower recreated against the new primary.
type FollowerReplace struct {
	Old *Instance
	New *Instance
}

// UpgradeResult is a finished topology upgrade.
type UpgradeResult struct {
	Task              *Task
	Follower          *Instance
	Promoted          *Instance
	PreviousLeader    *Instance
	Rewritten         []Attachment
	ReplacedFollowers []FollowerReplace
	Dropped           []string
}

func (t *Task) snapshot() *Task {
	if t == nil {
		return nil
	}
	out := *t
	if t.Progress != nil {
		p := *t.Progress
		out.Progress = &p
	}
	return &out
}

func (t *Task) done() bool {
	return t != nil && (t.Status == TaskDone || t.Status == TaskFailed)
}

func (s *Store) ensureTaskMaps() {
	if s.tasks == nil {
		s.tasks = map[string]*Task{}
	}
	if s.upgradeByLeader == nil {
		s.upgradeByLeader = map[string]string{}
	}
}

func (s *Store) activeUpgradeLocked(leaderID string) *Task {
	s.ensureTaskMaps()
	id := s.upgradeByLeader[leaderID]
	if id == "" {
		return nil
	}
	task := s.tasks[id]
	if task == nil || task.done() {
		return nil
	}
	return task
}

// GetTask returns a copy of one background task.
func (s *Store) GetTask(id string) (*Task, error) {
	s.mu.Lock()
	s.ensureTaskMaps()
	task := s.tasks[id]
	if task == nil {
		s.mu.Unlock()
		return nil, ErrNotFound
	}
	out := task.snapshot()
	s.mu.Unlock()
	s.attachTaskProgress(out)
	return out, nil
}

// ListTasks returns every background task, newest first.
func (s *Store) ListTasks() []*Task {
	s.mu.Lock()
	s.ensureTaskMaps()
	out := make([]*Task, 0, len(s.tasks))
	for _, task := range s.tasks {
		out = append(out, task.snapshot())
	}
	s.mu.Unlock()
	for i := 0; i < len(out); i++ {
		for j := i + 1; j < len(out); j++ {
			if out[j].StartedAt.After(out[i].StartedAt) {
				out[i], out[j] = out[j], out[i]
			}
		}
	}
	for _, task := range out {
		s.attachTaskProgress(task)
	}
	return out
}

// LatestUpgrade is the newest upgrade task for a primary (id or app name).
func (s *Store) LatestUpgrade(id string) *Task {
	s.lock(&id)
	leader := s.lookupLocked(id)
	if leader == nil {
		s.mu.Unlock()
		return nil
	}
	s.ensureTaskMaps()
	var latest *Task
	if tid := s.upgradeByLeader[leader.ID]; tid != "" {
		if task := s.tasks[tid]; task != nil {
			latest = task.snapshot()
		}
	}
	if latest == nil {
		for _, task := range s.tasks {
			if task.Kind != TaskKindUpgrade || task.Target != leader.ID {
				continue
			}
			if latest == nil || task.StartedAt.After(latest.StartedAt) {
				latest = task.snapshot()
			}
		}
	}
	s.mu.Unlock()
	s.attachTaskProgress(latest)
	return latest
}

func (s *Store) attachTaskProgress(task *Task) {
	if task == nil || task.done() || strings.TrimSpace(task.FollowerID) == "" {
		return
	}
	p, err := s.Progress(task.FollowerID)
	if err != nil {
		return
	}
	task.Progress = &p
}

func (s *Store) setTaskLocked(id, status, errMsg, followerID string) {
	s.ensureTaskMaps()
	task := s.tasks[id]
	if task == nil {
		return
	}
	task.Status = status
	task.Error = errMsg
	if followerID != "" {
		task.FollowerID = followerID
	}
	task.UpdatedAt = time.Now().UTC()
}

// StartUpgrade runs the topology upgrade in the background.
func (s *Store) StartUpgrade(id string, opts UpgradeOptions) (*Task, error) {
	s.lock(&id)
	leader := s.lookupLocked(id)
	if leader == nil {
		s.mu.Unlock()
		return nil, ErrNotFound
	}
	if leader.Role == RoleFollower {
		s.mu.Unlock()
		return nil, ErrNotPrimary
	}
	if s.activeUpgradeLocked(leader.ID) != nil {
		s.mu.Unlock()
		return nil, ErrUpgradeInProgress
	}
	now := time.Now().UTC()
	task := &Task{
		ID:        "upg-" + newID(),
		Kind:      TaskKindUpgrade,
		Target:    leader.ID,
		Mode:      opts.Mode,
		Status:    TaskPending,
		StartedAt: now,
		UpdatedAt: now,
	}
	if task.Mode == "" {
		task.Mode = ModeLogical
	}
	s.ensureTaskMaps()
	s.tasks[task.ID] = task
	s.upgradeByLeader[leader.ID] = task.ID
	leaderID := leader.ID
	nFollowers := len(s.followerIDsLocked(leader))
	taskID, started := task.ID, task.snapshot()
	s.mu.Unlock()

	go s.runUpgrade(leaderID, taskID, opts, nFollowers)
	return started, nil
}

func (s *Store) runUpgrade(leaderID, taskID string, opts UpgradeOptions, nFollowers int) {
	timeout := opts.Timeout
	if timeout <= 0 {
		n := 1 + nFollowers
		if n < 1 {
			n = 1
		}
		timeout = DefaultUpgradeTimeout * time.Duration(n)
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	if opts.Finished != nil {
		defer opts.Finished()
	}
	_, err := s.Upgrade(ctx, leaderID, opts)
	s.mu.Lock()
	defer s.mu.Unlock()
	if err != nil {
		s.setTaskLocked(taskID, TaskFailed, err.Error(), "")
		return
	}
	s.setTaskLocked(taskID, TaskDone, "", "")
}

func (s *Store) followerIDsLocked(leader *Instance) []string {
	if leader == nil {
		return nil
	}
	seen := map[string]bool{}
	var ids []string
	add := func(id string) {
		id = strings.TrimSpace(id)
		if id == "" || id == leader.ID || seen[id] {
			return
		}
		fol := s.findLocked(id)
		if fol == nil {
			return
		}
		if fol.Role != RoleFollower {
			return
		}
		seen[fol.ID] = true
		ids = append(ids, fol.ID)
	}
	for _, fid := range leader.Followers {
		add(fid)
	}
	for _, other := range s.byID {
		if other == nil || other.ID == leader.ID {
			continue
		}
		if other.LeaderID == leader.ID || other.LeaderID == leader.App {
			add(other.ID)
		}
	}
	return ids
}

// Upgrade promotes a new primary on the current image, then recreates each
// existing follower so it replicates from the new primary. Followers are never
// promoted. The new primary takes the place of the old one, which the store
// forgets.
func (s *Store) Upgrade(ctx context.Context, id string, opts UpgradeOptions) (*UpgradeResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	s.lock(&id)
	leader := s.lookupLocked(id)
	if leader == nil {
		s.mu.Unlock()
		return nil, ErrNotFound
	}
	if leader.Role == RoleFollower {
		s.mu.Unlock()
		return nil, ErrNotPrimary
	}
	leaderID := leader.ID
	var oldFollowers []*Instance
	for _, fid := range s.followerIDsLocked(leader) {
		oldFollowers = append(oldFollowers, s.findLocked(fid).snapshot())
	}
	mode := opts.Mode
	if mode == "" {
		mode = ModeLogical
	}
	runtime := opts.Runtime
	s.mu.Unlock()

	s.markUpgrade(leaderID, TaskFollowing, "", "")
	fol, _, err := s.ProvisionTrusted(ProvisionRequest{
		Follow:     leaderID,
		Mode:       mode,
		Runtime:    runtime,
		ForUpgrade: true,
	})
	if err != nil {
		return nil, err
	}
	s.markUpgrade(leaderID, TaskWaiting, "", fol.ID)
	if opts.AfterFollow != nil {
		if err := opts.AfterFollow(fol); err != nil {
			return nil, s.dropUpgradeFollower(fol, opts, err)
		}
	}
	if err := s.Wait(ctx, fol.ID); err != nil {
		return nil, s.dropUpgradeFollower(fol, opts, err)
	}
	s.markUpgrade(leaderID, TaskPromoting, "", fol.ID)
	if opts.Switch != nil {
		previous, err := s.Get(leaderID)
		if err == nil {
			err = opts.Switch(fol, previous)
		}
		if errors.Is(err, ErrKeepCopy) {
			return nil, err
		}
		if err != nil {
			return nil, s.dropUpgradeFollower(fol, opts, err)
		}
		s.recordSwitch(fol, previous)
	}
	promo, err := s.Switchover(fol.ID)
	if err != nil {
		if opts.Switch == nil {
			err = s.dropUpgradeFollower(fol, opts, err)
		}
		return nil, err
	}
	newPrimary, previous := promo.Promoted, promo.PreviousLeader
	s.succeed(previous, newPrimary)
	s.keepFollowers(oldFollowers, previous, newPrimary)
	defer s.Forget(previous.ID)
	// The new primary serves. A failure from here on does not stop the rest.
	var errs []error
	if opts.AfterPromote != nil {
		if err := opts.AfterPromote(promo); err != nil {
			errs = append(errs, err)
		}
		s.syncAdoptedName(newPrimary)
		s.syncAdoptedName(previous)
	}
	res := &UpgradeResult{
		Follower:       fol,
		Promoted:       newPrimary,
		PreviousLeader: previous,
		Rewritten:      promo.Rewritten,
	}
	if len(oldFollowers) > 0 {
		s.markUpgrade(leaderID, TaskReplacingFollowers, "", fol.ID)
	}
	for _, old := range oldFollowers {
		name := old.App
		err := s.replaceUpgradeFollower(ctx, old, newPrimary, runtime, opts, res)
		if errors.Is(err, ErrPrimaryLeft) {
			return nil, fmt.Errorf("%s was upgraded, but %w", newPrimary.App, errors.Join(append([]error{err}, errs...)...))
		}
		if err != nil && !errors.Is(err, ErrFollowerLeft) {
			errs = append(errs, fmt.Errorf("replace follower %s: %w", name, err))
		}
	}
	if opts.DropPrevious && len(errs) == 0 {
		if opts.AfterDrop != nil {
			if err := opts.AfterDrop(previous); err != nil {
				return nil, err
			}
		}
		res.Dropped = append(res.Dropped, previous.App)
	}
	if opts.Replaced != nil {
		if now := s.Known(newPrimary.ID); now != nil {
			newPrimary = now // Its name is that of the old primary.
		}
		opts.Replaced(newPrimary)
	}
	if len(errs) > 0 {
		return nil, fmt.Errorf("%s is upgraded and serves, but: %w", newPrimary.App, errors.Join(errs...))
	}
	s.markUpgrade(leaderID, TaskDone, "", fol.ID)
	return res, nil
}

// replaceUpgradeFollower creates a follower of the new primary for old, a
// follower as it was before the upgrade. When it fails old stays.
func (s *Store) replaceUpgradeFollower(ctx context.Context, old, primary *Instance, runtime string, opts UpgradeOptions, res *UpgradeResult) error {
	primaryID := primary.ID
	if opts.Replaceable != nil {
		if err := opts.Replaceable(old, primary); err != nil {
			return err
		}
	}
	var own *pluginkit.OwnSize
	as := firstNonEmpty(runtime, old.Runtime)
	if opts.OwnSize != nil {
		var err error
		if own, err = opts.OwnSize(old, res.PreviousLeader); err != nil {
			return err
		}
		if as = runtime; own != nil {
			as = old.Runtime
		}
	}
	nf, _, err := s.ProvisionTrusted(ProvisionRequest{
		Follow:          primaryID,
		Mode:            ModeStreaming,
		Runtime:         as,
		Own:             own,
		AutoFailover:    old.AutoFailover,
		PlatformReplica: old.PlatformReplica,
		Replaces:        old.ID,
		Tenant:          old.Tenant,
		ReaderUser:      old.ReaderUser,
		ReaderPassword:  old.ReaderPassword,
	})
	if err != nil {
		return err
	}
	if opts.AfterFollow != nil {
		if err := opts.AfterFollow(nf); err != nil {
			return s.dropUpgradeFollower(nf, opts, err)
		}
	}
	if err := s.Wait(ctx, nf.ID); err != nil {
		return s.dropUpgradeFollower(nf, opts, err)
	}
	if opts.AfterReplace != nil {
		name := old.App
		replaceErr := opts.AfterReplace(old, nf)
		s.syncAdoptedName(nf)
		if replaceErr != nil {
			if nf.App == name {
				// nf has taken over. What failed came after that.
				s.Forget(old.ID)
			} else if !errors.Is(replaceErr, ErrKeepCopy) {
				replaceErr = s.dropUpgradeFollower(nf, opts, replaceErr)
			}
			return replaceErr
		}
	} else if opts.AfterDrop != nil {
		if err := opts.AfterDrop(old); err != nil {
			return err
		}
	}
	s.Forget(old.ID)
	res.ReplacedFollowers = append(res.ReplacedFollowers, FollowerReplace{Old: old, New: nf})
	res.Dropped = append(res.Dropped, old.App)
	return nil
}

// recordSwitch stores the names that Switch gave the two instances. While it
// ran, the watch can have dropped them: their apps had other names.
func (s *Store) recordSwitch(fol, leader *Instance) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, snap := range []*Instance{leader, fol} {
		if s.byID[snap.ID] == nil {
			s.byID[snap.ID] = snap.snapshot()
		}
	}
	s.syncAdoptedNameLocked(leader)
	s.syncAdoptedNameLocked(fol)
	s.linkFollowerLocked(s.byID[fol.ID])
}

// succeed gives the new primary what belongs to the resource, not to the old
// instance: the attachments, the name of an earlier primary that apps still
// use, a pending replica and the upgrade task.
func (s *Store) succeed(previous, next *Instance) {
	s.mu.Lock()
	defer s.mu.Unlock()
	old, cur := s.byID[previous.ID], s.byID[next.ID]
	if old == nil || cur == nil {
		return
	}
	cur.Attachments = append(cur.Attachments, old.Attachments...)
	cur.ReplicaPending = cur.ReplicaPending || old.ReplicaPending
	cur.ServiceAlias = old.ServiceAlias
	s.ensureTaskMaps()
	if tid := s.upgradeByLeader[old.ID]; tid != "" {
		s.upgradeByLeader[cur.ID] = tid
		if task := s.tasks[tid]; task != nil {
			task.Target = cur.ID
		}
	}
	next.Attachments = append([]Attachment(nil), cur.Attachments...)
	next.ReplicaPending, next.ServiceAlias = cur.ReplicaPending, cur.ServiceAlias
}

// keepFollowers makes the followers that the old primary had those of the new
// one. Until its copy is ready each stays what it was, also a failover target.
func (s *Store) keepFollowers(followers []*Instance, from, to *Instance) {
	for _, old := range followers {
		s.load(old.ID)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, old := range followers {
		cur := s.lookupLocked(old.ID)
		if cur == nil || cur.Role != RoleFollower || !slices.Contains([]string{from.ID, from.App, to.ID, to.App}, cur.LeaderID) {
			continue
		}
		cur.LeaderID, cur.AutoFailover, cur.PlatformReplica = to.ID, old.AutoFailover, old.PlatformReplica
		s.linkFollowerLocked(cur)
	}
}

// dropUpgradeFollower removes a replica this upgrade created and did not
// promote or attach. The app must not stay behind as a system app. It returns cause, and says
// so when it stays: it was promoted, or it can have the only copy of the data.
func (s *Store) dropUpgradeFollower(fol *Instance, opts UpgradeOptions, cause error) error {
	if fol == nil {
		return cause
	}
	if opts.AfterDrop != nil {
		if err := opts.AfterDrop(fol); err != nil {
			return fmt.Errorf("%w (the copy %s is not deleted: %w)", cause, fol.App, err)
		}
	}
	s.Forget(fol.ID)
	return cause
}

func (s *Store) markUpgrade(leaderID, status, errMsg, followerID string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.ensureTaskMaps()
	if tid := s.upgradeByLeader[leaderID]; tid != "" {
		s.setTaskLocked(tid, status, errMsg, followerID)
	}
}

// syncAdoptedName copies the app name, service host and CA a hook gave a snapshot
// back into the store. A name adoption renames the live app, so replicas
// started afterwards must follow the adopted service, not the temporary one.
func (s *Store) syncAdoptedName(snap *Instance) {
	if snap == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.syncAdoptedNameLocked(snap)
}

func (s *Store) syncAdoptedNameLocked(snap *Instance) {
	cur := s.byID[snap.ID]
	if cur == nil {
		return
	}
	if app := strings.TrimSpace(snap.App); app != "" {
		cur.App = app
	}
	if host := strings.TrimSpace(snap.ServiceHost); host != "" {
		cur.ServiceHost = host
	}
	if ca := strings.TrimSpace(snap.TLSCA); ca != "" {
		cur.TLSCA = snap.TLSCA
	}
}
