package main

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/randy-girard/flynn-plugin-postgres"
	controller "github.com/randy-girard/flynn/controller/client"
	ct "github.com/randy-girard/flynn/controller/types"
)

// The API runs in more than one process, each with its own store, and a
// restart empties it. The instances' releases say who follows whom now.

// syncInstance records what inst's release says about it and returns it as
// the store then has it. Without the release it fails: this process's store
// may be older than what another process did.
func (h *handler) syncInstance(inst *postgres.Instance) (*postgres.Instance, error) {
	if h.client == nil {
		return inst, nil
	}
	rel, err := h.instanceRelease(inst)
	if err != nil {
		return nil, err
	}
	h.syncFromEnv(inst, rel.Env)
	return h.store.Get(inst.ID)
}

func (h *handler) instanceRelease(inst *postgres.Instance) (*ct.Release, error) {
	rel, err := h.client.GetAppRelease(inst.App)
	if err == nil && rel == nil {
		err = errors.New("no release")
	}
	if err != nil {
		return nil, fmt.Errorf("read the release of %s: %w", inst.App, err)
	}
	return rel, nil
}

// syncFromEnv records the role in inst's release env, its leader, and the
// name it took over in a failover.
func (h *handler) syncFromEnv(inst *postgres.Instance, env map[string]string) {
	role := postgres.Role(strings.ToLower(strings.TrimSpace(env["FLYNN_POSTGRES_ROLE"])))
	if role == "" {
		return
	}
	if role == postgres.RoleStandalone {
		role = postgres.RolePrimary
	}
	leader := ""
	if role != postgres.RolePrimary {
		leader = strings.TrimSpace(env["FLYNN_POSTGRES_LEADER"])
		if l, err := h.store.Get(leader); err == nil && l != nil {
			leader = l.ID
		}
		if leader == "" {
			leader = inst.LeaderID
		}
	}
	h.store.SyncLiveRole(inst.ID, role, leader)
	if role != postgres.RoleFollower {
		h.store.SetServiceAlias(inst.ID, env[postgres.EnvServiceAlias])
	}
}

// isReplica reports whether inst follows or has been replaced by another
// instance.
func isReplica(inst *postgres.Instance) bool {
	return inst.Role == postgres.RoleFollower || inst.Role == postgres.RoleDeposed
}

// liveInstance is an instance as its release has it. This process's store may
// not have it, or have it differently.
type liveInstance struct {
	*postgres.Instance
	env map[string]string
}

// follows reports whether l's release names inst as the instance it follows,
// or was replaced by.
func (l liveInstance) follows(inst *postgres.Instance) bool {
	return inst != nil && l.LeaderID != "" && (l.LeaderID == inst.App || l.LeaderID == inst.ID)
}

// liveInstances is every instance app's release. One that cannot be read
// fails it: it may be the one the caller looks for.
func (h *handler) liveInstances() ([]liveInstance, error) {
	apps, err := h.client.AppList()
	if err != nil {
		return nil, err
	}
	var out []liveInstance
	for _, app := range apps {
		if app == nil || !postgres.IsolatedInstanceApp(app.Name) {
			continue
		}
		rel, err := h.client.GetAppRelease(app.ID)
		if isNotFound(err) || (err == nil && rel == nil) {
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("read the release of %s: %w", app.Name, err)
		}
		if inst := postgres.InstanceFromEnv(app.ID, app.Name, rel.Env); inst != nil {
			inst.App = app.Name
			out = append(out, liveInstance{inst, rel.Env})
		}
	}
	return out, nil
}

func isNotFound(err error) bool {
	return errors.Is(err, controller.ErrNotFound) || errors.Is(err, ct.ErrNotFound)
}

// learn puts l in this process's store as its release has it.
func (h *handler) learn(l liveInstance) *postgres.Instance {
	inst := h.store.Adopt(l.Instance)
	h.syncFromEnv(inst, l.env)
	return inst
}

// learnFollowers puts the followers of primaries in this process's store.
func (h *handler) learnFollowers(all []liveInstance, primaries ...*postgres.Instance) {
	for _, l := range all {
		if l.Role == postgres.RoleFollower && slices.ContainsFunc(primaries, l.follows) {
			h.learn(l)
		}
	}
}

func releaseIsPrimary(rel *ct.Release) bool {
	return strings.EqualFold(strings.TrimSpace(rel.Env["FLYNN_POSTGRES_ROLE"]), "primary")
}

// refuseUnfinished is the promote of an instance that another promote has
// begun to put in place of old. Both are stopped or starting then, so this
// process cannot tell whether that promote still runs in another one.
func refuseUnfinished(fol, old *postgres.Instance) error {
	return fmt.Errorf("promote refused: a promote of %s stopped its primary %s and has not finished. It may be running in another process; retry in a minute. If it is not, pass --force to finish it. Nothing was changed", fol.App, old.App)
}

// finishPromote is a promote of an instance whose release says primary
// already. A promote marks the old primary's release as deposed by fol before
// it restarts fol, so if there is one, the promote may have stopped before
// its end, here or in another process, and goes on from there. Without one,
// fol was unfollowed or its old primary is gone, and nothing changes.
//
// A promote that runs in another process can still be undone, so this
// process's store learns of it only once fol takes writes.
func (h *handler) finishPromote(fol *postgres.Instance, rel *ct.Release, opts promoteOptions) (*postgres.PromoteResult, error) {
	unread := func(err error) error {
		return fmt.Errorf("%s is the primary, but it could not be read whether its promote is complete: %w; run pg:promote %s again to finish", fol.App, err, fol.App)
	}
	all, err := h.liveInstances()
	if err != nil {
		return nil, unread(err)
	}
	var old *liveInstance
	for i, l := range all {
		if l.Role == postgres.RoleDeposed && l.follows(fol) {
			old = &all[i]
			break
		}
	}
	writable := h.alreadyWritable(fol)
	if old == nil {
		if !writable {
			return nil, fmt.Errorf("promote refused: %s is a primary, but it does not answer as one; nothing was changed", fol.App)
		}
		h.syncFromEnv(fol, rel.Env)
		promoted, err := h.store.Get(fol.ID)
		return &postgres.PromoteResult{Promoted: promoted}, err
	}
	alias := strings.TrimSpace(rel.Env[postgres.EnvServiceAlias])
	next := promotedCopy(fol, old.Instance, false)
	next.ServiceAlias = alias
	next.ReplicaPending = releaseReplicaPending(rel)
	if !writable {
		if !opts.Force && !opts.PrimaryDown {
			return nil, refuseUnfinished(fol, old.Instance)
		}
		// Its follower job may still run, on an older release.
		if err := h.fenceIsolatedApp(fol.App); err != nil {
			return nil, fmt.Errorf("promote of %s is not complete: stop its follower job: %w; run pg:promote %s --force again", fol.App, err, fol.App)
		}
		if err := h.promoteIsolatedJob(next); err != nil {
			return nil, fmt.Errorf("promote of %s is not complete: restart it as primary: %w; run pg:promote %s --force again", fol.App, err, fol.App)
		}
	}
	if err := h.verifyWritable(next, 0, false); err != nil {
		return nil, fmt.Errorf("promote of %s is not complete: %w; its old primary %s is stopped. Run pg:promote %s again", fol.App, err, old.App, fol.App)
	}

	was := fol.Role
	prev := h.learn(*old)
	h.learnFollowers(all, old.Instance, prev, fol)
	h.store.SyncLiveRole(fol.ID, postgres.RoleFollower, prev.ID)
	var res *postgres.PromoteResult
	if alias != "" {
		res, err = h.store.PromoteKeepingService(fol.ID)
	} else {
		res, err = h.store.Switchover(fol.ID)
	}
	if err != nil {
		return nil, err
	}
	h.store.SetServiceAlias(fol.ID, alias)
	_ = h.store.SetReplicaPending(fol.ID, next.ReplicaPending)
	if res.Promoted, err = h.store.Get(fol.ID); err != nil {
		return nil, err
	}
	if was == postgres.RoleFollower {
		h.emitPromoted(res, opts)
	}
	return res, h.recordPromotion(res, opts)
}
