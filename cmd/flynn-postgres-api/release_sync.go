package main

import (
	"errors"
	"fmt"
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

// finishPromote is a promote of an instance that is a primary already: this
// process or another one promoted it, and moving the apps may have failed.
// It moves the apps of the primary the promote retired.
func (h *handler) finishPromote(fol *postgres.Instance) (*postgres.PromoteResult, error) {
	rel, err := h.instanceRelease(fol)
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(rel.Env[postgres.EnvServiceAlias]) != "" {
		// It took over its old primary's name: no app has to move.
		res := &postgres.PromoteResult{}
		if fol.Role == postgres.RoleFollower {
			if res, err = h.store.PromoteKeepingService(fol.ID); err != nil {
				return nil, err
			}
		}
		h.syncFromEnv(fol, rel.Env)
		res.Promoted, err = h.store.Get(fol.ID)
		return res, err
	}
	retired, err := h.retiredBy(fol)
	if err != nil {
		return nil, fmt.Errorf("%s is the primary, but the primary it replaced could not be looked up, so its apps may not all be moved: %w; run pg:promote %s again to finish", fol.App, err, fol.App)
	}
	res := &postgres.PromoteResult{Promoted: fol, PreviousLeader: retired}
	if fol.Role == postgres.RoleFollower {
		// Another process promoted or unfollowed it. A promote marks the old
		// primary before it restarts fol, so without one fol was unfollowed,
		// and the primary it followed keeps its apps.
		if retired == nil {
			h.syncFromEnv(fol, rel.Env)
			res.Promoted, err = h.store.Get(fol.ID)
			return res, err
		}
		h.store.SyncLiveRole(fol.ID, postgres.RoleFollower, retired.ID)
		if res, err = h.store.Switchover(fol.ID); err != nil {
			return nil, err
		}
	}
	return res, h.switchoverApps(res)
}

// retiredBy is the deposed primary a switchover to inst retired, nil when
// there is none. A process that did not run the switchover, or restarted
// since, finds it by its release.
func (h *handler) retiredBy(inst *postgres.Instance) (*postgres.Instance, error) {
	for _, cand := range h.store.All() {
		if cand != nil && cand.Role == postgres.RoleDeposed && (cand.LeaderID == inst.ID || cand.LeaderID == inst.App) {
			// Its release may still lack the mark.
			return cand, h.stampIsolatedRole(cand)
		}
	}
	apps, err := h.client.AppList()
	if err != nil {
		return nil, err
	}
	for _, app := range apps {
		if app == nil || !postgres.IsolatedInstanceApp(app.Name) || app.Name == inst.App {
			continue
		}
		rel, err := h.client.GetAppRelease(app.ID)
		if errors.Is(err, controller.ErrNotFound) || errors.Is(err, ct.ErrNotFound) {
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("read the release of %s: %w", app.Name, err)
		}
		if rel == nil {
			continue
		}
		cand := postgres.InstanceFromEnv(app.ID, app.Name, rel.Env)
		if cand == nil || cand.Role != postgres.RoleDeposed || (cand.LeaderID != inst.App && cand.LeaderID != inst.ID) {
			continue
		}
		cand.App = app.Name
		return h.syncInstance(h.store.Adopt(cand))
	}
	return nil, nil
}
