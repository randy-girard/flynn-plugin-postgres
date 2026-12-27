package main

import (
	"errors"
	"fmt"
	"strings"

	"github.com/randy-girard/flynn-plugin-postgres"
	ct "github.com/randy-girard/flynn/controller/types"
	"github.com/randy-girard/flynn/pkg/pluginkit"
)

// Web runs two API processes, each with its own store (DATA-55). The controller
// is what they share: an instance's release says its role, its leader and its
// logins, and the app list says which instances exist. A request that depends
// on one of these reads it there first.

// errControllerUnavailable marks a request that could not read the state it
// decides on; writeAPIError answers it with a retryable 503.
var errControllerUnavailable = errors.New("the controller did not answer")

// refreshInstance is the instance ref as its release describes it now. An
// instance whose app is gone or being deleted is ErrNotFound, also when a tenant's
// app has its name now. One that this process is changing right now is returned as
// the store has it.
func (h *handler) refreshInstance(ref string) (*postgres.Instance, error) {
	inst, err := h.store.Get(ref)
	if err != nil || h.client == nil || !postgres.IsolatedInstanceApp(inst.App) || h.changing(inst) {
		return inst, err
	}
	return h.readInstance(inst)
}

func (h *handler) readInstance(inst *postgres.Instance) (*postgres.Instance, error) {
	app, err := pluginkit.InstanceApp(h.client, inst.App, postgres.IsolatedInstanceApp)
	if appGone(err) || errors.Is(err, pluginkit.ErrNoInstance) || instanceDeleting(app) {
		h.forgetInstance(inst)
		return nil, postgres.ErrNotFound
	}
	var rel *ct.Release
	if err == nil {
		rel, err = h.client.GetAppRelease(inst.App)
	}
	if err != nil {
		return nil, fmt.Errorf("%w: read the release of %s: %w", errControllerUnavailable, inst.App, err)
	}
	if rel == nil {
		return inst, nil
	}
	return h.refreshFrom(inst, rel), nil
}

func (h *handler) refreshFrom(inst *postgres.Instance, rel *ct.Release) *postgres.Instance {
	live := postgres.InstanceFromEnv(inst.ID, inst.App, cloneEnv(rel.Env))
	if live == nil {
		return inst
	}
	live.App = inst.App
	return h.store.Refresh(live)
}

// changing is whether this process is starting or replacing inst, or promoting,
// unfollowing or upgrading it or its leader. Until that ends the store and the release
// differ on purpose.
func (h *handler) changing(inst *postgres.Instance) bool {
	if _, ok := h.replacing.Load(inst.App); ok || inst.Starting || h.upgradeInProgress(inst.App) {
		return true
	}
	all := []*postgres.Instance{inst}
	if leader := h.store.Known(inst.LeaderID); leader != nil {
		all = append(all, leader)
	}
	for _, inst := range all {
		if _, ok := h.switching.Load(inst.App); ok || h.upgradeInProgress(inst.ID) {
			return true
		}
	}
	return false
}

// refreshFollowers makes the store's followers of leader the ones that the
// controller has, and returns their app names.
func (h *handler) refreshFollowers(leader *postgres.Instance) ([]string, error) {
	lister := h.followerLister()
	if lister == nil {
		return h.store.FollowerApps(leader.ID), nil
	}
	live, err := liveFollowers(h.releases.Reader(lister), leader)
	if err != nil {
		return nil, fmt.Errorf("%w: list the followers of %s: %w", errControllerUnavailable, leader.App, err)
	}
	names := make([]string, 0, len(live))
	for _, fol := range live {
		names = append(names, fol.App)
		if cur := h.store.Known(fol.App); cur == nil || !h.changing(cur) {
			h.store.Refresh(fol)
		}
	}
	for _, name := range h.store.FollowerApps(leader.ID) {
		fol := h.store.Known(name)
		if fol == nil || containsFold(names, name) {
			continue
		}
		if h.changing(fol) {
			names = append(names, name)
			continue
		}
		// Promoted, unfollowed or deleted elsewhere.
		if _, err := h.refreshInstance(name); err != nil && !errors.Is(err, postgres.ErrNotFound) {
			return nil, err
		}
	}
	h.store.ReconcileFollowers(leader.ID, names)
	return names, nil
}

func containsFold(list []string, s string) bool {
	for _, v := range list {
		if strings.EqualFold(v, s) {
			return true
		}
	}
	return false
}
