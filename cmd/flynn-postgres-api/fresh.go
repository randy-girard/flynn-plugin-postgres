package main

import (
	"errors"
	"fmt"
	"strings"
	"sync"

	"github.com/randy-girard/flynn-plugin-postgres"
	ct "github.com/randy-girard/flynn/controller/types"
)

// Web runs two API processes, each with its own store (DATA-55). The controller
// is what they share: an instance's release says its role, its leader and its
// logins, and the app list says which instances exist. A request that depends
// on one of these reads it there first.

// errControllerUnavailable marks a request that could not read the state it
// decides on; writeAPIError answers it with a retryable 503.
var errControllerUnavailable = errors.New("the controller did not answer")

// refreshInstance is the instance ref as its release describes it now. An
// instance whose app is gone is ErrNotFound. One that this process is changing
// right now is returned as the store has it.
func (h *handler) refreshInstance(ref string) (*postgres.Instance, error) {
	inst, err := h.store.Get(ref)
	if err != nil || h.client == nil || !postgres.IsolatedInstanceApp(inst.App) || h.changing(inst) {
		return inst, err
	}
	return h.readInstance(inst)
}

func (h *handler) readInstance(inst *postgres.Instance) (*postgres.Instance, error) {
	rel, err := h.client.GetAppRelease(inst.App)
	if appGone(err) {
		if _, err = h.client.GetApp(inst.App); appGone(err) {
			h.forgetInstance(inst)
			return nil, postgres.ErrNotFound
		}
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
	live, err := liveFollowers(h.readOnce(lister), leader)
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

// instanceReleases has the last release read of each instance app. A release
// never changes and the app list says which one an app has now, so an entry is
// used only while it is the current one.
type instanceReleases struct {
	mu    sync.Mutex
	byApp map[string]*ct.Release
}

// releaseOnce is a followerAppLister that reads only the releases that are new
// since the last list.
type releaseOnce struct {
	followerAppLister
	have   *instanceReleases
	listed map[string]string
}

func (h *handler) readOnce(c followerAppLister) *releaseOnce {
	return &releaseOnce{followerAppLister: c, have: &h.releases, listed: map[string]string{}}
}

func (r *releaseOnce) AppList() ([]*ct.App, error) {
	apps, err := r.followerAppLister.AppList()
	if err != nil {
		return nil, err
	}
	for _, app := range apps {
		if app != nil && app.ReleaseID != "" {
			r.listed[app.ID] = app.ReleaseID
		}
	}
	r.have.mu.Lock()
	defer r.have.mu.Unlock()
	for id := range r.have.byApp {
		if r.listed[id] == "" {
			delete(r.have.byApp, id)
		}
	}
	return apps, nil
}

func (r *releaseOnce) GetAppRelease(id string) (*ct.Release, error) {
	r.have.mu.Lock()
	rel := r.have.byApp[id]
	r.have.mu.Unlock()
	if rel != nil && rel.ID == r.listed[id] {
		return rel, nil
	}
	rel, err := r.followerAppLister.GetAppRelease(id)
	if err != nil || rel == nil || rel.ID == "" || rel.ID != r.listed[id] {
		return rel, err
	}
	r.have.mu.Lock()
	defer r.have.mu.Unlock()
	if r.have.byApp == nil {
		r.have.byApp = map[string]*ct.Release{}
	}
	r.have.byApp[id] = rel
	return rel, nil
}

// deletingMeta is on the app of an instance whose resource was destroyed. The
// controller deletes an app in the background and lists it until then; the
// other API process must not count it as a follower.
const deletingMeta = "flynn-postgres-deleting"

func instanceDeleting(app *ct.App) bool {
	return app != nil && app.Meta[deletingMeta] != ""
}

// deleteInstanceApp marks an instance's app and deletes it in the background.
func (h *handler) deleteInstanceApp(name string) {
	app, err := h.client.GetApp(name)
	if err == nil && app != nil {
		next := *app
		next.Meta = cloneEnv(app.Meta)
		next.Meta[deletingMeta] = "true"
		err = h.client.UpdateAppMeta(&next)
	}
	if err != nil && !appGone(err) && h.log != nil {
		h.log.Error("mark an instance as deleted; its leader cannot be deleted until its app is gone", "app", name, "err", err)
	}
	startIsolatedAppDeletion(h.client, name)
}
