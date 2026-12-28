package main

import (
	"errors"
	"fmt"
	"slices"
	"time"

	postgres "github.com/randy-girard/flynn-plugin-postgres"
	"github.com/randy-girard/flynn/pkg/pluginkit"
)

// leftAppsRetry is the first wait after a move that failed. Each try is a release of
// the tenant's app, so each next one is twice as long.
const leftAppsRetry = 10 * time.Minute

// moveLeftApps moves the apps that use the name of a retired primary which nobody
// serves. The second failover leaves them: it hands on the name of the first
// primary, and the apps of the resource of the one that was promoted first use its
// own name. It looks once in reapEvery.
func (h *handler) moveLeftApps(t *workTask) {
	if !h.live() || !h.due(&h.lastLeft, reapEvery) {
		return
	}
	now := h.now()
	h.leftApps.First, h.leftApps.Max = leftAppsRetry, 24*time.Hour
	all, err := h.liveInstances()
	if err != nil {
		h.logFailover("list the retired primaries", "err", err)
		return
	}
	at := placesOf(all)
	for _, l := range all {
		if l.Role != postgres.RolePrimary || len(at.PassedOver(l.App)) == 0 || !h.leftApps.Due(l.App, now) {
			continue
		}
		moved, err := h.moveLeftAppsTo(t, l.Instance)
		if errors.Is(err, pluginkit.ErrLocked) {
			continue
		}
		if errors.Is(err, errLeaseLost) {
			return
		}
		wait := h.leftApps.Tried(l.App, now, err)
		if err != nil || len(moved) > 0 {
			h.logFailover("moved the apps that used the name of a retired primary", "primary", l.App, "moved", len(moved), "retry_in", wait, "err", err)
		}
	}
}

// moveLeftAppsTo gives the claim back before the apps are deployed: a failover must
// not wait for them, and the name that they get stays with the primary then.
func (h *handler) moveLeftAppsTo(t *workTask, inst *postgres.Instance) ([]postgres.Attachment, error) {
	_, release, err := h.claim(inst.App)
	if err != nil {
		return nil, err
	}
	rel, err := h.instanceRelease(inst)
	release()
	if err != nil || !releaseIsPrimary(rel) {
		return nil, err
	}
	return h.movePassedOver(t, h.refreshFrom(inst, rel))
}

// movePassedOver moves the apps that are still on a primary which was replaced and
// whose name nobody serves.
func (h *handler) movePassedOver(t *workTask, promoted *postgres.Instance) (moved []postgres.Attachment, err error) {
	all, err := h.liveInstances()
	if err != nil {
		return nil, fmt.Errorf("list the retired primaries: %w", err)
	}
	to := byStableName(promoted)
	names := placesOf(all).PassedOver(promoted.App)
	var errs []error
	for _, l := range all {
		if !slices.Contains(names, l.App) {
			continue
		}
		old := *l.Instance
		if old.StableService() == promoted.StableService() {
			old.ServiceAlias = ""
		}
		used, err := h.appsStillOn(&old, promoted)
		if err == nil && used {
			if t != nil {
				t.leave() // It waits for deploys.
			}
			var done []postgres.Attachment
			done, err = h.moveAttachedApps(t, &old, to, promoted.StableService())
			moved = append(moved, done...)
		}
		errs = append(errs, err)
	}
	return moved, errors.Join(errs...)
}

// byStableName is a primary as its apps have to see it. A later failover hands on only the
// name that it serves for others, not its own.
func byStableName(primary *postgres.Instance) *postgres.Instance {
	to := *primary
	to.ServiceHost, to.ServiceAlias = primary.StableServiceHost(), ""
	return &to
}

// appsStillOn is whether a resource of old or promoted, or an app that has one,
// uses a host of old.
func (h *handler) appsStillOn(old, promoted *postgres.Instance) (bool, error) {
	list, err := h.allResources()
	if err != nil {
		return false, err
	}
	uses := func(env map[string]string) bool {
		return usesHost(env, "leader."+old.App+".discoverd") || usesHost(env, old.StableServiceHost())
	}
	refs := []string{old.App, old.ID, old.StableService(), promoted.App, promoted.ID, promoted.StableService()}
	for _, r := range list {
		if r == nil || !slices.ContainsFunc(refs, func(ref string) bool { return resourceMatchesInstance(r, ref) }) {
			continue
		}
		if uses(r.Env) {
			return true, nil
		}
		for _, id := range resourceAppIDs(r) {
			rel, err := h.client.GetAppRelease(id)
			if err != nil && !isNotFound(err) {
				return false, err
			}
			if err != nil || rel == nil {
				continue
			}
			if uses(rel.Env) {
				return true, nil
			}
			for _, p := range rel.Processes {
				if uses(p.Env) {
					return true, nil
				}
			}
		}
	}
	return false, nil
}
