package main

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/randy-girard/flynn-plugin-postgres"
	ct "github.com/randy-girard/flynn/controller/types"
	"github.com/randy-girard/flynn/pkg/pluginkit"
)

// addOns finds the resources that name an instance.
var addOns = pluginkit.AddOns{AppKey: "FLYNN_POSTGRES", IDKey: postgres.ResourceIDEnv}

// destroyResource destroys the resource id. inst is the instance of its ID, nil
// when that is gone. After a promote the resource is on another instance, which
// can have more resources and goes only with the last one (DATA-98). found is
// whether there is any instance.
func (h *handler) destroyResource(id string, inst *postgres.Instance) (found bool, err error) {
	d, err := h.destroyOf(id)
	if err != nil {
		return false, err
	}
	at, err := h.places()
	if err != nil {
		return false, err
	}
	if h.client != nil {
		if err := d.InUse(h.client, at); err != nil {
			return false, refusal(err)
		}
	}
	own, _ := at.Find(id)
	names, name := []string{id, d.Instance()}, id
	if inst != nil {
		names, name = append(names, inst.App, inst.ID), inst.App
	}
	targets := []*postgres.Instance{inst}
	for _, app := range []string{own.App, d.Instance(), at.Successor(names...)} {
		if !postgres.IsolatedInstanceApp(app) || slices.ContainsFunc(targets, func(t *postgres.Instance) bool { return t != nil && t.App == app }) {
			continue
		}
		to, err := h.instanceToRemove(app)
		if errors.Is(err, pluginkit.ErrNoInstance) && d.Instance() != "" && app != d.Instance() {
			continue // The resource left that name before a tenant took it.
		}
		if err != nil && !errors.Is(err, postgres.ErrNotFound) {
			return false, err
		}
		targets = append(targets, to)
	}
	// Before the first one goes: the resource stays with all of them or with none.
	for _, inst := range targets {
		if err := h.usedElsewhere(inst, at, d); err != nil {
			return false, err
		}
	}
	var kept []*postgres.Instance
	for _, inst := range targets {
		if inst == nil {
			continue
		}
		found = true
		keep, err := h.removeInstance(inst, d, false)
		if err != nil {
			return true, err
		}
		if keep {
			kept = append(kept, inst)
		}
	}
	// Noted last: when a step before this fails, the controller keeps the
	// resource, and the instance must stay for it.
	for _, inst := range kept {
		if _, err := h.removeInstance(inst, d, true); err != nil {
			return true, err
		}
	}
	// No resource has the ID, and the instance stays for one that names it: the backups
	// are of that one (DATA-117).
	if h.live() && (d.Instance() != "" || found && len(kept) == 0) {
		h.deleteResourceBackups(id, name) // The controller can drop the resource.
	}
	return found, nil
}

// usedElsewhere refuses the destroy d while an app that keeps its variables names inst.
// The controller would take the deletion of inst and refuse it later, without its
// backups. An instance with followers is refused for them, by removeInstance.
func (h *handler) usedElsewhere(inst *postgres.Instance, at pluginkit.Places, d *pluginkit.Destroy) error {
	if inst == nil || h.client == nil || !postgres.IsolatedInstanceApp(inst.App) {
		return nil
	}
	keep, err := h.keepInstance(inst, at, d, false)
	if keep || err != nil {
		return err
	}
	if named, _, err := h.namedFollowers(inst); len(named) > 0 || err != nil {
		return err
	}
	if err := d.UsedElsewhere(h.client, inst.App); err != nil {
		return refusal(err)
	}
	return nil
}

// refusal is an error of Destroy.InUse: the controller did not answer, or an app
// needs the resource.
func refusal(err error) error {
	if used := (*pluginkit.InUseError)(nil); errors.As(err, &used) {
		return err
	}
	return fmt.Errorf("%w: %w", errControllerUnavailable, err)
}

// instanceToRemove is the instance ref, or ErrNotFound when there is none. An
// app that has no release yet, so that nothing is known about it, counts. It is
// pluginkit.ErrNoInstance when a tenant's app has the name: a destroy must not
// say then that it deleted something.
func (h *handler) instanceToRemove(ref string) (*postgres.Instance, error) {
	inst, err := h.refreshInstance(ref)
	if !errors.Is(err, postgres.ErrNotFound) || h.client == nil || !postgres.IsolatedInstanceApp(ref) {
		return inst, err
	}
	// The store asked the controller too, but it does not say why it failed.
	app, err := pluginkit.InstanceApp(h.client, ref, postgres.IsolatedInstanceApp)
	if errors.Is(err, pluginkit.ErrNoInstance) {
		return nil, err
	}
	if appGone(err) || instanceDeleting(app) {
		return nil, postgres.ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("%w: read %s: %w", errControllerUnavailable, ref, err)
	}
	inst = &postgres.Instance{ID: app.ID, App: app.Name}
	rel, err := h.client.GetAppRelease(app.ID)
	if err != nil && !appGone(err) {
		return nil, fmt.Errorf("%w: read the release of %s: %w", errControllerUnavailable, ref, err)
	}
	if err == nil && rel != nil {
		inst = h.refreshFrom(inst, rel)
	}
	return inst, nil
}

// places is where every instance stands among the others.
func (h *handler) places() (pluginkit.Places, error) {
	if h.client == nil {
		return nil, nil
	}
	all, err := h.everyInstance()
	if err != nil {
		return nil, fmt.Errorf("%w: list the instances: %w", errControllerUnavailable, err)
	}
	return placesOf(all), nil
}

func placesOf(all []liveInstance) (at pluginkit.Places) {
	for _, l := range all {
		at = append(at, pluginkit.Place{App: l.App, ID: l.ID, Leader: l.LeaderID, Serves: l.ServiceAlias, Replica: isReplica(l.Instance), Retired: l.Role == postgres.RoleDeposed, Gone: l.deleting})
	}
	return at
}

// destroyOf is the destroy of the resource id, or of none when id is "".
func (h *handler) destroyOf(id string) (*pluginkit.Destroy, error) {
	var list []*ct.Resource
	if h.client != nil || h.backupResources != nil {
		var err error
		if list, err = h.postgresResources(); err != nil {
			return nil, fmt.Errorf("%w: list the resources: %w", errControllerUnavailable, err)
		}
	}
	d := addOns.Destroy(list, id)
	return &d, nil
}

// keepInstance is whether a resource that stays needs inst, whose lock the
// caller has. With note it writes the destroyed one down then.
func (h *handler) keepInstance(inst *postgres.Instance, at pluginkit.Places, d *pluginkit.Destroy, note bool) (bool, error) {
	var app *ct.App
	if h.client != nil {
		var err error
		app, err = pluginkit.InstanceApp(h.client, inst.App, postgres.IsolatedInstanceApp)
		if errors.Is(err, pluginkit.ErrNoInstance) {
			return false, err
		}
		if err != nil && !appGone(err) {
			return false, fmt.Errorf("%w: read %s: %w", errControllerUnavailable, inst.App, err)
		}
	}
	if d.Last(app, append(at.Refs(inst.App), inst.ID)...) {
		return false, nil
	}
	if app == nil || !note {
		return true, nil
	}
	next := *app
	next.Meta = d.Note(app)
	if err := h.client.UpdateAppMeta(&next); err != nil {
		return true, fmt.Errorf("%w: update %s: %w", errControllerUnavailable, inst.App, err)
	}
	return true, nil
}

// removeInstance destroys inst and what exists only because of it: its platform
// replica, and the primaries that it replaced. It refuses while another follower
// needs inst. d is the resource whose destroy takes inst with it, unless another
// one needs inst (keep); nil for a removal of the replica inst itself. note is
// for keepInstance.
func (h *handler) removeInstance(inst *postgres.Instance, d *pluginkit.Destroy, note bool) (keep bool, err error) {
	check, release, err := h.claimRemoval(inst)
	if err != nil {
		return false, err
	}
	defer release()
	if h.client != nil && postgres.IsolatedInstanceApp(inst.App) {
		app, err := pluginkit.InstanceApp(h.client, inst.App, postgres.IsolatedInstanceApp)
		if errors.Is(err, pluginkit.ErrNoInstance) {
			return false, err
		}
		if instanceDeleting(app) {
			return false, nil // The watch asks again if that did not get far.
		}
		// A promote can have ended before this had the lock.
		now, err := h.refreshInstance(inst.App)
		if err == nil {
			inst = now
		} else if !errors.Is(err, postgres.ErrNotFound) {
			return false, err
		}
		// Its app can be gone already, and its login on the leader not.
	}
	at, err := h.places()
	if err != nil {
		return false, err
	}
	if d != nil {
		if keep, err := h.keepInstance(inst, at, d, note); keep || err != nil {
			return keep, err
		}
	} else if err := h.canRemoveReplica(inst, at); err != nil {
		return false, err
	}
	followers, platform, err := h.namedFollowers(inst)
	if err != nil {
		return false, err
	}
	if err := postgres.CanDeleteResource(inst, followers); err != nil {
		return false, err
	}
	if leader := at.Leader(inst.App); platform[leader] {
		return false, fmt.Errorf("a failover from %s to %s is not finished; the plugin finishes or undoes it as soon as it can. Retry after that; nothing was changed", inst.App, leader)
	}
	own := at.Unmarked(at.Replaced(inst.App))
	for name := range platform {
		own = append(own, name)
	}
	aside, err := h.putAside(append(own, inst.App)...)
	if err != nil {
		return false, err
	}
	if err := check(); err != nil {
		return false, err
	}
	if h.live() {
		if inst.Role == postgres.RoleFollower && inst.LeaderID != "" {
			if leader, err := h.store.Get(inst.LeaderID); err == nil {
				h.dropFollowerReader(inst, leader)
			}
		}
		if err := h.deleteInstanceApps(append(append(aside, own...), inst.App)...); err != nil {
			return false, err
		}
	}
	for _, name := range own {
		h.store.Forget(name)
	}
	h.forgetInstance(inst)
	if inst.Role != postgres.RoleFollower {
		return false, nil
	}
	h.emitFollowerRemoved(inst, "reason=deleted")
	if inst.AutoFailover && strings.TrimSpace(inst.LeaderID) != "" {
		// Destroying the auto-failover replica turns auto-failover off for its
		// primary: the watch must not make another (DATA-56).
		if leader, err := h.store.Get(inst.LeaderID); err == nil && leader != nil {
			h.clearReplicaPending(leader.ID)
		}
	}
	return false, nil
}

// namedFollowers is the followers of inst that are resources, and its platform replicas.
func (h *handler) namedFollowers(inst *postgres.Instance) (named []string, platform map[string]bool, err error) {
	names, err := h.refreshFollowers(inst)
	if err != nil {
		return nil, nil, err
	}
	platform = map[string]bool{}
	for _, fol := range h.store.PlatformReplicas() {
		if fol != nil && (fol.LeaderID == inst.ID || fol.LeaderID == inst.App) && fol.App != "" {
			platform[fol.App] = true
		}
	}
	return postgres.UserFollowerNames(names, platform), platform, nil
}

// canRemoveReplica refuses to remove inst when it is no replica any more, or
// when a promote has begun to put it in the place of a primary that a resource
// needs.
func (h *handler) canRemoveReplica(inst *postgres.Instance, at pluginkit.Places) error {
	if !isReplica(inst) {
		return fmt.Errorf("%w: %s is a primary", errNoReplica, inst.App)
	}
	taken := slices.DeleteFunc(at.Refs(inst.App), func(ref string) bool { return ref == inst.App || ref == inst.ID })
	if len(taken) == 0 {
		return nil
	}
	d, err := h.destroyOf("")
	if err == nil && d.Named(taken...) {
		err = fmt.Errorf("%w: a promote of %s in the place of %s did not get to its end; run pg:promote %s again", errNoReplica, inst.App, taken[0], inst.App)
	}
	return err
}

var errNoReplica = errors.New("only a follower can be removed this way")

// putAside is the apps that upgrades of the instances names put aside. They
// point at the one that has the name now, so they go before it.
func (h *handler) putAside(names ...string) (aside []string, err error) {
	if h.client == nil {
		return nil, nil
	}
	apps, err := h.client.AppList()
	if err != nil {
		return nil, fmt.Errorf("%w: list what upgrades put aside: %w", errControllerUnavailable, err)
	}
	for _, app := range apps {
		if from, ok := pluginkit.RetiredFrom(app, postgres.IsolatedInstanceApp); ok && slices.Contains(names, from) {
			aside = append(aside, app.Name)
		}
	}
	return aside, nil
}

// deletingMeta is on the app of an instance that is being destroyed, with the
// time at which the controller was asked. The controller deletes an app in the
// background and lists it until then. No process may count it as a follower.
const deletingMeta = "flynn-postgres-deleting"

func instanceDeleting(app *ct.App) bool {
	return app != nil && app.Meta[deletingMeta] != ""
}

// deleteInstanceApps marks the apps of instances and deletes them one after the
// other in the background: a request must not wait for the teardown. An app that
// another one points at comes after it, and the instance that the others exist
// for is the last one. It is marked first: without its mark it is not destroyed,
// and nothing changes. The watch asks again for what is left. When a tenant's app
// has the name of an instance, it deletes nothing (pluginkit.ErrNoInstance).
func (h *handler) deleteInstanceApps(names ...string) error {
	apps, err := pluginkit.InstancesToDelete(h.client, names, postgres.IsolatedInstanceApp)
	if err != nil {
		return err
	}
	for i, ref := range slices.Backward(apps) {
		app, err := ref.Read(h.client, postgres.IsolatedInstanceApp)
		if err == nil {
			err = h.markDeleting(app)
		}
		if err != nil && !appGone(err) && i == len(apps)-1 {
			return fmt.Errorf("%w: mark %s as deleted: %w; it was not deleted", errControllerUnavailable, ref.Name, err)
		}
		if err != nil && !appGone(err) && h.log != nil {
			h.log.Error("mark an instance as deleted; its leader cannot be deleted until its app is gone", "app", ref.Name, "err", err)
		}
	}
	client := h.client // Tests change the field while this goroutine runs.
	go func() {
		for _, ref := range apps {
			if err := ref.Delete(client, postgres.IsolatedInstanceApp); err != nil && !missingApp(err) && h.log != nil {
				h.log.Error("delete an instance; the watch asks again", "app", ref.Name, "err", err)
			}
		}
	}()
	return nil
}

func (h *handler) markDeleting(app *ct.App) error {
	next := *app
	next.Meta = cloneEnv(app.Meta)
	next.Meta[deletingMeta] = h.now().UTC().Format(time.RFC3339)
	return h.client.UpdateAppMeta(&next)
}

// redeleteAfter is how long the controller gets to delete a marked app before
// the watch asks again. It tries a refused deletion again by itself.
const redeleteAfter = 10 * time.Minute

// redeleteInstances asks again for the marked apps that are still there, and
// for what they replaced. The process that marked them may have died before it
// asked. An older version marked only the instance of the resource, which the
// controller cannot delete before the primaries that it replaced (DATA-98).
func (h *handler) redeleteInstances() error {
	apps, err := h.client.AppList()
	if err != nil {
		return err
	}
	var names []string
	for _, app := range apps {
		if !postgresApp(app) || !instanceDeleting(app) {
			continue
		}
		at, err := time.Parse(time.RFC3339, app.Meta[deletingMeta])
		if err == nil && h.now().Sub(at) < redeleteAfter {
			continue
		}
		names = append(names, app.Name)
	}
	if len(names) == 0 {
		return nil
	}
	d, err := h.destroyOf("")
	if err != nil {
		return err
	}
	at, err := h.places()
	if err != nil {
		return err
	}
	own := slices.DeleteFunc(at.Unmarked(at.Replaced(names...)), func(name string) bool {
		old, _ := at.Find(name)
		return d.None() || d.Named(old.App, old.ID)
	})
	aside, err := h.putAside(append(own, names...)...)
	if err != nil {
		return err
	}
	names = append(append(aside, own...), names...)
	if h.log != nil {
		h.log.Info("delete destroyed instances that are still there", "apps", strings.Join(names, ","))
	}
	return h.deleteInstanceApps(names...)
}
