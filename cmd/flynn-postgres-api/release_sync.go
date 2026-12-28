package main

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/randy-girard/flynn-plugin-postgres"
	controller "github.com/randy-girard/flynn/controller/client"
	ct "github.com/randy-girard/flynn/controller/types"
	"github.com/randy-girard/flynn/pkg/pluginkit"
)

// The API runs in more than one process, each with its own store, and a
// restart empties it. The instances' releases say who follows whom now.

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

// isReplica reports whether inst follows or has been replaced by another
// instance.
func isReplica(inst *postgres.Instance) bool {
	return inst.Role == postgres.RoleFollower || inst.Role == postgres.RoleDeposed
}

// liveInstance is an instance as its release has it. This process's store may
// not have it, or have it differently.
type liveInstance struct {
	*postgres.Instance
	deleting bool
}

// follows reports whether l's release names inst as the instance it follows,
// or was replaced by.
func (l liveInstance) follows(inst *postgres.Instance) bool {
	return inst != nil && l.LeaderID != "" && (l.LeaderID == inst.App || l.LeaderID == inst.ID)
}

// liveInstances is every instance app's release. One that cannot be read
// fails it: it may be the one the caller looks for.
func (h *handler) liveInstances() ([]liveInstance, error) {
	all, err := h.everyInstance()
	return slices.DeleteFunc(all, func(l liveInstance) bool { return l.deleting }), err
}

// everyInstance is liveInstances and the ones that are being deleted.
func (h *handler) everyInstance() ([]liveInstance, error) { return instancesOf(h.client) }

func instancesOf(c pluginkit.AppReleaser) ([]liveInstance, error) {
	apps, err := c.AppList()
	if err != nil {
		return nil, err
	}
	var out []liveInstance
	for _, app := range apps {
		if !pluginkit.IsInstance(app, postgres.IsolatedInstanceApp) {
			continue
		}
		rel, err := c.GetAppRelease(app.ID)
		if isNotFound(err) || (err == nil && rel == nil) {
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("read the release of %s: %w", app.Name, err)
		}
		if inst := postgres.InstanceFromEnv(app.ID, app.Name, cloneEnv(rel.Env)); inst != nil {
			inst.App = app.Name
			out = append(out, liveInstance{inst, instanceDeleting(app)})
		}
	}
	return out, nil
}

func isNotFound(err error) bool {
	return errors.Is(err, controller.ErrNotFound) || errors.Is(err, ct.ErrNotFound)
}

func releaseIsPrimary(rel *ct.Release) bool {
	return strings.EqualFold(strings.TrimSpace(rel.Env["FLYNN_POSTGRES_ROLE"]), "primary")
}

// refuseUnfinished is the promote of an instance that a promote of an older
// plugin version has begun to put in place of old: that one stored no switch.
func refuseUnfinished(fol, old string) error {
	return fmt.Errorf("a promote of %s stopped its primary %s and has not finished. An API process of an older plugin version may still run it; retry in a minute. If it does not, pass --force to finish it. Nothing was changed", fol, old)
}

// reviveHalfRetired makes leader a primary again on paper when a promote of fol
// by an older plugin version has marked it as retired and got no further. It
// stays stopped. The switch that follows, or its undo, then starts from there.
func (h *handler) reviveHalfRetired(fol, leader *postgres.Instance, opts promoteOptions) error {
	rel, err := h.instanceRelease(leader)
	if err != nil {
		return fmt.Errorf("%w; nothing was changed", err)
	}
	l := liveInstance{Instance: postgres.InstanceFromEnv(leader.ID, leader.App, cloneEnv(rel.Env))}
	if l.Instance == nil || l.Role != postgres.RoleDeposed || !l.follows(fol) {
		*leader = *h.refreshFrom(leader, rel)
		return nil
	}
	if !opts.Force && !opts.PrimaryDown {
		return refuseUnfinished(fol.App, leader.App)
	}
	live := *leader
	live.Role, live.ReadOnly, live.LeaderID = postgres.RolePrimary, false, ""
	live.ServiceAlias = l.ServiceAlias
	if err := h.stampIsolatedRole(&live); err != nil {
		return fmt.Errorf("mark %s as the primary again: %w", leader.App, err)
	}
	*leader = *h.store.Refresh(&live)
	return nil
}

// promoteAgain is a promote of an instance whose release says primary already.
// If a primary was retired for it, the promote may have stopped before its end,
// here or in another process, and goes on from there. Without one, fol was
// unfollowed or its old primary is gone, and only its own apps get its writable
// login.
func (h *handler) promoteAgain(fol *postgres.Instance, rel *ct.Release, opts promoteOptions, check func() error) (*postgres.PromoteResult, error) {
	all, old, err := h.retiredFor(fol)
	if err != nil {
		return nil, fmt.Errorf("%s is the primary, but it could not be read whether its promote is complete: %w; run pg:promote %s again to finish", fol.App, err, fol.App)
	}
	writable := writableNow(fol, rel)
	if old == nil {
		if !writable {
			return nil, fmt.Errorf("promote refused: %s is a primary, but it does not answer as one; nothing was changed", fol.App)
		}
		res := &postgres.PromoteResult{Promoted: h.refreshFrom(fol, rel)}
		return res, h.incomplete(fol.App, h.switchoverApps(res))
	}
	_, release, err := h.claim(old.App)
	if err != nil {
		return nil, fmt.Errorf("promote refused: %w", err)
	}
	defer release()
	// With --force this goes on when the rest of that promote cannot be done yet.
	s, err := h.switchOn(old.App)
	if err != nil {
		return nil, fmt.Errorf("promote refused: read what is left of the promote of %s: %w; nothing was changed", fol.App, err)
	}
	if s != nil {
		opts.Note = s.Note
	}
	if !writable {
		if !opts.Force {
			return nil, fmt.Errorf("promote refused: %w", refuseUnfinished(fol.App, old.App))
		}
		if err := h.restartAsPrimary(fol, rel, check); err != nil {
			return nil, fmt.Errorf("promote of %s is not complete: %w; run %s again", fol.App, err, forcedPromote(fol))
		}
	}
	return h.finishPromote(fol, rel, all, old, opts)
}

func (h *handler) incomplete(app string, err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("%s is the primary, but its promote is not complete: %w; run pg:promote %s again to finish", app, err, app)
}

// retiredFor returns all instances, and among them the primary that a promote
// or a failover retired for fol, or nil.
func (h *handler) retiredFor(fol *postgres.Instance) (all []liveInstance, old *liveInstance, err error) {
	if all, err = h.liveInstances(); err != nil {
		return nil, nil, err
	}
	for i, l := range all {
		if l.Role == postgres.RoleDeposed && l.follows(fol) {
			return all, &all[i], nil
		}
	}
	return all, nil, nil
}

// lostWrites is what the failovers that led to the primary inst can have lost, the last one
// first. A retired primary names the one that took its place.
func (h *handler) lostWrites(inst *postgres.Instance) ([]string, error) {
	if h.client == nil || inst.Role != postgres.RolePrimary {
		return nil, nil
	}
	all, err := instancesOf(h.releases.Reader(h.client))
	if err != nil {
		return nil, fmt.Errorf("%w: look for the primaries before %s: %w", errControllerUnavailable, inst.App, err)
	}
	var lost []string
	for led := []*postgres.Instance{inst}; len(led) > 0; led = led[1:] {
		all = slices.DeleteFunc(all, func(l liveInstance) bool {
			if !l.follows(led[0]) {
				return false
			}
			if text := postgres.LostWrites(l.App, l.LostAfter); text != "" {
				lost = append(lost, text)
			}
			led = append(led, l.Instance)
			return true
		})
	}
	return lost, nil
}

// restartAsPrimary starts fol on its release, which says primary. Its follower
// job may still run, on an older one: the switch stops every job, but only once it
// is stored. Nothing would start fol again after a crash before that.
func (h *handler) restartAsPrimary(fol *postgres.Instance, rel *ct.Release, check func() error) error {
	next := postgres.InstanceFromEnv(fol.ID, fol.App, cloneEnv(rel.Env))
	if next == nil {
		return fmt.Errorf("the release of %s is not one of an instance", fol.App)
	}
	sw := &dbSwitch{kind: switchRestart, check: check, fol: fol, promoted: next}
	kept, err := h.runSwitch(sw)
	if err != nil {
		return err
	}
	return errors.Join(kept, instanceAdoption().Done(h.client, fol.App))
}

// finishPromote does what follows once old is retired and fol, whose release is
// rel, is the primary. It works in any process, and again: it takes the roles
// from the releases, puts the store where it was before the promote, and
// records the promotion.
func (h *handler) finishPromote(fol *postgres.Instance, rel *ct.Release, all []liveInstance, old *liveInstance, opts promoteOptions) (*postgres.PromoteResult, error) {
	next := postgres.InstanceFromEnv(fol.ID, fol.App, cloneEnv(rel.Env))
	if next == nil {
		return nil, fmt.Errorf("the release of %s is not one of an instance", fol.App)
	}
	next.App = fol.App
	wait := manualVerifyTimeout
	if opts.Settling {
		wait = 0
	}
	if err := h.verifyWritable(withReleasePassword(next, rel), 0, false, wait); err != nil {
		command := "pg:promote " + fol.App
		if fol.PlatformReplica {
			command = forcedPromote(fol)
		}
		return nil, fmt.Errorf("promote of %s is not complete: %w; its old primary %s is stopped. Run %s again", fol.App, err, old.App, command)
	}
	was := fol.Role
	alias := strings.TrimSpace(next.ServiceAlias)

	leader := *old.Instance
	leader.Role, leader.ReadOnly, leader.LeaderID = postgres.RolePrimary, false, ""
	prev := h.store.Refresh(&leader)
	for _, l := range all {
		if l.Role == postgres.RoleFollower && (l.follows(prev) || l.follows(fol)) {
			h.store.Refresh(l.Instance)
		}
	}
	follower := *next
	follower.Role, follower.ReadOnly, follower.LeaderID = postgres.RoleFollower, true, prev.ID
	follower.ServiceAlias, follower.AutoFailover = "", alias != ""
	h.store.Refresh(&follower)
	record := h.store.Switchover
	if alias != "" {
		record = h.store.PromoteKeepingService
	}
	res, err := record(fol.App)
	if err != nil {
		return nil, err
	}
	// A process that ended early can have written the release of a follower without starting it.
	for _, l := range all {
		if l.Role == postgres.RoleFollower && l.App != fol.App && l.follows(fol) {
			h.store.Refresh(l.Instance)
		}
	}
	h.store.SetServiceAlias(fol.App, alias)
	_ = h.store.SetReplicaPending(fol.App, next.ReplicaPending)
	if res.Promoted, err = h.store.Get(fol.App); err != nil {
		return nil, err
	}
	if was == postgres.RoleFollower {
		h.emitPromoted(res, opts)
	}
	return res, h.recordPromotion(res, opts)
}
