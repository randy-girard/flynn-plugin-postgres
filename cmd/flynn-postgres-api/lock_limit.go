package main

import (
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/randy-girard/flynn-plugin-postgres"
	"github.com/randy-girard/flynn/pkg/dbruntime"
	"github.com/randy-girard/flynn/pkg/pluginkit"
)

// Every follower takes postgres.MaxLocks when it starts (start.sh). A primary whose data
// has less gets them in a restart, once each of its followers runs with that many: in the
// switch of an upgrade, at its end, or in a maintenance.

const sqlMaxLocks = `SHOW max_locks_per_transaction`

func maxLocks(inst *postgres.Instance) (int, error) {
	out, err := runSQL(postgres.ProbeURL(inst.MaintenanceURL(), ""), sqlMaxLocks)
	if err != nil {
		return 0, fmt.Errorf("ask %s for its max_locks_per_transaction: %w", inst.App, err)
	}
	return strconv.Atoi(strings.TrimSpace(out))
}

// followersLackLocks is why primary cannot have more locks: a follower that has less, or
// does not answer. The releases say who the followers are.
func (h *handler) followersLackLocks(primary *postgres.Instance) error {
	all, err := h.liveInstances()
	if err != nil {
		return err
	}
	names := []string{primary.App, primary.ID, primary.StableService()}
	for _, l := range all {
		if l.Role != postgres.RoleFollower || !slices.Contains(names, l.LeaderID) {
			continue
		}
		n, err := maxLocks(l.Instance)
		if err == nil && n < postgres.MaxLocks {
			err = fmt.Errorf("its follower %s has %d", l.App, n)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// raiseLocks restarts primary for postgres.MaxLocks when it has less and its followers have
// them. It undoes a restart that fails. A release that asks for them already does not
// restart: that would not help.
func (h *handler) raiseLocks(primary *postgres.Instance) error {
	if !h.live() {
		return nil
	}
	rel, err := h.client.GetAppRelease(primary.App)
	if err != nil || rel == nil || rel.Env[postgres.EnvMaxLocks] != "" {
		return err
	}
	if n, err := maxLocks(primary); err != nil || n >= postgres.MaxLocks {
		return err
	}
	failed := func(err error) error {
		return fmt.Errorf("max_locks_per_transaction stays below %d, which a restore of many tables can need: %w; run pg:maintenance again", postgres.MaxLocks, err)
	}
	check, release, err := h.claimSettled(primary.App)
	if err != nil {
		return failed(err)
	}
	defer release()
	now, err := h.liveInstance(primary.App)
	if err == nil && now.Role != postgres.RolePrimary {
		err = errors.New("it is not the primary any more")
	}
	if err == nil {
		err = h.followersLackLocks(now)
	}
	if err == nil {
		err = h.restartOnImage(now, pluginkit.Backfill{Engine: dbruntime.EnginePostgres}, true, check)
	}
	if err != nil {
		return failed(err)
	}
	return nil
}

// raiseLocksOf is raiseLocks for the primaries of a maintenance, after its followers were
// restarted. One that an upgrade replaces gets them there.
func (h *handler) raiseLocksOf(only map[string]struct{}, done *pluginkit.Refreshed) {
	if !h.live() {
		return
	}
	held := map[string]bool{}
	if h.locks != nil {
		var err error
		if held, err = h.locks.Held(); err != nil {
			return // Each lock would fail too.
		}
	}
	fill, err := h.backfill()
	if err != nil {
		return // refreshIsolatedImagesOnly has said why.
	}
	for _, inst := range h.imageRefreshCandidates() {
		if inst.Role != postgres.RolePrimary || !pluginkit.MaintenanceSelected(only, inst.App, inst.ID) || held["upgrade/"+inst.App] || h.upgradeInProgress(inst.ID) || h.upgradeInProgress(inst.App) {
			continue // A copy of it runs, in this process or in another one.
		}
		rel, err := h.client.GetAppRelease(inst.App)
		if err != nil || isolatedImageStale(rel, h.rolloutImageID(), inst.EngineVersion, fill) {
			continue // An upgrade gives it a new primary.
		}
		if err := h.raiseLocks(inst); err != nil && !isNotFound(err) {
			done.Failed(inst.App, err)
		}
	}
}
