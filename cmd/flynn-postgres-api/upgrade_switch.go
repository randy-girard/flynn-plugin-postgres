package main

import (
	"errors"
	"fmt"

	"github.com/randy-girard/flynn-plugin-postgres"
	"github.com/randy-girard/flynn/pkg/datastoreguard"
	"github.com/randy-girard/flynn/pkg/pluginkit"
)

// retiredReaper finds the primaries that an upgrade put aside.
var retiredReaper = pluginkit.RetiredReaper{Isolated: postgres.IsolatedInstanceApp}

// upgradeSwitch makes fol, a caught-up copy, the primary in place of leader
// (DATA-21):
//
//  1. wait until fol has replayed the primary's current WAL position;
//  2. stop the primary and prove that fol has everything it wrote;
//  3. put the old app aside as <name>-retired1 and restart fol's job as a
//     primary under the original name;
//  4. wait until it accepted a write. Only then clients can find it.
//
// An error undoes 2 to 4 and starts the old primary again. On success fol and
// leader have their new names, and afterPromote removes the stored switch.
func (h *handler) upgradeSwitch(fol, leader *postgres.Instance) error {
	if !h.live() {
		// Development and tests: only the names change.
		fol.App, fol.ServiceHost, leader.App = leader.App, leader.ServiceHost, leader.App+"-retired1"
		return nil
	}
	check, release, err := h.claim(leader.App, fol.App)
	if err != nil {
		return err
	}
	defer release()
	if err := h.checkRoles(leader.App, fol.App); err != nil {
		return err
	}
	sw := &dbSwitch{kind: switchUpgrade, check: check, fol: fol, leader: leader}
	original := leader.App
	err = func() error {
		if sw.leaderRelease, err = h.ensureRecords(leader, check); err != nil {
			return err
		}
		if sw.target, sw.haveTarget, err = h.followerCaughtUp(fol, leader, false, upgradeCatchupTimeout); err != nil {
			return err
		}
		sw.promoted = promotedCopy(fol, leader, false)
		sw.promoted.ReplicaPending = leader.ReplicaPending
		// Apps and followers may still use the name of an earlier primary.
		sw.promoted.ServiceAlias = leader.ServiceAlias
		ad, err := h.switchAdoption(sw)
		if err != nil {
			return err
		}
		_, err = adoptAppName(h.client, ad, leader, fol)
		return err
	}()
	switch {
	case err == nil:
		return nil
	case errors.Is(err, pluginkit.ErrKept):
		// The copy opened, and only the answer was late.
		h.logSwitch("upgrade switch", "app", original, "err", err)
		return nil
	case errors.Is(err, pluginkit.ErrUnsettled):
		h.logSwitch("upgrade switch", "app", original, "copy", fol.App, "err", err)
		return fmt.Errorf("switch %s to its upgraded copy: %w; the plugin finishes or undoes it as soon as it can: %w", original, err, postgres.ErrKeepCopy)
	}
	h.logSwitch("upgrade switch", "app", original, "copy", fol.App, "err", err)
	if back := h.waitBack(leader, manualVerifyTimeout); back != nil {
		return fmt.Errorf("switch %s to its upgraded copy: %w; the old primary is not back: %w; %w", original, err, back, postgres.ErrKeepCopy)
	}
	return fmt.Errorf("switch %s to its upgraded copy: %w; the old primary serves again", original, err)
}

// dropRetired deletes the old primaries that upgrades of app put aside. One
// that an app still points at stays for the reaper.
func (h *handler) dropRetired(app string) {
	apps, err := retiredReaper.Of(h.client, app)
	if err != nil {
		if h.log != nil {
			h.log.Error("list retired primaries", "app", app, "err", err)
		}
		return
	}
	for _, old := range apps {
		if err := datastoreguard.RefuseIfReferenced(datastoreguard.NewControllerSource(h.client), old.Name); err != nil {
			if h.log != nil {
				h.log.Error("retired primary kept", "app", old.Name, "err", err)
			}
			continue
		}
		startIsolatedAppDeletion(h.client, old.Name)
	}
}
