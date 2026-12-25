package main

import (
	"fmt"
	"time"

	"github.com/randy-girard/flynn-plugin-postgres"
	ct "github.com/randy-girard/flynn/controller/types"
	"github.com/randy-girard/flynn/pkg/datastoreguard"
	"github.com/randy-girard/flynn/pkg/pluginkit"
)

// retiredReaper finds the primaries that an upgrade put aside.
var retiredReaper = pluginkit.RetiredReaper{Isolated: postgres.IsolatedInstanceApp}

const (
	// switchingMeta is on the apps of a primary and its successor, with the
	// start time, while an upgrade or a promote replaces the primary. The
	// watch must not take the stopped primary for a dead one.
	switchingMeta = "flynn-postgres-switching"
	// switchingMax is longer than a switch and its rollback can take. A
	// process that died in between leaves its mark, and then the watch may
	// promote the auto-failover follower.
	switchingMax = 10 * time.Minute
)

// upgradeSwitch makes fol, a caught-up copy, the primary in place of leader
// (DATA-21):
//
//  1. wait until fol has replayed the primary's current WAL position;
//  2. stop the primary, then wait until fol has applied all it received, so
//     no acknowledged write is lost;
//  3. put the old app aside as <name>-retired1 and restart fol's job as a
//     primary under the original name;
//  4. verify that it left recovery and accepts a write.
//
// pluginkit.Adoption undoes 2 to 4 after an error and starts the old primary
// again. On success fol and leader have their new names.
func (h *handler) upgradeSwitch(fol, leader *postgres.Instance) error {
	if !h.live() {
		// Development and tests: only the names change.
		fol.App, fol.ServiceHost, leader.App = leader.App, leader.ServiceHost, leader.App+"-retired1"
		return nil
	}
	if !h.beginSwitch(leader.ID) {
		return fmt.Errorf("another switch of %s is already running", leader.App)
	}
	defer h.switching.Delete(leader.ID)
	target, _, err := h.followerCaughtUp(fol, leader, false, upgradeCatchupTimeout)
	if err != nil {
		return err
	}
	defer h.markSwitch(leader.App, fol.App)()
	promoted := promotedCopy(fol, leader, false)
	promoted.ReplicaPending = leader.ReplicaPending
	take := func(id pluginkit.Identity) {
		promoted.App, promoted.ServiceHost, promoted.TLSCA = id.App, id.ServiceHost, id.TLSCA
	}
	ad := instanceAdoption()
	ad.Stopped = func() error {
		// The release that runs can be older than the app's current one.
		if err := h.fenceIsolatedApp(leader.App); err != nil {
			return fmt.Errorf("stop primary %s: %w", leader.App, err)
		}
		return h.waitApplied(fol, target, true)
	}
	ad.Prepare = func(rel *ct.Release, id pluginkit.Identity) error {
		take(id)
		rel.Env = isolatedRoleEnv(promoted, rel.Env, nil)
		return nil
	}
	ad.Verify = func(id pluginkit.Identity) error {
		take(id)
		return h.verifyWritable(promoted, target, true)
	}
	original := leader.App
	if _, err := adoptAppName(h.client, ad, leader, fol); err != nil {
		if h.log != nil {
			h.log.Error("upgrade switch", "app", original, "copy", fol.App, "err", err)
		}
		if verr := h.verifyWritable(leader, 0, false); verr != nil {
			return fmt.Errorf("switch %s to its upgraded copy: %w; the old primary is not back: %v", original, err, verr)
		}
		return fmt.Errorf("switch %s to its upgraded copy: %w; the old primary serves again", original, err)
	}
	return nil
}

// markSwitch tells the watch of every API process that this one stops apps[0]
// on purpose. The returned function removes the mark.
func (h *handler) markSwitch(apps ...string) func() {
	if h == nil || h.client == nil {
		return func() {}
	}
	set := func(ref, at string) string {
		app, err := h.client.GetApp(ref)
		if err != nil || app == nil {
			return ""
		}
		if app.Meta == nil {
			app.Meta = map[string]string{}
		}
		if at == "" {
			delete(app.Meta, switchingMeta)
		} else {
			app.Meta[switchingMeta] = at
		}
		if err := h.client.UpdateAppMeta(app); err != nil && h.log != nil {
			h.log.Error("mark switch", "app", app.Name, "err", err)
		}
		return app.ID
	}
	var ids []string
	for _, name := range apps {
		// The switch renames the apps.
		if id := set(name, h.now().UTC().Format(time.RFC3339)); id != "" {
			ids = append(ids, id)
		}
	}
	return func() {
		for _, id := range ids {
			set(id, "")
		}
	}
}

func (h *handler) switchRunning(name string) bool {
	if h == nil || h.client == nil {
		return false
	}
	app, err := h.client.GetApp(name)
	if err != nil || app == nil {
		return false
	}
	at, err := time.Parse(time.RFC3339, app.Meta[switchingMeta])
	return err == nil && h.now().Sub(at) < switchingMax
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
