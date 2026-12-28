package main

import (
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/randy-girard/flynn-plugin-postgres"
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
// leader have their new names, and afterPromote removes the stored switch. Each before runs
// under the lock of both apps ahead of the first step, and its error ends the switch.
func (h *handler) upgradeSwitch(fol, leader *postgres.Instance, before ...func() error) error {
	if !h.live() {
		// Development and tests: only the names change.
		fol.App, fol.ServiceHost, leader.App = leader.App, leader.ServiceHost, leader.App+"-retired1"
		return nil
	}
	check, release, err := h.claimSettled(leader.App, fol.App)
	if err != nil {
		return err
	}
	defer release()
	if err := h.checkRoles(leader.App, fol.App); err != nil {
		return err
	}
	sw := &dbSwitch{kind: switchUpgrade, check: check, fol: fol, leader: leader}
	original := leader.App
	if err := h.refuseRunsOn(leader, fol); err != nil {
		return fmt.Errorf("switch %s to its upgraded copy: %w", original, err)
	}
	for _, f := range before {
		if err := f(); err != nil {
			return fmt.Errorf("switch %s to its upgraded copy: nothing was changed: %w", original, err)
		}
	}
	err = func() error {
		if sw.leaderRelease, err = h.ensureRecords(leader, check); err != nil {
			return err
		}
		if sw.target, sw.haveTarget, err = h.followerCaughtUp(fol, leader, nil, false, upgradeCatchupTimeout); err != nil {
			return err
		}
		if err := h.copySync(leader.App, fol.App); err != nil {
			return fmt.Errorf("the synchronous replication of %s: %w", original, err)
		}
		sw.promoted = promotedCopy(fol, leader, false)
		sw.promoted.ReplicaPending = leader.ReplicaPending
		// Apps and followers may still use the name of an earlier primary.
		sw.promoted.ServiceAlias = leader.ServiceAlias
		sw.locks = h.followersLackLocks(leader) == nil // Else raiseLocks does it later.
		ad, err := h.switchAdoption(sw)
		if err != nil {
			return err
		}
		rel, err := h.instanceRelease(leader)
		if err != nil {
			return err
		}
		keepCertificate(&ad, rel.Env)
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

// keepCertificate lets the instance that takes over a name take the certificate in env too, the
// release env of the one that had both. The followers know its CA, and they go on with the new
// primary until each has its new copy, which can take hours. A certificate that ends within a
// year is replaced; then they wait for their copies.
func keepCertificate(ad *pluginkit.Adoption, env map[string]string) {
	issue := ad.TLS.Issue
	ad.TLS.Issue = func(app string) (string, string, string, error) {
		if b := postgres.BundleOf(env, app, time.Now()); b != nil {
			return b.CACert, b.ServerCert, b.ServerKey, nil
		}
		return issue(app)
	}
}

// replaceable tells whether old, a follower as it was before an upgrade, still
// follows primary, the new one, and whether primary has its data. If it does not follow it,
// the store gets its real role.
func (h *handler) replaceable(old, primary *postgres.Instance) error {
	if !h.live() {
		return nil
	}
	name := primary.App
	if now := h.store.Known(primary.ID); now != nil {
		name = now.App
	}
	up, err := h.liveInstance(name)
	if err != nil {
		return fmt.Errorf("read the role of %s: %w", name, err)
	}
	app, err := h.client.GetApp(old.App)
	gone := isNotFound(err) || instanceDeleting(app)
	if err != nil && !gone {
		return fmt.Errorf("read %s: %w", old.App, err)
	}
	var fol *postgres.Instance
	if gone {
		h.store.Forget(old.ID)
	} else if fol, err = h.liveInstance(app.ID); err != nil {
		return fmt.Errorf("read the role of %s: %w", old.App, err)
	}
	switch {
	case up.Role != postgres.RolePrimary:
		h.store.Refresh(up)
		if fol != nil {
			h.store.Refresh(fol)
		}
		return fmt.Errorf("%w: %s is the primary now. It may run the version from before; run pg:upgrade %s to upgrade it", postgres.ErrPrimaryLeft, up.LeaderID, up.LeaderID)
	case gone:
	case fol.Role == postgres.RoleFollower && slices.Contains([]string{up.App, up.ID, up.StableService(), primary.ID}, fol.LeaderID):
		return h.lostDataSoon(up, fol, lostDataWait)
	default:
		h.store.Refresh(fol)
	}
	if h.log != nil {
		h.log.Info("the upgrade does not replace a follower that was unfollowed or destroyed", "app", old.App, "primary", name)
	}
	return postgres.ErrFollowerLeft
}

// followerLockWait is how long an upgrade waits for another change of a follower
// that it has copied. A failover can still go to the follower until the lock is
// taken, so that is only after the copy.
var followerLockWait = 2 * time.Minute

// claimSoon is claim, and waits for another change that runs.
func (h *handler) claimSoon(apps ...string) (check func() error, release func(), err error) {
	for deadline := time.Now().Add(followerLockWait); ; time.Sleep(manualPoll) {
		check, release, err = h.claim(apps...)
		if !errors.Is(err, pluginkit.ErrLocked) || time.Now().After(deadline) {
			return check, release, err
		}
	}
}

// replaceUpgraded puts nf, a follower of an upgraded primary, in place of old: it
// gets the name, and the apps. Nobody can promote or unfollow either of them, or
// promote another follower of their primary, meanwhile. A crash is settled like
// that of any switch.
//
// The copy took long, so it waits when an earlier switch cannot be ended yet,
// and has no lock then: its primary may be down, and a failover needs them.
func (h *handler) replaceUpgraded(old, nf *postgres.Instance) error {
	for deadline := time.Now().Add(followerLockWait); ; time.Sleep(manualPoll) {
		err := h.replaceLocked(old, nf)
		if !errors.Is(err, errUnfinished) || time.Now().After(deadline) {
			return err
		}
	}
}

func (h *handler) replaceLocked(old, nf *postgres.Instance) error {
	ownCheck, release, err := h.claimSoon(old.App, nf.App)
	if err != nil {
		return err
	}
	defer release()
	for _, app := range []string{old.App, nf.App} {
		if err := h.settleStored(app, false, ownCheck); err != nil {
			return err
		}
	}
	h.noteAgain(nf) // It is complete, and the rest can fail.
	primary, err := h.store.Get(nf.LeaderID)
	if err != nil {
		return fmt.Errorf("the primary %s of %s: %w", nf.LeaderID, nf.App, err)
	}
	// A promote of another follower gives both of these a new primary, and does
	// not take their locks for that. This comes after the settling, which needs
	// the primary itself.
	primaryCheck, primaryRelease, err := h.claimSoon(primary.App)
	if err != nil {
		return err
	}
	defer primaryRelease()
	if err := h.settleStored(primary.App, false, primaryCheck); err != nil {
		return err
	}
	check := func() error { return errors.Join(ownCheck(), primaryCheck()) }
	if err := h.replaceable(old, primary); err != nil {
		return err
	}
	if err := h.refuseWritable(nf.App); err != nil {
		return err
	}
	ad := h.settleAdoption(check)
	ad.Note = map[string]string{noteKind: switchReplace}
	_, err = adoptAppName(h.client, ad, old, nf)
	switch {
	case errors.Is(err, pluginkit.ErrUnsettled):
		return fmt.Errorf("%w; the plugin finishes or undoes it as soon as it can: %w", err, postgres.ErrKeepCopy)
	case err != nil && !errors.Is(err, pluginkit.ErrKept):
		return err
	}
	// The rest does not need the primary, and can take long. A failover of it does
	// not wait for that. It restarts nf on another release.
	if err := h.noteKept(old.App); err == nil {
		primaryRelease()
	}
	if err := h.cutoverAttachedApps(old, nf); err != nil {
		return err // The switch stays stored, and the watch tries this again.
	}
	return errors.Join(ad.Done(h.client, old.App), h.afterDrop()(old))
}

// refuseWritable is for an app that is to go, or to be another instance: a
// primary has writes that nobody else has.
func (h *handler) refuseWritable(app string) error {
	inst, err := h.liveInstance(app)
	if isNotFound(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("read the role of %s: %w", app, err)
	}
	if !isReplica(inst) {
		return fmt.Errorf("%s was promoted or unfollowed, so it stays", app)
	}
	return nil
}
