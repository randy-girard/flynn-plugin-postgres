package main

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/randy-girard/flynn-plugin-postgres"
	ct "github.com/randy-girard/flynn/controller/types"
	"github.com/randy-girard/flynn/pkg/pluginkit"
)

// Manual promote and unfollow bounds (DATA-03). Tests shorten them.
var (
	// manualCatchupTimeout is how long a follower has to replay the
	// primary's current WAL position. pg:wait is the long wait; a promote
	// of a follower that is still behind after this is refused.
	manualCatchupTimeout = 20 * time.Second
	// upgradeCatchupTimeout is the same for an upgrade. The copy took long to
	// make, and the primary still serves.
	upgradeCatchupTimeout = 2 * time.Minute
	// manualVerifyTimeout is how long the restarted job has to come up
	// out of recovery and accept a write.
	manualVerifyTimeout = 5 * time.Minute
	manualPoll          = time.Second
)

const (
	// sqlReceiveReplay is how far a standby has received and replayed WAL, and whether it waits
	// for more while nobody sends any. The startup process has these two wait events only when
	// it has replayed every complete record: a query, a pause, a delay or a slow disk that hold
	// up the replay have others. A role without pg_monitor does not see them, and gets 0.
	sqlReceiveReplay = `SELECT COALESCE(pg_wal_lsn_diff(pg_last_wal_receive_lsn(), '0/0'),0), COALESCE(pg_wal_lsn_diff(pg_last_wal_replay_lsn(), '0/0'),0), (EXISTS (SELECT 1 FROM pg_stat_activity WHERE backend_type = 'startup' AND wait_event IN ('RecoveryWalStream', 'RecoveryRetrieveRetryInterval')) AND NOT EXISTS (SELECT 1 FROM pg_stat_wal_receiver))::int`
	// sqlReceivers counts the connections of a standby to its primary: 1 or 0. One
	// that it cannot make does not count.
	sqlReceivers = `SELECT count(*) FROM pg_stat_wal_receiver`
	// sqlWriteProbe fails on a standby and in a read-only transaction. A
	// temp table touches no tenant table and is dropped at commit.
	sqlWriteProbe = `CREATE TEMP TABLE flynn_write_probe (id int) ON COMMIT DROP; INSERT INTO flynn_write_probe VALUES (1)`
)

type promoteOptions struct {
	// Force promotes when the primary cannot be read, so the follower
	// cannot be shown to have its last writes. Those writes are lost.
	Force bool
	// PrimaryDown is auto-failover (NEW-33): the primary's job is gone, so
	// its WAL position cannot be read. Target is the position the watch
	// read when it last saw the primary running; the follower must have
	// replayed it. Only an auto-failover follower or platform replica.
	PrimaryDown bool
	Target      int64
	// ReadAt is when that was. It is zero when Target is where the primary shut down.
	ReadAt time.Time
	// Down are the jobs of the lost primary at that moment. When it ran since, its host
	// was back, and the failover is undone.
	Down []*ct.Job
	// Crashing is a PrimaryDown whose primary is in a crash loop (NEW-150): its job
	// waits for the next start.
	Crashing bool
	// Task is the watch's task. It must still have the lease when the promote
	// starts to change something.
	Task *workTask
	// Settling finishes the promote of a job that is gone. It is tried again, so
	// it does not wait for a primary that does not answer.
	Settling bool
	// Note is that of the switch: which other followers had more (noteHadMore).
	Note map[string]string
}

// promoteFollower is pg:promote, the API and the dashboard (DATA-03). A
// manual promote is a switchover (NEW-51): the leader's apps follow the
// promoted primary and the old primary is retired.
//
//  1. read the primary's WAL position and wait, bounded, until the follower
//     has replayed it (refused, with nothing changed, if it has not; an
//     unreadable primary needs Force);
//  2. stop the old primary, prove that the follower has everything it wrote
//     (proveComplete), and stamp it deposed (it never starts writable again);
//  3. restart the follower's job as a primary (its release role decides
//     about standby.signal, and it begins a new timeline) and wait until it
//     accepted a write;
//  4. only then record the new roles. An auto-failover follower claims the
//     old primary's discoverd name; a plain follower's promote rewrites the
//     old primary's attachments to the promoted host (the leader's login,
//     which replication copied) and deploys each attached app (Rewritten).
//
// A failure in 2-3 starts the old primary again and makes the follower follow
// it (switch.go). A failed app deploy in 4 is reported; pg:promote again
// finishes it.
func (h *handler) promoteFollower(id string, opts promoteOptions) (*postgres.PromoteResult, error) {
	// The failover watch promotes platform replicas. Users may not, only a cluster admin with
	// --force: the job of an app cannot name one (pluginJobAllowed).
	if !opts.PrimaryDown && !(opts.Force && h.live()) {
		if err := h.rejectPlatformReplicaControl(id); err != nil {
			return nil, err
		}
	}
	if !h.live() {
		res, err := h.promoteFenced(id, opts.PrimaryDown)
		if err != nil {
			return nil, err
		}
		h.emitPromoted(res, opts)
		if err := h.recordPromotion(res, opts); err != nil {
			return nil, err
		}
		return res, nil
	}
	fol, err := h.store.Get(id)
	if err != nil {
		return nil, err
	}
	// Every switch that fol is part of holds this lock. The store of this
	// process can be older than what another one did, so all that decides is
	// read under it.
	check, release, err := h.claim(fol.App)
	if err != nil {
		return nil, fmt.Errorf("promote refused: %w", err)
	}
	defer release()
	if !opts.PrimaryDown {
		if err := h.settleStored(fol.App, opts.Force, check); err != nil {
			return nil, fmt.Errorf("promote refused: %w", err)
		}
	}
	rel, err := h.instanceRelease(fol)
	if err != nil {
		return nil, fmt.Errorf("promote refused: %w; nothing was changed", err)
	}
	if releaseIsPrimary(rel) {
		res, err := h.promoteAgain(fol, rel, opts, check)
		if err == nil && !opts.PrimaryDown {
			var moved []postgres.Attachment
			moved, err = h.movePassedOver(opts.Task, res.Promoted)
			res.Rewritten, err = append(res.Rewritten, moved...), h.incomplete(fol.App, err)
		}
		return res, err
	}
	fol = h.refreshFrom(fol, rel)
	if fol.Role != postgres.RoleFollower || strings.TrimSpace(fol.LeaderID) == "" {
		return nil, postgres.ErrNotFollower
	}
	// The primary is found by its name: an upgrade that died has the name on the
	// old app, on the copy or on none, until it is settled.
	leaderApp := fol.LeaderID
	if known := h.store.Known(leaderApp); known != nil {
		leaderApp = known.App
	}
	leaderCheck, leaderRelease, err := h.lock(leaderApp)
	if err != nil {
		return nil, fmt.Errorf("promote refused: %w", err)
	}
	defer leaderRelease()
	if opts.PrimaryDown {
		err = h.refuseUndecided(leaderApp, fol.App)
	} else {
		err = h.settleStored(leaderApp, opts.Force, leaderCheck)
	}
	if err != nil {
		return nil, fmt.Errorf("promote refused: %w", err)
	}
	leader := h.leaderOf(fol)
	if leader != nil && !opts.PrimaryDown {
		if err := h.settleFollowers(leader, leader.App, fol.App); err != nil {
			return nil, fmt.Errorf("promote refused: %w", err)
		}
	}
	if leader == nil {
		return nil, fmt.Errorf("promote refused: primary %s of %s is not known to the plugin; nothing was changed", leaderApp, fol.App)
	}
	if leader.App != leaderApp {
		return nil, fmt.Errorf("promote refused: %s was promoted in place of %s, and %s follows it now; run pg:promote again", leader.App, leaderApp, fol.App)
	}
	// Its other followers have to follow fol. A failover does not wait for a
	// release that cannot be read.
	if _, err := h.refreshFollowers(leader); err != nil && !opts.PrimaryDown {
		return nil, fmt.Errorf("promote refused: %w; nothing was changed", err)
	}
	defer h.markSwitching(leader.App)()
	folCheck := check
	check = func() error { return errors.Join(folCheck(), leaderCheck()) }
	if err := h.reviveHalfRetired(fol, leader, opts); err != nil {
		return nil, fmt.Errorf("promote refused: %w", err)
	}
	if err := h.checkRoles(leader.App, fol.App); err != nil {
		return nil, fmt.Errorf("promote refused: %w", err)
	}
	sw := &dbSwitch{kind: switchPromote, check: check, fol: fol, leader: leader, force: opts.Force}
	failover := fol.AutoFailover || fol.PlatformReplica
	if opts.PrimaryDown {
		sw.kind = switchFailover
		if !failover {
			return nil, fmt.Errorf("promote refused: %s is not an auto-failover follower; nothing was changed", fol.App)
		}
		if opts.Crashing {
			// beginCrashFailover asks.
		} else if down, known := primaryObservedDown(h, leader.App); !known {
			return nil, fmt.Errorf("promote refused: the controller does not tell whether primary %s is still down; nothing was changed", leader.App)
		} else if !down {
			return nil, fmt.Errorf("promote refused: primary %s is not down any more; nothing was changed", leader.App)
		}
		if behind, why := h.failoverTargetBehind(fol, opts.Target); behind {
			return nil, fmt.Errorf("promote refused: follower %s: %s (primary %s was last seen at WAL %d); nothing was changed", fol.App, why, leader.App, opts.Target)
		}
		sw.target, sw.haveTarget, sw.readAt, sw.down = opts.Target, true, opts.ReadAt, opts.Down
	} else {
		if err := h.refuseRunsOn(leader, fol); err != nil {
			return nil, fmt.Errorf("promote refused: %w", err)
		}
		if sw.syncLost = h.keepSync(leader.App, fol.App); sw.syncLost != nil && !opts.Force {
			advice := "Try again"
			if errors.Is(sw.syncLost, errNoSync) {
				advice = "Run pg:maintenance first"
			}
			return nil, fmt.Errorf("promote refused: %s would not go on with the synchronous replication of %s: %w. %s, or pass --force to promote it without that. Nothing was changed", fol.App, leader.App, sw.syncLost, advice)
		}
		var why string
		sw.ahead, err = h.onlyCopy(leader, fol)
		if sw.onlyCopy = sw.ahead != nil; err == nil && !sw.onlyCopy {
			if why, err = h.ownData(fol); why != "" {
				sw.ahead = fmt.Errorf("%s: %s", fol.App, why)
			}
		}
		if err != nil {
			return nil, fmt.Errorf("promote refused: read whether %s has data of its own: %w; nothing was changed", fol.App, err)
		}
		if fol.PlatformReplica && sw.ahead == nil {
			// The watch promotes it when leader is lost.
			if _, answers := readPrimaryWAL(leader.MaintenanceURL()); answers {
				return nil, fmt.Errorf("promote refused: %w, and its primary %s answers and has all its data. Nothing was changed", errPlatformReplica, leader.App)
			}
		}
		if sw.ahead != nil && !opts.Force {
			return nil, fmt.Errorf("promote refused: each of the two can lack writes of the other. %w. Nothing was changed", sw.ahead)
		}
		if sw.onlyCopy {
			// A promote that failed left it so.
			ids, err := h.releasesInUse(fol.App)
			sw.stopped = err == nil && len(ids) == 0
		}
		if opts.Force {
			// The primary may hang, so it is not restarted first. Without its
			// release there is no proof, and force goes on without one.
			_, sw.leaderRelease, _, _ = h.recordOf(leader.App)
		} else if sw.leaderRelease, err = h.ensureRecords(leader, check); err != nil {
			return nil, fmt.Errorf("promote refused: %w. Pass --force to promote without the proof that %s has every write", err, fol.App)
		}
		if !sw.stopped {
			if err := h.refuseUnsaved(fol); err != nil {
				return nil, fmt.Errorf("promote refused: follower %s: %w. Run it again then. Nothing was changed", fol.App, err)
			}
			sw.target, sw.haveTarget, err = h.followerCaughtUp(fol, leader, sw.ahead, opts.Force, manualCatchupTimeout)
			if err != nil {
				return nil, err
			}
		}
	}
	// From here on the promote is finished or undone, also without the lease:
	// stopping in the middle would leave no primary. The lock and the stored
	// switch keep the next lease holder away meanwhile.
	if err := opts.Task.mayChange(); err != nil {
		return nil, fmt.Errorf("promote of %s: %w; nothing was changed", fol.App, err)
	}
	sw.promoted = promotedCopy(fol, leader, failover)
	if opts.Crashing {
		sw.target, sw.crashing, err = h.beginCrashFailover(leader, fol)
	} else if opts.PrimaryDown {
		err = h.refuseRunning(leader)
	}
	if err != nil {
		return nil, fmt.Errorf("promote refused: %w; nothing was changed", err)
	}
	if sw.onlyCopy {
		// When this fails, fol is stopped, and only the note tells what it has.
		if err := h.noteOnlyCopyOf(fol); err != nil {
			return nil, fmt.Errorf("promote refused: note that %s can have the only copy of changes: %w; nothing was changed", fol.App, err)
		}
	}
	kept, err := h.runSwitch(sw)
	if err != nil {
		return nil, err
	}
	record := h.store.Switchover
	if failover {
		record = h.store.PromoteKeepingService
	}
	res, err := record(fol.ID)
	if err == nil {
		res.Warning = h.missing(sw)
		res.PreviousLeader.LostAfter, res.PreviousLeader.Deposed = sw.lostAfter, sw.deposed
		h.emitPromoted(res, opts)
		opts.Note = sw.note
		err = h.recordPromotion(res, opts)
	}
	unmarked := errors.Is(err, errNotMarked)
	if unmarked && opts.PrimaryDown {
		err = nil // The watch has its new primary, and does the rest (startSettling).
	}
	if err == nil {
		err = kept
	}
	if unmarked {
		_ = h.noteKept(leader.App) // Else its record tells the same, as long as it runs on this release.
		return res, err
	}
	return res, errors.Join(err, instanceAdoption().Done(h.client, leader.App))
}

// missing is what the user has to know about the data that the new primary can lack, "" when it
// has every write.
func (h *handler) missing(sw *dbSwitch) string {
	fol, leader := sw.fol.App, sw.leader.App
	var said []string
	keeps := leader + " is stopped, and its volume keeps"
	if sw.canRun != "" {
		keeps = "The volume of " + leader + " keeps"
		said = append(said, fmt.Sprintf("%s can still run on its lost host, and what it accepts there is lost: %s. It stops when it reaches discoverd again", leader, sw.canRun))
	}
	switch {
	case sw.onlyCopy:
		said = append(said, fmt.Sprintf("%s had data that %s lacked, and the restart of the promote can have destroyed a part of them. Compare it with the dump that you made before", fol, leader))
	case sw.ahead != nil:
		said = append(said, fmt.Sprintf("%s did not follow %s, so it can lack what was written since %s was promoted. %s that", fol, leader, leader, keeps))
	case sw.unproved:
		said = append(said, fmt.Sprintf("Nothing shows that %s has every write, so it can lack the last ones of %s. %s them", fol, leader, keeps))
	}
	if errors.Is(sw.syncLost, errNoSync) {
		said = append(said, fmt.Sprintf("Synchronous replication is off on %s, because %s. Run pg:maintenance, and then pg:sync %s on", fol, sw.syncLost, fol))
	} else if sw.syncLost != nil {
		said = append(said, fmt.Sprintf("Synchronous replication can be off on %s: %s. pg:info %s tells", fol, sw.syncLost, fol))
	}
	for _, key := range slices.Sorted(maps.Keys(sw.note)) {
		app, ok := strings.CutPrefix(key, noteHadMorePrefix)
		if !ok {
			continue
		}
		had := "had received more than " + fol
		if strings.HasSuffix(sw.note[key], " 0") {
			had = "did not answer, so it can have received more than " + fol
		}
		other := h.store.Known(app)
		if other == nil {
			other = &postgres.Instance{App: app}
		}
		said = append(said, fmt.Sprintf("The follower %s %s. After %d minutes a new copy of the data replaces it. To use its data instead, run %s before that", app, had, int(followerCutOff.Minutes()), forcedPromote(other)))
	}
	return strings.Join(said, ". ")
}

// runSwitch makes sw.fol a primary under its own name. kept is the error of a
// check that failed too late to go back; the switch counts then.
func (h *handler) runSwitch(sw *dbSwitch) (kept, err error) {
	ad, err := h.switchAdoption(sw)
	if err != nil {
		return nil, err
	}
	var from pluginkit.Identity
	was := "a follower"
	if sw.leader != nil {
		from.App = sw.leader.App
		was += " of " + sw.leader.App
	}
	fol := sw.fol
	err = ad.Promote(h.client, from, pluginkit.Identity{App: fol.App, ServiceHost: fol.ServiceHost, TLSCA: fol.TLSCA})
	switch {
	case err == nil:
		return nil, nil
	case errors.Is(err, pluginkit.ErrKept):
		return fmt.Errorf("%s of %s: %w", sw.kind, fol.App, err), nil
	case errors.Is(err, pluginkit.ErrUnsettled):
		return nil, fmt.Errorf("%s of %s failed: %w; the plugin finishes or undoes it as soon as it can", sw.kind, fol.App, err)
	}
	if ids, uerr := h.releasesInUse(fol.App); sw.onlyCopy && uerr == nil && len(ids) == 0 {
		return nil, fmt.Errorf("%s of %s failed: %w; %s is the primary again. %s is stopped, because it can have the only copy of changes and a start as a follower can destroy them. Its volume keeps them. To use them, run %s again", sw.kind, fol.App, err, from.App, fol.App, forcedPromote(fol))
	}
	return nil, fmt.Errorf("%s of %s failed: %w; rolled back: %s is %s again", sw.kind, fol.App, err, fol.App, was)
}

// emitPromoted reports a promotion once, not again when it is finished later.
func (h *handler) emitPromoted(res *postgres.PromoteResult, opts promoteOptions) {
	if res == nil || res.Promoted == nil {
		return
	}
	code, reason := postgres.CodePromoted, "reason=manual"
	if opts.PrimaryDown {
		code, reason = postgres.CodeFailover, "reason=auto"
	}
	fromApp, toApp, lost := "", res.Promoted.App, ""
	if res.PreviousLeader != nil {
		fromApp = res.PreviousLeader.App
		if lost = postgres.LostWrites(fromApp, res.PreviousLeader.LostAfter); lost != "" {
			lost = "; " + lost
		}
	}
	h.emitTopology(code, res.Promoted, fromApp, toApp, reason+lost)
	if res.PreviousLeader != nil && res.PreviousLeader.Role == postgres.RoleDeposed {
		h.emitTopology(postgres.CodeDeposed, res.PreviousLeader, fromApp, toApp, reason)
	}
}

// recordPromotion records a verified promotion: releases, user followers,
// the replacement replica and, after a manual one, the apps. It does all of
// it that it can; pg:promote again does the rest.
func (h *handler) recordPromotion(res *postgres.PromoteResult, opts promoteOptions) error {
	if res == nil || res.Promoted == nil {
		return nil
	}
	app := res.Promoted.App
	var others error
	var left []string
	step := func(what string, err error) {
		if err != nil {
			left = append(left, what+": "+strings.ReplaceAll(err.Error(), "\n", "; "))
		}
	}
	step("record it as the primary", h.stampIsolatedRole(res.Promoted))
	if res.PreviousLeader != nil && res.PreviousLeader.Role == postgres.RoleDeposed {
		step("mark "+res.PreviousLeader.App+" as retired", h.stampIsolatedRole(res.PreviousLeader))
		step("name it in the resource whose name it serves", h.nameServingPrimary(res))
		h.logSync(res.PreviousLeader)
		others = h.retargetFollowerJobs(res.Promoted, opts.Note)
		step("restart the other followers", others)
		_ = h.ensureAutoFailoverReplica(nil, res.Promoted)
	}
	if opts.PrimaryDown {
		h.logSync(res.Promoted)
	} else {
		step("move the apps", h.switchoverApps(res))
	}
	if len(left) == 0 {
		return nil
	}
	err := fmt.Errorf("%s is the primary, but its promote is not complete: %s; run pg:promote %s again to finish", app, strings.Join(left, "; "), app)
	if opts.PrimaryDown {
		// The watch has its new primary: a failover does not fail on this.
		if h.log != nil {
			h.log.Error("failover is not complete", "app", app, "err", err)
		}
		if !errors.Is(others, errNotMarked) {
			return nil
		}
	}
	if errors.Is(others, errNotMarked) {
		return notMarked{err}
	}
	return err
}

// switchoverApps moves the retired primary's attachments (and the promoted
// instance's own, onto its writable login) to the promoted primary and
// deploys each app, then sets res.Rewritten to what the controller now has.
// A promote that kept the old discoverd name (auto-failover) has no app to
// move; only the login that the promoted resource hands out changes. Without a
// controller the store's in-memory rewrite stands.
func (h *handler) switchoverApps(res *postgres.PromoteResult) error {
	if res == nil || res.Promoted == nil || !h.live() {
		return nil
	}
	err := h.syncResourceEnv(res.Promoted)
	if err != nil {
		err = fmt.Errorf("its resource does not hand out a writable login yet: %w", err)
	}
	if strings.TrimSpace(res.Promoted.ServiceAlias) != "" {
		return err
	}
	rewritten, moveErr := h.cutoverAttachedAppsReport(res.PreviousLeader, res.Promoted)
	res.Rewritten = rewritten
	return errors.Join(err, moveErr)
}

// logSync is syncResourceEnv for a promotion, which stands when it fails.
func (h *handler) logSync(inst *postgres.Instance) {
	if err := h.syncResourceEnv(inst); err != nil && h.log != nil {
		h.log.Error("the resource still describes the instance as it was before the promotion; pg:promote of the new primary again updates it", "instance", inst.App, "err", err)
	}
}

// unfollowFollower is pg:unfollow, the API and the dashboard (DATA-03):
// restart the follower's job standalone (no standby.signal, no
// primary_conninfo), verify it accepts a write, then record it. The
// upstream is not touched, except that the follower's own login there goes. A
// failure puts the follower back on its previous release. Then the copy gets
// a writable login that is not the leader's (finishCopyLogin).
func (h *handler) unfollowFollower(id string) (*postgres.Instance, error) {
	if err := h.rejectPlatformReplicaControl(id); err != nil {
		return nil, err
	}
	before, _ := h.store.Get(id)
	if !h.live() || before == nil {
		return h.finishUnfollow(before)
	}
	leader := h.leaderOf(before)
	check, release, err := h.claim(before.App)
	if err != nil {
		return nil, fmt.Errorf("unfollow refused: %w", err)
	}
	defer release()
	// Before the lock of the leader: a promote that died needs both.
	if err := h.settleStored(before.App, false, check); err != nil {
		return nil, fmt.Errorf("unfollow refused: %w", err)
	}
	if now := h.leaderOf(before); now != nil {
		leader = now
	}
	if leader != nil {
		// A promote of another follower restarts this one.
		leaderCheck, leaderRelease, err := h.claim(leader.App)
		if err != nil {
			return nil, fmt.Errorf("unfollow refused: %w", err)
		}
		defer leaderRelease()
		own := check
		check = func() error { return errors.Join(own(), leaderCheck()) }
	}
	now, err := h.seeFinished(before)
	if err != nil {
		return nil, err
	}
	if now.Role != postgres.RoleFollower || strings.TrimSpace(now.LeaderID) == "" {
		if !h.alreadyWritable(now) {
			return nil, postgres.ErrNotFollower
		}
		if leader != nil {
			if up := h.store.Known(leader.ID); up != nil && up.Role == postgres.RolePrimary {
				// The process that ran the unfollow may have stopped before this.
				h.dropFollowerReader(before, up)
			}
		}
		return h.finishCopyLogin(now)
	}
	if why, err := h.ownData(before); err != nil {
		return nil, fmt.Errorf("unfollow refused: %w; nothing was changed", err)
	} else if why != "" {
		return nil, fmt.Errorf("unfollow refused: %s. Nothing was changed", why)
	}
	if err := h.refuseUnsaved(before); err != nil {
		return nil, fmt.Errorf("unfollow refused: %s: %w. Run it again then. Nothing was changed", before.App, err)
	}
	if leader != nil {
		if system, err := h.systemReplicas(); err != nil {
			return nil, fmt.Errorf("unfollow refused: %w; nothing was changed", err)
		} else if on, _, err := h.syncComplete(leader.App, before.App); err != nil {
			return nil, fmt.Errorf("unfollow refused: read whether writes of %s wait for a follower: %w; nothing was changed", leader.App, err)
		} else if on && slices.ContainsFunc(h.syncTargets(leader, system), func(f *postgres.Instance) bool { return f.App == before.App }) {
			return nil, fmt.Errorf("unfollow refused: each commit of %s waits for %s, so writes would stop. Run pg:sync %s off first. Nothing was changed", leader.App, before.App, leader.App)
		}
	}
	// It has no follower as a copy. Its job reads this before it starts postgres.
	if err := h.orderSync(before.App, postgres.SyncOrder{}); err != nil && !errors.Is(err, errNoSync) {
		return nil, fmt.Errorf("unfollow refused: %w; nothing was changed", err)
	}
	next := *before
	next.Role = postgres.RoleStandalone
	next.ReadOnly = false
	next.LeaderID = ""
	next.Mode = ""
	next.LagBytes = 0
	next.AutoFailover = false
	next.ServiceAlias = ""
	if strings.TrimSpace(before.ReaderUser) != "" {
		next.NextPassword = postgres.NewAppPassword()
	}
	kept, err := h.runSwitch(&dbSwitch{kind: switchUnfollow, check: check, fol: before, promoted: &next})
	if err != nil {
		return nil, err
	}
	inst, err := h.finishUnfollow(before)
	if err == nil {
		err = kept
	}
	return inst, errors.Join(err, instanceAdoption().Done(h.client, before.App))
}

// finishUnfollow records that before is standalone, and gives it its own login.
func (h *handler) finishUnfollow(before *postgres.Instance) (*postgres.Instance, error) {
	if before == nil {
		return nil, postgres.ErrNotFound
	}
	leader := h.leaderOf(before)
	inst, err := h.store.Unfollow(before.ID)
	if errors.Is(err, postgres.ErrNotFollower) && before.Role == postgres.RolePrimary {
		// This process knows it only from its new release.
		return h.finishCopyLogin(before)
	}
	if err != nil {
		return nil, err
	}
	h.emitFollowerRemoved(before, "reason=unfollow")
	if err := h.stampIsolatedRole(inst); err != nil {
		return nil, err
	}
	h.dropFollowerReader(before, leader)
	return h.finishCopyLogin(inst)
}

// leaderOf is the primary that fol follows in the store of this process.
func (h *handler) leaderOf(fol *postgres.Instance) *postgres.Instance {
	cur, err := h.store.Get(fol.ID)
	if err != nil || strings.TrimSpace(cur.LeaderID) == "" {
		return nil
	}
	leader, _ := h.store.Get(cur.LeaderID)
	return leader
}

func promotedCopy(fol, leader *postgres.Instance, failover bool) *postgres.Instance {
	next := *fol
	next.Role = postgres.RolePrimary
	next.ReadOnly = false
	next.LeaderID = ""
	next.Mode = ""
	next.LagBytes = 0
	next.AutoFailover = false
	next.PlatformReplica = false
	next.ServiceAlias = ""
	if failover {
		// Same as the failover watch: DATABASE_URL keeps
		// leader.<original>.discoverd and the promoted job claims it.
		next.ServiceAlias = leader.StableService()
		next.ReplicaPending = true
	}
	return &next
}

// alreadyWritable is a retry of a promote or unfollow that already
// finished: the store and the release say primary and the job is out of
// recovery. Anything else is not a no-op.
func (h *handler) alreadyWritable(inst *postgres.Instance) bool {
	if h == nil || inst == nil || h.client == nil {
		return false
	}
	if inst.Role != postgres.RolePrimary && inst.Role != postgres.RoleStandalone {
		return false
	}
	rel, err := h.client.GetAppRelease(inst.App)
	return err == nil && writableNow(inst, rel)
}

// seeFinished is inst, a follower in this store, as its release and its former
// leader's say, when the other API process (web runs two, each with its own
// store) promoted or unfollowed it. Only the leader's release tells which: a
// promote retires the leader. A release that says primary while the server is
// still a standby is a change that stopped halfway; inst then stays a follower.
// The caller has claimed both.
func (h *handler) seeFinished(inst *postgres.Instance) (*postgres.Instance, error) {
	if inst.Role != postgres.RoleFollower {
		return inst, nil
	}
	rel, err := h.client.GetAppRelease(inst.App)
	if err != nil || !writableNow(inst, rel) {
		return inst, nil
	}
	if leader := h.leaderOf(inst); leader != nil {
		if _, err := h.readInstance(leader); err != nil && !errors.Is(err, postgres.ErrNotFound) {
			return nil, err
		}
	}
	return h.refreshFrom(inst, rel), nil
}

// followerCaughtUp reads the primary's WAL position and waits until the
// follower is a standby that has replayed it. With force it does not wait for a position that
// the follower can never get to: ahead is why it has data of its own.
func (h *handler) followerCaughtUp(fol, leader *postgres.Instance, ahead error, force bool, timeout time.Duration) (int64, bool, error) {
	target, ok := readPrimaryWAL(leader.MaintenanceURL())
	why := "primary unreadable"
	if ok && force && ahead != nil {
		ok, why = false, "the primary lacks data of the follower"
	}
	if !ok {
		if !force {
			return 0, false, fmt.Errorf("promote refused: cannot read primary %s's WAL position, so %s cannot be shown to have its last writes; nothing was changed. Retry when the primary answers, or pass --force to promote anyway (writes %s has not received are lost)", leader.App, fol.App, fol.App)
		}
		if h.log != nil {
			h.log.Warn("FORCED PROMOTE: "+why+"; writes the follower has not received are lost", "primary", leader.App, "follower", fol.App)
		}
		recovering, _, fok := readReplicaRecovery(fol.MaintenanceURL())
		if !fok {
			return 0, false, fmt.Errorf("promote refused: follower %s is not answering; nothing was changed", fol.App)
		}
		if !recovering {
			return 0, false, fmt.Errorf("promote refused: follower %s is not in recovery but is recorded as a follower; nothing was changed", fol.App)
		}
		return 0, false, nil
	}
	deadline := time.Now().Add(timeout)
	last := ""
	for {
		recovering, replay, fok := readReplicaRecovery(fol.MaintenanceURL())
		switch {
		case !fok:
			last = "not answering"
		case !recovering:
			return 0, false, fmt.Errorf("promote refused: follower %s is not in recovery but is recorded as a follower; nothing was changed", fol.App)
		case replay >= target:
			return target, true, nil
		default:
			last = fmt.Sprintf("%d bytes behind (replayed %d of %d)", target-replay, replay, target)
		}
		if time.Now().After(deadline) {
			return 0, false, fmt.Errorf("promote refused: follower %s is %s primary %s after %s; run pg:wait %s and retry. Nothing was changed", fol.App, last, leader.App, timeout, fol.App)
		}
		time.Sleep(manualPoll)
	}
}

// followerWAL is how far a follower is. received is never less than replayed.
type followerWAL struct {
	received, replayed int64
	// waits is the third value of sqlReceiveReplay.
	waits bool
	// started is whether postgres knows no received position: it has started since, and its
	// primary has sent nothing. It can still replay what it has on its disk.
	started bool
}

func readFollowerWAL(connURL string) (at followerWAL, err error) {
	out, err := runSQL(connURL, sqlReceiveReplay)
	if err != nil {
		return at, fmt.Errorf("not answering: %w", err)
	}
	received, replayed, ok := parseTwoInts(out)
	if !ok {
		return at, errors.New("unreadable receive/replay position")
	}
	return followerWAL{max(received, replayed), replayed, strings.HasSuffix(firstSQLLine(out), "|1"), received == 0}, nil
}

// readApplied tells how far a follower is that receives nothing more, and whether it has
// replayed all. When its primary was killed, what it received can end in a part of a record.
// Postgres never replays that, and drops it at the promote. Two looks have to find the follower
// at the same place, and waiting. Without a received position they need not find it waiting: a
// promote replays all that is on the disk in any case.
func readApplied(connURL string) (at followerWAL, all bool, err error) {
	at, err = readFollowerWAL(connURL)
	if err == nil && (at.started && !at.waits || at.replayed < at.received && at.waits) {
		first := at
		time.Sleep(manualPoll)
		at, err = readFollowerWAL(connURL)
		all = at == first
	}
	return at, err == nil && (all || at.replayed == at.received && (at.waits || !at.started)), err
}

// waitApplied waits until a follower whose primary was just stopped has
// replayed everything it received (and received, when known, the primary's last
// read position), and returns how far it is. A stopping primary sends its remaining WAL first.
func (h *handler) waitApplied(fol *postgres.Instance, target int64, haveTarget bool) (followerWAL, error) {
	deadline := time.Now().Add(manualCatchupTimeout)
	last := ""
	for {
		at, all, err := readApplied(fol.MaintenanceURL())
		switch {
		case err != nil:
			last = err.Error()
		case !all:
			last = fmt.Sprintf("replayed %d of %d received bytes", at.replayed, at.received)
		case haveTarget && at.received < target:
			last = fmt.Sprintf("replayed %d of the primary's %d", at.replayed, target)
		default:
			return at, nil
		}
		if time.Now().After(deadline) {
			return followerWAL{}, fmt.Errorf("follower %s did not apply the stopped primary's last WAL within %s: %s", fol.App, manualCatchupTimeout, last)
		}
		time.Sleep(manualPoll)
	}
}

// errNotWritable also says that nothing is known about the instance: it may only
// restart.
var errNotWritable = errors.New("failed verification")

// verifyWritable polls the restarted job until it is out of recovery,
// accepts a write, and (when known) is at or past target.
func (h *handler) verifyWritable(inst *postgres.Instance, target int64, haveTarget bool, wait time.Duration) error {
	deadline := time.Now().Add(wait)
	last := ""
	for {
		recovering, _, ok := readReplicaRecovery(inst.MaintenanceURL())
		switch {
		case !ok:
			last = "not answering"
		case recovering:
			last = "still in recovery (read-only standby)"
		default:
			if _, err := runSQL(inst.MaintenanceURL(), sqlWriteProbe); err != nil {
				last = "write probe failed: " + err.Error()
			} else if wal, wok := readPrimaryWAL(inst.MaintenanceURL()); haveTarget && (!wok || wal < target) {
				last = fmt.Sprintf("WAL position %d is before the old primary's %d", wal, target)
			} else {
				return nil
			}
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("%s %w within %s: %s", inst.App, errNotWritable, wait, last)
		}
		time.Sleep(manualPoll)
	}
}

func parseTwoInts(out string) (int64, int64, bool) {
	parts := strings.Split(firstSQLLine(out), "|")
	if len(parts) < 2 {
		return 0, 0, false
	}
	a, err1 := strconv.ParseInt(strings.TrimSpace(parts[0]), 10, 64)
	b, err2 := strconv.ParseInt(strings.TrimSpace(parts[1]), 10, 64)
	if err1 != nil || err2 != nil {
		return 0, 0, false
	}
	return a, b, true
}
