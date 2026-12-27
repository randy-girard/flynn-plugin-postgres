package postgres

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestUpgradeFollowsWaitsAndPromotes(t *testing.T) {
	s := NewStore()
	leader, env, err := s.Provision(ProvisionRequest{App: "shop"})
	if err != nil {
		t.Fatal(err)
	}
	beforeKey, before := firstAppURL(env)
	if before == "" {
		t.Fatalf("leader env: %#v", env)
	}
	res, err := s.Upgrade(context.Background(), leader.ID, UpgradeOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if res.Follower == nil || res.Promoted == nil || res.PreviousLeader == nil {
		t.Fatalf("result: %+v", res)
	}
	if res.Promoted.ReadOnly || res.Promoted.Role != RolePrimary {
		t.Fatalf("promoted: %+v", res.Promoted)
	}
	if res.PreviousLeader.App != leader.App || res.PreviousLeader.Role != RoleDeposed {
		t.Fatalf("previous: %+v", res.PreviousLeader)
	}
	rewritten, err := s.EnvForApp(res.Promoted.ID, "shop")
	if err != nil {
		t.Fatal(err)
	}
	if rewritten[beforeKey] == before || rewritten[beforeKey] == "" {
		t.Fatalf("primary URL not rewritten: %#v", rewritten)
	}
}

func TestUpgradeRejectsFollowerAndOverlap(t *testing.T) {
	s := NewStore()
	leader, _, err := s.Provision(ProvisionRequest{App: "shop"})
	if err != nil {
		t.Fatal(err)
	}
	fol, _, err := s.Provision(ProvisionRequest{App: "shop", Follow: leader.ID})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Upgrade(context.Background(), fol.ID, UpgradeOptions{}); !errors.Is(err, ErrNotPrimary) {
		t.Fatalf("follower upgrade: %v", err)
	}
	block := make(chan struct{})
	opts := UpgradeOptions{
		AfterFollow: func(*Instance) error {
			<-block
			return nil
		},
	}
	task, err := s.StartUpgrade(leader.ID, opts)
	if err != nil {
		t.Fatal(err)
	}
	if task.Status != TaskPending && task.Status != TaskFollowing && task.Status != TaskWaiting {
		t.Fatalf("status %s", task.Status)
	}
	if _, err := s.StartUpgrade(leader.ID, UpgradeOptions{}); !errors.Is(err, ErrUpgradeInProgress) {
		t.Fatalf("overlap: %v", err)
	}
	close(block)
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		got, err := s.GetTask(task.ID)
		if err != nil {
			t.Fatal(err)
		}
		if got.Status == TaskDone {
			return
		}
		if got.Status == TaskFailed {
			t.Fatalf("task failed: %s", got.Error)
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("background upgrade did not finish")
}

func TestUpgradeWaitsForLag(t *testing.T) {
	s := NewStore()
	leader, _, err := s.Provision(ProvisionRequest{App: "shop"})
	if err != nil {
		t.Fatal(err)
	}
	started := make(chan string, 1)
	errc := make(chan error, 1)
	go func() {
		_, err := s.Upgrade(context.Background(), leader.ID, UpgradeOptions{
			AfterFollow: func(fol *Instance) error {
				if err := s.SetLag(fol.ID, 99); err != nil {
					return err
				}
				started <- fol.ID
				return nil
			},
		})
		errc <- err
	}()
	var folID string
	select {
	case folID = <-started:
	case <-time.After(time.Second):
		t.Fatal("follower not created")
	}
	select {
	case err := <-errc:
		t.Fatalf("upgrade returned before lag zero: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	if err := s.SetLag(folID, 0); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-errc:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("upgrade did not finish after lag zero")
	}
}

func TestUpgradeAfterPromoteAndDropPrevious(t *testing.T) {
	s := NewStore()
	leader, _, err := s.Provision(ProvisionRequest{App: "shop"})
	if err != nil {
		t.Fatal(err)
	}
	oldApp := leader.App
	var promotedID string
	res, err := s.Upgrade(context.Background(), leader.ID, UpgradeOptions{
		Mode: ModeStreaming,
		AfterPromote: func(p *PromoteResult) error {
			if p == nil || p.Promoted == nil || p.PreviousLeader == nil {
				t.Fatalf("promote result: %+v", p)
			}
			promotedID = p.Promoted.ID
			if p.PreviousLeader.Role != RoleDeposed {
				t.Fatalf("drop-previous must depose old primary: %+v", p.PreviousLeader)
			}
			return nil
		},
		AfterDrop: func(old *Instance) error {
			if old == nil || old.App != oldApp {
				t.Fatalf("drop %v want %s", old, oldApp)
			}
			return nil
		},
		DropPrevious: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if res.Promoted == nil || res.Promoted.ID != promotedID {
		t.Fatalf("promoted %+v", res.Promoted)
	}
	if _, err := s.Get(leader.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("old primary still in store: %v", err)
	}
	found := false
	for _, app := range res.Dropped {
		if app == oldApp {
			found = true
		}
	}
	if !found {
		t.Fatalf("dropped=%v want %s", res.Dropped, oldApp)
	}
}

func TestUpgradeRecreatesFollowersOnNewPrimary(t *testing.T) {
	s := NewStore()
	leader, _, err := s.Provision(ProvisionRequest{App: "shop"})
	if err != nil {
		t.Fatal(err)
	}
	oldFol, _, err := s.Provision(ProvisionRequest{App: "shop", Follow: leader.ID})
	if err != nil {
		t.Fatal(err)
	}
	oldFolID := oldFol.ID
	oldFolApp := oldFol.App
	dropped := []string{}
	res, err := s.Upgrade(context.Background(), leader.ID, UpgradeOptions{
		AfterDrop: func(old *Instance) error {
			dropped = append(dropped, old.ID)
			return nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if res.Promoted == nil || res.Promoted.ID == leader.ID {
		t.Fatalf("promoted: %+v", res.Promoted)
	}
	if len(res.ReplacedFollowers) != 1 {
		t.Fatalf("replaced=%d %+v", len(res.ReplacedFollowers), res.ReplacedFollowers)
	}
	got := res.ReplacedFollowers[0]
	if got.Old.ID != oldFolID || got.New == nil || got.New.Role != RoleFollower {
		t.Fatalf("replace: %+v", got)
	}
	if got.New.LeaderID != res.Promoted.ID {
		t.Fatalf("new follower leader %s want %s", got.New.LeaderID, res.Promoted.ID)
	}
	if _, err := s.Get(oldFolID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("old follower still in store: %v", err)
	}
	if len(dropped) != 1 || dropped[0] != oldFolID {
		t.Fatalf("dropped=%v want %s", dropped, oldFolID)
	}
	if len(res.Dropped) != 1 || res.Dropped[0] != oldFolApp {
		t.Fatalf("dropped apps=%v", res.Dropped)
	}
	names := s.FollowerApps(res.Promoted.ID)
	if len(names) != 1 || names[0] != got.New.App {
		t.Fatalf("new primary followers=%v", names)
	}
}

func TestUpgradeAfterReplaceRewritesThenDropsOldFollower(t *testing.T) {
	s := NewStore()
	leader, _, err := s.Provision(ProvisionRequest{App: "shop"})
	if err != nil {
		t.Fatal(err)
	}
	oldFol, _, err := s.Provision(ProvisionRequest{App: "shop", Follow: leader.ID})
	if err != nil {
		t.Fatal(err)
	}
	var replacedOld, replacedNew string
	dropped := []string{}
	res, err := s.Upgrade(context.Background(), leader.ID, UpgradeOptions{
		AfterReplace: func(old, nf *Instance) error {
			replacedOld, replacedNew = old.ID, nf.ID
			return nil
		},
		AfterDrop: func(old *Instance) error {
			dropped = append(dropped, old.ID)
			return nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if replacedOld != oldFol.ID || replacedNew == "" || replacedNew == oldFol.ID {
		t.Fatalf("replace old=%s new=%s want old %s", replacedOld, replacedNew, oldFol.ID)
	}
	if len(dropped) != 0 {
		t.Fatalf("AfterReplace must own the old follower drop: %v", dropped)
	}
	if len(res.ReplacedFollowers) != 1 || res.ReplacedFollowers[0].New.ID != replacedNew {
		t.Fatalf("replaced=%+v", res.ReplacedFollowers)
	}
	if _, err := s.Get(oldFol.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("old follower still in store: %v", err)
	}
}

func TestUpgradeReplacesAdoptedLiveFollower(t *testing.T) {
	s := NewStore()
	leader, _, err := s.Provision(ProvisionRequest{App: "shop"})
	if err != nil {
		t.Fatal(err)
	}
	live := &Instance{
		ID:           "postgresql-valley-30620",
		App:          "postgresql-valley-30620",
		Role:         RoleFollower,
		LeaderID:     leader.App,
		AutoFailover: true,
		ReadOnly:     true,
		Mode:         ModeStreaming,
	}
	if got := s.Adopt(live); got == nil || got.App != live.App {
		t.Fatalf("adopt: %+v", got)
	}
	res, err := s.Upgrade(context.Background(), leader.ID, UpgradeOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if len(res.ReplacedFollowers) != 1 {
		t.Fatalf("replaced=%d %+v", len(res.ReplacedFollowers), res.ReplacedFollowers)
	}
	got := res.ReplacedFollowers[0]
	if got.Old.App != live.App || got.New == nil || got.New.LeaderID != res.Promoted.ID {
		t.Fatalf("replace: %+v promoted=%s", got, res.Promoted.ID)
	}
	if _, err := s.Get(live.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("old live follower still in store: %v", err)
	}
	if !got.New.AutoFailover {
		t.Fatal("replacement must keep auto-failover")
	}
}

func TestUpgradeDropsReplicaWhenStartFails(t *testing.T) {
	s := NewStore()
	leader, _, err := s.Provision(ProvisionRequest{App: "shop"})
	if err != nil {
		t.Fatal(err)
	}
	var created, dropped string
	_, err = s.Upgrade(context.Background(), leader.ID, UpgradeOptions{
		AfterFollow: func(fol *Instance) error {
			created = fol.ID
			return errors.New("start failed")
		},
		AfterDrop: func(old *Instance) error {
			dropped = old.ID
			return nil
		},
	})
	if err == nil || !strings.Contains(err.Error(), "start failed") {
		t.Fatalf("upgrade err: %v", err)
	}
	if created == "" || dropped != created {
		t.Fatalf("created %q dropped %q", created, dropped)
	}
	if _, err := s.Get(created); !errors.Is(err, ErrNotFound) {
		t.Fatalf("replica still in store: %v", err)
	}
}

// RES-08: AfterPromote and AfterReplace move apps onto the original resource
// name. The store has to follow, or replicas started afterwards still point at
// the temporary leader.<temp>.discoverd service that no longer exists.
func TestUpgradeSyncsAdoptedNamesIntoStore(t *testing.T) {
	s := NewStore()
	leader, _, err := s.Provision(ProvisionRequest{App: "shop"})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.Provision(ProvisionRequest{App: "shop", Follow: leader.ID}); err != nil {
		t.Fatal(err)
	}
	origApp := leader.App
	res, err := s.Upgrade(context.Background(), leader.ID, UpgradeOptions{
		AfterPromote: func(p *PromoteResult) error {
			p.PreviousLeader.App = origApp + "-retired1"
			p.Promoted.App = origApp
			p.Promoted.ServiceHost = "leader." + origApp + ".discoverd"
			return nil
		},
		AfterReplace: func(old, nf *Instance) error {
			nf.App = old.App
			return nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	want := "leader." + origApp + ".discoverd"
	cur, err := s.Get(res.Promoted.ID)
	if err != nil || cur.App != origApp || cur.ServiceHost != want {
		t.Fatalf("store primary = %+v err=%v, want app %s host %s", cur, err, origApp, want)
	}
	nfCur, err := s.Get(res.ReplacedFollowers[0].New.ID)
	if err != nil || nfCur.App != res.ReplacedFollowers[0].New.App {
		t.Fatalf("store follower app %q, want %q (err=%v)", nfCur.App, res.ReplacedFollowers[0].New.App, err)
	}
}

// DATA-21 (M1): the new follower has the old one's name as soon as the hook
// renamed them. An error after that, such as a failed delete of the old app,
// must not leave the store with the temporary name or with two failover targets.
func TestUpgradeSyncsAdoptedNameWhenTheOldFollowerStays(t *testing.T) {
	s := NewStore()
	leader, _, err := s.Provision(ProvisionRequest{App: "shop"})
	if err != nil {
		t.Fatal(err)
	}
	old, _, err := s.Provision(ProvisionRequest{App: "shop", Follow: leader.ID, AutoFailover: true})
	if err != nil {
		t.Fatal(err)
	}
	_, err = s.Upgrade(context.Background(), leader.ID, UpgradeOptions{
		AfterReplace: func(prev, nf *Instance) error {
			nf.App, nf.ServiceHost = prev.App, "leader."+prev.App+".discoverd"
			prev.App += "-retired1"
			return errors.New("delete failed")
		},
	})
	if err == nil || !strings.Contains(err.Error(), "delete failed") {
		t.Fatalf("upgrade: %v", err)
	}
	fols := s.AutoFailoverFollowers()
	if len(fols) != 1 || fols[0].App != old.App || fols[0].ID == old.ID || fols[0].ServiceHost != "leader."+old.App+".discoverd" {
		t.Fatalf("failover targets %+v, want the new follower as %s", fols, old.App)
	}
	if _, err := s.Get(old.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("the retired follower is still an instance: %v", err)
	}
}

// DATA-21: a follower that was unfollowed while its replacement copied stays a
// standalone instance, whatever the upgrade then fails on, and the replacement
// goes.
func TestUpgradeDoesNotRelinkAnUnfollowedFollower(t *testing.T) {
	for _, left := range []bool{false, true} {
		s := NewStore()
		leader, _, err := s.Provision(ProvisionRequest{App: "shop"})
		if err != nil {
			t.Fatal(err)
		}
		old, _, err := s.Provision(ProvisionRequest{App: "shop", Follow: leader.ID, AutoFailover: true})
		if err != nil {
			t.Fatal(err)
		}
		var dropped []string
		res, err := s.Upgrade(context.Background(), leader.ID, UpgradeOptions{
			AfterDrop: func(inst *Instance) error { dropped = append(dropped, inst.App); return nil },
			AfterReplace: func(prev, nf *Instance) error {
				if _, err := s.Unfollow(prev.ID); err != nil {
					t.Fatal(err)
				}
				if left {
					return ErrFollowerLeft
				}
				return errors.New("no lock")
			},
		})
		if (err == nil) != left {
			t.Fatalf("left %v: upgrade: %v", left, err)
		}
		if got, err := s.Get(old.ID); err != nil || got.Role != RoleStandalone || got.LeaderID != "" || got.AutoFailover {
			t.Errorf("left %v: %+v, %v", left, got, err)
		}
		if len(dropped) != 1 || dropped[0] == old.App {
			t.Errorf("left %v: dropped %v, want the replacement", left, dropped)
		}
		if left && (len(res.ReplacedFollowers) != 0 || len(s.FollowerApps(res.Promoted.ID)) != 0) {
			t.Errorf("result %+v, followers %v", res, s.FollowerApps(res.Promoted.ID))
		}
	}
}

// DATA-21: another instance was promoted during the upgrade. Its followers stay
// its own, and none is copied for the primary from before.
func TestUpgradeStopsWhenItsPrimaryIsReplaced(t *testing.T) {
	s := NewStore()
	leader, _, err := s.Provision(ProvisionRequest{App: "shop"})
	if err != nil {
		t.Fatal(err)
	}
	var fols []*Instance
	for range 3 {
		fol, _, err := s.Provision(ProvisionRequest{App: "shop", Follow: leader.ID})
		if err != nil {
			t.Fatal(err)
		}
		fols = append(fols, fol)
	}
	copies, promoted := 0, ""
	_, err = s.Upgrade(context.Background(), leader.ID, UpgradeOptions{
		AfterFollow: func(*Instance) error { copies++; return nil },
		AfterReplace: func(old, _ *Instance) error {
			for _, fol := range fols {
				if fol.ID != old.ID && promoted == "" {
					promoted = fol.ID
				}
			}
			if _, err := s.Switchover(promoted); err != nil {
				t.Fatal(err)
			}
			return fmt.Errorf("%w: %s is the primary now", ErrPrimaryLeft, promoted)
		},
	})
	if err == nil || strings.Contains(err.Error(), "serves") || !strings.Contains(err.Error(), promoted) || copies != 2 {
		t.Fatalf("%d copies, err %v", copies, err)
	}
	for _, fol := range fols {
		if got, err := s.Get(fol.ID); err != nil || fol.ID != promoted && got.LeaderID != promoted {
			t.Errorf("%+v, %v, want a follower of %s", got, err, promoted)
		}
	}
}

func TestUpgradeCopiesNoFollowerThatLeft(t *testing.T) {
	s := NewStore()
	leader, _, err := s.Provision(ProvisionRequest{App: "shop"})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.Provision(ProvisionRequest{App: "shop", Follow: leader.ID}); err != nil {
		t.Fatal(err)
	}
	copies := 0
	if _, err := s.Upgrade(context.Background(), leader.ID, UpgradeOptions{
		AfterFollow: func(*Instance) error { copies++; return nil },
		Replaceable: func(_, _ *Instance) error { return ErrFollowerLeft },
	}); err != nil || copies != 1 {
		t.Fatalf("%d copies, err %v", copies, err)
	}
}

// DATA-21: the store kept the old primary, renamed <name>-retired1, as a
// second instance of the resource, so addons:destroy could delete it in place
// of the live one.
func TestUpgradeForgetsOrRetiresPreviousLeader(t *testing.T) {
	for _, drop := range []bool{false, true} {
		s := NewStore()
		leader, _, err := s.Provision(ProvisionRequest{App: "shop"})
		if err != nil {
			t.Fatal(err)
		}
		var dropped []string
		res, err := s.Upgrade(context.Background(), leader.ID, UpgradeOptions{
			DropPrevious: drop,
			AfterDrop:    func(old *Instance) error { dropped = append(dropped, old.App); return nil },
			Switch: func(fol, previous *Instance) error {
				previous.App += "-retired1"
				fol.App, fol.ServiceHost, fol.TLSCA = leader.App, leader.ServiceHost, "new-ca"
				// The watch forgets an instance whose app name is gone.
				s.Forget(fol.ID)
				return nil
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		if all := s.All(); len(all) != 1 || all[0].ID != res.Promoted.ID {
			t.Fatalf("drop=%v: store has %+v", drop, all)
		}
		cur, err := s.Get(leader.App)
		if err != nil || cur.Role != RolePrimary || cur.TLSCA != "new-ca" || len(cur.Attachments) != 1 || cur.Attachments[0].App != "shop" {
			t.Fatalf("drop=%v: %+v %v", drop, cur, err)
		}
		want := 0
		if drop {
			want = 1
		}
		if len(dropped) != want || drop && dropped[0] != leader.App+"-retired1" {
			t.Fatalf("drop=%v: dropped %v", drop, dropped)
		}
	}
}

// The caller of the upgrade polls the task by the resource it asked for, and
// the API allows this only for a resource of the caller.
func TestUpgradeTaskFollowsTheResource(t *testing.T) {
	s := NewStore()
	leader, _, err := s.Provision(ProvisionRequest{App: "shop"})
	if err != nil {
		t.Fatal(err)
	}
	task, err := s.StartUpgrade(leader.ID, UpgradeOptions{})
	if err != nil {
		t.Fatal(err)
	}
	for deadline := time.Now().Add(5 * time.Second); !task.done(); time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("task %+v", task)
		}
		if task, err = s.GetTask(task.ID); err != nil {
			t.Fatal(err)
		}
	}
	cur, err := s.Get(task.Target)
	if err != nil || cur.Role != RolePrimary || cur.ID == leader.ID {
		t.Fatalf("target %s: %+v %v", task.Target, cur, err)
	}
	if last := s.LatestUpgrade(cur.ID); last == nil || last.ID != task.ID || last.Status != TaskDone {
		t.Fatalf("latest upgrade %+v", last)
	}
}

// DATA-21: a failure of the switch leaves the old primary as it was.
func TestUpgradeAfterPromoteFailureRestoresRoles(t *testing.T) {
	s := NewStore()
	leader, _, err := s.Provision(ProvisionRequest{App: "shop"})
	if err != nil {
		t.Fatal(err)
	}
	replica, _, err := s.Provision(ProvisionRequest{App: "shop", Follow: leader.ID, AutoFailover: true})
	if err != nil {
		t.Fatal(err)
	}
	var dropped, copyApp string
	_, err = s.Upgrade(context.Background(), leader.ID, UpgradeOptions{
		Switch:       func(fol, _ *Instance) error { copyApp = fol.App; return errors.New("not writable") },
		AfterPromote: func(*PromoteResult) error { t.Error("promoted"); return nil },
		AfterDrop:    func(old *Instance) error { dropped = old.App; return nil },
	})
	if err == nil || !strings.Contains(err.Error(), "not writable") {
		t.Fatalf("err %v", err)
	}
	if copyApp == "" || dropped != copyApp {
		t.Fatalf("copy %q dropped %q", copyApp, dropped)
	}
	cur, err := s.Get(leader.ID)
	if err != nil || cur.Role != leader.Role || cur.ReadOnly || cur.LeaderID != "" || len(cur.Followers) != 1 {
		t.Fatalf("leader %+v %v", cur, err)
	}
	if fol, err := s.Get(replica.ID); err != nil || !fol.AutoFailover || fol.LeaderID != leader.ID {
		t.Fatalf("follower %+v %v", fol, err)
	}
}

// After the switch the new primary serves, so a failure fails the task but
// does not leave the followers with the old one.
func TestUpgradeFailureAfterTheSwitchKeepsTheNewPrimary(t *testing.T) {
	s := NewStore()
	leader, _, err := s.Provision(ProvisionRequest{App: "shop"})
	if err != nil {
		t.Fatal(err)
	}
	var fols []*Instance
	for _, auto := range []bool{true, false} {
		fol, _, err := s.Provision(ProvisionRequest{App: "shop", Follow: leader.ID, AutoFailover: auto})
		if err != nil {
			t.Fatal(err)
		}
		fols = append(fols, fol)
	}
	var promoted string
	copies := 0
	_, err = s.Upgrade(context.Background(), leader.ID, UpgradeOptions{
		DropPrevious: true,
		AfterFollow: func(fol *Instance) error {
			if copies++; fol.AutoFailover {
				return errors.New("no room for a replica")
			}
			return nil
		},
		AfterPromote: func(p *PromoteResult) error { promoted = p.Promoted.ID; return errors.New("shop did not deploy") },
		AfterDrop: func(old *Instance) error {
			if old.ID == leader.ID {
				t.Error("deleted the old primary after a failure")
			}
			return nil
		},
	})
	if err == nil || !strings.Contains(err.Error(), "is upgraded and serves") || !strings.Contains(err.Error(), "shop did not deploy") || !strings.Contains(err.Error(), "no room for a replica") {
		t.Fatalf("err %v", err)
	}
	if copies != 3 {
		t.Fatalf("%d copies started, want the primary's and two followers'", copies)
	}
	cur, err := s.Get(promoted)
	if err != nil || cur.Role != RolePrimary || cur.ReadOnly || len(cur.Followers) != 2 {
		t.Fatalf("primary %+v %v", cur, err)
	}
	if _, err := s.Get(leader.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("old primary still in the store: %v", err)
	}
	if auto, err := s.Get(fols[0].ID); err != nil || !auto.AutoFailover || auto.LeaderID != promoted {
		t.Fatalf("the follower that was not replaced: %+v %v", auto, err)
	}
	if _, err := s.Get(fols[1].ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("replaced follower still in the store: %v", err)
	}
}

func TestUpgradeKeepsPlatformReplicasAndPendingReplicas(t *testing.T) {
	s := NewStore()
	leader, _, err := s.Provision(ProvisionRequest{App: "shop"})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.ProvisionTrusted(ProvisionRequest{Tenant: "shop", Follow: leader.ID, PlatformReplica: true}); err != nil {
		t.Fatal(err)
	}
	if err := s.SetReplicaPending(leader.ID, true); err != nil {
		t.Fatal(err)
	}
	res, err := s.Upgrade(context.Background(), leader.ID, UpgradeOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if reps := s.PlatformReplicas(); len(reps) != 1 || reps[0].LeaderID != res.Promoted.ID {
		t.Fatalf("platform replicas %+v", reps)
	}
	if cur, err := s.Get(res.Promoted.ID); err != nil || !cur.ReplicaPending {
		t.Fatalf("%+v %v", cur, err)
	}
}

// A replacement can stay after a failure: ErrKeepCopy says that somebody else
// ends the switch, and AfterDrop refuses one that was promoted. The store must
// not lose it then.
func TestUpgradeKeepsAReplacementThatStays(t *testing.T) {
	for what, stays := range map[string]bool{"unsettled": true, "promoted": true, "failed": false} {
		s := NewStore()
		leader, _, err := s.Provision(ProvisionRequest{App: "shop"})
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := s.Provision(ProvisionRequest{App: "shop", Follow: leader.ID}); err != nil {
			t.Fatal(err)
		}
		var copied string
		var dropped []string
		_, err = s.Upgrade(context.Background(), leader.ID, UpgradeOptions{
			AfterReplace: func(_, nf *Instance) error {
				copied = nf.ID
				if what == "unsettled" {
					return fmt.Errorf("no controller: %w", ErrKeepCopy)
				}
				return errors.New("no host")
			},
			AfterDrop: func(fol *Instance) error {
				dropped = append(dropped, fol.ID)
				if what == "promoted" {
					return errors.New("it was promoted")
				}
				return nil
			},
		})
		if err == nil {
			t.Fatalf("%s: no error", what)
		}
		if _, err := s.Get(copied); (err == nil) != stays {
			t.Errorf("%s: the replacement in the store: %v", what, err)
		}
		if asked := slices.Contains(dropped, copied); asked != (what != "unsettled") {
			t.Errorf("%s: dropped %v, the replacement is %s", what, dropped, copied)
		}
	}
}

// Replaced comes when the followers were replaced, also when one of them could not be.
func TestUpgradeCallsReplacedAfterItsFollowers(t *testing.T) {
	for _, fails := range []string{"", "a replacement"} {
		s := NewStore()
		leader, _, err := s.Provision(ProvisionRequest{App: "shop"})
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := s.Provision(ProvisionRequest{App: "shop", Follow: leader.ID}); err != nil {
			t.Fatal(err)
		}
		var steps []string
		step := func(what string) error {
			if steps = append(steps, what); what == fails {
				return errors.New(what)
			}
			return nil
		}
		_, err = s.Upgrade(context.Background(), leader.ID, UpgradeOptions{
			AfterReplace: func(_, _ *Instance) error { return step("a replacement") },
			Replaced: func(primary *Instance) {
				if primary.Role != RolePrimary || primary.ID == leader.ID {
					t.Errorf("Replaced gets %+v", primary)
				}
				_ = step("the hook")
			},
		})
		if !slices.Equal(steps, []string{"a replacement", "the hook"}) || (err == nil) != (fails == "") {
			t.Errorf("%q fails: %v, %v", fails, steps, err)
		}
	}
}
