package postgres

import (
	"errors"
	"testing"
	"time"
)

const (
	awayPrimary, awayFollower = "postgresql-basin-73690", "postgresql-moraine-51169"
	awayReplica, awayDeposed  = "postgresql-willow-11111", "postgresql-timber-22222"
)

// awayStore is a store that has nothing yet. A primary, its follower, its failover
// target and a fenced old primary are in the controller only.
func awayStore(t *testing.T) (s *Store, asked *int) {
	t.Helper()
	s, asked = NewStore(), new(int)
	ask := func(what, ref string) {
		*asked++
		if !s.mu.TryLock() {
			t.Errorf("%s: the controller is asked for %s with the lock", what, ref)
			return
		}
		s.mu.Unlock()
	}
	s.LoadMissing = func(ref string) *Instance {
		ask("LoadMissing", ref)
		env := map[string]string{"FLYNN_POSTGRES": ref, "FLYNN_POSTGRES_ROLE": "follower", "FLYNN_POSTGRES_LEADER": awayPrimary, "POSTGRES_USER": "app", "POSTGRES_PASSWORD": "pw"}
		switch ref {
		case awayPrimary:
			env["FLYNN_POSTGRES_ROLE"], env["FLYNN_POSTGRES_LEADER"] = "primary", ""
		case awayReplica:
			env[EnvPlatformReplica], env[EnvAutoFailover] = "true", "true"
		case awayDeposed:
			env["FLYNN_POSTGRES_ROLE"] = "deposed"
		case awayFollower:
		default:
			return nil
		}
		inst := InstanceFromEnv("id-"+ref, ref, env)
		if ref == awayPrimary {
			inst.Followers = []string{awayFollower, awayReplica}
		}
		return inst
	}
	s.NameTaken = func(name string) bool { ask("NameTaken", name); return false }
	s.TenantOwns = func(leader *Instance, _ string) bool { ask("TenantOwns", leader.App); return true }
	s.AccountOwns = func(leader *Instance, _ string) bool { ask("AccountOwns", leader.App); return true }
	return s, asked
}

// NEW-168: the store asked the controller with its lock. When that one was slow, every
// other request to the plugin waited for the answer.
func TestTheStoreAsksWithoutItsLock(t *testing.T) {
	for name, call := range map[string]func(*Store) error{
		"Get":          func(s *Store) error { _, err := s.Get(awayPrimary); return err },
		"Info":         func(s *Store) error { _, err := s.Info(awayFollower); return err },
		"Progress":     func(s *Store) error { _, err := s.Progress(awayFollower); return err },
		"Unfollow":     func(s *Store) error { _, err := s.Unfollow(awayFollower); return err },
		"Promote":      func(s *Store) error { _, err := s.Promote(awayFollower); return err },
		"FollowerApps": func(s *Store) error { _ = s.FollowerApps(awayPrimary); return nil },
		"StartUpgrade": func(s *Store) error {
			done := make(chan struct{})
			_, err := s.StartUpgrade(awayPrimary, UpgradeOptions{Timeout: time.Nanosecond, Finished: func() { close(done) }})
			<-done
			return err
		},
		"PromoteKeepingService": func(s *Store) error {
			res, err := s.PromoteKeepingService(awayReplica)
			if err != nil {
				return err
			}
			if fol, _ := s.Get(awayFollower); fol.LeaderID != res.Promoted.ID {
				return errors.New("the other follower does not follow the new primary")
			}
			return nil
		},
		"ConvertDeposed": func(s *Store) error {
			_, err := s.ConvertDeposedToFollower(awayDeposed, awayPrimary)
			if !errors.Is(err, ErrAutoFailoverExists) {
				return errors.New("it did not see the failover target")
			}
			return nil
		},
		"MissingPlatformReplica": func(s *Store) error {
			if _, err := s.Get(awayPrimary); err != nil {
				return err
			}
			return size(0, len(s.MissingPlatformReplica()))
		},
		"NeedsReplica": func(s *Store) error {
			if err := s.SetReplicaPending(awayPrimary, true); err != nil {
				return err
			}
			return size(0, len(s.NeedsReplica()))
		},
		"a follow of an app": func(s *Store) error {
			_, _, err := s.Provision(ProvisionRequest{App: "shop", Follow: awayPrimary})
			return err
		},
		"a follow of an account": func(s *Store) error {
			_, _, err := s.Provision(ProvisionRequest{OwnerAccount: "acme", Follow: awayPrimary})
			return err
		},
		"a second platform replica": func(s *Store) error {
			if _, _, err := s.ProvisionTrusted(ProvisionRequest{Follow: awayPrimary, PlatformReplica: true}); !errors.Is(err, ErrPlatformReplicaExists) {
				return errors.New("it did not see the first one")
			}
			return nil
		},
	} {
		t.Run(name, func(t *testing.T) {
			s, asked := awayStore(t)
			if err := call(s); err != nil {
				t.Error(err)
			}
			if *asked == 0 {
				t.Error("the controller was not asked")
			}
		})
	}
}

func size(want, got int) error {
	if want != got {
		return errors.New("a wrong number of instances")
	}
	return nil
}

// The dashboard and the watch go on while a request waits for the controller.
func TestAControllerThatHangsStopsOnlyWhoAsksIt(t *testing.T) {
	s := NewStore()
	if _, _, err := s.Provision(ProvisionRequest{App: "shop"}); err != nil {
		t.Fatal(err)
	}
	asks, answer, got := make(chan struct{}), make(chan struct{}), make(chan error)
	s.LoadMissing = func(string) *Instance { close(asks); <-answer; return nil }
	go func() { _, err := s.Get(awayPrimary); got <- err }()
	<-asks
	listed := make(chan int, 1)
	go func() { listed <- len(s.All()) }()
	select {
	case n := <-listed:
		if n != 1 {
			t.Errorf("%d instances", n)
		}
	case <-time.After(5 * time.Second):
		t.Error("the list waits for the controller")
	}
	close(answer)
	if err := <-got; !errors.Is(err, ErrNotFound) {
		t.Error(err)
	}
}

// The answer is from before the destroy: the store must not have the instance for ever.
func TestAnInstanceThatIsDestroyedWhileItLoads(t *testing.T) {
	s, _ := awayStore(t)
	load, asks := s.LoadMissing, 0
	s.LoadMissing = func(ref string) *Instance {
		if asks++; asks > 1 {
			return nil
		}
		live := load(ref)
		s.Forget(ref)
		return live
	}
	if _, err := s.Get(awayPrimary); !errors.Is(err, ErrNotFound) || asks != 2 || len(s.All()) != 0 {
		t.Errorf("%v after %d asks, %d instances", err, asks, len(s.All()))
	}
}

// The controller also knows an instance by the ID of its resource, and the store does not.
func TestAnInstanceByANameThatOnlyTheControllerKnows(t *testing.T) {
	s, _ := awayStore(t)
	load := s.LoadMissing
	s.LoadMissing = func(ref string) *Instance {
		if ref == "res-1" {
			ref = awayPrimary
		}
		live := load(ref)
		if live != nil && live.LeaderID != "" {
			live.LeaderID = "res-1"
		}
		return live
	}
	if err := s.SetReplicaPending("res-1", true); err != nil {
		t.Fatal(err)
	}
	if got, err := s.Get("res-1"); err != nil || got.App != awayPrimary || !got.ReplicaPending || len(s.All()) != 1 {
		t.Errorf("%+v %v, %d instances", got, err, len(s.All()))
	}
	if info, err := s.Info(awayFollower); err != nil || info.Follows != awayPrimary {
		t.Errorf("%+v %v", info, err)
	}
	if got, err := s.Promote(awayReplica); err != nil || got.PreviousLeader.App != awayPrimary {
		t.Errorf("%+v %v", got, err)
	}
}

// The check of the tenant and the copy are two steps now. Both are about one instance.
func TestAFollowCopiesTheInstanceThatWasChecked(t *testing.T) {
	s, _ := awayStore(t)
	load, now := s.LoadMissing, awayPrimary
	s.LoadMissing = func(ref string) *Instance {
		if ref == "res-1" {
			ref = now
		}
		return load(ref)
	}
	s.TenantOwns = func(leader *Instance, _ string) bool {
		now = awayDeposed
		return leader.App == awayPrimary
	}
	fol, _, err := s.Provision(ProvisionRequest{App: "shop", Follow: "res-1"})
	if err != nil || fol.LeaderID != "id-"+awayPrimary {
		t.Errorf("%+v %v", fol, err)
	}
	s.TenantOwns = func(*Instance, string) bool { return false }
	if _, _, err := s.Provision(ProvisionRequest{App: "shop", Follow: "res-1"}); !errors.Is(err, ErrNotFound) {
		t.Errorf("a leader of another tenant: %v", err)
	}
}

// Two requests ask for the same instance: what the first one did with it stays.
func TestTheSecondAnswerDoesNotReplaceTheFirst(t *testing.T) {
	s, _ := awayStore(t)
	load, first := s.LoadMissing, true
	s.LoadMissing = func(ref string) *Instance {
		live := load(ref)
		live.ServiceAlias = "postgresql-before-00000"
		if first {
			first = false
			if err := s.SetReplicaPending(ref, true); err != nil {
				t.Error(err)
			}
			s.SetServiceAlias(ref, "postgresql-first-00001")
		}
		return live
	}
	if got, err := s.Get(awayPrimary); err != nil || !got.ReplicaPending || got.ServiceAlias != "postgresql-first-00001" || len(s.All()) != 1 {
		t.Errorf("%+v %v, %d instances", got, err, len(s.All()))
	}
}
