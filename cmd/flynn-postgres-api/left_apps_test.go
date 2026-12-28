package main

import (
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	postgres "github.com/randy-girard/flynn-plugin-postgres"
	ct "github.com/randy-girard/flynn/controller/types"
)

// newTwiceRig is after two failovers. fol serves the name gonePostgres, leader was
// promoted first and is retired, and the app of its own resource uses its name.
func newTwiceRig(t *testing.T) *procRig {
	r := newProcRig(t, "", true)
	if code, body := r.promote(); code != 200 {
		t.Fatalf("promote %d %s", code, body)
	}
	r.stamp(t, r.leader.App, map[string]string{"FLYNN_POSTGRES_ROLE": "deposed", "FLYNN_POSTGRES_LEADER": r.fol.App, postgres.EnvServiceAlias: gonePostgres})
	r.stamp(t, r.fol.App, map[string]string{"FLYNN_POSTGRES_ROLE": "primary", "FLYNN_POSTGRES_LEADER": "", postgres.EnvServiceAlias: gonePostgres})
	r.ops = nil
	return r
}

func (r *procRig) deploys() (n int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, op := range r.ops {
		if strings.HasPrefix(op, "deploy shop") {
			n++
		}
	}
	return n
}

func (r *procRig) moveLeftApps() { r.h.moveLeftApps(nil) }

// A failover hands on only the name of the first primary (NEW-179).
func TestAppsLeaveANameThatNobodyServes(t *testing.T) {
	for _, by := range []string{"the watch", "a promote again"} {
		r := newTwiceRig(t)
		if by == "the watch" {
			r.h.failoverTick(newFailoverDowntime(), true)
		} else if code, body := r.promote(); code != 200 {
			t.Fatalf("promote again %d %s", code, body)
		}
		if got := r.appURL(t); !strings.Contains(got, "@leader."+gonePostgres+".discoverd:") {
			t.Errorf("%s: the app is on %s", by, got)
		}
		env := r.ctl.resources[0].Env
		if env["FLYNN_POSTGRES"] != r.fol.App || !strings.Contains(env["DATABASE_URL"], gonePostgres) {
			t.Errorf("%s: the resource names %s, %s", by, env["FLYNN_POSTGRES"], env["DATABASE_URL"])
		}
		n := r.deploys()
		r.h.lastLeft.Store(0)
		r.moveLeftApps()
		if n != 1 || r.deploys() != n {
			t.Errorf("%s: %d deploys, then %d", by, n, r.deploys())
		}
	}
}

// A job may look up only the names that the rows of its app have when it starts. The app has
// a row of the new primary as well, which needs no change, and was deployed at that one
// (DATA-164, seen live: its new jobs never found their database).
func TestAllRowsOfAnAppAreWrittenBeforeItIsDeployed(t *testing.T) {
	for name, failPut := range map[string]bool{"written": false, "a row is not written": true} {
		r := newTwiceRig(t)
		own := *r.ctl.resources[0]
		own.ID, own.ExternalID = "res-new-primary", r.fol.ID
		own.Env = map[string]string{"FLYNN_POSTGRES": r.fol.App, "FLYNN_POSTGRES_ROLE": "primary", "DATABASE_URL": "postgres://u:p@leader." + r.fol.App + ".discoverd:5432/db"}
		r.ctl.resources = append([]*ct.Resource{&own}, r.ctl.resources...)
		if failPut {
			r.ctl.failPut = errors.New("the controller restarts")
		}
		r.moveLeftApps()
		deploys := r.opsWith("deploy shop")
		if failPut {
			if len(deploys) != 0 {
				t.Errorf("%s: deployed although a row still has the old name", name)
			}
			continue
		}
		if len(deploys) != 1 || len(r.opsWith("put resource")) == 0 {
			t.Fatalf("%s: ops %v", name, r.ops)
		}
		if last := r.ops[len(r.ops)-1]; !strings.HasPrefix(last, "deploy shop") {
			t.Errorf("%s: %q came after the deploy: %v", name, last, r.ops)
		}
	}
}

func TestAppsStayOnANameThatIsServed(t *testing.T) {
	for name, change := range map[string]func(*procRig){
		"the primary's old name": func(r *procRig) {
			r.stamp(t, r.fol.App, map[string]string{postgres.EnvServiceAlias: r.leader.App})
		},
		"a promote runs": func(r *procRig) {
			_, release, err := r.h.claim(r.fol.App)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(release)
		},
		"it is no primary": func(r *procRig) {
			r.stamp(t, r.fol.App, map[string]string{"FLYNN_POSTGRES_ROLE": "follower", "FLYNN_POSTGRES_LEADER": gonePostgres})
		},
		"the list is not read": func(r *procRig) { r.flaky.list = true },
	} {
		r := newTwiceRig(t)
		change(r)
		r.moveLeftApps()
		if got := r.appURL(t); got != r.url || r.deploys() != 0 {
			t.Errorf("%s: the app moved to %s, %d deploys", name, got, r.deploys())
		}
	}
}

// Each place in which an app can have the name is enough, and an app whose release cannot be
// read is asked again: it is on a stopped primary, and nobody else says so.
func TestWhereAnAppUsesANameThatNobodyServes(t *testing.T) {
	for name, tc := range map[string]struct {
		change func(r *procRig, tenant *ct.Release)
		used   bool
		err    bool
	}{
		"only its release": {func(r *procRig, _ *ct.Release) {
			r.ctl.resources[0].Env = map[string]string{"FLYNN_POSTGRES": r.fol.App}
		}, true, false},
		"only its resource": {func(r *procRig, rel *ct.Release) { rel.Env = nil }, true, false},
		"only one of its processes": {func(r *procRig, rel *ct.Release) {
			r.ctl.resources[0].Env = map[string]string{"FLYNN_POSTGRES": r.fol.App}
			rel.Processes = map[string]ct.ProcessType{"web": {}, "worker": {Env: rel.Env}}
			rel.Env = nil
		}, true, false},
		"nothing": {func(r *procRig, rel *ct.Release) {
			r.ctl.resources[0].Env, rel.Env = map[string]string{"FLYNN_POSTGRES": r.fol.App}, nil
		}, false, false},
		"its release cannot be read": {func(r *procRig, _ *ct.Release) {
			r.ctl.resources[0].Env = map[string]string{"FLYNN_POSTGRES": r.fol.App}
			r.flaky.release = "shop"
		}, false, true},
	} {
		r := newTwiceRig(t)
		tc.change(r, r.ctl.releases[r.ctl.current["shop"]])
		old := postgres.InstanceFromEnv(r.leader.ID, r.leader.App, r.ctl.currentRelease(t, r.leader.App).Env)
		if old.StableService() == gonePostgres {
			old.ServiceAlias = ""
		}
		used, err := r.h.appsStillOn(old, r.fol)
		if used != tc.used || (err != nil) != tc.err {
			t.Errorf("%s: %v %v", name, used, err)
		}
	}
}

// A promote that runs is no try that failed.
func TestAppsAreMovedRightAfterAPromoteThatRan(t *testing.T) {
	r := newTwiceRig(t)
	_, release, err := r.h.claim(r.fol.App)
	if err != nil {
		t.Fatal(err)
	}
	r.moveLeftApps()
	release()
	r.h.lastLeft.Store(0)
	r.moveLeftApps()
	if r.deploys() != 1 {
		t.Errorf("%d deploys", r.deploys())
	}
}

// Each try is a release of the tenant's app, so an app that does not start is not
// deployed again each minute.
func TestAnAppThatDoesNotStartIsMovedAgainLater(t *testing.T) {
	r := newTwiceRig(t)
	now := time.Now()
	r.h.clock = func() time.Time { return now }
	r.ctl.failDeploy = map[string]error{"shop": errors.New("deploy timed out")}
	for _, step := range []struct {
		wait  time.Duration
		tries int
	}{{0, 1}, {leftAppsRetry - reapEvery, 1}, {reapEvery, 2}, {2*leftAppsRetry - reapEvery, 2}, {reapEvery, 3}} {
		now = now.Add(step.wait)
		r.moveLeftApps()
		if got := r.deploys(); got != step.tries {
			t.Fatalf("after %s: %d tries, want %d\n%v", step.wait, got, step.tries, slices.Clone(r.ops))
		}
	}
	r.ctl.failDeploy = nil
	now = now.Add(24 * time.Hour)
	r.moveLeftApps()
	if got := r.appURL(t); !strings.Contains(got, gonePostgres) {
		t.Errorf("the app is on %s", got)
	}
}
