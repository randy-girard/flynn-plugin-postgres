package main

import (
	"errors"
	"net/url"
	"regexp"
	"strings"
	"testing"

	"github.com/randy-girard/flynn-plugin-postgres"
	ct "github.com/randy-girard/flynn/controller/types"
	"github.com/randy-girard/flynn/pkg/resname"
)

// DATA-53: what the login of a follower becomes when it stops following. The
// ro_ role itself never gets a write privilege. The resource row hands out the
// writable login from then on.

var alterPasswordRE = regexp.MustCompile(`ALTER ROLE (\w+) PASSWORD '(\w+)'`)

// loginRig is newPromoteRig whose servers check the password, like postgres.
type loginRig struct {
	*promoteRig
	leader, fol *postgres.Instance
	// passwords are app -> role -> password.
	passwords map[string]map[string]string
	// failAlter makes that many ALTER ROLE statements fail before they run.
	failAlter int
	dropped   []string // "app role"
}

func newLoginRig(t *testing.T, autoFailover bool) *loginRig {
	t.Helper()
	rig, leader, fol := newPromoteRig(t, autoFailover)
	withTenant(t, rig, leader, fol)
	rig.h.backupResources = func() ([]*ct.Resource, error) { return nil, nil }
	r := &loginRig{promoteRig: rig, leader: leader, fol: fol, passwords: map[string]map[string]string{
		leader.App: {leader.AppUser: leader.AppPassword, fol.ReaderUser: fol.ReaderPassword},
		fol.App:    {leader.AppUser: leader.AppPassword, fol.ReaderUser: fol.ReaderPassword},
	}}
	rig.ctl.mu.Lock()
	for _, inst := range []*postgres.Instance{leader, fol} {
		env := rig.ctl.releases[rig.ctl.current[inst.App]].Env
		env["POSTGRES_USER"], env["POSTGRES_PASSWORD"], env["POSTGRES_DB"] = inst.AppUser, inst.AppPassword, inst.Databases[0].Name
		env[postgres.ResourceIDEnv] = inst.ID
		if inst.ReaderUser != "" {
			env[postgres.EnvReaderUser], env[postgres.EnvReaderPassword] = inst.ReaderUser, inst.ReaderPassword
		}
	}
	rig.ctl.mu.Unlock()
	next := runSQL
	runSQL = func(connURL, query string) (string, error) {
		u, err := url.Parse(connURL)
		if err != nil {
			return "", err
		}
		app := appFromURL(connURL)
		pass, _ := u.User.Password()
		rig.mu.Lock()
		if roles := r.passwords[app]; roles != nil && roles[u.User.Username()] != pass {
			rig.mu.Unlock()
			return "", errors.New(`FATAL:  password authentication failed for user "` + u.User.Username() + `"`)
		}
		if m := alterPasswordRE.FindStringSubmatch(query); m != nil {
			if r.failAlter > 0 {
				r.failAlter--
				rig.mu.Unlock()
				return "", errors.New("server closed the connection unexpectedly")
			}
			r.passwords[app][m[1]] = m[2]
			rig.ops = append(rig.ops, "sql "+app+" alter password "+m[1])
			rig.mu.Unlock()
			return "", nil
		}
		if strings.HasPrefix(query, "DROP ROLE") {
			r.dropped = append(r.dropped, app+" "+strings.Trim(query[strings.LastIndex(query, " ")+1:], `"; `))
		}
		rig.mu.Unlock()
		return next(connURL, query)
	}
	return r
}

func (r *loginRig) rowURL() string {
	return r.ctl.resource("res-follower").Env["FLYNN_POSTGRES_ROSE_URL"]
}

// wantCopyLogin checks that the copy's row, release and server agree on one
// writable login, and that it does not open the former leader.
func (r *loginRig) wantCopyLogin(t *testing.T) {
	t.Helper()
	user, pass, host := urlParts(t, r.rowURL())
	if user != r.fol.AppUser || host != r.fol.ServiceHost {
		t.Fatalf("the unfollowed resource hands out %s@%s, want the writable login %s", user, host, r.fol.AppUser)
	}
	if pass == r.leader.AppPassword {
		t.Fatal("the copy's apps got the password of the former leader's app role")
	}
	if got := r.passwords[r.fol.App][user]; got != pass {
		t.Fatal("the server does not have the password that the resource hands out")
	}
	if r.passwords[r.leader.App][r.leader.AppUser] != r.leader.AppPassword {
		t.Fatal("the former leader's password changed")
	}
	env := r.ctl.currentRelease(t, r.fol.App).Env
	if env["POSTGRES_PASSWORD"] != pass || env[postgres.EnvNextPassword] != "" {
		t.Fatalf("the instance's release does not have the new password (next left: %v)", env[postgres.EnvNextPassword] != "")
	}
	inst, err := r.h.store.Get(r.fol.ID)
	if err != nil || inst.AppPassword != pass {
		t.Fatalf("the plugin does not know the new password: %v", err)
	}
	if r.passwords[r.fol.App][r.fol.ReaderUser] != r.fol.ReaderPassword {
		t.Fatal("the read-only login changed; apps still hold it")
	}
}

func TestUnfollowedResourceGivesItsOwnWritableLogin(t *testing.T) {
	r := newLoginRig(t, false)
	oldURL := r.rowURL()
	tenant := r.ctl.currentRelease(t, "shop-a").ID
	if rec := r.post("/databases/"+r.fol.ID+"/unfollow", "{}"); rec.Code != 200 {
		t.Fatalf("unfollow %d %s", rec.Code, rec.Body.String())
	}
	r.wantCopyLogin(t)
	row := r.ctl.resource("res-follower").Env
	if row["FLYNN_POSTGRES_ROLE"] != "primary" || row["FLYNN_POSTGRES_LEADER"] != "" {
		t.Fatalf("row still says follower: role %s leader %s", row["FLYNN_POSTGRES_ROLE"], row["FLYNN_POSTGRES_LEADER"])
	}
	// No app asked for write access: the one that has the old URL keeps it.
	if cur := r.ctl.currentRelease(t, "shop-a"); cur.ID != tenant || cur.Env["FLYNN_POSTGRES_ROSE_URL"] != oldURL {
		t.Fatal("unfollow changed the release of an app")
	}
	// A detach finds the app's variable by its value.
	if _, ok := resname.UnsetAttachment(map[string]string{"REPORTS_URL": oldURL}, row)["REPORTS_URL"]; !ok {
		t.Fatal("a detach would leave the read-only URL on the app")
	}
	// The leader still runs, and the copy no longer needs a login there.
	readerDrops.Wait()
	if want := r.leader.App + " " + r.fol.ReaderUser; len(r.dropped) != 1 || r.dropped[0] != want {
		t.Fatalf("dropped %v, want %s", r.dropped, want)
	}
	if lead := r.ctl.resource("res-leader").Env; lead["FLYNN_POSTGRES_ROLE"] != "primary" || strings.Contains(lead["DATABASE_URL"], r.fol.App) {
		t.Fatal("unfollow changed the leader's resource")
	}
}

// After a promote that keeps the old name (automatic failover, or by hand on
// an auto-failover follower) the promoted server is the leader's server for
// all apps, so its row hands out the shared app role as it is.
func TestAttachPromotedResourceGivesWritableLogin(t *testing.T) {
	for name, opts := range map[string]promoteOptions{
		"automatic": {PrimaryDown: true, Target: 5000},
		"manual":    {},
	} {
		t.Run(name, func(t *testing.T) {
			r := newLoginRig(t, true)
			// This process has read the instance from its release: it knows no
			// tenant and no attachment.
			fresh := postgres.NewStore()
			fresh.LoadMissing = func(ref string) *postgres.Instance { return loadLivePostgres(r.ctl, ref) }
			r.h.store = fresh
			fol, err := fresh.Get(r.fol.App)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := fresh.Get(r.leader.App); err != nil {
				t.Fatal(err)
			}
			oldURL := r.rowURL()
			if opts.PrimaryDown {
				killPrimary(r.promoteRig, r.leader)
			}
			if _, err := r.h.promoteFollower(fol.ID, opts); err != nil {
				t.Fatal(err)
			}
			row := r.ctl.resource("res-follower").Env
			// What flynn addons:attach puts on the app.
			var got string
			for k, v := range resname.MergeAttachment(map[string]string{"FLYNN_POSTGRES_ROSE_URL": oldURL}, row, "", false) {
				if strings.HasSuffix(k, "_URL") {
					got = v
				}
			}
			user, pass, host := urlParts(t, got)
			if user != r.leader.AppUser || pass != r.leader.AppPassword || host != r.fol.ServiceHost {
				t.Fatalf("attaching the promoted resource gives %s@%s, want the writable login %s", user, host, r.leader.AppUser)
			}
			if r.ctl.currentRelease(t, "shop-a").Env["FLYNN_POSTGRES_ROSE_URL"] != oldURL {
				t.Fatal("the failover gave write access to an app that did not ask")
			}
			if r.passwords[r.fol.App][r.leader.AppUser] != r.leader.AppPassword {
				t.Fatal("the failover changed the login that the leader's apps use")
			}
		})
	}
}

// Every step can fail or be cut off. pg:unfollow again finishes the job, on
// this API process or on one that has just started, without a restart.
func TestUnfollowRetryFinishesTheCopysLogin(t *testing.T) {
	for _, step := range []string{"alter", "release", "row"} {
		for _, process := range []string{"same", "other", "new"} {
			t.Run(step+"/"+process, func(t *testing.T) {
				r := newLoginRig(t, false)
				// The second web process has the follower in its own store.
				other := postgres.NewStore()
				other.LoadMissing = func(ref string) *postgres.Instance { return loadLivePostgres(r.ctl, ref) }
				if _, err := other.Get(r.leader.App); err != nil {
					t.Fatal(err)
				}
				if _, err := other.Get(r.fol.App); err != nil {
					t.Fatal(err)
				}
				switch step {
				case "alter":
					r.failAlter = 1
				case "release":
					// The restart has made its release; the next one fails.
					r.onRestart = func(string, *ct.Release) {
						r.ctl.mu.Lock()
						r.ctl.failRelease = map[string]error{r.fol.App: errors.New("controller is away")}
						r.ctl.mu.Unlock()
					}
				case "row":
					r.ctl.failPut = errors.New("controller is away")
				}
				rec := r.post("/databases/"+r.fol.ID+"/unfollow", "{}")
				if rec.Code == 200 {
					t.Fatal("unfollow says it is done, but the copy has no writable login to hand out")
				}
				if !strings.Contains(rec.Body.String(), "pg:unfollow") {
					t.Fatalf("the error does not say how to finish: %s", rec.Body.String())
				}
				r.ctl.mu.Lock()
				r.ctl.failRelease, r.ctl.failPut = nil, nil
				r.ctl.mu.Unlock()
				r.onRestart = nil
				scaled := len(r.opsWith("scale "))
				switch process {
				case "other":
					r.h.store = other
				case "new":
					r.h.store = postgres.NewStore()
					r.h.store.LoadMissing = other.LoadMissing
				}
				if rec := r.post("/databases/"+r.fol.App+"/unfollow", "{}"); rec.Code != 200 {
					t.Fatalf("retry %d %s", rec.Code, rec.Body.String())
				}
				if n := len(r.opsWith("scale ")); n != scaled {
					t.Fatalf("the retry restarted a job: %v", r.ops)
				}
				r.wantCopyLogin(t)
			})
		}
	}
}

// The API process dies at every step of an unfollow. The other one finishes it
// on its next tick, with the login, or undoes it and changes no login.
func TestOtherProcessFinishesTheLoginOfACrashedUnfollow(t *testing.T) {
	copies := 0
	for at := 1; ; at++ {
		finished := false
		for _, after := range []bool{false, true} {
			r := newLoginRig(t, false)
			r.ctl.listApps = true
			for _, app := range []string{r.leader.App, r.fol.App} {
				r.ctl.apps[app].Meta = map[string]string{"flynn-system-app": "true"}
			}
			ctl := &crashCtl{promoteCtl: r.ctl, at: at, after: after}
			r.h.client = ctl
			crashed := func() (crashed bool) {
				defer func() {
					if v := recover(); v != nil {
						if v != (crash{}) {
							panic(v)
						}
						crashed = true
					}
				}()
				if _, err := r.h.unfollowFollower(r.fol.ID); err != nil {
					t.Fatal(err)
				}
				return false
			}()
			if !crashed {
				finished = true
				continue
			}
			r.h.client = r.ctl
			r.h = r.otherProcess()
			r.ctl.rig.h = r.h
			down := newFailoverDowntime()
			r.h.settleSwitches(down)
			if len(r.marked()) != 0 {
				t.Fatalf("crash at %q, written=%v: not settled: %v", ctl.op, after, down.logged)
			}
			t.Logf("crash at %q, written=%v: copy %v", ctl.op, after, !r.node(r.fol.App).recovery)
			if r.node(r.fol.App).recovery {
				if r.passwords[r.fol.App][r.fol.AppUser] != r.leader.AppPassword || r.ctl.currentRelease(t, r.fol.App).Env[postgres.EnvNextPassword] != "" {
					t.Fatalf("crash at %q, written=%v: it follows again with another login", ctl.op, after)
				}
				continue
			}
			copies++
			r.wantCopyLogin(t)
			readerDrops.Wait()
			if want := r.leader.App + " " + r.fol.ReaderUser; len(r.dropped) == 0 || r.dropped[0] != want {
				t.Fatalf("crash at %q, written=%v: the copy still has a login on its former leader", ctl.op, after)
			}
		}
		if finished {
			break
		}
	}
	if copies == 0 {
		t.Fatal("no crash left a copy")
	}
}

// The process that did not run the unfollow still has the old password.
func TestUnfollowOnTheOtherProcessLearnsThePassword(t *testing.T) {
	r := newLoginRig(t, false)
	other := postgres.NewStore()
	other.LoadMissing = func(ref string) *postgres.Instance { return loadLivePostgres(r.ctl, ref) }
	for _, app := range []string{r.leader.App, r.fol.App} {
		if _, err := other.Get(app); err != nil {
			t.Fatal(err)
		}
	}
	if rec := r.post("/databases/"+r.fol.ID+"/unfollow", "{}"); rec.Code != 200 {
		t.Fatalf("unfollow %d %s", rec.Code, rec.Body.String())
	}
	row, ops := r.rowURL(), len(r.opsWith("scale "))
	r.h.store = other
	if rec := r.post("/databases/"+r.fol.App+"/unfollow", "{}"); rec.Code != 200 {
		t.Fatalf("unfollow on the other process %d %s", rec.Code, rec.Body.String())
	}
	if n := len(r.opsWith("scale ")); n != ops || r.rowURL() != row {
		t.Fatalf("the second unfollow was not a no-op: %v", r.ops)
	}
	r.wantCopyLogin(t)
}

// A copy that an older plugin unfollowed hands out the read-only login.
// pg:unfollow again repairs it. The same command on a promoted primary must
// not change the password: the retired primary's apps log in with it.
func TestUnfollowAgainRepairsAnOldCopyOnly(t *testing.T) {
	done := func(r *loginRig, alias string) {
		rel := r.ctl.currentRelease(t, r.fol.App)
		rel.Env["FLYNN_POSTGRES_ROLE"] = "primary"
		delete(rel.Env, "FLYNN_POSTGRES_PRIMARY_URL")
		delete(rel.Env, "FLYNN_POSTGRES_LEADER")
		if alias != "" {
			rel.Env[postgres.EnvServiceAlias] = alias
		}
		if err := r.ctl.CreateRelease(r.fol.App, rel); err != nil {
			t.Fatal(err)
		}
		_ = r.ctl.SetAppRelease(r.fol.App, rel.ID)
		r.node(r.fol.App).recovery = false
		r.h.store = postgres.NewStore()
		r.h.store.LoadMissing = func(ref string) *postgres.Instance { return loadLivePostgres(r.ctl, ref) }
	}
	t.Run("unfollowed", func(t *testing.T) {
		r := newLoginRig(t, false)
		done(r, "")
		if rec := r.post("/databases/"+r.fol.App+"/unfollow", "{}"); rec.Code != 200 {
			t.Fatalf("unfollow %d %s", rec.Code, rec.Body.String())
		}
		r.wantCopyLogin(t)
	})
	t.Run("failed over", func(t *testing.T) {
		r := newLoginRig(t, true)
		done(r, r.leader.App)
		if rec := r.post("/databases/"+r.fol.App+"/promote", "{}"); rec.Code != 200 {
			t.Fatalf("promote %d %s", rec.Code, rec.Body.String())
		}
		if user, pass, _ := urlParts(t, r.rowURL()); user != r.leader.AppUser || pass != r.leader.AppPassword {
			t.Fatalf("promote again did not repair the resource: %s", user)
		}
		if rec := r.post("/databases/"+r.fol.App+"/unfollow", "{}"); rec.Code != 200 {
			t.Fatalf("unfollow %d %s", rec.Code, rec.Body.String())
		}
		if r.passwords[r.fol.App][r.leader.AppUser] != r.leader.AppPassword {
			t.Fatal("unfollow of a promoted primary changed the password of the leader's apps")
		}
	})
	t.Run("promoted", func(t *testing.T) {
		r := newLoginRig(t, false)
		if rec := r.post("/databases/"+r.fol.ID+"/promote", "{}"); rec.Code != 200 {
			t.Fatalf("promote %d %s", rec.Code, rec.Body.String())
		}
		if rec := r.post("/databases/"+r.fol.ID+"/unfollow", "{}"); rec.Code != 200 {
			t.Fatalf("unfollow %d %s", rec.Code, rec.Body.String())
		}
		if r.passwords[r.fol.App][r.leader.AppUser] != r.leader.AppPassword {
			t.Fatal("unfollow of a promoted primary changed the password of the leader's apps")
		}
	})
}

// A follower from before NEW-06 has no login of its own. Its apps already
// have the app role's login, so its password must stay.
func TestUnfollowOfAFollowerWithoutItsOwnLoginKeepsThePassword(t *testing.T) {
	r := newLoginRig(t, false)
	if err := r.store.SetReaderLogin(r.fol.ID, "", ""); err != nil {
		t.Fatal(err)
	}
	r.ctl.mu.Lock()
	env := r.ctl.releases[r.ctl.current[r.fol.App]].Env
	delete(env, postgres.EnvReaderUser)
	delete(env, postgres.EnvReaderPassword)
	r.ctl.mu.Unlock()
	if rec := r.post("/databases/"+r.fol.ID+"/unfollow", "{}"); rec.Code != 200 {
		t.Fatalf("unfollow %d %s", rec.Code, rec.Body.String())
	}
	if r.passwords[r.fol.App][r.leader.AppUser] != r.leader.AppPassword {
		t.Fatal("unfollow changed a password that the follower's apps use")
	}
}
