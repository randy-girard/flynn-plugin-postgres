package main

import (
	"errors"
	"maps"
	"net/http"
	"net/http/httptest"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/randy-girard/flynn-plugin-postgres"
	ct "github.com/randy-girard/flynn/controller/types"
	"github.com/randy-girard/flynn/pkg/resname"
)

// ask is a DELETE of the resource. The controller keeps it when the plugin refuses.
func (r *removalRig) ask(resource string) *httptest.ResponseRecorder {
	return call(r.two, http.MethodDelete, "/databases?id="+r.ctl.resource(resource).ExternalID, "")
}

// shopEnv is the env of the app, which a test may change.
func (r *removalRig) shopEnv() map[string]string {
	r.ctl.mu.Lock()
	defer r.ctl.mu.Unlock()
	return r.ctl.releases[r.ctl.current["shop"]].Env
}

// change changes a resource of the controller.
func (r *removalRig) change(id string, f func(row *ct.Resource)) {
	r.ctl.mu.Lock()
	defer r.ctl.mu.Unlock()
	f(r.ctl.resources[slices.IndexFunc(r.ctl.resources, func(row *ct.Resource) bool { return row.ID == id })])
}

// attach is what addons:attach does with the app.
func (r *removalRig) attach(resource, as string) {
	shop := r.ctl.resource("res-1").Apps[0]
	r.change(resource, func(row *ct.Resource) {
		if !slices.Contains(row.Apps, shop) {
			row.Apps = append(row.Apps, shop)
		}
	})
	maps.Copy(r.shopEnv(), resname.MergeAttachment(r.shopEnv(), r.ctl.resource(resource).Env, as, false))
}

// followerURL gives the add-on of the follower a login of its own to the same database.
func (r *removalRig) followerURL() {
	db := r.shopEnv()["DATABASE_URL"]
	r.change("res-2", func(row *ct.Resource) {
		row.Env["DATABASE_URL"] = "postgres://ro:p@leader." + r.fol.App + ".discoverd:5432" + db[strings.LastIndex(db, "/"):]
	})
}

// failedOver is a database whose follower serves the name of the old primary. Both have
// a resource with a URL of their own.
func failedOver(t *testing.T) (r *removalRig, url string) {
	r, url = pairAndPond(t)
	r.followerURL()
	delete(r.shopEnv(), "FLYNN_POSTGRES") // No attach sets it.
	r.lose(t, r.leader.App, r.h)
	r.wantServed(t, r.fol.App, url)
	return r, url
}

func (r *removalRig) instances() (all []string) {
	all = r.left()
	slices.Sort(all)
	return all
}

var attachLine = regexp.MustCompile("`flynn -a shop addons:attach (\\S+) --as (\\S+)`")

// After pg:promote both add-ons are on the promoted instance. The app has only the one of
// the old primary, and would be without the database.
func TestAnAppKeepsItsDatabaseAfterAPromote(t *testing.T) {
	r := removals(t, false)
	r.followerURL()
	delete(r.shopEnv(), "FLYNN_POSTGRES") // No attach sets it.
	r.promote(t, r.h, r.fol)
	apps := r.instances()
	rec := r.ask("res-1")
	line := attachLine.FindStringSubmatch(rec.Body.String())
	if rec.Code != http.StatusConflict || line == nil || !slices.Equal(r.instances(), apps) || r.marked(t, r.leader.App) {
		t.Fatalf("%d %s, left %v of %v", rec.Code, rec.Body, r.instances(), apps)
	}
	r.attach(line[1], line[2])
	r.destroy(t, r.h, "res-1")
	r.deletes.worker(t, 1)
	r.isUp(t, r.fol.App)
	if url := r.shopEnv()["DATABASE_URL"]; appFromURL(url) != r.fol.App || url != r.ctl.resource("res-2").Env["DATABASE_URL"] {
		t.Errorf("the app has %s", url)
	}
}

// The app is on the name of the old primary, which the promoted follower serves. The
// clients take the URLs of a destroyed resource from the app, so it stays until the app
// has the one of the new primary (NEW-222).
func TestAnOldPrimaryIsKeptWhileTheAppUsesItsName(t *testing.T) {
	for name, change := range map[string]func(r *removalRig){
		"stopped": func(*removalRig) {},
		"rejoined": func(r *removalRig) {
			env := r.ctl.releases[r.ctl.current[r.leader.App]].Env
			env["FLYNN_POSTGRES_ROLE"], env["FLYNN_POSTGRES_LEADER"] = "follower", r.fol.App
		},
		"after a failover of an older version": func(r *removalRig) {
			r.change("res-1", func(row *ct.Resource) { row.Env["FLYNN_POSTGRES"] = r.leader.App })
		},
	} {
		t.Run(name, func(t *testing.T) {
			r, url := failedOver(t)
			r.shopEnv()["FLYNN_POSTGRESQL_BLUE_URL"] = url
			change(r)
			apps := r.instances()
			rec := r.ask("res-1")
			answer := rec.Body.String()
			if rec.Code != http.StatusConflict || !strings.Contains(answer, r.fol.App) || !strings.Contains(answer, "the app shop") {
				t.Fatalf("%d %s", rec.Code, answer)
			}
			if got := r.instances(); !slices.Equal(got, apps) || r.marked(t, r.leader.App) || r.ctl.apps[r.fol.App].Meta["flynn-destroyed-resources"] != "" {
				t.Errorf("left %v of %v", got, apps)
			}
			lines := attachLine.FindAllStringSubmatch(answer, -1)
			if len(lines) != 2 {
				t.Fatalf("the commands in %s", answer)
			}
			for _, line := range lines {
				r.attach(line[1], line[2])
			}
			env := r.shopEnv()
			if appFromURL(env["DATABASE_URL"]) != r.fol.App || env["FLYNN_POSTGRESQL_BLUE_URL"] != env["DATABASE_URL"] {
				t.Fatalf("the app has %v", env)
			}
			r.destroy(t, r.h, "res-1")
			r.deletes.worker(t, 1)
			r.isUp(t, r.fol.App)
			if got := r.instances(); slices.Contains(got, r.leader.App) || len(got) != len(apps)-1 {
				t.Errorf("left %v of %v", got, apps)
			}
		})
	}
}

// Each of these goes as before.
func TestAnOldPrimaryThatNoAppNeedsGoes(t *testing.T) {
	for name, change := range map[string]func(r *removalRig){
		"the app is being deleted": func(r *removalRig) {
			r.ctl.apps["shop"].Meta = map[string]string{ct.AppMetaDeleting: "now"}
		},
		"no app": func(r *removalRig) {
			r.change("res-1", func(row *ct.Resource) { row.Apps = nil })
			r.detach()
		},
		"nobody serves its name": func(r *removalRig) {
			delete(r.ctl.releases[r.ctl.current[r.fol.App]].Env, postgres.EnvServiceAlias)
		},
	} {
		t.Run(name, func(t *testing.T) {
			r, _ := failedOver(t)
			change(r)
			r.destroy(t, r.h, "res-1")
			r.detach()
			r.deletes.worker(t, 1)
			if got := r.instances(); slices.Contains(got, r.leader.App) {
				t.Errorf("left %v", got)
			}
		})
	}
}

// The deletion of an app takes everything, the old primary first. A controller that does
// not mark the app tries again after its first attempt has failed.
func TestTheDeletionOfAnAppTakesTheOldPrimaryToo(t *testing.T) {
	for _, mark := range []string{ct.AppMetaDeleting, ct.AppMetaDeletionError} {
		r, _ := failedOver(t)
		r.change("res-2", func(row *ct.Resource) { row.Apps = []string{"shop"} })
		if mark == ct.AppMetaDeletionError {
			if rec := r.ask("res-1"); rec.Code != http.StatusConflict || !strings.Contains(rec.Body.String(), "apps:delete") {
				t.Fatalf("the first attempt: %d %s", rec.Code, rec.Body)
			}
		}
		r.ctl.apps["shop"].Meta = map[string]string{mark: "x"}
		r.destroy(t, r.h, "res-1")
		r.destroy(t, r.h, "res-2")
		r.detach()
		r.wantAllGone(t, 2)
	}
}

// blindCtl does not answer for one app.
type blindCtl struct {
	*workerCtl
	app string
}

func (c *blindCtl) GetApp(ref string) (*ct.App, error) {
	if ref == c.app {
		return nil, errors.New("controller: 500")
	}
	return c.workerCtl.GetApp(ref)
}

// Without the controller nobody knows which URL the app has.
func TestAnUnreadableAppKeepsTheOldPrimary(t *testing.T) {
	r, _ := failedOver(t)
	apps := r.instances()
	r.two.client = &blindCtl{workerCtl: r.deletes, app: "shop"}
	if rec := r.ask("res-1"); rec.Code != http.StatusServiceUnavailable || !slices.Equal(r.instances(), apps) {
		t.Errorf("%d %s, left %v", rec.Code, rec.Body, r.instances())
	}
}
