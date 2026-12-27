package main

import (
	"errors"
	"slices"
	"testing"

	"github.com/randy-girard/flynn-plugin-postgres"
	ct "github.com/randy-girard/flynn/controller/types"
)

// lose ends the job of the primary app for good, and holder's watch promotes its
// follower. The other process watches too.
func (r *removalRig) lose(t *testing.T, app string, holder *handler) {
	t.Helper()
	primary := jobHistory{}
	primary.start("job-of-"+app, r.ctl.currentRelease(t, app).ID)
	procs, down := []*handler{r.h, r.two}, map[*handler]*failoverDowntime{}
	for _, h := range procs {
		down[h] = newFailoverDowntime()
		h.jobs = func(of string) ([]*ct.Job, error) {
			if of == app {
				return primary.jobs, nil
			}
			return r.ctl.JobList(of)
		}
	}
	tick := func() {
		for _, h := range procs {
			h.sampleFailoverPrimaries()
			h.failoverTick(down[h], h == holder)
		}
		r.now = r.now.Add(autoFailoverTick)
	}
	tick()
	primary.end(r.now)
	killPrimary(r.promoteRig, mustGet(t, holder.store, app))
	for end := r.now.Add(autoFailoverGrace + 2*autoFailoverTick); r.now.Before(end); {
		tick()
	}
}

// credentials gives inst the login in its release that a backup reads.
func (r *removalRig) credentials(inst *postgres.Instance) {
	r.ctl.mu.Lock()
	defer r.ctl.mu.Unlock()
	env := r.ctl.releases[r.ctl.current[inst.App]].Env
	env["POSTGRES_USER"], env["POSTGRES_PASSWORD"], env["POSTGRES_DB"] = inst.AppUser, inst.AppPassword, "shop"
}

// wantServed checks that the app keeps its URL, and that the resource of the first
// primary, whose URL stays, names primary, which serves it: the CLI, the dashboard
// and a backup find an instance by its resource. No other resource changes.
func (r *removalRig) wantServed(t *testing.T, primary, url string) {
	t.Helper()
	r.isUp(t, primary)
	if env := r.ctl.currentRelease(t, primary).Env; env["FLYNN_POSTGRES_ROLE"] != "primary" || env[postgres.EnvServiceAlias] != r.leader.App {
		t.Fatalf("%s is not the primary that serves %s: %v", primary, r.leader.App, env)
	}
	if got := r.ctl.currentRelease(t, "shop").Env["DATABASE_URL"]; got != url {
		t.Errorf("the app is on %s", got)
	}
	row := r.ctl.resource("res-1")
	if row.Env["DATABASE_URL"] != url || row.Env["FLYNN_POSTGRES_ROLE"] != "primary" || row.Env["FLYNN_POSTGRES_LEADER"] != "" {
		t.Errorf("the resource: %v", row.Env)
	}
	for _, h := range []*handler{r.h, r.two} {
		if info := getInfo(t, h, row.Env["FLYNN_POSTGRES"]); info.App != primary {
			t.Errorf("the resource names %s, want %s", info.App, primary)
		}
		if inst, err := h.backupInstance(row); err != nil || inst.App != primary {
			t.Errorf("a backup reads %+v: %v", inst.Instance, err)
		}
	}
	if i := slices.IndexFunc(r.ctl.resources, func(res *ct.Resource) bool { return res.ID == "res-2" }); i >= 0 {
		role := map[bool]string{true: "primary", false: "deposed"}[primary == r.fol.App]
		if own := r.ctl.resources[i].Env; own["FLYNN_POSTGRES"] != r.fol.App || own["FLYNN_POSTGRES_ROLE"] != role {
			t.Errorf("the resource of %s: %v", r.fol.App, own)
		}
	}
	if pond := r.ctl.resource("res-pond").Env; pond["FLYNN_POSTGRES"] != "postgresql-pond-77777" || pond["FLYNN_POSTGRES_ROLE"] != "primary" {
		t.Errorf("the resource of another tenant: %v", pond)
	}
}

// pairAndPond is removals with the resource of another tenant and the URL of the app.
func pairAndPond(t *testing.T) (r *removalRig, url string) {
	r = removals(t, true)
	r.credentials(r.leader)
	r.credentials(r.fol)
	r.ctl.resource("res-2").Env["DATABASE_URL"] = "postgres://ro:p@leader." + r.fol.App + ".discoverd:5432/db"
	r.ctl.resources = append(r.ctl.resources, &ct.Resource{ID: "res-pond", ExternalID: "pond", Env: map[string]string{
		"FLYNN_POSTGRES": "postgresql-pond-77777", "FLYNN_POSTGRES_ROLE": "primary", "DATABASE_URL": "postgres://u:p@leader.postgresql-pond-77777.discoverd:5432/db",
	}})
	return r, r.ctl.currentRelease(t, "shop").Env["DATABASE_URL"]
}

// nextFollower is the auto-failover follower that takes over from app next. It is no
// resource.
func (r *removalRig) nextFollower(t *testing.T, app string) *postgres.Instance {
	at := mustGet(t, r.store, app)
	at.Tenant = "shop"
	fol := r.addFollower(at, true)
	r.node(fol.App).replay = r.node(r.ctl.serving(app)).wal
	r.credentials(fol)
	r.ctl.apps[fol.App].Meta = map[string]string{"flynn-system-app": "true"}
	return fol
}

// Each failover keeps the name of the first primary, which its apps use. Its
// resource names the instance that serves it after each of them (NEW-175), and the
// instances go with the last resource, whichever it is.
func TestTheResourceNamesTheServingInstanceAfterEachFailover(t *testing.T) {
	for _, order := range [][]string{{"res-1", "res-2"}, {"res-2", "res-1"}, {"res-1"}} {
		r, url := pairAndPond(t)
		if len(order) == 1 {
			r.ctl.resources = slices.DeleteFunc(r.ctl.resources, func(res *ct.Resource) bool { return res.ID == "res-2" })
		}
		r.lose(t, r.leader.App, r.h)
		r.wantServed(t, r.fol.App, url)
		last := r.nextFollower(t, r.fol.App)
		r.lose(t, r.fol.App, r.two)
		r.wantServed(t, last.App, url)
		r.detach()
		if len(order) > 1 {
			r.destroy(t, r.two, order[0])
			r.deletes.worker(t, 0)
			r.isUp(t, last.App)
		}
		r.destroy(t, r.h, order[len(order)-1])
		r.wantAllGone(t, 3)
	}
}

// An older version left the first name in the resource, with the role of a primary
// that is retired. The next promote or failover puts it right.
func TestTheResourceOfAnEarlierFailoverIsPutRight(t *testing.T) {
	r, url := pairAndPond(t)
	r.lose(t, r.leader.App, r.h)
	old := r.ctl.resource("res-1").Env
	old["FLYNN_POSTGRES"], old["FLYNN_POSTGRES_ROLE"], old["FLYNN_POSTGRES_LEADER"] = r.leader.App, "deposed", r.fol.App
	last := r.nextFollower(t, r.fol.App)
	r.promote(t, r.two, last)
	r.wantServed(t, last.App, url)
}

// When the controller did not take the resource during the failover, the same promote
// again puts it right.
func TestThePromoteAgainNamesTheServingInstance(t *testing.T) {
	r, url := pairAndPond(t)
	r.ctl.failPut = errors.New("controller: 503")
	r.lose(t, r.leader.App, r.h)
	r.ctl.failPut = nil
	if name := r.ctl.resource("res-1").Env["FLYNN_POSTGRES"]; name != r.leader.App {
		t.Fatalf("setup: the resource names %s", name)
	}
	r.promote(t, r.two, r.fol)
	r.wantServed(t, r.fol.App, url)
}
