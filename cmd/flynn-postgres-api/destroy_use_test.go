package main

import (
	"cmp"
	"errors"
	"maps"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	ct "github.com/randy-girard/flynn/controller/types"
	"github.com/randy-girard/flynn/pkg/datastoreguard"
	"github.com/randy-girard/flynn/pkg/resname"
	"github.com/randy-girard/flynn/pkg/resource"
)

// copycatCtl has one more app, which no resource is attached to. It has env.
type copycatCtl struct {
	*workerCtl
	env map[string]string

	name   string // of the app, or "" for copycat
	unread error  // of an app
	broken string // the controller cannot write the metadata of this one
}

func (c *copycatCtl) UpdateAppMeta(app *ct.App) error {
	if app.Name == c.broken {
		return errors.New("no database")
	}
	return c.workerCtl.UpdateAppMeta(app)
}

func (c *copycatCtl) AppList() ([]*ct.App, error) {
	apps, err := c.workerCtl.AppList()
	return append(apps, &ct.App{ID: "copycat", Name: cmp.Or(c.name, "copycat")}), err
}

func (c *copycatCtl) GetAppRelease(id string) (*ct.Release, error) {
	if id == "copycat" {
		return &ct.Release{ID: "rel-copycat", Env: c.env}, nil
	}
	return c.workerCtl.GetAppRelease(id)
}

// The controller takes the deletion of an instance that another app names in its env,
// and refuses it later. The backups and the resource were gone by then (DATA-89).
func TestDestroyOfAnInstanceThatAnotherAppNames(t *testing.T) {
	for _, promoted := range []bool{false, true} {
		r := removals(t, false)
		asked := backupRequests(t)
		ctl := &copycatCtl{workerCtl: r.deletes, env: map[string]string{"MY_URL": "postgres://u:p@leader." + r.fol.App + ".discoverd:5432/d"}}
		r.h.client, r.two.client = ctl, ctl
		resource, want := "res-2", 1
		if promoted {
			// The old primary goes with the promoted one. Neither may go alone.
			r.promoteForGood(t)
			resource, want = "res-1", 2
		}
		asked.Store(0)
		rec := call(r.h, http.MethodDelete, "/databases?id="+r.ctl.resource(resource).ExternalID, "")
		if rec.Code != http.StatusConflict || !strings.Contains(rec.Body.String(), "copycat") {
			t.Errorf("promoted %v: %d %s", promoted, rec.Code, rec.Body)
		}
		if r.marked(t, r.leader.App) || r.marked(t, r.fol.App) || asked.Load() != 0 {
			t.Errorf("promoted %v: deletes %v %v, asked for the backups %d times", promoted, r.marked(t, r.leader.App), r.marked(t, r.fol.App), asked.Load())
		}
		if _, err := r.h.store.Get(r.fol.App); err != nil {
			t.Errorf("promoted %v: the plugin forgot the instance: %v", promoted, err)
		}
		ctl.env = nil
		r.destroy(t, r.h, resource)
		if gone := r.deletes.worker(t, want); len(gone) != want || asked.Load() == 0 {
			t.Errorf("promoted %v: gone %v, asked for the backups %d times", promoted, gone, asked.Load())
		}
	}
}

// The way of a destroy: the controller asks the plugin, the clients take the variables,
// and the controller deletes the app, unless one names it. An app can name it in a
// variable of its own, and its name can look like an error that asks for another ID.
func TestDestroyWhileItsAppHasAVariableOfItsOwn(t *testing.T) {
	r := removals(t, false)
	res := r.ctl.resources[1]
	res.ExternalID, res.Apps = r.fol.ID, []string{"copycat"}
	ctl := &copycatCtl{workerCtl: r.deletes, name: "shop-404", env: maps.Clone(res.Env)}
	ctl.env["DB_HOST"] = "leader." + r.fol.App + ".discoverd"
	r.h.client, r.two.client = ctl, ctl
	asked := backupRequests(t)
	srv := httptest.NewServer(r.h)
	defer srv.Close()
	if ids := resource.DeprovisionIDs(res.ExternalID, res.Env); len(ids) != 2 {
		t.Fatalf("the controller has only the IDs %v", ids)
	}
	destroy := func() error {
		return resource.DeprovisionAny(srv.URL+"/databases", resource.DeprovisionIDs(res.ExternalID, res.Env)...)
	}
	if err := destroy(); err == nil || !strings.Contains(err.Error(), "env:unset DB_HOST`") || !strings.Contains(err.Error(), "shop-404") {
		t.Errorf("the destroy: %v", err)
	}
	if r.marked(t, r.fol.App) || asked.Load() != 0 {
		t.Fatalf("deletes %v, asked for the backups %d times", r.marked(t, r.fol.App), asked.Load())
	}
	delete(ctl.env, "DB_HOST")
	if err := destroy(); err != nil || asked.Load() == 0 {
		t.Fatalf("without the variable: %v, asked for the backups %d times", err, asked.Load())
	}
	for key := range resname.UnsetAttachmentKeeping(ctl.env, res.Env, nil) {
		delete(ctl.env, key)
	}
	res.Apps, res.Env = nil, nil
	if err := datastoreguard.RefuseIfReferenced(datastoreguard.NewControllerSource(ctl), r.fol.App); err != nil {
		t.Errorf("the controller: %v", err)
	}
}

// The first of two instances is on its way out, and the second is not. The resource
// stays then, and so do its backups.
func TestTheBackupsStayUntilEveryInstanceGoes(t *testing.T) {
	r := removals(t, false)
	ctl := &copycatCtl{workerCtl: r.deletes, broken: r.fol.App}
	asked := backupRequests(t)
	r.promoteForGood(t)
	asked.Store(0)
	r.h.client, r.two.client = ctl, ctl
	rec := call(r.h, http.MethodDelete, "/databases?id="+r.ctl.resource("res-1").ExternalID, "")
	if rec.Code != http.StatusServiceUnavailable || !r.marked(t, r.leader.App) || r.marked(t, r.fol.App) || asked.Load() != 0 {
		t.Errorf("%d %s, deletes %v %v, asked for the backups %d times", rec.Code, rec.Body, r.marked(t, r.leader.App), r.marked(t, r.fol.App), asked.Load())
	}
	ctl.broken = ""
	r.destroy(t, r.h, "res-1")
	if !r.marked(t, r.fol.App) || asked.Load() == 0 {
		t.Errorf("again: deletes %v, asked for the backups %d times", r.marked(t, r.fol.App), asked.Load())
	}
}

// promoteForGood is a promote, after which only the resource of the old primary is left,
// and no app has it.
func (r *removalRig) promoteForGood(t *testing.T) {
	t.Helper()
	r.promote(t, r.h, r.fol)
	r.destroy(t, r.two, "res-2")
	r.detach()
}

// backupRequests counts the requests about backups. The plugin asks the controller for
// the backups of a resource to delete them.
func backupRequests(t *testing.T) *atomic.Int32 {
	t.Helper()
	asked := new(atomic.Int32)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if strings.Contains(req.URL.Path, "backup") {
			asked.Add(1)
		}
		http.NotFound(w, req)
	}))
	t.Cleanup(srv.Close)
	t.Setenv("CONTROLLER_URL", srv.URL)
	return asked
}

// The ID of a resource can say nothing any more: the instance does
// not have it any more. The resource itself still names its instance. The controller asked
// again with that name, and that dropped the backups of an instance that stayed (DATA-117).
func TestDestroyByAnIDThatLeadsNowhere(t *testing.T) {
	for name, c := range map[string]struct {
		unread error  // the controller cannot read the instance
		id     string // of the DELETE when the resource is gone
		gone   bool
	}{
		"the ID is of nothing":     {gone: true},
		"the controller is down":   {unread: errors.New("no database")},
		"the resource is gone":     {id: "@old"},
		"the same by its instance": {id: "@name"},
	} {
		r := removals(t, false)
		res := r.ctl.resources[1]
		res.ExternalID = "5f0c7a52"
		ctl := &copycatCtl{workerCtl: r.deletes, unread: c.unread}
		r.h.client = ctl
		asked := backupRequests(t)
		srv := httptest.NewServer(r.h)
		defer srv.Close()
		ids := resource.DeprovisionIDs(res.ExternalID, res.Env)
		switch c.id {
		case "@old":
			ids[0] = "0ld0ld"
		case "@name":
			ids = ids[1:]
		}
		err := resource.DeprovisionAny(srv.URL+"/databases", ids...)
		if (err != nil) != (c.unread != nil) || (asked.Load() > 0) != c.gone || r.marked(t, r.fol.App) != c.gone {
			t.Errorf("%s: %v, deletes %v, asked for the backups %d times", name, err, r.marked(t, r.fol.App), asked.Load())
		}
	}
}

// The instance is gone, and its resource is left. The resource goes, and its backups with it.
func TestDestroyOfAResourceWithoutItsInstance(t *testing.T) {
	r := removals(t, false)
	if _, err := r.ctl.DeleteApp(r.fol.App); err != nil {
		t.Fatal(err)
	}
	asked := backupRequests(t)
	rec := call(r.two, http.MethodDelete, "/databases?id="+r.ctl.resource("res-2").ExternalID, "")
	if !strings.Contains(rec.Body.String(), "not found") || asked.Load() == 0 || r.marked(t, r.leader.App) {
		t.Errorf("%d %s, asked for the backups %d times, deletes the other one %v", rec.Code, rec.Body, asked.Load(), r.marked(t, r.leader.App))
	}
}

func (c *copycatCtl) GetApp(id string) (*ct.App, error) {
	if c.unread != nil {
		return nil, c.unread
	}
	return c.workerCtl.GetApp(id)
}
