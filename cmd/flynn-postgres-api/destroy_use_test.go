package main

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	ct "github.com/randy-girard/flynn/controller/types"
)

// copycatCtl has one more app, which no resource is attached to. It has env.
type copycatCtl struct {
	*workerCtl
	env map[string]string
}

func (c *copycatCtl) AppList() ([]*ct.App, error) {
	apps, err := c.workerCtl.AppList()
	return append(apps, &ct.App{ID: "copycat", Name: "copycat"}), err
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
		var asked atomic.Int32 // The plugin asks the controller for the backups to delete them.
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			if strings.Contains(req.URL.Path, "backup") {
				asked.Add(1)
			}
			http.NotFound(w, req)
		}))
		t.Cleanup(srv.Close)
		t.Setenv("CONTROLLER_URL", srv.URL)
		ctl := &copycatCtl{workerCtl: r.deletes, env: map[string]string{"MY_URL": "postgres://u:p@leader." + r.fol.App + ".discoverd:5432/d"}}
		r.h.client, r.two.client = ctl, ctl
		resource, want := "res-2", 1
		if promoted {
			// The old primary goes with the promoted one. Neither may go alone.
			r.promote(t, r.h, r.fol)
			r.destroy(t, r.two, "res-2")
			r.detach()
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
