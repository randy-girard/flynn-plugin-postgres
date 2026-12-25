package main

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/randy-girard/flynn-plugin-postgres"
	ct "github.com/randy-girard/flynn/controller/types"
	"github.com/randy-girard/flynn/pkg/dbruntime"
)

// replaceCtl also creates and deletes instance apps.
type replaceCtl struct {
	*promoteCtl
	created, deleted []string
	failScale        error
	failPut          error
}

func (c *replaceCtl) PutResource(r *ct.Resource) error {
	if c.failPut != nil {
		return c.failPut
	}
	return c.promoteCtl.PutResource(r)
}

func (c *replaceCtl) ScaleAppRelease(app, id string, opts ct.ScaleOptions) error {
	if c.failScale != nil {
		return c.failScale
	}
	return c.promoteCtl.ScaleAppRelease(app, id, opts)
}

func (c *replaceCtl) ListDBRuntimes() (*dbruntime.Catalog, error) {
	return &dbruntime.Catalog{}, nil
}

func (c *replaceCtl) CreateApp(app *ct.App) error {
	app.ID = app.Name
	c.created = append(c.created, app.Name)
	c.mu.Lock()
	c.apps[app.Name] = app
	c.mu.Unlock()
	return nil
}

func (c *replaceCtl) DeleteApp(name string) (*ct.AppDeletion, error) {
	c.deleted = append(c.deleted, name)
	c.mu.Lock()
	delete(c.apps, name)
	delete(c.current, name)
	c.mu.Unlock()
	return &ct.AppDeletion{AppID: name}, nil
}

// brokenFollowerRig has a follower that left recovery, attached to shop-a
// and shop-b. shop-b's deploys fail.
func brokenFollowerRig(t *testing.T) (*promoteRig, *replaceCtl, *postgres.Instance, *postgres.Instance) {
	t.Helper()
	rig, leader, fol := newPromoteRig(t, true)
	rig.node(fol.App).recovery = false
	rig.node(fol.App).stuck = true
	ctl := &replaceCtl{promoteCtl: rig.ctl}
	ctl.listApps = true
	rig.h.client = ctl
	for _, app := range []string{"shop-a", "shop-b"} {
		ctl.addApp(app, map[string]string{"REPLICA_URL": fol.ConnectionURL()})
	}
	ctl.resources = []*ct.Resource{{
		ID:         "res-fol",
		ExternalID: fol.ID,
		Env:        map[string]string{"FLYNN_POSTGRES": fol.App, "REPLICA_URL": fol.ConnectionURL()},
		Apps:       []string{"shop-a", "shop-b"},
	}}
	ctl.failDeploy = map[string]error{"shop-b": errors.New("web did not start")}
	// A new replica has the leader's data as soon as it runs.
	rig.onRestart = func(app string, _ *ct.Release) {
		n := rig.node(app)
		rig.mu.Lock()
		n.replay = 5000
		rig.mu.Unlock()
	}
	return rig, ctl, leader, fol
}

// urlApp is the instance app in a value like postgres://…@leader.<app>.discoverd.
func urlApp(env map[string]string) string { return appFromURL(env["REPLICA_URL"]) }

// DATA-22: a tenant whose deploy fails must not leave the resource naming a
// replacement that is deleted (or forgotten) right after.
func TestRecreateFollowerKeepsReplacementWhenTenantDeployFails(t *testing.T) {
	rig, ctl, leader, fol := brokenFollowerRig(t)
	now := time.Now()
	rig.h.clock = func() time.Time { return now }

	rig.h.replaceBrokenFollowers()
	if len(ctl.created) != 1 {
		t.Fatalf("created %v, want one replacement", ctl.created)
	}
	nf := ctl.created[0]
	row := ctl.resource("res-fol")
	if urlApp(row.Env) != nf || row.Env["FLYNN_POSTGRES"] != nf {
		t.Fatalf("resource env %v, want %s", row.Env, nf)
	}
	if len(ctl.deleted) != 0 {
		t.Fatalf("deleted %v while an app or the resource names it", ctl.deleted)
	}
	if got, err := rig.store.Get(nf); err != nil || !got.AutoFailover || got.LeaderID != leader.ID {
		t.Fatalf("replacement in the store: %+v %v", got, err)
	}
	if _, err := rig.store.Get(fol.ID); err != nil {
		t.Fatalf("the old follower still serves shop-b: %v", err)
	}
	if a, b := urlApp(ctl.currentRelease(t, "shop-a").Env), urlApp(ctl.currentRelease(t, "shop-b").Env); a != nf || b != fol.App {
		t.Fatalf("shop-a on %s, shop-b on %s", a, b)
	}

	// No new copy and no new deploy on every tick.
	rig.h.replaceBrokenFollowers()
	if got := rig.opsWith("deploy shop-b"); len(got) != 1 || len(ctl.created) != 1 {
		t.Fatalf("retried at once: %v, created %v", got, ctl.created)
	}

	// Later the same replacement is finished.
	ctl.failDeploy = nil
	now = now.Add(replaceRetryMax)
	rig.h.replaceBrokenFollowers()
	if len(ctl.created) != 1 {
		t.Fatalf("created %v, want the first replacement to be used", ctl.created)
	}
	if got := urlApp(ctl.currentRelease(t, "shop-b").Env); got != nf {
		t.Fatalf("shop-b on %s, want %s", got, nf)
	}
	if strings.Join(ctl.deleted, ",") != fol.App {
		t.Fatalf("deleted %v, want the old follower", ctl.deleted)
	}
	if _, err := rig.store.Get(fol.ID); err == nil {
		t.Fatal("the old follower is still in the store")
	}
}

// The replacement is found from the resource, not from this process's memory.
func TestRecreateFollowerFinishesAfterRestart(t *testing.T) {
	rig, ctl, _, fol := brokenFollowerRig(t)
	rig.h.replaceBrokenFollowers()
	ctl.failDeploy = nil
	h := newHandler(rig.store)
	h.client, h.imageID, h.availability, h.hostFits = rig.h.client, rig.h.imageID, rig.h.availability, rig.h.hostFits
	h.replaceBrokenFollowers()
	if len(ctl.created) != 1 || strings.Join(ctl.deleted, ",") != fol.App {
		t.Fatalf("created %v, deleted %v", ctl.created, ctl.deleted)
	}
}

// A resource update that fails moves nothing: the replacement goes again.
func TestRecreateFollowerDropsAReplacementNothingNames(t *testing.T) {
	rig, ctl, _, fol := brokenFollowerRig(t)
	ctl.failPut = errors.New("controller is down")
	rig.h.replaceBrokenFollowers()
	if len(ctl.created) != 1 || strings.Join(ctl.deleted, ",") != ctl.created[0] {
		t.Fatalf("created %v, deleted %v", ctl.created, ctl.deleted)
	}
	if got, err := rig.store.Get(fol.ID); err != nil || !got.AutoFailover {
		t.Fatalf("old follower %+v %v", got, err)
	}
}

// A replacement that cannot start is dropped, and the next try waits longer
// each time.
func TestReplaceBrokenFollowersBacksOff(t *testing.T) {
	rig, ctl, _, fol := brokenFollowerRig(t)
	now := time.Now()
	rig.h.clock = func() time.Time { return now }
	ctl.failScale = errors.New("no room")
	tries := func() int { rig.h.replaceBrokenFollowers(); return len(ctl.created) }
	if tries() != 1 || len(ctl.deleted) == 0 || ctl.deleted[0] != ctl.created[0] {
		t.Fatalf("created %v, deleted %v", ctl.created, ctl.deleted)
	}
	if got := urlApp(ctl.resource("res-fol").Env); got != fol.App {
		t.Fatalf("the resource names %s, want %s", got, fol.App)
	}
	now = now.Add(replaceRetryMin)
	if n := tries(); n != 2 {
		t.Fatalf("%d tries after the first wait", n)
	}
	now = now.Add(replaceRetryMin)
	if n := tries(); n != 2 {
		t.Fatalf("%d tries: the second wait is no longer than the first", n)
	}
	now = now.Add(replaceRetryMin)
	if n := tries(); n != 3 {
		t.Fatalf("%d tries after the second wait", n)
	}
}
