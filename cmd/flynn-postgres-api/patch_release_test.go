package main

import (
	"errors"
	"testing"

	"github.com/randy-girard/flynn-plugin-postgres"
	ct "github.com/randy-girard/flynn/controller/types"
	"github.com/randy-girard/flynn/pkg/pluginkit"
)

// DATA-42: a new patch release in the plugin image reaches an existing
// instance through the image refresh (a new streaming follower takes over),
// and the instance then reports the new version. Images before DATA-42
// recorded only the major version.
func TestPatchReleaseIsAnImageRefresh(t *testing.T) {
	t.Setenv("ENGINE_VERSION", "16.16")
	for _, installed := range []string{"16", "16.9"} {
		rel := &ct.Release{ArtifactIDs: []string{"img-old"}, Env: map[string]string{"ENGINE_VERSION": installed}}
		primary := &postgres.Instance{App: "postgresql-basin-73690", Role: postgres.RolePrimary, EngineVersion: installed}
		if got := imageRefreshAction(primary, rel, "img-new", pluginkit.Backfill{Engine: "postgres"}); got != "swap" {
			t.Errorf("primary on %s: %s, want swap", installed, got)
		}
		follower := &postgres.Instance{App: "postgresql-orchid-80127", Role: postgres.RoleFollower, EngineVersion: installed}
		if got := imageRefreshAction(follower, rel, "img-new", pluginkit.Backfill{Engine: "postgres"}); got != "inplace" {
			t.Errorf("follower on %s: %s, want inplace", installed, got)
		}
	}
	rel := &ct.Release{ArtifactIDs: []string{"img-old"}, Env: map[string]string{"ENGINE_VERSION": "15.4"}}
	if got := imageRefreshAction(&postgres.Instance{App: "postgresql-basin-73690", Role: postgres.RolePrimary}, rel, "img-new", pluginkit.Backfill{Engine: "postgres"}); got != "skip" {
		t.Errorf("another major version: %s, want skip (the engine upgrade owns it)", got)
	}
}

func TestRefreshIsolatedPluginImageStampsEngineVersion(t *testing.T) {
	t.Setenv("ENGINE_VERSION", "16.16")
	ctrl := &fakeInstanceControl{
		apps: []*ct.App{{ID: "a1", Name: "postgresql-basin-73690", Meta: metaOf("postgresql-basin-73690")}},
		releases: []*ct.Release{{
			ID:          "old",
			ArtifactIDs: []string{"img-old"},
			Env:         map[string]string{"ENGINE_VERSION": "16", "POSTGRES_VERSION": "16"},
			Processes:   map[string]ct.ProcessType{postgres.ProcessName: {}},
		}},
		current: map[string]string{"a1": "old"},
	}
	inst := &postgres.Instance{App: "postgresql-basin-73690", Role: postgres.RoleFollower, EngineVersion: "16"}
	if err := refreshIsolatedPluginImage(ctrl, instanceAdoption(), "img-new", inst, nil, pluginkit.Backfill{Engine: "postgres"}); err != nil {
		t.Fatal(err)
	}
	rel, _ := ctrl.GetAppRelease("a1")
	if rel.ArtifactIDs[0] != "img-new" || rel.Env["ENGINE_VERSION"] != "16.16" || rel.Env["POSTGRES_VERSION"] != "16.16" {
		t.Fatalf("release %v reports %v, want 16.16", rel.ArtifactIDs, rel.Env)
	}
}

// Maintenance used to call an instance "already current" while its swap onto
// the new image was running.
func TestMaintenanceReportsTheRunningSwap(t *testing.T) {
	h := newHandler(postgres.NewStore())
	inst, _, err := h.store.Provision(postgres.ProvisionRequest{App: "shop"})
	if err != nil {
		t.Fatal(err)
	}
	stop := make(chan struct{})
	defer close(stop)
	task, err := h.store.StartUpgrade(inst.ID, postgres.UpgradeOptions{AfterFollow: func(*postgres.Instance) error {
		<-stop
		return errors.New("test is over")
	}})
	if err != nil {
		t.Fatal(err)
	}
	started, skipped := h.beginClusterUpgradesOnly(nil)
	if len(started) != 1 || started[0].ID != task.ID || len(skipped) != 0 {
		t.Fatalf("started %v skipped %v, want the running task %s", started, skipped, task.ID)
	}
}
