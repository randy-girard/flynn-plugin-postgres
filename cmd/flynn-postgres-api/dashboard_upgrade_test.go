package main

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/randy-girard/flynn-plugin-postgres"
	"github.com/randy-girard/flynn-plugin-postgres/internal/dashui"
	ct "github.com/randy-girard/flynn/controller/types"
)

// press sends a form of the Followers page of the app shop.
func press(h *handler, form url.Values) (string, error) {
	r := httptest.NewRequest(http.MethodPost, "/dashboard/replication", strings.NewReader(form.Encode()))
	r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	return h.dashReplicationResult(r, &dashui.Session{AppID: "shop", AppName: "shop"})
}

func followersPage(h *handler) string {
	rec := httptest.NewRecorder()
	h.dashReplication(rec, httptest.NewRequest(http.MethodGet, "/dashboard/replication", nil), &dashui.Session{AppID: "shop", AppName: "shop"})
	_, page, _ := strings.Cut(rec.Body.String(), "<body")
	return page
}

func buttonRig(t *testing.T) (rig *promoteRig, two *handler, leader, fol *postgres.Instance, logged *[]string) {
	t.Helper()
	settle := imageSwapSettle
	imageSwapSettle = 0
	t.Cleanup(func() { imageSwapSettle = settle })
	rig, two, leader, fol = overlapRig(t, false)
	rig.store.SetLiveProgress(nil) // a copy is complete when its job has started
	logged = &[]string{}
	write := writeResourceLog
	writeResourceLog = func(_ *handler, app, line string) { *logged = append(*logged, app+" "+line) }
	t.Cleanup(func() { swapWatches.Wait(); writeResourceLog = write })
	return rig, two, leader, fol, logged
}

// The question of the button, and the README, say that the old instance stays,
// stopped, for 7 days. The upgrade deleted it at once (NEW-200).
func TestTheUpgradeButtonKeepsTheOldInstance(t *testing.T) {
	rig, _, leader, _, _ := buttonRig(t)
	rig.onRestart = func(app string, _ *ct.Release) { rig.node(app).replay = 6000 }
	msg, err := press(rig.h, url.Values{"action": {"upgrade"}, "instance": {leader.App}})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(msg, "The old instance stays, stopped, for 7 days") {
		t.Error(msg)
	}
	task := rig.store.LatestUpgrade(leader.ID)
	upgradeEnds(t, rig.store, task.ID)
	if task, _ = rig.store.GetTask(task.ID); task.Status != postgres.TaskDone {
		t.Fatalf("%s: %s", task.Status, task.Error)
	}
	if app, err := rig.ctl.GetApp(leader.App); err != nil || app.ID == "id-"+leader.App {
		t.Errorf("no new primary: %+v, %v", app, err)
	}
	if app, err := rig.ctl.GetApp("id-" + leader.App); err != nil || app.Name != leader.App+"-retired1" || rig.jobs(app.ID) != 0 {
		t.Errorf("the old primary: %+v, %v", app, err)
	}
}

// The page said nothing when an upgrade failed, and not that one runs in the
// other API process. The log of the instance had none of it.
func TestTheFollowersPageShowsAnUpgradeAndItsFailure(t *testing.T) {
	rig, two, leader, fol, logged := buttonRig(t)
	copying, goOn := make(chan struct{}), make(chan struct{})
	rig.onRestart = func(app string, _ *ct.Release) {
		if app != leader.App && app != fol.App {
			close(copying)
			<-goOn
		}
	}
	button := `value="upgrade"`
	if page := followersPage(rig.h); !strings.Contains(page, button) || strings.Contains(page, "failed:") {
		t.Fatalf("before: %s", page)
	}
	upgrade := url.Values{"action": {"upgrade"}, "instance": {leader.App}}
	if _, err := press(rig.h, upgrade); err != nil {
		t.Fatal(err)
	}
	<-copying
	for i, h := range []*handler{rig.h, two} {
		if page := followersPage(h); strings.Contains(page, button) || !strings.Contains(page, `<span class="pill">`) || strings.Contains(page, "failed:") {
			t.Errorf("process %d, during the upgrade: %s", i+1, page)
		}
		if _, err := press(h, upgrade); err == nil || !strings.Contains(err.Error(), "upgrad") {
			t.Errorf("process %d, a second upgrade: %v", i+1, err)
		}
	}
	rig.mu.Lock()
	rig.nodes[leader.App].unreadable = true
	rig.mu.Unlock()
	close(goOn)
	upgradeEnds(t, rig.store, rig.store.LatestUpgrade(leader.ID).ID)
	swapWatches.Wait()
	task := rig.store.LatestUpgrade(leader.ID)
	if page := followersPage(rig.h); task.Error == "" || !strings.Contains(page, button) || !strings.Contains(page, "The upgrade of "+leader.App+", started ") {
		t.Errorf("after the failure %+v: %s", task, page)
	}
	if got := strings.Join(*logged, "\n"); !strings.Contains(got, leader.App+" ") || !strings.Contains(got, "err="+task.Error) {
		t.Errorf("logged %q", got)
	}
	if app, err := rig.ctl.GetApp(leader.App); err != nil || app.Meta[imageSwapMetaKey] != "" {
		t.Errorf("a claim stops the next upgrade: %+v, %v", app, err)
	}
}

func TestTheUpgradeButtonIsRefused(t *testing.T) {
	rig, _, leader, fol, logged := buttonRig(t)
	rig.ctl.resources[1].Apps = []string{"shop"}
	for _, tc := range []struct {
		name, app, want string
		copied          bool
	}{
		{name: "a follower", app: fol.App, want: postgres.ErrNotPrimary.Error()},
		{name: "the copy of the last is left", app: leader.App, copied: true, want: fol.App + ", which was made to take its place, is still there"},
	} {
		if tc.copied {
			rig.ctl.resources = rig.ctl.resources[:1]
			rig.ctl.releases[rig.ctl.current[fol.App]].ArtifactIDs = []string{controllerArtifactID(rig.h.rolloutImageID())}
		}
		if _, err := press(rig.h, url.Values{"action": {"upgrade"}, "instance": {tc.app}}); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: %v", tc.name, err)
		}
		if len(*logged) != 0 || rig.store.LatestUpgrade(leader.ID) != nil {
			t.Errorf("%s: it started: %v", tc.name, *logged)
		}
	}
}
