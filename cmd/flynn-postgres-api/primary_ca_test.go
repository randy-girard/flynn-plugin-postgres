package main

import (
	"strings"
	"testing"
	"time"

	"github.com/randy-girard/flynn-plugin-postgres"
	ct "github.com/randy-girard/flynn/controller/types"
)

func newBundle(t *testing.T, app string) *postgres.TLSBundle {
	t.Helper()
	b, err := postgres.GenerateTLSBundle(postgres.TLSHosts(app))
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// certify gives app a certificate, as if it had started with one, and returns its CA.
func (r *promoteRig) certify(app string) string {
	r.t.Helper()
	b := newBundle(r.t, app)
	r.ctl.mu.Lock()
	defer r.ctl.mu.Unlock()
	env := r.ctl.releases[r.ctl.current[r.ctl.key(app)]].Env
	env[postgres.EnvTLSCACert], env[postgres.EnvTLSServerCert], env[postgres.EnvTLSServerKey] = b.CACert, b.ServerCert, b.ServerKey
	return strings.TrimSpace(b.CACert)
}

// wantPrimaryCA checks which primary the release of app verifies. An empty of is none.
func (r *promoteRig) wantPrimaryCA(what, app, of, ca string) {
	r.t.Helper()
	env := r.ctl.currentRelease(r.t, app).Env
	if got := env[postgres.EnvPrimaryCAOf]; got != of || env[postgres.EnvPrimaryCA] != ca {
		r.t.Errorf("%s: %s knows the CA %.40q of %q, want %.40q of %q", what, app, env[postgres.EnvPrimaryCA], got, ca, of)
	}
	if of != "" && env["FLYNN_POSTGRES_LEADER"] != of {
		r.t.Errorf("%s: %s follows %q and knows the CA of %q", what, app, env["FLYNN_POSTGRES_LEADER"], of)
	}
}

// DATA-36: a new follower knows the CA of its primary, so its base backup and its WAL stream
// verify it. The URL itself stays as an older image needs it. What the release of the primary
// has counts, not what this process remembers: with an earlier CA it could not connect.
func TestNewFollowerKnowsTheCAOfItsPrimary(t *testing.T) {
	sql := runSQL
	t.Cleanup(func() { readerDrops.Wait(); runSQL = sql })
	runSQL = func(string, string) (string, error) { return "", nil }
	for _, remembered := range []string{"CA of the primary\n", "an earlier CA"} {
		leader, fol := readerFollowerPair()
		leader.TLSCA = remembered
		ctrl := &fakeInstanceControl{
			apps:     []*ct.App{{ID: leader.App, Name: leader.App, Meta: metaOf(leader.App)}},
			releases: []*ct.Release{{ID: "of-the-primary", Env: map[string]string{postgres.EnvTLSCACert: "CA of the primary\n"}, Processes: map[string]ct.ProcessType{postgres.ProcessName: {}}}},
			current:  map[string]string{leader.App: "of-the-primary"},
		}
		if err := startIsolatedInstance(ctrl, "img-1", fol, leader, nil, func(string, time.Duration) error { return nil }); err != nil {
			t.Fatal(err)
		}
		env := ctrl.releases[len(ctrl.releases)-1].Env
		if env[postgres.EnvPrimaryCA] != "CA of the primary" || env[postgres.EnvPrimaryCAOf] != leader.App {
			t.Errorf("remembered %q: CA %q of %q", remembered, env[postgres.EnvPrimaryCA], env[postgres.EnvPrimaryCAOf])
		}
		if u := env["FLYNN_POSTGRES_PRIMARY_URL"]; !strings.HasSuffix(u, "?sslmode=require") {
			t.Errorf("an older image cannot use %q", u)
		}
		if env[postgres.EnvTLSCACert] == env[postgres.EnvPrimaryCA] {
			t.Error("the follower has the certificate of its primary")
		}
	}
}

// The other followers of a promoted instance verify the new primary, and the promoted one
// follows nobody.
func TestPromoteGivesTheOtherFollowersTheCAOfTheNewPrimary(t *testing.T) {
	rig, leader, fol := newPromoteRig(t, false)
	rig.ctl.listApps = true
	third := rig.addFollower(leader, false)
	old := rig.certify(leader.App)
	ca := rig.certify(fol.App)
	for _, app := range []string{fol.App, third.App} {
		env := rig.ctl.releases[rig.ctl.current[app]].Env
		env[postgres.EnvPrimaryCA], env[postgres.EnvPrimaryCAOf] = old, leader.App
	}
	if _, err := rig.h.promoteFollower(fol.ID, promoteOptions{}); err != nil {
		t.Fatal(err)
	}
	rig.wantPrimaryCA("after the promote", third.App, fol.App, ca)
	rig.wantPrimaryCA("after the promote", fol.App, "", "")
}

// Maintenance moves a follower of an older plugin onto the current image. That image can
// verify the primary, so the release gets its CA.
func TestMaintenanceGivesAFollowerTheCAOfItsPrimary(t *testing.T) {
	rig, leader, fol := newPromoteRig(t, false)
	ca := rig.certify(leader.App)
	rig.ctl.releases[rig.ctl.current[fol.App]].ArtifactIDs = []string{oldImage}
	if err := rig.h.refreshInstanceImage(fol); err != nil {
		t.Fatal(err)
	}
	rig.wantPrimaryCA("after the maintenance", fol.App, leader.App, ca)
}

// DATA-36: the followers go on with the upgraded primary until each has its new copy. They
// verify it, so it has to keep the certificate of the one before.
func TestUpgradedPrimaryKeepsTheCertificateItsFollowersKnow(t *testing.T) {
	for name, tc := range map[string]struct {
		change func(env map[string]string)
		kept   bool
	}{
		"as it is":          {func(map[string]string) {}, true},
		"no certificate":    {func(env map[string]string) { delete(env, postgres.EnvTLSServerCert) }, false},
		"for another name":  {func(env map[string]string) { setBundle(env, newBundle(t, "postgresql-oak-1")) }, false},
		"the key of others": {func(env map[string]string) { env[postgres.EnvTLSServerKey] = newBundle(t, "x").ServerKey }, false},
	} {
		t.Run(name, func(t *testing.T) {
			rig, leader := upgradeRig(t)
			rig.certify(leader.App)
			env := rig.ctl.releases[rig.ctl.current[leader.App]].Env
			tc.change(env)
			before := env[postgres.EnvTLSCACert]
			opts := rig.h.upgradeOptions(postgres.ModeLogical, "")
			sw := opts.Switch
			opts.Switch = func(fol, leader *postgres.Instance) error {
				rig.certify(fol.App)
				return sw(fol, leader)
			}
			if _, _, err := rig.runUpgrade(leader, opts); err != nil {
				t.Fatal(err)
			}
			now := rig.ctl.currentRelease(t, leader.App)
			if kept := strings.TrimSpace(now.Env[postgres.EnvTLSCACert]) == strings.TrimSpace(before); kept != tc.kept {
				t.Errorf("kept %v, want %v", kept, tc.kept)
			}
			if postgres.BundleOf(now.Env, leader.App, time.Now()) == nil {
				t.Error("the new primary has no valid certificate for its name")
			}
		})
	}
}

func setBundle(env map[string]string, b *postgres.TLSBundle) {
	env[postgres.EnvTLSCACert], env[postgres.EnvTLSServerCert], env[postgres.EnvTLSServerKey] = b.CACert, b.ServerCert, b.ServerKey
}

// An unfollowed copy has no primary to verify.
func TestUnfollowForgetsTheCAOfThePrimary(t *testing.T) {
	rig, leader, fol := newPromoteRig(t, false)
	env := rig.ctl.releases[rig.ctl.current[fol.App]].Env
	env[postgres.EnvPrimaryCA], env[postgres.EnvPrimaryCAOf] = rig.certify(leader.App), leader.App
	if _, err := rig.h.unfollowFollower(fol.ID); err != nil {
		t.Fatal(err)
	}
	rig.wantPrimaryCA("after the unfollow", fol.App, "", "")
}
