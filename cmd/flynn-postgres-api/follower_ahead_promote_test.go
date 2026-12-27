package main

import (
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/randy-girard/flynn-plugin-postgres"
	ct "github.com/randy-girard/flynn/controller/types"
	"github.com/randy-girard/flynn/pkg/plugincaller"
	"github.com/randy-girard/flynn/pkg/tenantbackup"
)

// asPlatformReplica makes r.fol the replica that the plugin made for the primary.
func (r *cutOffRig) asPlatformReplica() {
	rel := r.ctl.releases[r.ctl.current[r.fol.App]]
	rel.Env[postgres.EnvPlatformReplica] = "true"
	delete(rel.Env, postgres.EnvAutoFailover)
	c := *r.fol
	c.PlatformReplica, c.AutoFailover = true, false
	r.store.Forget(r.fol.ID)
	r.fol = r.store.Adopt(&c)
	r.ctl.resources = nil
}

// notedRig is olderVolume after the watch has written the note.
func notedRig(t *testing.T) *cutOffRig {
	r := olderVolume(t)
	r.onRestart = nil
	r.watch(autoFailoverTick)
	if r.note() == "" {
		t.Fatal("no note")
	}
	return r
}

// The message about the only copy names a command, and the command works, also after the
// primary has passed the follower. It says that a dump comes first: the promote restarts the
// follower, and postgres can have written the WAL of the primary over that of the follower.
func TestPromoteOfAFollowerThatHadMore(t *testing.T) {
	for _, platform := range []bool{false, true} {
		for _, wal := range []int64{4000, 5000} {
			r := notedRig(t)
			if platform {
				r.asPlatformReplica()
			}
			r.node(r.leader.App).wal = wal
			said := r.h.lostData(r.leader, r.fol)
			want := []string{"lacks changes", "pg:dump " + r.fol.App, "restart", "pg:promote --force " + r.fol.App}
			if platform {
				want = []string{"lacks changes", "pg_dump", "restart", "task promote " + r.fol.App + " --force", "cluster admin"}
			}
			for _, w := range want {
				if said == nil || !strings.Contains(said.Error(), w) {
					t.Errorf("platform %v: no %q in %v", platform, w, said)
				}
			}
			if _, err := r.h.promoteFollower(r.fol.ID, promoteOptions{}); err == nil || !platform && !strings.Contains(err.Error(), "pg:dump "+r.fol.App) {
				t.Errorf("platform %v, WAL %d, without --force: %v", platform, wal, err)
			}
			res, err := r.h.promoteFollower(r.fol.ID, promoteOptions{Force: true})
			if err != nil {
				t.Errorf("platform %v, WAL %d: %v", platform, wal, err)
				continue
			}
			if res.Promoted.Role != postgres.RolePrimary || !strings.Contains(res.Warning, "dump") {
				t.Errorf("platform %v, WAL %d: %s, warning %q", platform, wal, res.Promoted.Role, res.Warning)
			}
		}
	}
}

// Only a cluster admin may promote the replica of the platform, and not while its primary
// answers and has all its data.
func TestPromoteOfAPlatformReplicaIsForAClusterAdmin(t *testing.T) {
	r := newCutOffRig(t)
	r.asPlatformReplica()
	if _, err := r.h.promoteFollower(r.fol.ID, promoteOptions{Force: true}); err == nil || !strings.Contains(err.Error(), "managed by the cluster") {
		t.Errorf("without a note: %v", err)
	}
	job := &plugincaller.PluginJob{AppID: "id-shop-a", AppName: "shop-a", JobID: "h-1"}
	req := httptest.NewRequest(http.MethodPost, "/databases/"+r.fol.App+"/promote", strings.NewReader(`{"force":true}`))
	if why := r.h.pluginJobAllowed(req, job); why == "" {
		t.Error("the job of an app may promote it")
	}
}

// Another follower is promoted by hand. The other followers restart to follow that one, but not
// one that has changes which no other server has.
func TestAPromoteDoesNotRestartAFollowerThatHadMore(t *testing.T) {
	r := notedRig(t)
	two := r.addFollower(r.leader, false)
	r.node(two.App).replay = 4000
	r.clearOps()
	if _, err := r.h.promoteFollower(two.ID, promoteOptions{}); err != nil {
		t.Fatal(err)
	}
	r.leader = mustGet(t, r.store, two.ID)
	r.node(two.App).wal = 6000
	r.watch(3 * followerCutOff)
	if _, err := r.h.promoteFollower(two.ID, promoteOptions{}); err != nil { // It finishes what is left.
		t.Fatal(err)
	}
	if ops := append(r.opsWith("scale "+r.fol.App), r.opsWith("start "+r.fol.App)...); len(ops) != 0 {
		t.Errorf("restarted: %v", ops)
	}
	if got := mustGet(t, r.store, r.fol.ID); got.LeaderID != two.App && got.LeaderID != two.ID {
		t.Errorf("it follows %s", got.LeaderID)
	}
	r.stays("the only copy of the changes")
}

// Maintenance moves a follower to the current image with a restart.
func TestMaintenanceDoesNotRestartAFollowerThatHadMore(t *testing.T) {
	r := notedRig(t)
	r.ctl.releases[r.ctl.current[r.fol.App]].ArtifactIDs = []string{"img-before"}
	r.clearOps()
	r.now = r.now.Add(time.Hour)
	done := r.h.refreshIsolatedImagesOnly(map[string]struct{}{r.fol.App: {}})
	if ops := r.opsWith("scale " + r.fol.App); len(ops) != 0 {
		t.Errorf("restarted: %v", ops)
	}
	if said := strings.Join(done.Skipped(nil), "\n"); !strings.Contains(said, "pg:dump "+r.fol.App) {
		t.Errorf("maintenance says %q", said)
	}
}

// Its job started again, for example with its host. Postgres replays what the primary sent
// over the follower's own WAL: it follows, with a mix of the data of both. The note stays, and
// no failover goes to it.
func TestTheNoteStaysWhenTheFollowerStartedAgain(t *testing.T) {
	r := notedRig(t)
	leader, fol := r.node(r.leader.App), r.node(r.fol.App)
	leader.wal = 5000
	fol.starts, fol.connects, fol.severed = 1, 1, false
	for range 5 {
		leader.wal += 100
		fol.replay = leader.wal
		r.watch(autoFailoverTick)
	}
	if r.note() == "" {
		t.Error("it can have a mix of the data, and the note is gone")
	}
	if r.h.replicaHealthy(r.fol, r.leader) {
		t.Error("the page says that the primary is protected")
	}
	if behind, why := r.h.failoverTargetBehind(r.fol, leader.wal); !behind || !strings.Contains(why, "primary lacked") {
		fol.severed = true
		if behind, why = r.h.failoverTargetBehind(r.fol, leader.wal); !behind || !strings.Contains(why, "primary lacked") {
			t.Errorf("a failover goes to it: %v %q", behind, why)
		}
	}
}

// The dump of the follower is the one way to get at the changes that is safe.
func TestDumpOfAFollowerThatHadMore(t *testing.T) {
	srv := httptest.NewServer(http.NotFoundHandler())
	defer srv.Close()
	t.Setenv("CONTROLLER_URL", srv.URL)
	r := notedRig(t)
	for _, app := range []string{r.leader.App, r.fol.App} {
		env := r.ctl.releases[r.ctl.current[app]].Env
		env["POSTGRES_USER"], env["POSTGRES_DB"] = "app_shop", "db_shop"
	}
	res := r.ctl.resource("res-fol")
	target, err := r.h.dumpFrom(res)
	if err != nil || target.App != r.fol.App || !tenantbackup.PrimaryRole(target.Role) || !strings.Contains(target.ConnURL, "leader."+r.fol.App+".discoverd") {
		t.Errorf("%+v %v", target, err)
	}
	if _, err := r.h.currentBackups().Create(r.fol.App); err == nil || errors.Is(err, tenantbackup.ErrFollower) {
		t.Errorf("pg:dump: %v, want no answer of the blobstore", err)
	}
	if err := r.h.currentBackups().Restore(r.fol.App, "20261225T020000Z"); !errors.Is(err, tenantbackup.ErrFollower) {
		t.Errorf("a restore goes to a follower: %v", err)
	}
	r.h.client = &noFollowerCtl{r.ctl, r.fol.App}
	if _, err := r.h.dumpFrom(res); err == nil || !strings.Contains(err.Error(), "503") {
		t.Errorf("no answer of the controller: %v", err)
	}
	r.h.client = r.ctl
	r.h.setAhead(r.fol, "")
	if target, err := r.h.dumpFrom(res); !errors.Is(err, tenantbackup.ErrFollower) {
		t.Errorf("a follower without a note is dumped: %+v %v", target, err)
	}
}

// A follower whose volume is lost starts on a new one with a copy of its primary. It has
// nothing of its own then.
func TestTheNoteGoesWithTheVolume(t *testing.T) {
	for _, volume := range []string{"v1", "v2", ""} {
		r := olderVolume(t)
		r.onRestart = nil
		now := "v1"
		r.h.jobs = func(app string) ([]*ct.Job, error) {
			jobs, err := r.ctl.JobList(app)
			for _, j := range jobs {
				if j.VolumeIDs = []string{now}; now == "" {
					j.VolumeIDs = nil
				}
			}
			return jobs, err
		}
		r.watch(autoFailoverTick)
		if r.note() == "" {
			t.Fatal("no note")
		}
		leader, fol := r.node(r.leader.App), r.node(r.fol.App)
		now, fol.starts, fol.connects, fol.severed, leader.wal = volume, 1, 1, false, 5000
		for range 3 {
			fol.replay = leader.wal
			r.watch(autoFailoverTick)
			leader.wal += 100
		}
		if gone := r.note() == ""; gone != (volume == "v2") {
			t.Errorf("volume %q: note %q", volume, r.note())
		}
	}
}

// The user sees the warning of a promote.
func TestTheTaskPrintsTheWarningOfAPromote(t *testing.T) {
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	stderr := os.Stderr
	os.Stderr = w
	printMovedApps([]byte(`{"Warning":"compare it with the dump"}`))
	os.Stderr = stderr
	_ = w.Close()
	if said, _ := io.ReadAll(r); !strings.Contains(string(said), "WARNING: compare it with the dump") {
		t.Errorf("%q", said)
	}
}

// The copy of an upgrade or of a replacement is no resource either. No job of an app can name it.
func TestAMessageAboutWhatIsNoResourceIsForAClusterAdmin(t *testing.T) {
	r := notedRig(t)
	r.ctl.resources = nil
	if err := r.h.lostData(r.leader, r.fol); err == nil || !strings.Contains(err.Error(), "cluster admin") || !strings.Contains(err.Error(), "flynn -a "+r.fol.App+" apps:destroy") {
		t.Error(err)
	}
	r.node(r.leader.App).unreadable = true
	if why, err := r.h.onlyCopy(r.leader, r.fol); err != nil || !errors.Is(why, errLastCopy) {
		t.Errorf("the primary does not answer: %v %v", why, err)
	}
}
