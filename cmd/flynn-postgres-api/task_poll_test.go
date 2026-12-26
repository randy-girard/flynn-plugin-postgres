package main

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/randy-girard/flynn-plugin-postgres"
	ct "github.com/randy-girard/flynn/controller/types"
	"github.com/randy-girard/flynn/pkg/plugincaller"
)

// The switch of pg:upgrade gives the resource name to the new instance and
// another one to the old primary that the task was started for. The job reads
// its task before, during and after that (NEW-101).
func TestJobCanPollUpgradeTaskAfterSwitchover(t *testing.T) {
	f := newJobAuthHandler(t)
	f.store.SetLiveProgress(nil)
	name := f.mine.App
	type step struct{ at, resume chan struct{} }
	newStep := func() step { return step{make(chan struct{}), make(chan struct{})} }
	stop := func(s step) {
		close(s.at)
		<-s.resume
	}
	copied, switched, promoted := newStep(), newStep(), newStep()
	task, err := f.store.StartUpgrade(f.mine.ID, postgres.UpgradeOptions{
		AfterFollow: func(*postgres.Instance) error {
			stop(copied)
			return nil
		},
		Switch: func(fol, leader *postgres.Instance) error {
			leader.App, fol.App = name+"-retired1", name
			// The watch sees the new names, and not the old primary any more.
			f.store.Forget(leader.ID)
			f.store.Forget(fol.ID)
			f.store.Adopt(fol)
			stop(switched)
			return nil
		},
		AfterPromote: func(*postgres.PromoteResult) error {
			stop(promoted)
			return nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	poll := func(when string) {
		t.Helper()
		uri := "/tasks/" + task.ID
		if got, body := serveCode(f.h, jobRequest(t, "GET", uri, nil, jobTestPlugin, f.shop)); got != http.StatusOK {
			t.Errorf("%s: %d %s", when, got, body)
		}
		other := plugincaller.PluginJob{AppID: "other-id", AppName: "other", JobID: "h-j2"}
		if got, _ := serveCode(f.h, jobRequest(t, "GET", uri, nil, jobTestPlugin, other)); !refused(got) {
			t.Errorf("%s: another app's job read the task: %d", when, got)
		}
	}
	for _, s := range []struct {
		when string
		step
	}{{"before the switch", copied}, {"in the switch", switched}, {"after the switch", promoted}} {
		select {
		case <-s.at:
		case <-time.After(10 * time.Second):
			t.Fatalf("the upgrade did not come to %q", s.when)
		}
		poll(s.when)
		close(s.resume)
	}
	upgradeEnds(t, f.store, task.ID)
	poll("when it is done")
	if got, err := f.store.GetTask(task.ID); err != nil || got.Status != postgres.TaskDone {
		t.Errorf("task %+v: %v", got, err)
	}
}

// Only the API process that started an upgrade knows its task: the start and
// the polls go to the leader, not to any of them (NEW-101).
func TestUpgradeTaskStaysOnOneAPIProcess(t *testing.T) {
	var calls []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls = append(calls, r.Method+" "+r.URL.Path)
		status := `"pending"`
		if r.Method == http.MethodPost {
			w.WriteHeader(http.StatusAccepted)
		} else {
			status = `"done"`
		}
		task := `{"id":"upg-1","status":` + status + `}`
		if r.URL.Path == "/any/cluster/maintenance" || r.URL.Path == "/leader/cluster/maintenance" {
			task = `{"tasks":[` + task + `]}`
		}
		_, _ = io.WriteString(w, task)
	}))
	defer srv.Close()
	t.Setenv("POSTGRES_PLUGIN_URL", "")
	t.Setenv(ct.PluginJobURLEnv, srv.URL+"/any")
	t.Setenv(ct.PluginJobLeaderURLEnv, srv.URL+"/leader")
	t.Setenv(ct.PluginJobTokenEnv, "job-token")
	if err := runPluginTask([]string{"upgrade", "postgresql-mine"}); err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(calls, ", "); got != "POST /leader/databases/postgresql-mine/upgrade, GET /leader/tasks/upg-1" {
		t.Errorf("calls: %s", got)
	}

	// pg:maintenance starts an upgrade too, and follows it.
	calls = nil
	if err := runPluginTask([]string{"maintenance", "postgresql-mine"}); err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(calls, ", "); got != "POST /leader/cluster/maintenance, GET /leader/tasks/upg-1" {
		t.Errorf("calls of a maintenance: %s", got)
	}

	t.Setenv(ct.PluginJobLeaderURLEnv, "")
	if got := pluginLeaderBase(); got != "http://leader.postgres-plugin.discoverd" {
		t.Errorf("operator's base %q", got)
	}
	t.Setenv("POSTGRES_PLUGIN_URL", "http://127.0.0.1:1/")
	if got := pluginLeaderBase(); got != "http://127.0.0.1:1" {
		t.Errorf("base from POSTGRES_PLUGIN_URL %q", got)
	}
}
