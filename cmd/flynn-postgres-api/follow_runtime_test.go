package main

import (
	"encoding/json"
	"errors"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/randy-girard/flynn-plugin-postgres"
	ct "github.com/randy-girard/flynn/controller/types"
	"github.com/randy-girard/flynn/pkg/dbruntime"
	flynnplugin "github.com/randy-girard/flynn/pkg/plugin"
)

// followCtl is a controller that keeps the provider config of a follow.
type followCtl struct {
	*sizeCtl
	configs []string
	unread  error
}

func (c *followCtl) ListDBRuntimes() (*dbruntime.Catalog, error) {
	if c.unread != nil {
		return nil, c.unread
	}
	return c.sizeCtl.ListDBRuntimes()
}

func (c *followCtl) GetProvider(name string) (*ct.Provider, error) {
	return &ct.Provider{ID: name, Name: name}, nil
}
func (c *followCtl) ProvisionResource(req *ct.ResourceReq) (*ct.Resource, error) {
	c.configs = append(c.configs, string(*req.Config))
	return &ct.Resource{Env: map[string]string{"FLYNN_POSTGRES": "postgresql-fern-33333"}}, nil
}

// NEW-192: pg:follow <instance> --runtime <name> dropped the runtime, and the
// follower had the size of its leader. The arguments are the ones of the action
// in the manifest and then the value of its append, which is what the CLI sends.
func TestFollowCommandSendsItsRuntime(t *testing.T) {
	m, err := flynnplugin.LoadManifest("../..")
	if err != nil {
		t.Fatal(err)
	}
	action := m.CLI.Action("follow")
	if action == nil || action.Append != "--runtime" {
		t.Fatalf("the follow action does not take --runtime: %+v", action)
	}
	const leader = "postgresql-leader-11111"
	args, err := flynnplugin.InterpolateAll(action.Args, flynnplugin.Interp{Resource: leader, AppName: "shop"})
	if err != nil {
		t.Fatal(err)
	}
	for _, runtime := range []string{"large", ""} {
		ctl := &followCtl{sizeCtl: newSizeCtl(t, false)}
		h := newHandler(postgres.NewStore())
		h.client = ctl
		srv := httptest.NewServer(h)
		t.Cleanup(srv.Close)
		t.Setenv("POSTGRES_PLUGIN_URL", srv.URL)
		task := append([]string{}, args[2:]...) // without /bin/flynn-postgres-api task
		if runtime != "" {
			task = append(task, runtime)
		}
		if err := runPluginTask(append(task, "--auto-failover")); err != nil {
			t.Fatalf("%q: %v", runtime, err)
		}
		var cfg provisionBody
		if len(ctl.configs) != 1 || json.Unmarshal([]byte(ctl.configs[0]), &cfg) != nil {
			t.Fatalf("%q: provider configs %v", runtime, ctl.configs)
		}
		if cfg.App != "shop" || cfg.Follow != leader || cfg.Runtime != runtime || !cfg.AutoFailover {
			t.Errorf("%q: provider config %+v", runtime, cfg)
		}
	}
}

// A runtime that is larger than the one of the leader gives the follower its
// memory and the settings for it.
func TestStartFollowerOnALargerRuntime(t *testing.T) {
	ctl := newSizeCtl(t, false)
	leader := customLeader(ctl)
	large, _ := ctl.cat.Find(dbruntime.EnginePostgres, "large")
	fol := &postgres.Instance{App: "postgresql-follow-44444", Role: postgres.RoleFollower, LeaderID: leader.App, Runtime: "large"}
	if err := startIsolatedInstance(ctl, "00000000-0000-0000-0000-0000000000aa", fol, leader, nil, func(string, time.Duration) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if cpu, mem := procLimits(t, ctl.lastProcess(t)); cpu != large.CPU || mem != large.Memory {
		t.Fatalf("follower limits cpu %d mem %d, want %d and %d", cpu, mem, large.CPU, large.Memory)
	}
	want := dbruntime.EngineMemoryEnv(dbruntime.EnginePostgres, large.Memory)[dbruntime.EnvSharedBuffers]
	if got := ctl.lastEnv(t)[dbruntime.EnvSharedBuffers]; got == "" || got != want {
		t.Fatalf("follower shared_buffers %q, want %q", got, want)
	}
}

// A runtime that nobody published gave the follower the size of its leader
// without a word.
func TestFollowRefusesAnUnknownRuntime(t *testing.T) {
	ctl := &followCtl{sizeCtl: newSizeCtl(t, false)}
	h := newHandler(postgres.NewStore())
	h.client = ctl
	post := func(runtime string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest("POST", "/databases/postgresql-leader-11111/follow", strings.NewReader(`{"app":"shop","runtime":"`+runtime+`"}`)))
		return w
	}
	for _, name := range []string{"larg", "custom", "Not a name"} {
		if w := post(name); w.Code != 400 || !strings.Contains(strings.ToLower(w.Body.String()), strings.ToLower(name)) {
			t.Errorf("%s: %d %s", name, w.Code, w.Body.String())
		}
	}
	ctl.unread = errors.New("no answer")
	if w := post("large"); w.Code != 503 {
		t.Errorf("the runtimes are not readable: %d %s", w.Code, w.Body.String())
	}
	if len(ctl.configs) != 0 {
		t.Fatalf("provisioned %v", ctl.configs)
	}
}
