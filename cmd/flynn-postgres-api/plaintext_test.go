package main

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/randy-girard/flynn-plugin-postgres"
	"github.com/randy-girard/flynn-plugin-postgres/internal/dashui"
	"github.com/randy-girard/flynn-plugin-postgres/internal/pgtest"
	"github.com/randy-girard/flynn/pkg/pluginkit/pluginkittest"
)

// withoutTLS lets the servers of the rig say that these clients are connected without TLS.
func (r *promoteRig) withoutTLS(clients string, err error) {
	sql := runSQL
	r.t.Cleanup(func() { runSQL = sql })
	runSQL = func(connURL, query string) (string, error) {
		if query == sqlPlaintextClients {
			return clients, err
		}
		return sql(connURL, query)
	}
}

// DATA-36: an instance refuses clients without TLS from its next start on a new image. Before
// that pg:info tells whom this will hit.
func TestInfoTellsWhoConnectsWithoutTLS(t *testing.T) {
	rig, leader, _ := newPromoteRig(t, false)
	api := httptest.NewServer(rig.h)
	t.Cleanup(api.Close)
	t.Setenv("POSTGRES_PLUGIN_URL", api.URL)
	info := func() string {
		out := pluginkittest.Stdout(t, func() error { return runInfoTask(leader.App) })
		_, line, _ := strings.Cut(out, "\ntls\t")
		line, _, _ = strings.Cut(line, "\n")
		return line
	}
	rig.withoutTLS("app_a from 10.1.2.3 (worker)\nro_b from 10.1.2.4", nil)
	if got := info(); got != "not required until pg:maintenance; connected without TLS now: app_a from 10.1.2.3 (worker), ro_b from 10.1.2.4" {
		t.Errorf("an older image: %q", got)
	}
	rig.withoutTLS("", nil)
	if got := info(); got != "not required until pg:maintenance; no client is connected without TLS now" {
		t.Errorf("an older image, with TLS in every client: %q", got)
	}
	rig.withoutTLS("", errors.New("connection refused"))
	if got := info(); got != "not required until pg:maintenance" {
		t.Errorf("an older image that does not answer: %q", got)
	}
	rig.change(leader.App, func(rec *postgres.InstanceRecord) { rec.TLSOnly = true })
	rig.withoutTLS("app_a from 10.1.2.3", nil)
	if got := info(); got != "required" {
		t.Errorf("the current image: %q", got)
	}
	rig.records.SetDown(true)
	if got := info(); got != "" {
		t.Errorf("discoverd does not answer: %q", got)
	}
}

// The commands that make an instance refuse such clients say so before they do it.
func TestMaintenanceAndUpgradeWarnAboutClientsWithoutTLS(t *testing.T) {
	const clients = "app_a from 10.1.2.3"
	warns := func(what, said, app string, want bool) {
		t.Helper()
		if got := strings.Contains(said, app+" refuses clients without TLS (sslmode=disable) after this. Connected without TLS now: "+clients+". They need TLS, for most drivers sslmode=require"); got != want {
			t.Errorf("%s: warns %v, want %v: %s", what, got, want, said)
		}
	}
	for _, tlsOnly := range []bool{false, true} {
		rig, leader, fol := newPromoteRig(t, false)
		rig.ctl.listApps = true
		rig.h.client = &oldCtl{promoteCtl: rig.ctl}
		for _, app := range []string{leader.App, fol.App} {
			rig.ctl.releases[rig.ctl.current[app]].ArtifactIDs = []string{oldImage}
			rig.change(app, func(rec *postgres.InstanceRecord) { rec.TLSOnly = tlsOnly })
		}
		rig.withoutTLS(clients, nil)
		_, _, notes := maintain(t, rig.h, fol.App)
		warns("maintenance of a follower", notes, fol.App, !tlsOnly)
		rig.store.Forget(fol.ID) // Without a resource it looks like a copy that was left behind.
		_, _ = rig.ctl.DeleteApp(fol.App)
		_, _, notes = maintain(t, rig.h, leader.App)
		warns("maintenance of a primary", notes, leader.App, !tlsOnly)
		rig.swapEnds(leader.App)
		// The rig starts it like an older image.
		rig.change(leader.App, func(rec *postgres.InstanceRecord) { rec.TLSOnly = tlsOnly })

		rec := rig.post("/databases/"+leader.ID+"/upgrade", "{}")
		var task struct{ ID, Notice string }
		if err := json.Unmarshal(rec.Body.Bytes(), &task); err != nil || rec.Code != http.StatusAccepted || task.ID == "" {
			t.Fatalf("%d %s (%v)", rec.Code, rec.Body, err)
		}
		warns("upgrade", task.Notice, leader.App, !tlsOnly)
		waitForTaskEnd(t, rig, task.ID)
	}
}

func waitForTaskEnd(t *testing.T, r *promoteRig, id string) {
	t.Helper()
	eventually(t, "the task ends", func() bool {
		task, err := r.store.GetTask(id)
		return err == nil && (task.Status == postgres.TaskDone || task.Status == postgres.TaskFailed)
	})
}

// The page says what is true for each instance.
func TestOverviewSaysWhetherTLSIsRequired(t *testing.T) {
	rig, leader, fol := newPromoteRig(t, false)
	rig.change(leader.App, func(rec *postgres.InstanceRecord) { rec.TLSOnly = true })
	for app, want := range map[string]string{
		leader.App: "TLS: required. The attachment URLs use <code>sslmode=require</code>, and the server refuses a client that asks for a connection without TLS.",
		fol.App:    "TLS: on, and required after the next <code>pg:maintenance</code>. Until then the server also accepts a client that asks for a connection without TLS",
	} {
		page := rig.h.overviewHTML([]*postgres.Instance{rig.store.Known(app)})
		if !strings.Contains(page, want) || strings.Count(page, "TLS: ") != 1 {
			t.Errorf("%s: %s", app, page)
		}
	}
	card := func() string {
		rec := httptest.NewRecorder()
		rig.h.dashCard(rec, nil, &dashui.Session{AppID: "shop-a", AppName: "shop-a"})
		var card struct{ Details map[string]string }
		if err := json.Unmarshal(rec.Body.Bytes(), &card); err != nil {
			t.Fatal(err)
		}
		return card.Details["tls"]
	}
	if got := card(); got != "on" {
		t.Errorf("the card with an instance on an older image says %q", got)
	}
	rig.change(fol.App, func(rec *postgres.InstanceRecord) { rec.TLSOnly = true })
	if got := card(); got != "required" {
		t.Errorf("the card says %q", got)
	}
}

// The query on a real server. The login has the rights of the login of an app.
func TestPlaintextClientsOnARealServer(t *testing.T) {
	b := newBundle(t, "postgresql-oak-10000")
	s := pgtest.StartTLS(t, b.ServerCert, b.ServerKey)
	url := s.Resource("plain")
	s.SetRules("host all all all md5\n")
	ask := func(params string) string {
		out, err := runSQL(s.HostURL(url, params), sqlPlaintextClients)
		if err != nil {
			t.Fatal(err)
		}
		return strings.TrimSpace(out)
	}
	if got := ask("sslmode=require&application_name=me"); got != "" {
		t.Errorf("a client with TLS: %q", got)
	}
	got := ask("sslmode=disable&application_name=me")
	if !strings.HasPrefix(got, "app_plain from ") || !strings.HasSuffix(got, " (me)") || strings.Contains(got, "/32") {
		t.Errorf("a client without TLS: %q", got)
	}
	if got := ask("sslmode=disable&application_name="); strings.Contains(got, "(") {
		t.Errorf("a client without a name: %q", got)
	}
	if out, err := runSQL(url, sqlPlaintextClients); err != nil || out != "" {
		t.Errorf("a client in the job: %q (%v)", out, err)
	}
}
