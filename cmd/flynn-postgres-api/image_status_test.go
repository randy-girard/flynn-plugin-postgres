package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/randy-girard/flynn-plugin-postgres"
	"github.com/randy-girard/flynn/pkg/pluginkit/pluginkittest"
)

// NEW-99: a tenant sees that a resource needs maintenance before an action is
// refused for it, in GET /version, pg:info and on the add-on page.
func TestTheImageOfAResourceIsShown(t *testing.T) {
	t.Setenv("DASHBOARD_SSO_OPTIONAL", "1")
	c := pluginkittest.NewImages(postgres.ProcessName, "FLYNN_POSTGRES", postgres.EngineVersion(), "postgresql-meadow-10001", "postgresql-basin-10002", "postgresql-willow-10003", "postgresql-harbor-10004")
	h := newHandler(postgres.NewStore())
	h.client, h.imageID = c, pluginkittest.CurrentImage
	h.store.LoadMissing = func(ref string) *postgres.Instance { return loadLivePostgres(c, ref) }

	rec := httptest.NewRecorder()
	h.version(rec, nil, nil)
	var rep postgres.VersionReport
	if err := json.Unmarshal(rec.Body.Bytes(), &rep); err != nil || len(rep.Instances) != len(c.Labels) {
		t.Fatalf("%v %s", err, rec.Body)
	}
	for _, row := range rep.Instances {
		if got := row.ImageStatus.Label(); got != c.Labels[row.App] || row.Version != postgres.EngineVersion() {
			t.Errorf("GET /version: %s %q, want %q", row.App, got, c.Labels[row.App])
		}
	}

	srv := httptest.NewServer(h)
	defer srv.Close()
	t.Setenv("POSTGRES_PLUGIN_URL", srv.URL)

	for app, want := range c.Labels {
		if out := pluginkittest.Stdout(t, func() error { return runInfoTask(app) }); !strings.Contains(out, "\nimage\t"+want+"\n") {
			t.Errorf("pg:info %s: %s, want image %s", app, out, want)
		}
		c.Attached = app
		req := httptest.NewRequest(http.MethodGet, "/dashboard/", nil)
		req.Header.Set("X-Flynn-Dashboard-App", "demo")
		req.Header.Set("X-Flynn-Dashboard-Permissions", "app:resources:write")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != 200 || !strings.Contains(rec.Body.String(), want) {
			t.Errorf("add-on page of %s: %d, want %q in %s", app, rec.Code, want, rec.Body)
		}
		req.URL.Path = "/dashboard/card"
		rec = httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		c.CheckCard(t, app, "pg", rec.Body.String())
	}
}
