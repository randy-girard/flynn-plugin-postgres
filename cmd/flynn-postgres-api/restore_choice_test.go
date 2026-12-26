package main

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"testing"

	"github.com/randy-girard/flynn-plugin-postgres"
	"github.com/randy-girard/flynn/pkg/pluginui/pluginuitest"
	"github.com/randy-girard/flynn/pkg/tenantbackup"
)

type restoreCalls struct {
	backupAPI
	stamps  []string
	viewErr error
}

func (r *restoreCalls) Restore(_, timestamp string) error {
	r.stamps = append(r.stamps, timestamp)
	return nil
}

// DATA-38: the newest backup is what the CLI restores without a timestamp. A
// click, or a body that was cut off, does not say so.
func TestRestoreNeedsAChosenBackup(t *testing.T) {
	t.Setenv("DASHBOARD_SSO_OPTIONAL", "1")
	store := postgres.NewStore()
	inst, _, err := store.Provision(postgres.ProvisionRequest{App: "shop-a", Tenant: "shop-a"})
	if err != nil {
		t.Fatal(err)
	}
	h := newHandler(store)
	allowUnauthenticatedAPI = func() bool { return true }
	const page, cli = "/dashboard/api/backups/restore", "/databases/"
	for _, c := range []struct {
		path, body string
		want       []string
	}{
		{page, ``, nil},
		{page, `{}`, nil},
		{page, `{"timestamp":" "}`, nil},
		{page, `{"timestamp":"20261111T1`, nil},
		{page, `{"timestamp":"20261111T120000Z"}`, []string{"20261111T120000Z"}},
		{cli, `{"timestamp":"20261111T1`, nil},
		{cli, `timestamp=20261111T120000Z`, nil},
		{cli, ``, []string{""}},
		{cli, `{}`, []string{""}},
		{cli, `{"timestamp":"20261111T120000Z"}`, []string{"20261111T120000Z"}},
	} {
		calls := &restoreCalls{}
		h.backupAPI = calls
		path := c.path
		if path == cli {
			path += inst.App + "/backups/restore"
		}
		req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(c.body))
		req.Header.Set("X-Flynn-Dashboard-App", "shop-a")
		req.Header.Set("X-Flynn-Dashboard-Permissions", "app:resources:write")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if !slices.Equal(calls.stamps, c.want) || (rec.Code == http.StatusOK) != (c.want != nil) || (c.want == nil && rec.Code != http.StatusBadRequest) {
			t.Errorf("%s %q: %d %s, restored %q", c.path, c.body, rec.Code, rec.Body, calls.stamps)
		}
	}
}

func (r *restoreCalls) View(string) (tenantbackup.View, error) {
	return tenantbackup.View{
		Destination: tenantbackup.Destination{Backend: "s3", Allowed: true},
		Backups:     []tenantbackup.Dump{{Timestamp: "20261112T120000Z", Databases: []string{"bob's"}}, {Timestamp: "20261111T120000Z"}},
	}, r.viewErr
}

func (r *restoreCalls) Create(string) (tenantbackup.Result, error) {
	r.stamps = append(r.stamps, "now")
	return tenantbackup.Result{Timestamp: "20261113T120000Z"}, nil
}

// NEW-159: the dashboard drops the scripts of a page, and these buttons had nothing else.
func TestTheBackupFormsWorkWithoutAScript(t *testing.T) {
	t.Setenv("DASHBOARD_SSO_OPTIONAL", "1")
	store := postgres.NewStore()
	if _, _, err := store.Provision(postgres.ProvisionRequest{App: "shop-a", Tenant: "shop-a"}); err != nil {
		t.Fatal(err)
	}
	h := newHandler(store)
	calls := &restoreCalls{}
	h.backupAPI = calls
	serve := func(req *http.Request, perms string) *httptest.ResponseRecorder {
		req.Header.Set("X-Flynn-Dashboard-App", "shop-a")
		req.Header.Set("X-Flynn-Dashboard-Permissions", perms)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec
	}
	page := serve(httptest.NewRequest(http.MethodGet, "/dashboard/backup", nil), "*").Body.String()
	pluginuitest.CheckButtons(t, page)
	if !strings.Contains(page, "Restore the chosen backup?") {
		t.Error("a restore asks nothing")
	}
	for _, c := range []struct {
		form, stamp, perms string
		code               int
		want               string
		calls              []string
	}{
		{"restore-form", "20261111T120000Z", "app:resources:read", http.StatusForbidden, "", nil},
		{"restore-form", "", "*", 200, "choose a backup to restore", nil},
		{"restore-form", "20261111T120000Z", "*", 200, "The backup 20261111T120000Z is restored.", []string{"20261111T120000Z"}},
		{"backup-form", "", "app:resources:read", http.StatusForbidden, "", nil},
		{"backup-form", "", "*", 200, "The backup 20261113T120000Z is complete.", []string{"now"}},
	} {
		var change url.Values
		if c.form == "restore-form" {
			change = url.Values{"timestamp": {c.stamp}}
		}
		calls.stamps = nil
		rec := serve(pluginuitest.Submit(t, "/dashboard/", page, c.form, change), c.perms)
		if rec.Code != c.code || !strings.Contains(rec.Body.String(), c.want) || !slices.Equal(calls.stamps, c.calls) {
			t.Errorf("%+v: %d, calls %v, %s", c, rec.Code, calls.stamps, rec.Body)
		}
		if rec.Code == 200 && !strings.Contains(rec.Body.String(), `id="restore-form"`) {
			t.Errorf("%+v: the page has no form again", c)
		}
	}

	// The page "Backup" of the dashboard itself, and flynn's own callers, get JSON.
	json := serve(httptest.NewRequest(http.MethodPost, "/dashboard/api/backups", nil), "*")
	if !strings.Contains(json.Header().Get("Content-Type"), "json") || !strings.Contains(json.Body.String(), "20261113T120000Z") {
		t.Errorf("no form: %v %s", json.Header(), json.Body)
	}
	calls.viewErr = errors.New("the list <b>")
	if page := serve(httptest.NewRequest(http.MethodGet, "/dashboard/backup", nil), "*").Body.String(); !strings.Contains(page, "the list &lt;b&gt;") {
		t.Errorf("no list of backups: %s", page)
	}
	store.LoadMissing = nil
	calls.stamps = nil
	for _, form := range []string{"backup-form", "restore-form"} {
		req := pluginuitest.Submit(t, "/dashboard/", page, form, nil)
		req.Header.Set("X-Flynn-Dashboard-App", "another-app")
		req.Header.Set("X-Flynn-Dashboard-Permissions", "*")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if len(calls.stamps) != 0 || !strings.Contains(rec.Body.String(), "Attach a Postgres resource") {
			t.Errorf("%s of an app without a resource: calls %v, %s", form, calls.stamps, rec.Body)
		}
	}
	h.backupAPI = nil
	for _, form := range []string{"backup-form", "restore-form"} {
		if rec := serve(pluginuitest.Submit(t, "/dashboard/", page, form, nil), "*"); !strings.Contains(rec.Body.String(), "backup is not configured") {
			t.Errorf("%s without backups: %s", form, rec.Body)
		}
	}
}
