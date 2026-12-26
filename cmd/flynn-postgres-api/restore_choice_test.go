package main

import (
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"github.com/randy-girard/flynn-plugin-postgres"
)

type restoreCalls struct {
	backupAPI
	stamps []string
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
