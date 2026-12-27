package main

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	ct "github.com/randy-girard/flynn/controller/types"
	"github.com/randy-girard/flynn/pkg/tenantbackup/tenantbackuptest"
)

// A scheduled backup during a restore of an uploaded file stored the half-restored
// database as a good backup (DATA-96). After a promote two resources are on one instance.
func TestFileRestoreKeepsBackupsAway(t *testing.T) {
	const at = "20261227T080000Z"
	mem := tenantbackuptest.NewStatus()
	// The controller's POST /tenant-backups/<resource>/restore/<step>.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct{ Token string }
		_ = json.NewDecoder(r.Body).Decode(&body)
		part := strings.Split(strings.Trim(r.URL.Path, "/"), "/")
		if len(part) != 4 || part[2] != "restore" {
			http.NotFound(w, r)
			return
		}
		ok, err := true, error(nil)
		switch part[3] {
		case "begin":
			ok, err = mem.BeginRestore(part[1], body.Token, time.Now())
		case "end":
			err = mem.EndRestore(part[1], body.Token)
		}
		if err != nil {
			t.Error(err)
		}
		if !ok {
			w.WriteHeader(http.StatusConflict)
		}
	}))
	defer srv.Close()
	t.Setenv("CONTROLLER_URL", srv.URL)
	backup := func(id string) bool {
		_, ok, err := mem.Begin(id, at, "", time.Now())
		if err != nil {
			t.Fatal(err)
		}
		return ok
	}

	h := dashFileHandler(t).(*handler)
	app := h.store.All()[0].App
	other := "pg-other-22222"
	h.appReleaseEnv = func(name string) map[string]string {
		if name != app && name != other {
			return nil
		}
		return map[string]string{"FLYNN_POSTGRES": name, "POSTGRES_USER": "u", "POSTGRES_PASSWORD": "secret", "POSTGRES_DB": "d"}
	}
	h.backupResources = func() ([]*ct.Resource, error) {
		return []*ct.Resource{
			{ID: "res-1", Env: map[string]string{"FLYNN_POSTGRES": app}},
			{ID: "res-2", Env: map[string]string{"FLYNN_POSTGRES": app}},
			{ID: "res-3", Env: map[string]string{"FLYNN_POSTGRES": other}},
		}, nil
	}
	ran := 0
	orig := runRestore
	defer func() { runRestore = orig }()
	runRestore = func(context.Context, string, io.Reader) error {
		ran++
		if backup("res-1") || backup("res-2") {
			t.Error("a backup started during the restore")
		}
		if !backup("res-3") {
			t.Error("no backup of another instance during the restore")
		}
		return nil
	}
	restore := func() *httptest.ResponseRecorder {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, dashFileRequest(context.Background(), "/dashboard/api/restore", "PGDMP"))
		return rec
	}
	if rec := restore(); rec.Code != 200 || ran != 1 {
		t.Fatalf("restore %d %s, ran %d times", rec.Code, rec.Body, ran)
	}
	if !backup("res-2") {
		t.Fatal("no backup after the restore")
	}
	if rec := restore(); rec.Code != http.StatusConflict || ran != 1 {
		t.Fatalf("restore during a backup: %d %s, ran %d times", rec.Code, rec.Body, ran)
	}
}
