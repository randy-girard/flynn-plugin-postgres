package main

import (
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	ct "github.com/randy-girard/flynn/controller/types"
)

// NEW-107: a refused backup must show in the command that lists them, and no
// backups must not look like no answer.
func TestBackupsTaskPrintsNoBackupsAndLastFailure(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/databases/res-1/backups" {
			t.Errorf("%s %s", r.Method, r.URL.Path)
		}
		_, _ = io.WriteString(w, `{"backups":[],"status":{"attempt_state":"failed","attempt_finished_at":"2026-12-25T02:00:00Z","attempt_error":"the blobstore is not object storage"}}`)
	}))
	defer srv.Close()
	t.Setenv(ct.PluginJobURLEnv, srv.URL)
	outR, outW, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	was, wasErr := os.Stdout, os.Stderr
	os.Stdout, os.Stderr = outW, outW
	defer func() { os.Stdout, os.Stderr = was, wasErr }()
	err = runPluginTask([]string{"backups", "res-1"})
	outW.Close()
	os.Stdout, os.Stderr = was, wasErr
	got, _ := io.ReadAll(outR)
	if err != nil || !strings.HasPrefix(string(got), "no backups\n") || !strings.Contains(string(got), "last attempt failed at 2026-12-25T02:00:00Z: the blobstore is not object storage") {
		t.Errorf("%v, printed %q", err, got)
	}
}
