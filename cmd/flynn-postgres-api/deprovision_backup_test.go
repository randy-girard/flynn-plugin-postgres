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
)

// NEW-109: the controller gives a deprovision 10 seconds to answer. A slow
// blobstore must not turn it into a failed destroy.
func TestDeprovisionAnswersWhileBackupsAreDeleted(t *testing.T) {
	const object = "/backups/user:shop/res-1/20261111T120000Z/appdb"
	release, deleted := make(chan struct{}), make(chan string, 10)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/tenant-backups/res-1" && r.Method == http.MethodGet:
			w.WriteHeader(http.StatusNotFound)
		case strings.HasPrefix(r.URL.Path, "/tenant-backups/") && r.Method == http.MethodGet:
			_, _ = io.WriteString(w, `[{"timestamp":"20261111T120000Z","databases":["appdb"]}]`)
		case r.URL.Query().Has("dir"):
			_, _ = io.WriteString(w, "[]")
		case r.Method == http.MethodDelete:
			if r.URL.Path == object {
				<-release
			}
			deleted <- r.URL.Path
		}
	}))
	defer srv.Close()
	t.Setenv("CONTROLLER_URL", srv.URL)
	t.Setenv("BLOBSTORE_URL", srv.URL)
	h := newHandler(postgres.NewStore())
	h.backupResources = func() ([]*ct.Resource, error) {
		return []*ct.Resource{{ID: "res-1", ExternalID: "inst-1", OwnerAccount: "user:shop", Env: map[string]string{"FLYNN_POSTGRES": "postgres-mine"}}}, nil
	}
	answered := make(chan struct{})
	go func() {
		h.deleteResourceBackups("inst-1", "postgres-mine")
		close(answered)
	}()
	select {
	case <-answered:
	case <-time.After(9 * time.Second):
		close(release)
		t.Fatal("the deprovision waits for the blobstore")
	}
	close(release)
	for _, want := range []string{object, "/tenant-backups/res-1/dumps/20261111T120000Z"} {
		select {
		case got := <-deleted:
			if got != want {
				t.Fatalf("deleted %s, want %s", got, want)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("%s was not deleted in the background", want)
		}
	}
}
