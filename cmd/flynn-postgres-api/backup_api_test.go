package main

import (
	"context"
	"errors"
	"github.com/randy-girard/flynn/pkg/tenantbackup"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/inconshreveable/log15"
	"github.com/randy-girard/flynn-plugin-postgres"
	ct "github.com/randy-girard/flynn/controller/types"
	"github.com/randy-girard/flynn/pkg/pluginui"
	"os"
	"path/filepath"
	"time"
)

func TestFileDumpWhenBlobstoreIsNotObjectStorage(t *testing.T) {
	t.Setenv("DASHBOARD_SSO_OPTIONAL", "1")
	orig := runDump
	runDump = func(_ context.Context, _ string, w io.Writer) error {
		_, err := io.WriteString(w, "PGDMP")
		return err
	}
	t.Cleanup(func() { runDump = orig })
	store := postgres.NewStore()
	if _, _, err := store.Provision(postgres.ProvisionRequest{App: "shop-a", Tenant: "shop-a"}); err != nil {
		t.Fatal(err)
	}
	h := newHandler(store)
	req := httptest.NewRequest(http.MethodPost, "/dashboard/api/dump", nil)
	req.Header.Set("X-Flynn-Dashboard-App", "shop-a")
	req.Header.Set("X-Flynn-Dashboard-Permissions", "app:resources:write")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 200 || rec.Header().Get("Content-Disposition") == "" || !strings.Contains(rec.Body.String(), "PGDMP") {
		t.Fatalf("file dump %d %q %s", rec.Code, rec.Header().Get("Content-Disposition"), rec.Body.String())
	}
}

func TestDashBackupDoesNotDownloadAFile(t *testing.T) {
	t.Setenv("DASHBOARD_SSO_OPTIONAL", "1")
	store := postgres.NewStore()
	if _, _, err := store.Provision(postgres.ProvisionRequest{App: "shop-a", Tenant: "shop-a"}); err != nil {
		t.Fatal(err)
	}
	h := newHandler(store)
	req := httptest.NewRequest(http.MethodGet, "/dashboard/backup", nil)
	req.Header.Set("X-Flynn-Dashboard-App", "shop-a")
	req.Header.Set("X-Flynn-Dashboard-Permissions", "app:resources:write")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	body := rec.Body.String()
	if rec.Code != 200 || !strings.Contains(body, "Backups are unavailable") || strings.Contains(body, "Download dump") || strings.Contains(body, `type="file"`) {
		t.Fatalf("backup page %d %s", rec.Code, body)
	}
	req = httptest.NewRequest(http.MethodGet, "/dashboard/api/dump", nil)
	req.Header.Set("X-Flynn-Dashboard-App", "shop-a")
	req.Header.Set("X-Flynn-Dashboard-Permissions", "app:resources:write")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code == 200 || strings.Contains(rec.Body.String(), "-- flynn postgres dump") || rec.Header().Get("Content-Disposition") != "" {
		t.Fatalf("dump endpoint still returned a file: %d %s %q", rec.Code, rec.Body.String(), rec.Header().Get("Content-Disposition"))
	}
	req = httptest.NewRequest(http.MethodPost, "/dashboard/api/restore", strings.NewReader("not-a-file"))
	req.Header.Set("X-Flynn-Dashboard-App", "shop-a")
	req.Header.Set("X-Flynn-Dashboard-Permissions", "app:resources:write")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code == 200 || rec.Header().Get("Content-Disposition") != "" {
		t.Fatalf("restore endpoint accepted a file: %d %s", rec.Code, rec.Body.String())
	}
}

func TestBackupAPIUsesTheCatalog(t *testing.T) {
	t.Setenv("DASHBOARD_SSO_OPTIONAL", "1")
	store := postgres.NewStore()
	inst, _, err := store.Provision(postgres.ProvisionRequest{App: "shop-a", Tenant: "shop-a"})
	if err != nil {
		t.Fatal(err)
	}
	h := newHandler(store)
	h.backupAPI = &recordingBackups{}
	req := httptest.NewRequest(http.MethodPost, "/databases/"+inst.App+"/backups/restore", strings.NewReader(`{"timestamp":"../other"}`))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	allowUnauthenticatedAPI = func() bool { return true }
	t.Cleanup(func() { allowUnauthenticatedAPI = func() bool { return true } })
	h.ServeHTTP(rec, req)
	if rec.Code == 200 {
		t.Fatalf("raw path restored: %s", rec.Body.String())
	}
}

func TestBackupListJSONUsesLowercaseFields(t *testing.T) {
	store := postgres.NewStore()
	h := newHandler(store)
	h.backupAPI = jsonBackups{}
	allowUnauthenticatedAPI = func() bool { return true }
	t.Cleanup(func() { allowUnauthenticatedAPI = func() bool { return true } })
	req := httptest.NewRequest(http.MethodGet, "/databases/shop-a/backups", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	body := rec.Body.String()
	if rec.Code != 200 || !strings.Contains(body, `"timestamp":"20261111T160405Z"`) || !strings.Contains(body, `"databases":["appdb"]`) || strings.Contains(body, `"Timestamp"`) {
		t.Fatalf("list %d %s", rec.Code, body)
	}
	if !strings.Contains(body, `"backend":"s3"`) || !strings.Contains(body, `"miss":true`) {
		t.Fatalf("destination %s", body)
	}
}

type jsonBackups struct{}

func (jsonBackups) View(string) (tenantbackup.View, error) {
	return tenantbackup.View{
		Destination: tenantbackup.Destination{Backend: "s3", Bucket: "flynn-backups", Allowed: true},
		Miss:        true,
		Backups:     []tenantbackup.Dump{{Timestamp: "20261111T160405Z", Databases: []string{"appdb"}}},
	}, nil
}
func (jsonBackups) Create(string) (tenantbackup.Result, error) {
	return tenantbackup.Result{}, nil
}
func (jsonBackups) Restore(string, string) error { return nil }

func TestDumpTaskRejectsAFileFlag(t *testing.T) {
	err := runPluginTask([]string{"dump", "postgresql-oak-10000", "-f", "postgres.dump"})
	if err == nil || !strings.Contains(err.Error(), "blobstore") {
		t.Fatalf("err = %v", err)
	}
}

// NEW-03: the dump is a full copy of tenant data; GET is refused with 405 so a
// link, prefetch or image tag cannot trigger it. POST with write still works.
func TestDashboardDumpIsPostOnly(t *testing.T) {
	t.Setenv("DASHBOARD_SSO_OPTIONAL", "1")
	orig := runDump
	calls := 0
	runDump = func(_ context.Context, _ string, w io.Writer) error {
		calls++
		_, err := io.WriteString(w, "PGDMP")
		return err
	}
	t.Cleanup(func() { runDump = orig })
	store := postgres.NewStore()
	if _, _, err := store.Provision(postgres.ProvisionRequest{App: "shop-a", Tenant: "shop-a"}); err != nil {
		t.Fatal(err)
	}
	h := newHandler(store)
	req := httptest.NewRequest(http.MethodGet, "/dashboard/api/dump", nil)
	req.Header.Set("X-Flynn-Dashboard-App", "shop-a")
	req.Header.Set("X-Flynn-Dashboard-Permissions", "app:resources:write")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusMethodNotAllowed || calls != 0 || strings.Contains(rec.Body.String(), "PGDMP") {
		t.Fatalf("GET dump: %d calls=%d %s", rec.Code, calls, rec.Body.String())
	}
	if !strings.Contains(rec.Header().Get("Allow"), http.MethodPost) {
		t.Fatalf("GET dump Allow = %q, want POST", rec.Header().Get("Allow"))
	}
	req = httptest.NewRequest(http.MethodPost, "/dashboard/api/dump", nil)
	req.Header.Set("X-Flynn-Dashboard-App", "shop-a")
	req.Header.Set("X-Flynn-Dashboard-Permissions", "app:resources:write")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || calls != 1 || !strings.Contains(rec.Body.String(), "PGDMP") {
		t.Fatalf("POST dump: %d calls=%d %s", rec.Code, calls, rec.Body.String())
	}
}

func dashFileHandler(t *testing.T) http.Handler {
	t.Helper()
	t.Setenv("DASHBOARD_SSO_OPTIONAL", "1")
	store := postgres.NewStore()
	if _, _, err := store.Provision(postgres.ProvisionRequest{App: "shop-a", Tenant: "shop-a"}); err != nil {
		t.Fatal(err)
	}
	h := newHandler(store)
	h.backupResources = func() ([]*ct.Resource, error) { return nil, nil }
	return h
}

func dashFileRequest(ctx context.Context, path, body string) *http.Request {
	req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body)).WithContext(ctx)
	req.Header.Set("X-Flynn-Dashboard-App", "shop-a")
	req.Header.Set("X-Flynn-Dashboard-Permissions", "app:resources:write")
	return req
}

// DATA-16: the dump was built in memory before the first byte was sent, and
// pg_dump kept running after the browser left.
func TestDashDumpStreamsToTheBrowser(t *testing.T) {
	h := dashFileHandler(t)
	rec := httptest.NewRecorder()
	ctx, cancel := context.WithCancel(context.Background())
	orig := runDump
	t.Cleanup(func() { runDump = orig })
	runDump = func(dctx context.Context, _ string, w io.Writer) error {
		if _, err := io.WriteString(w, "PGDMP"); err != nil {
			return err
		}
		if rec.Body.String() != "PGDMP" {
			t.Error("the first bytes were held back until the dump ended")
		}
		cancel()
		if dctx.Err() == nil {
			t.Error("the dump does not end with the request")
		}
		return nil
	}
	h.ServeHTTP(rec, dashFileRequest(ctx, "/dashboard/api/dump", ""))
}

func TestDashDumpFailureIsNotAFile(t *testing.T) {
	h := dashFileHandler(t)
	orig := runDump
	t.Cleanup(func() { runDump = orig })
	runDump = func(context.Context, string, io.Writer) error { return errors.New("pg_dump: exit status 1") }
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, dashFileRequest(context.Background(), "/dashboard/api/dump", ""))
	if rec.Code != http.StatusBadGateway || rec.Header().Get("Content-Disposition") != "" {
		t.Fatalf("%d %v %s", rec.Code, rec.Header(), rec.Body)
	}
}

// A dump that fails after its first bytes ends the connection. Only the log can
// say why, and which request it was.
func TestLateDumpFailureIsLoggedWithItsRequest(t *testing.T) {
	h := withRequestLog(dashFileHandler(t))
	orig, origLog := runDump, log15.Root().GetHandler()
	t.Cleanup(func() { runDump = orig; log15.Root().SetHandler(origLog) })
	var lines []string
	log15.Root().SetHandler(log15.FuncHandler(func(r *log15.Record) error {
		lines = append(lines, string(log15.LogfmtFormat().Format(r)))
		return nil
	}))
	runDump = func(_ context.Context, _ string, w io.Writer) error {
		_, _ = io.WriteString(w, "PGDMP")
		return errors.New("pg_dump: exit status 1")
	}
	func() {
		defer func() {
			if recover() != http.ErrAbortHandler {
				t.Error("the browser gets a short file as a whole one")
			}
		}()
		h.ServeHTTP(httptest.NewRecorder(), dashFileRequest(context.Background(), "/dashboard/api/dump", ""))
	}()
	got := strings.Join(lines, "")
	if !strings.Contains(got, "dump failed after") || !strings.Contains(got, "component=postgres-api") || strings.Count(got, "req_id=") != 2 {
		t.Fatalf("logged %s", got)
	}
}

func TestDashRestoreRejectsOversizeBody(t *testing.T) {
	t.Setenv("TMPDIR", t.TempDir())
	h := dashFileHandler(t)
	oldMax, origRestore := maxDumpUpload, runRestore
	t.Cleanup(func() { maxDumpUpload, runRestore = oldMax, origRestore })
	maxDumpUpload = 8
	var got []string
	runRestore = func(ctx context.Context, _ string, r io.Reader) error {
		if ctx.Err() != nil {
			t.Error("a closed browser tab stops the restore")
		}
		b, err := io.ReadAll(r)
		got = append(got, string(b))
		return err
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, dashFileRequest(context.Background(), "/dashboard/api/restore", "123456789"))
	if rec.Code != http.StatusRequestEntityTooLarge || len(got) != 0 {
		t.Fatalf("oversize: %d %s, restored %q", rec.Code, rec.Body, got)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, dashFileRequest(ctx, "/dashboard/api/restore", "12345678"))
	if rec.Code != http.StatusOK || len(got) != 1 || got[0] != "12345678" {
		t.Fatalf("at the limit: %d %s, restored %q", rec.Code, rec.Body, got)
	}
	if left, _ := os.ReadDir(os.TempDir()); len(left) != 0 {
		t.Fatalf("temporary files left behind: %v", left)
	}
}

// An upload is already a file: a second copy would double the space it takes.
func TestRestoreReadsAnUploadInPlace(t *testing.T) {
	t.Setenv("TMPDIR", t.TempDir())
	src, err := pluginui.ReadDumpUpload(httptest.NewRequest("POST", "/", strings.NewReader("PGDMP-archive")), 100)
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close()
	orig := runPG
	t.Cleanup(func() { runPG = orig })
	restored := ""
	runPG = func(_ context.Context, cmd postgres.PGCommand, stdin io.Reader, stdout io.Writer) error {
		switch {
		case strings.Contains(strings.Join(cmd.Args, " "), "-l "+src.Name()):
			_, _ = io.WriteString(stdout, "1; 2615 2200 SCHEMA - public postgres\n")
		case stdin != nil:
			b, err := io.ReadAll(stdin)
			restored = string(b)
			return err
		case cmd.Args[0] == "psql":
		default:
			t.Errorf("unexpected command %v", cmd.Args)
		}
		return nil
	}
	if err := runRestore(context.Background(), argvURL("appdb"), src); err != nil {
		t.Fatal(err)
	}
	if restored != "PGDMP-archive" {
		t.Fatalf("restored %q", restored)
	}
}

func TestDumpStopsWithItsRequest(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "pg_dump"), []byte("#!/bin/sh\nexec sleep 60\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	start := time.Now()
	if err := runDump(ctx, argvURL("appdb"), io.Discard); err == nil || time.Since(start) > 20*time.Second {
		t.Fatalf("err %v after %s", err, time.Since(start))
	}
}
