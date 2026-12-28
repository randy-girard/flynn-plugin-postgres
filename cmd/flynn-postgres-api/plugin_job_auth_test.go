package main

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/randy-girard/flynn-plugin-postgres"
	ct "github.com/randy-girard/flynn/controller/types"
	"github.com/randy-girard/flynn/pkg/plugincaller"
	"github.com/randy-girard/flynn/pkg/pluginkit/pluginapi"
	"github.com/randy-girard/flynn/pkg/tenantbackup"
)

const jobTestKey = "test-controller-key"

const jobTestPlugin = "postgres-plugin-id"

// jobStarter is what the user who started the job may do on its app.
var jobStarter = []string{"app:resources:read", "app:resources:write"}

// jobRequest is a request the controller's plugin API proxy forwards for a
// plugin CLI job (NEW-44, NEW-88): no key, a signed X-Flynn-Caller.
func jobRequest(t *testing.T, method, uri string, body io.Reader, plugin string, job plugincaller.PluginJob) *http.Request {
	t.Helper()
	job.Plugin = plugin
	v, err := plugincaller.Sign(jobTestKey, plugincaller.Caller{
		PluginJob: &job,
		AppGrants: []plugincaller.AppGrant{{AppID: job.AppID, Permissions: append([]string{"plugin:job"}, jobStarter...)}},
	}, method, uri, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	r := httptest.NewRequest(method, uri, body)
	plugincaller.SetHeader(r.Header, v)
	return r
}

type jobAuthFixture struct {
	h       *handler
	store   *postgres.Store
	mine    *postgres.Instance
	theirs  *postgres.Instance
	backups *jobBackups
	shop    plugincaller.PluginJob
}

// newJobAuthHandler is the API with the key check on, a postgres resource
// attached to shop (mine) and one attached to other (theirs).
func newJobAuthHandler(t *testing.T) *jobAuthFixture {
	t.Helper()
	allowUnauthenticatedAPI = func() bool { return false }
	t.Cleanup(func() { allowUnauthenticatedAPI = func() bool { return true } })
	t.Setenv("CONTROLLER_KEY", jobTestKey)
	t.Setenv("AUTH_KEY", "")
	t.Setenv("FLYNN_APP_ID", jobTestPlugin)
	store := postgres.NewStore()
	mine, _, err := store.Provision(postgres.ProvisionRequest{App: "shop", Tenant: "shop"})
	if err != nil {
		t.Fatal(err)
	}
	theirs, _, err := store.Provision(postgres.ProvisionRequest{App: "other", Tenant: "other"})
	if err != nil {
		t.Fatal(err)
	}
	resources := map[string][]*ct.Resource{
		"shop-id":  {{ID: mine.ID, Env: map[string]string{"FLYNN_POSTGRES": mine.App}}},
		"other-id": {{ID: theirs.ID, Env: map[string]string{"FLYNN_POSTGRES": theirs.App}}},
	}
	h := newHandler(store)
	h.listResources = func(app string) ([]*ct.Resource, error) { return resources[app], nil }
	b := &jobBackups{}
	h.backupAPI = b
	return &jobAuthFixture{
		h: h, store: store, mine: mine, theirs: theirs, backups: b,
		shop: plugincaller.PluginJob{AppID: "shop-id", AppName: "shop", JobID: "h-j1"},
	}
}

func serveCode(h *handler, r *http.Request) (int, string) {
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, r)
	return rec.Code, rec.Body.String()
}

func refused(code int) bool {
	return code == http.StatusForbidden || code == http.StatusUnauthorized
}

// NEW-88: a tenant's plugin CLI job reaches the API through the controller
// with a signed plugin job identity. It may run the pg tasks on the postgres
// resources attached to its own app, and nothing else.
func TestPluginJobCallerIsScopedToItsAppsResources(t *testing.T) {
	f := newJobAuthHandler(t)
	mine, theirs := f.mine.App, f.theirs.App
	other := plugincaller.PluginJob{AppID: "other-id", AppName: "other", JobID: "h-j2"}
	for _, tc := range []struct {
		method, uri, body string
		job               plugincaller.PluginJob
		plugin            string
		refused           bool
	}{
		{"GET", "/databases/" + mine, "", f.shop, jobTestPlugin, false},
		{"GET", "/databases/" + f.mine.ID, "", f.shop, jobTestPlugin, false},
		{"GET", "/databases/" + mine + "/progress", "", f.shop, jobTestPlugin, false},
		{"POST", "/databases/" + mine + "/databases", `{"name":"shopdb"}`, f.shop, jobTestPlugin, false},
		{"GET", "/databases/" + mine + "/backups", "", f.shop, jobTestPlugin, false},
		{"POST", "/databases/" + mine + "/backups", "{}", f.shop, jobTestPlugin, false},
		{"POST", "/databases/" + mine + "/backups/restore", `{"timestamp":"20261111T120000Z"}`, f.shop, jobTestPlugin, false},
		{"POST", "/databases/" + mine + "/sync", `{"state":"on"}`, f.shop, jobTestPlugin, false},
		// The other app's job may use its own resource.
		{"GET", "/databases/" + theirs, "", other, jobTestPlugin, false},

		{"GET", "/databases/" + theirs, "", f.shop, jobTestPlugin, true},
		{"GET", "/databases/" + f.theirs.ID, "", f.shop, jobTestPlugin, true},
		{"GET", "/databases/" + theirs + "/progress", "", f.shop, jobTestPlugin, true},
		{"POST", "/databases/" + theirs + "/databases", `{"name":"evil"}`, f.shop, jobTestPlugin, true},
		{"POST", "/databases/" + theirs + "/promote", "{}", f.shop, jobTestPlugin, true},
		{"POST", "/databases/" + theirs + "/promote", `{"force":true}`, f.shop, jobTestPlugin, true},
		{"POST", "/databases/" + theirs + "/unfollow", "{}", f.shop, jobTestPlugin, true},
		{"POST", "/databases/" + theirs + "/sync", `{"state":"off"}`, f.shop, jobTestPlugin, true},
		{"POST", "/databases/" + theirs + "/upgrade", `{"replication":"logical"}`, f.shop, jobTestPlugin, true},
		{"GET", "/databases/" + theirs + "/backups", "", f.shop, jobTestPlugin, true},
		{"POST", "/databases/" + theirs + "/backups", "{}", f.shop, jobTestPlugin, true},
		{"POST", "/databases/" + theirs + "/backups/restore", "{}", f.shop, jobTestPlugin, true},
		{"POST", "/databases/" + theirs + "/follow", `{"app":"shop"}`, f.shop, jobTestPlugin, true},
		{"POST", "/databases/" + mine + "/follow", `{"app":"other"}`, f.shop, jobTestPlugin, true},
		{"POST", "/databases/" + mine + "/follow", `{"app":"other-id"}`, f.shop, jobTestPlugin, true},
		{"POST", "/databases/" + mine + "/follow", `not json`, f.shop, jobTestPlugin, true},
		{"POST", "/databases/nope", "", f.shop, jobTestPlugin, true},
		{"GET", "/databases/nope", "", f.shop, jobTestPlugin, true},
		{"POST", "/cluster/maintenance", `{"instances":"` + theirs + `"}`, f.shop, jobTestPlugin, true},
		{"POST", "/cluster/maintenance", `{"instances":"` + mine + `,` + theirs + `"}`, f.shop, jobTestPlugin, true},
		{"POST", "/cluster/maintenance", `{"all":true}`, f.shop, jobTestPlugin, true},
		{"POST", "/cluster/maintenance", `{"instances":"all"}`, f.shop, jobTestPlugin, true},
		{"POST", "/cluster/maintenance", `{"all":true,"instances":"` + mine + `"}`, f.shop, jobTestPlugin, true},
		{"POST", "/cluster/maintenance", `{}`, f.shop, jobTestPlugin, true},
		{"POST", "/cluster/upgrades", "", f.shop, jobTestPlugin, true},
		{"GET", "/cluster/upgrades", "", f.shop, jobTestPlugin, true},
		// Provider, admin, env and stop routes stay key-only.
		{"POST", "/databases", `{"app":"shop"}`, f.shop, jobTestPlugin, true},
		{"DELETE", "/databases?id=" + mine, "", f.shop, jobTestPlugin, true},
		{"POST", "/databases/" + mine + "/users", `{"name":"u","password":"p"}`, f.shop, jobTestPlugin, true},
		{"GET", "/databases/" + mine + "/users", "", f.shop, jobTestPlugin, true},
		{"POST", "/databases/" + mine + "/write", `{}`, f.shop, jobTestPlugin, true},
		{"POST", "/databases/" + mine + "/wait", `{}`, f.shop, jobTestPlugin, true},
		{"POST", "/databases/" + mine + "/attach", `{"app":"shop"}`, f.shop, jobTestPlugin, true},
		{"POST", "/databases/" + mine + "/detach", `{"app":"shop"}`, f.shop, jobTestPlugin, true},
		{"POST", "/databases/" + mine + "/env-set", `{}`, f.shop, jobTestPlugin, true},
		{"POST", "/databases/" + mine + "/stop", `{}`, f.shop, jobTestPlugin, true},
		{"GET", "/databases/" + mine + "/upgrade", "", f.shop, jobTestPlugin, true},
		{"GET", "/tasks", "", f.shop, jobTestPlugin, true},
		{"GET", "/tasks/upg-nope", "", f.shop, jobTestPlugin, true},
		{"GET", "/version", "", f.shop, jobTestPlugin, true},
		// A token minted for another plugin.
		{"GET", "/databases/" + mine, "", f.shop, "redis-plugin-id", true},
	} {
		code, body := serveCode(f.h, jobRequest(t, tc.method, tc.uri, strings.NewReader(tc.body), tc.plugin, tc.job))
		if tc.refused && !refused(code) {
			t.Errorf("%s %s (%s) as %s: %d %s, want refused", tc.method, tc.uri, tc.body, tc.job.AppName, code, body)
		}
		if !tc.refused && refused(code) {
			t.Errorf("%s %s (%s) as %s: refused %d %s", tc.method, tc.uri, tc.body, tc.job.AppName, code, body)
		}
	}
	if got, _ := f.store.Get(f.theirs.ID); got == nil || got.Role != f.theirs.Role || len(got.Databases) != len(f.theirs.Databases) {
		t.Fatalf("the other app's instance changed: %+v", got)
	}
	if created := f.backups.list(); len(created) != 1 || created[0] != mine {
		t.Fatalf("backups created %v, want only %s", created, mine)
	}
}

// The routes the pg tasks use pass for the job's own resource and their
// handlers run with the request body intact after the auth check.
func TestPluginJobCallerRunsItsTasks(t *testing.T) {
	f := newJobAuthHandler(t)
	mine := f.mine.App

	code, body := serveCode(f.h, jobRequest(t, "POST", "/databases/"+mine+"/databases", strings.NewReader(`{"name":"shop_analytics"}`), jobTestPlugin, f.shop))
	if code != http.StatusOK {
		t.Fatalf("create-db %d %s", code, body)
	}
	if got, _ := f.store.Get(f.mine.ID); got == nil || !hasDatabase(got.Databases, "shop_analytics") {
		t.Fatalf("create-db did not reach the handler: %+v", got)
	}

	code, body = serveCode(f.h, jobRequest(t, "POST", "/databases/"+mine+"/follow", strings.NewReader(`{"app":"shop","auto_failover":false}`), jobTestPlugin, f.shop))
	if code != http.StatusOK {
		t.Fatalf("follow %d %s", code, body)
	}
	var follow struct {
		Env map[string]string `json:"env"`
	}
	if err := json.Unmarshal([]byte(body), &follow); err != nil || strings.TrimSpace(follow.Env["FLYNN_POSTGRES"]) == "" {
		t.Fatalf("follow body %s", body)
	}
	if code, body = serveCode(f.h, jobRequest(t, "POST", "/databases/"+mine+"/follow", strings.NewReader(`{"app":"shop-id"}`), jobTestPlugin, f.shop)); refused(code) {
		t.Fatalf("follow by app id refused %d %s", code, body)
	}

	code, body = serveCode(f.h, jobRequest(t, "POST", "/databases/"+mine+"/backups/restore", strings.NewReader(`{"timestamp":"20261111T120000Z"}`), jobTestPlugin, f.shop))
	if code != http.StatusOK {
		t.Fatalf("restore %d %s", code, body)
	}
	if got := f.backups.restoredList(); len(got) != 1 || got[0] != mine+"@20261111T120000Z" {
		t.Fatalf("restore did not get its body: %v", got)
	}

	code, body = serveCode(f.h, jobRequest(t, "POST", "/cluster/maintenance", strings.NewReader(`{"instances":"`+mine+`"}`), jobTestPlugin, f.shop))
	if code != http.StatusAccepted {
		t.Fatalf("maintenance %d %s", code, body)
	}

	// pg:upgrade starts a task and polls GET /tasks/:id.
	code, body = serveCode(f.h, jobRequest(t, "POST", "/databases/"+mine+"/upgrade", strings.NewReader(`{"replication":"logical"}`), jobTestPlugin, f.shop))
	if code != http.StatusAccepted {
		t.Fatalf("upgrade %d %s", code, body)
	}
	var task postgres.Task
	if err := json.Unmarshal([]byte(body), &task); err != nil || task.ID == "" {
		t.Fatalf("upgrade body %s", body)
	}
	if code, body = serveCode(f.h, jobRequest(t, "GET", "/tasks/"+task.ID, nil, jobTestPlugin, f.shop)); code != http.StatusOK {
		t.Fatalf("task poll %d %s", code, body)
	}
	other := plugincaller.PluginJob{AppID: "other-id", AppName: "other", JobID: "h-j2"}
	if code, _ = serveCode(f.h, jobRequest(t, "GET", "/tasks/"+task.ID, nil, jobTestPlugin, other)); !refused(code) {
		t.Fatalf("another app's job read shop's task: %d", code)
	}
}

// A body the job check does not need is not read by it: a large body on a
// task route reaches the handler byte for byte, and so does one that the check
// did read.
func TestPluginJobCheckDoesNotBufferBodies(t *testing.T) {
	f := newJobAuthHandler(t)
	big := bytes.Repeat([]byte("x"), 6<<20)
	src := &countingReader{r: bytes.NewReader(big)}
	r := jobRequest(t, "POST", "/databases/"+f.mine.App+"/backups/restore", src, jobTestPlugin, f.shop)
	rec := httptest.NewRecorder()
	if f.h.rejectUnauthenticatedAPI(rec, r) {
		t.Fatalf("restore refused %d %s", rec.Code, rec.Body.String())
	}
	if src.n != 0 {
		t.Fatalf("the auth check read %d bytes of a body it does not need", src.n)
	}
	got, err := io.ReadAll(r.Body)
	if err != nil || !bytes.Equal(got, big) {
		t.Fatalf("body after the check: %d bytes, err %v", len(got), err)
	}

	follow := append([]byte(`{"app":"shop"}`), bytes.Repeat([]byte(" "), 512<<10)...)
	r = jobRequest(t, "POST", "/databases/"+f.mine.App+"/follow", bytes.NewReader(follow), jobTestPlugin, f.shop)
	rec = httptest.NewRecorder()
	if f.h.rejectUnauthenticatedAPI(rec, r) {
		t.Fatalf("follow refused %d %s", rec.Code, rec.Body.String())
	}
	if got, err = io.ReadAll(r.Body); err != nil || !bytes.Equal(got, follow) {
		t.Fatalf("follow body after the check: %d of %d bytes, err %v", len(got), len(follow), err)
	}
}

// The plugin's key still works for an operator (flynn-host) on any
// resource, and a request with neither the key nor a valid identity is 401.
func TestPluginAPIKeepsTheOperatorKey(t *testing.T) {
	f := newJobAuthHandler(t)
	for _, uri := range []string{"/databases/" + f.theirs.App, "/tasks", "/version"} {
		r := httptest.NewRequest("GET", uri, nil)
		r.SetBasicAuth("", jobTestKey)
		if code, body := serveCode(f.h, r); refused(code) {
			t.Fatalf("operator %s refused %d %s", uri, code, body)
		}
	}
	r := httptest.NewRequest("POST", "/cluster/maintenance", strings.NewReader(`{"all":true}`))
	r.Header.Set("Authorization", "Bearer "+jobTestKey)
	if code, body := serveCode(f.h, r); code != http.StatusAccepted {
		t.Fatalf("operator maintenance --all %d %s", code, body)
	}
	if code, _ := serveCode(f.h, httptest.NewRequest("GET", "/databases/"+f.mine.App, nil)); code != http.StatusUnauthorized {
		t.Fatalf("anonymous %d", code)
	}
	forged := httptest.NewRequest("GET", "/databases/"+f.mine.App, nil)
	forged.Header.Set(plugincaller.Header, "v1.e30.AAAA")
	if code, _ := serveCode(f.h, forged); code != http.StatusUnauthorized {
		t.Fatalf("forged identity %d", code)
	}
	// Signed with a key that is not the plugin's.
	job := f.shop
	job.Plugin = jobTestPlugin
	v, err := plugincaller.Sign("other-key", plugincaller.Caller{PluginJob: &job}, "GET", "/databases/"+f.mine.App, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	wrong := httptest.NewRequest("GET", "/databases/"+f.mine.App, nil)
	plugincaller.SetHeader(wrong.Header, v)
	if code, _ := serveCode(f.h, wrong); code != http.StatusUnauthorized {
		t.Fatalf("identity signed with another key %d", code)
	}
}

// A task sends the job token to FLYNN_PLUGIN_URL when it has one, else the
// plugin key to POSTGRES_PLUGIN_URL or the plugin.
func TestPluginTaskSendsTheJobToken(t *testing.T) {
	var auth []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		auth = append(auth, r.Header.Get("Authorization"))
		w.WriteHeader(200)
	}))
	defer srv.Close()
	t.Setenv("POSTGRES_PLUGIN_URL", "http://ignored.example")
	t.Setenv(ct.PluginJobURLEnv, srv.URL+"/apps/shop-id/plugin-api/")
	t.Setenv(ct.PluginJobTokenEnv, "job-token")
	t.Setenv("CONTROLLER_KEY", "plugin-key")
	if got := pluginAPIBase(); got != srv.URL+"/apps/shop-id/plugin-api" {
		t.Fatalf("job base %q", got)
	}
	res, err := pluginapi.Do(nil, "GET", pluginAPIBase()+"/databases/x", "", nil)
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if len(auth) != 1 || auth[0] != "Bearer job-token" {
		t.Fatalf("job auth %v", auth)
	}

	t.Setenv(ct.PluginJobURLEnv, "")
	t.Setenv(ct.PluginJobTokenEnv, "")
	t.Setenv("POSTGRES_PLUGIN_URL", srv.URL+"/")
	if got := pluginAPIBase(); got != srv.URL {
		t.Fatalf("operator base %q", got)
	}
	t.Setenv("POSTGRES_PLUGIN_URL", "")
	if got := pluginAPIBase(); got != "http://postgres-plugin.discoverd" {
		t.Fatalf("default base %q", got)
	}
	t.Setenv("POSTGRES_PLUGIN_URL", srv.URL)
	auth = nil
	res, err = pluginapi.Do(nil, "GET", pluginAPIBase()+"/databases/x", "", nil)
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if len(auth) != 1 || !strings.HasPrefix(auth[0], "Basic ") {
		t.Fatalf("operator auth %v", auth)
	}
}

type countingReader struct {
	r io.Reader
	n int
}

func (c *countingReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.n += n
	return n, err
}

// jobBackups records the backup calls the API makes.
type jobBackups struct {
	mu       sync.Mutex
	created  []string
	restored []string
}

func (b *jobBackups) View(string) (tenantbackup.View, error) { return tenantbackup.View{}, nil }

func (b *jobBackups) Create(ref string) (tenantbackup.Result, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.created = append(b.created, ref)
	return tenantbackup.Result{Timestamp: "20261111T120000Z"}, nil
}

func (b *jobBackups) Restore(ref, timestamp string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.restored = append(b.restored, ref+"@"+timestamp)
	return nil
}

func (b *jobBackups) list() []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]string(nil), b.created...)
}

func (b *jobBackups) restoredList() []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]string(nil), b.restored...)
}

func hasDatabase(dbs []postgres.Database, name string) bool {
	for _, d := range dbs {
		if d.Name == name {
			return true
		}
	}
	return false
}

// Whoever may start a job on the app can still lack the right to use, or to
// change, its add-ons (NEW-96).
func TestPluginJobNeedsTheStartersPermission(t *testing.T) {
	f := newJobAuthHandler(t)
	mine := f.mine.App
	defer func(was []string) { jobStarter = was }(jobStarter)
	code := func(method, uri, body string, perms ...string) int {
		jobStarter = perms
		got, _ := serveCode(f.h, jobRequest(t, method, uri, strings.NewReader(body), jobTestPlugin, f.shop))
		return got
	}
	const run, read = "app:jobs:run", "app:resources:read"
	if got := code("GET", "/databases/"+mine, "", run); got != http.StatusForbidden {
		t.Errorf("without %s: %d", read, got)
	}
	if got := code("GET", "/databases/"+mine, "", run, read); got != http.StatusOK {
		t.Errorf("with %s: %d", read, got)
	}
	for uri, body := range map[string]string{"/databases/" + mine + "/promote": "{}", "/databases/" + mine + "/backups": "{}", "/cluster/maintenance": `{"instances":"` + mine + `"}`} {
		if got := code("POST", uri, body, run, read); got != http.StatusForbidden {
			t.Errorf("%s with only %s: %d", uri, read, got)
		}
	}
}
