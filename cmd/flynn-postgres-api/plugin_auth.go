package main

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"strings"

	ct "github.com/randy-girard/flynn/controller/types"
	"github.com/randy-girard/flynn/pkg/appliancehttp"
	"github.com/randy-girard/flynn/pkg/httphelper"
	"github.com/randy-girard/flynn/pkg/plugincaller"
	"github.com/randy-girard/flynn/pkg/pluginjob"
	"github.com/randy-girard/flynn/pkg/pluginkit"
)

// allowUnauthenticatedAPI is nil in production, so the API fails closed.
// Handler tests set it to reach routes without a cluster key. The auth
// regression turns it off.
var allowUnauthenticatedAPI func() bool

func pluginAPIPublic(path string) bool {
	if path == "/ping" || appliancehttp.PublicStatusPath(path) {
		return true
	}
	return path == "/dashboard" || strings.HasPrefix(path, "/dashboard/")
}

// rejectUnauthenticatedAPI lets through the plugin's key (an operator,
// flynn-host, the controller's provider calls) and a plugin CLI job the
// controller proxies (NEW-44, NEW-88), which pluginJobAllowed scopes to its
// own app's resources. Anything else is 401.
func (h *handler) rejectUnauthenticatedAPI(w http.ResponseWriter, r *http.Request) bool {
	if r == nil || pluginAPIPublic(r.URL.Path) {
		return false
	}
	if allowUnauthenticatedAPI != nil && allowUnauthenticatedAPI() {
		return false
	}
	key := appliancehttp.Key()
	if appliancehttp.Authorized(r, key) {
		return false
	}
	job, err := pluginjob.FromRequest(r, key, os.Getenv("FLYNN_APP_ID"))
	if err == nil {
		if reason := h.pluginJobAllowed(r, job); reason != "" {
			httphelper.Forbidden(w, reason)
			return true
		}
		return false
	}
	appliancehttp.Unauthorized(w)
	return true
}

// jobResourceLister is the controller's attachment list for pluginjob.Attached.
type jobResourceLister struct{ h *handler }

func (l jobResourceLister) AppResourceList(app string) ([]*ct.Resource, error) {
	return l.h.appResources(app)
}

// jobAttached is whether the postgres resource name (the FLYNN_POSTGRES
// value, or an instance id the store resolves to one) is attached to the
// job's app.
func (h *handler) jobAttached(job *plugincaller.PluginJob, name string) bool {
	name = strings.TrimSpace(name)
	if name == "" {
		return false
	}
	if h.store != nil {
		if inst, err := h.store.Get(name); err == nil && inst != nil && strings.TrimSpace(inst.App) != "" {
			name = strings.TrimSpace(inst.App)
		}
	}
	return pluginjob.Attached(jobResourceLister{h}, job, "FLYNN_POSTGRES", name)
}

// pluginJobAllowed is "" when a plugin CLI job may make this request, or why
// not. The job may run the pg tasks (info, create, follow, wait, promote,
// unfollow, upgrade, maintenance, dump, backups, restore) on resources
// attached to its own app and nothing else. Only the follow and maintenance
// bodies are read here (small JSON); every other body is left untouched.
func (h *handler) pluginJobAllowed(r *http.Request, job *plugincaller.PluginJob) string {
	parts := strings.Split(strings.Trim(r.URL.Path, "/"), "/")
	const notAttached = "this postgres resource is not attached to the job's app"
	db := len(parts) >= 2 && parts[0] == "databases" && parts[1] != ""
	switch {
	case r.Method == http.MethodGet && db && len(parts) == 2,
		r.Method == http.MethodGet && db && len(parts) == 3 && (parts[2] == "progress" || parts[2] == "backups"),
		r.Method == http.MethodPost && db && len(parts) == 3 && (parts[2] == "databases" || parts[2] == "promote" || parts[2] == "unfollow" || parts[2] == "upgrade" || parts[2] == "backups"),
		r.Method == http.MethodPost && db && len(parts) == 4 && parts[2] == "backups" && parts[3] == "restore":
		if !h.jobAttached(job, parts[1]) {
			return notAttached
		}
		return ""
	case r.Method == http.MethodPost && db && len(parts) == 3 && parts[2] == "follow":
		if !h.jobAttached(job, parts[1]) {
			return notAttached
		}
		var body struct {
			App string `json:"app"`
		}
		if !peekJSON(r, &body) {
			return "invalid follow request"
		}
		if app := strings.TrimSpace(body.App); app == "" || (app != job.AppName && app != job.AppID) {
			return "a plugin job may only add a follower for its own app"
		}
		return ""
	case r.Method == http.MethodPost && r.URL.Path == "/cluster/maintenance":
		var body struct {
			All       bool   `json:"all"`
			Instances string `json:"instances"`
		}
		if !peekJSON(r, &body) {
			return "invalid maintenance request"
		}
		only, everything, err := pluginkit.ParseMaintenanceTargets(body.All, body.Instances)
		if err != nil || everything {
			return "a plugin job may only maintain the resources attached to its app"
		}
		for name := range only {
			if !h.jobAttached(job, name) {
				return notAttached
			}
		}
		return ""
	case r.Method == http.MethodGet && len(parts) == 2 && parts[0] == "tasks" && parts[1] != "":
		const notOwned = "this task is not for a resource attached to the job's app"
		if h.store == nil {
			return notOwned
		}
		task, err := h.store.GetTask(parts[1])
		if err != nil || task == nil {
			return notOwned
		}
		// An upgrade's replacement takes the original name when it is
		// promoted, so the task's follower may be the attached one by then.
		if h.jobAttached(job, task.Target) || h.jobAttached(job, task.FollowerID) {
			return ""
		}
		return notOwned
	}
	return "a plugin job may not call " + r.Method + " " + r.URL.Path
}

// peekJSON decodes a small JSON body and puts the whole body back for the
// handler: the bytes it read, then whatever it did not.
func peekJSON(r *http.Request, v any) bool {
	if r.Body == nil {
		return false
	}
	raw, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	r.Body = struct {
		io.Reader
		io.Closer
	}{io.MultiReader(bytes.NewReader(raw), r.Body), r.Body}
	if err != nil {
		return false
	}
	return json.Unmarshal(raw, v) == nil
}

// pluginAPIRequest is a task's call to the plugin API: through the
// controller with the job's token in a plugin CLI job, else with the key.
func pluginAPIRequest(method, rawURL, contentType string, body io.Reader) (*http.Response, error) {
	req, err := http.NewRequest(method, rawURL, body)
	if err != nil {
		return nil, err
	}
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	pluginjob.SetAuth(req)
	return http.DefaultClient.Do(req)
}
