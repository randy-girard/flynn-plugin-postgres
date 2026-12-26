package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/randy-girard/flynn/pkg/tenantbackup"
	"html"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strings"

	"github.com/julienschmidt/httprouter"
	"github.com/randy-girard/flynn-plugin-postgres"
	"github.com/randy-girard/flynn-plugin-postgres/internal/dashui"
	ct "github.com/randy-girard/flynn/controller/types"
	"github.com/randy-girard/flynn/pkg/pluginui"
)

var dashNav = [][2]string{
	{"./", "Overview"},
	{"metrics", "Metrics"},
	{"databases", "Databases"},
	{"users", "Users"},
	{"backup", "Backup"},
	{"replication", "Followers"},
	{"settings", "Settings"},
}

func (h *handler) mountDashboard() {
	wrap := func(fn func(http.ResponseWriter, *http.Request, *dashui.Session)) httprouter.Handle {
		return func(w http.ResponseWriter, r *http.Request, _ httprouter.Params) {
			dashui.Require(fn).ServeHTTP(w, r)
		}
	}
	// wrapWrite is wrap for routes that change state or export data: the session
	// needs app:resources:write, and an empty permission set is refused.
	wrapWrite := func(fn func(http.ResponseWriter, *http.Request, *dashui.Session)) httprouter.Handle {
		return func(w http.ResponseWriter, r *http.Request, _ httprouter.Params) {
			dashui.RequireWrite(fn).ServeHTTP(w, r)
		}
	}
	h.router.GET("/dashboard", wrap(h.dashOverview))
	h.router.GET("/dashboard/", wrap(h.dashOverview))
	h.router.GET("/dashboard/card", wrap(h.dashCard))
	h.router.GET("/dashboard/metrics", wrap(h.dashMetrics))
	h.router.GET("/dashboard/api/diagnostics", wrap(h.dashDiagnostics))
	h.router.GET("/dashboard/databases", wrap(h.dashDatabases))
	h.router.GET("/dashboard/databases/new", wrap(h.dashDatabases))
	h.router.POST("/dashboard/databases", wrapWrite(h.dashDatabases))
	h.router.GET("/dashboard/users", wrap(h.dashUsers))
	h.router.POST("/dashboard/users", wrapWrite(h.dashUsers))
	h.router.GET("/dashboard/backup", wrap(h.dashBackup))
	h.router.GET("/dashboard/replication", wrap(h.dashReplication))
	h.router.GET("/dashboard/replication/new", wrap(h.dashReplication))
	h.router.POST("/dashboard/replication", wrapWrite(h.dashReplication))
	h.router.POST("/dashboard/replication/new", wrapWrite(h.dashReplication))
	h.router.GET("/dashboard/settings", wrap(h.dashSettings))
	h.router.POST("/dashboard/settings", wrapWrite(h.dashSettings))
	h.router.GET("/dashboard/api/databases", wrap(h.dashListDatabases))
	h.router.POST("/dashboard/api/databases", wrapWrite(h.dashCreateDatabase))
	h.router.GET("/dashboard/api/users", wrap(h.dashListUsers))
	h.router.POST("/dashboard/api/users", wrapWrite(h.dashCreateUser))
	h.router.POST("/dashboard/api/users/drop", wrapWrite(h.dashDropUser))
	h.router.GET("/dashboard/api/dump", refuseDumpGET)
	h.router.POST("/dashboard/api/dump", wrapWrite(h.dashDump))
	h.router.POST("/dashboard/api/restore", wrapWrite(h.dashRestore))
	h.router.GET("/dashboard/api/backups", wrap(h.dashBackupList))
	h.router.POST("/dashboard/api/backups", wrapWrite(h.dashBackupCreate))
	h.router.POST("/dashboard/api/backups/restore", wrapWrite(h.dashBackupRestore))
	h.router.GET("/dashboard/api/progress", wrap(h.dashProgress))
}

func (h *handler) instancesFor(sess *dashui.Session) []*postgres.Instance {
	if sess == nil {
		return nil
	}
	seen := map[string]bool{}
	var out []*postgres.Instance
	add := func(list []*postgres.Instance) {
		for _, inst := range list {
			if inst == nil {
				continue
			}
			key := inst.App
			if key == "" {
				key = inst.ID
			}
			if key == "" {
				continue
			}
			if seen[key] {
				continue
			}
			if inst.ID != "" {
				seen[inst.ID] = true
			}
			seen[key] = true
			out = append(out, inst)
		}
	}
	if h.store != nil {
		add(h.store.ForApp(sess.AppID))
		if sess.AppName != "" && sess.AppName != sess.AppID {
			add(h.store.ForApp(sess.AppName))
		}
	}
	for _, inst := range out {
		h.enrichFromLive(inst)
	}
	add(h.instancesFromController(sess))
	out = h.pruneGoneIsolatedInstances(out)
	linkFollowerApps(out)
	return out
}

func appGone(err error) bool {
	return err != nil && missingApp(err)
}

// pruneGoneIsolatedInstances drops in-memory instances whose Flynn app was
// already deleted (the other API worker handled deprovision). Otherwise the
// Followers tab keeps showing a replica of a gone primary (upland/basin).
func (h *handler) pruneGoneIsolatedInstances(insts []*postgres.Instance) []*postgres.Instance {
	if h == nil || h.client == nil {
		return insts
	}
	return pruneGoneIsolated(h.forgetInstance, func(name string) error {
		_, err := h.client.GetApp(name)
		return err
	}, insts)
}

func pruneGoneIsolated(forget func(*postgres.Instance), getApp func(string) error, insts []*postgres.Instance) []*postgres.Instance {
	if getApp == nil {
		return insts
	}
	var out []*postgres.Instance
	for _, inst := range insts {
		if inst == nil {
			continue
		}
		if postgres.IsolatedInstanceApp(inst.App) {
			if err := getApp(inst.App); appGone(err) {
				if forget != nil {
					forget(inst)
				}
				continue
			}
		}
		out = append(out, inst)
	}
	return out
}

func (h *handler) instancesFromController(sess *dashui.Session) []*postgres.Instance {
	if h == nil || sess == nil {
		return nil
	}
	app := strings.TrimSpace(sess.AppID)
	if app == "" {
		app = strings.TrimSpace(sess.AppName)
	}
	if app == "" {
		return nil
	}
	resources, err := h.appResources(app)
	if err != nil && sess.AppName != "" && sess.AppName != app {
		resources, err = h.appResources(sess.AppName)
	}
	if (err != nil || len(resources) == 0) && postgres.IsolatedInstanceApp(app) {
		if matched := h.resourcesForInstanceApp(app); len(matched) > 0 {
			resources = matched
		}
	}
	if len(resources) == 0 {
		return nil
	}
	var out []*postgres.Instance
	for _, r := range resources {
		if inst := instanceFromResource(r, app); inst != nil {
			h.hydrateInstanceAttachments(inst, r)
			h.enrichFromLive(inst)
			out = append(out, inst)
		}
	}
	return out
}

func (h *handler) enrichFromLive(inst *postgres.Instance) {
	if h == nil || inst == nil || strings.TrimSpace(inst.App) == "" || h.client == nil {
		return
	}
	live := loadLivePostgres(h.client, inst.App)
	if live == nil {
		return
	}
	if live.Role != "" {
		inst.Role = live.Role
		inst.ReadOnly = live.ReadOnly
	}
	if inst.LeaderID == "" && live.LeaderID != "" {
		inst.LeaderID = live.LeaderID
	}
	if len(inst.Databases) == 0 && len(live.Databases) > 0 {
		inst.Databases = append([]postgres.Database(nil), live.Databases...)
	}
}

func linkFollowerApps(insts []*postgres.Instance) {
	byApp := map[string]*postgres.Instance{}
	for _, inst := range insts {
		if inst != nil && inst.App != "" {
			byApp[inst.App] = inst
		}
	}
	for _, inst := range insts {
		if inst == nil || inst.Role != postgres.RoleFollower {
			continue
		}
		leader := byApp[inst.LeaderID]
		if leader == nil {
			continue
		}
		id := inst.App
		if id == "" {
			id = inst.ID
		}
		found := false
		for _, f := range leader.Followers {
			if f == id {
				found = true
				break
			}
		}
		if !found && id != "" {
			leader.Followers = append(leader.Followers, id)
		}
	}
}

// resourcesForInstanceApp finds a controller resource that was created
// without a tenant app. Its env still names the isolated instance.
func (h *handler) resourcesForInstanceApp(app string) []*ct.Resource {
	if h == nil || h.client == nil || strings.TrimSpace(app) == "" {
		return nil
	}
	list, err := h.client.ResourceListAll()
	if err != nil {
		return nil
	}
	var out []*ct.Resource
	for _, r := range list {
		if r == nil || r.Env == nil {
			continue
		}
		if r.Env["FLYNN_POSTGRES"] == app {
			out = append(out, r)
		}
	}
	return out
}

func (h *handler) appResources(app string) ([]*ct.Resource, error) {
	if h != nil && h.listResources != nil {
		return h.listResources(app)
	}
	if h == nil || h.client == nil {
		return nil, nil
	}
	return h.client.AppResourceList(app)
}

func instanceFromResource(r *ct.Resource, app string) *postgres.Instance {
	if r == nil {
		return nil
	}
	env := r.Env
	if env == nil {
		env = map[string]string{}
	}
	if !postgresResourceEnv(env) && !strings.EqualFold(r.ProviderID, "postgres") {
		return nil
	}
	name := strings.TrimSpace(env["FLYNN_POSTGRES"])
	inst := postgres.InstanceFromEnv(r.ID, name, env)
	if inst == nil {
		return nil
	}
	inst.Tenant = app
	inst.Attachments = []postgres.Attachment{{
		App: app,
	}}
	leader := strings.TrimSpace(env["FLYNN_POSTGRES_LEADER"])
	role := strings.TrimSpace(env["FLYNN_POSTGRES_ROLE"])
	if strings.EqualFold(role, "primary") || strings.EqualFold(role, "standalone") {
		inst.Role = postgres.RolePrimary
		inst.ReadOnly = false
		inst.LeaderID = ""
	} else if strings.EqualFold(role, "deposed") {
		inst.Role = postgres.RoleDeposed
		inst.ReadOnly = true
		if leader != "" {
			inst.LeaderID = leader
		}
	} else if strings.EqualFold(role, "follower") || strings.TrimSpace(env["FLYNN_POSTGRES_PRIMARY_URL"]) != "" || leader != "" {
		inst.Role = postgres.RoleFollower
		inst.ReadOnly = true
		if leader != "" {
			inst.LeaderID = leader
		}
	}
	for _, aid := range r.Apps {
		if aid != "" && aid != app {
			inst.Attachments = append(inst.Attachments, postgres.Attachment{App: aid})
		}
	}
	return inst
}

func postgresResourceEnv(env map[string]string) bool {
	if env == nil {
		return false
	}
	return env["FLYNN_POSTGRES"] != "" || env["POSTGRES_URL"] != "" || env["PGDATABASE"] != "" || env["POSTGRES_DB"] != ""
}

func databaseNameFromEnv(env map[string]string) string {
	if env == nil {
		return ""
	}
	for _, k := range []string{"PGDATABASE", "POSTGRES_DB"} {
		if v := strings.TrimSpace(env[k]); v != "" {
			return v
		}
	}
	for k, raw := range env {
		if !strings.HasSuffix(k, "_URL") {
			continue
		}
		raw = strings.TrimSpace(raw)
		if raw == "" {
			continue
		}
		u, err := url.Parse(raw)
		if err != nil {
			continue
		}
		if k == "DATABASE_URL" && !strings.HasPrefix(strings.ToLower(u.Scheme), "postgres") {
			continue
		}
		db := strings.Trim(u.Path, "/")
		if i := strings.IndexByte(db, '/'); i >= 0 {
			db = db[:i]
		}
		if db != "" && db != "postgres" {
			return db
		}
	}
	return ""
}

func writeDash(w http.ResponseWriter, sess *dashui.Session, title, body string) {
	dashui.WriteHTML(w, sess, title, dashui.Nav(sess, dashNav...)+body)
}

func (h *handler) dashOverview(w http.ResponseWriter, _ *http.Request, sess *dashui.Session) {
	writeDash(w, sess, "Postgres", overviewHTML(h.instancesFor(sess)))
}

func (h *handler) dashMetrics(w http.ResponseWriter, _ *http.Request, sess *dashui.Session) {
	diag := h.diagnosticsFor(sess)
	var b strings.Builder
	if diag.Source == "" && len(h.instancesFor(sess)) == 0 {
		b.WriteString(`<div class="card"><p class="muted">No samples yet. The plugin posts series once a minute to the dashboard plugin-metrics webhook. flynn-host appends the flynn-postgres sample# fields to its minute metrics line in this resource app&rsquo;s logs.</p></div>`)
		writeDash(w, sess, "Metrics", b.String())
		return
	}
	b.WriteString(`<div class="card"><table><tr><th>Series</th><th>Value</th></tr>`)
	for _, name := range postgresMetricSeries {
		fmt.Fprintf(&b, `<tr><td><code>%s</code></td><td>%v</td></tr>`, html.EscapeString(name), diag.Series[name])
	}
	b.WriteString(`</table><p class="muted">Posted to the dashboard plugin-metrics webhook. Charts and slow queries render in the cluster dashboard Metrics tab.</p></div>`)
	if len(diag.SlowQueries) > 0 {
		b.WriteString(`<div class="card"><h2>Slow queries</h2><table><tr><th>Query</th><th>Calls</th><th>Mean</th><th>Max</th></tr>`)
		for _, q := range diag.SlowQueries {
			fmt.Fprintf(&b, `<tr><td><code>%s</code></td><td>%d</td><td>%.1f ms</td><td>%.1f ms</td></tr>`, html.EscapeString(q.Query), q.Calls, q.MeanMS, q.MaxMS)
		}
		b.WriteString(`</table></div>`)
	}
	writeDash(w, sess, "Metrics", b.String())
}

func (h *handler) dashDiagnostics(w http.ResponseWriter, _ *http.Request, sess *dashui.Session) {
	dashui.WriteJSON(w, http.StatusOK, h.diagnosticsFor(sess))
}

func (h *handler) dashCard(w http.ResponseWriter, _ *http.Request, sess *dashui.Session) {
	insts := h.instancesFor(sess)
	status := "empty"
	summary := "0 postgres instance(s)"
	if len(insts) > 0 {
		status = "ok"
		summary = fmt.Sprintf("%d postgres instance(s)", len(insts))
		if len(insts) == 1 {
			if insts[0].App != "" {
				summary = insts[0].App
			} else if len(insts[0].Databases) > 0 && insts[0].Databases[0].Name != "" {
				summary = insts[0].Databases[0].Name
			}
		}
	}
	dashui.WriteJSON(w, 200, dashui.Card{
		Status:   status,
		Attached: len(insts) > 0,
		Summary:  summary,
		EnvCount: envCount(insts, sess.AppID, sess.AppName),
		Details:  mergeDetails(map[string]string{"tls": "on", "nodes": "1"}, postgres.EngineCardDetails(insts)),
	})
}

func mergeDetails(base map[string]string, extra map[string]string) map[string]string {
	out := map[string]string{}
	for k, v := range base {
		out[k] = v
	}
	for k, v := range extra {
		out[k] = v
	}
	return out
}

func dashNewPanel(r *http.Request) bool {
	p := strings.TrimSuffix(strings.ToLower(r.URL.Path), "/")
	return strings.HasSuffix(p, "/new")
}

func dashRedirectQueryNew(w http.ResponseWriter, r *http.Request) bool {
	if r.Method == http.MethodPost {
		return false
	}
	v := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("new")))
	if v != "1" && v != "true" {
		return false
	}
	if dashNewPanel(r) {
		return false
	}
	http.Redirect(w, r, strings.TrimSuffix(r.URL.Path, "/")+"/new", http.StatusFound)
	return true
}

func (h *handler) dashDatabases(w http.ResponseWriter, r *http.Request, sess *dashui.Session) {
	notice := ""
	if r.Method == http.MethodPost {
		_ = r.ParseForm()
		msg, err := h.createDatabaseFromRequest(r, sess)
		if wantsJSON(r) {
			if err != nil {
				writeAPIError(w, err)
				return
			}
			dashui.WriteJSON(w, 200, map[string]string{"status": "ok", "message": msg})
			return
		}
		if err != nil {
			notice = `<p class="banner">` + html.EscapeString(err.Error()) + `</p>`
		} else {
			notice = `<p class="ok">` + html.EscapeString(msg) + `</p>`
		}
	}
	if dashRedirectQueryNew(w, r) {
		return
	}
	insts := h.instancesFor(sess)
	primaries := dashWritablePrimaries(insts)
	var b strings.Builder
	b.WriteString(notice)
	b.WriteString(`<div class="tab-toolbar is-spread"><p class="hint">Logical databases on this Postgres server (<code>CREATE DATABASE</code>), not a new Flynn resource. Followers copy every database on the primary.</p>`)
	if len(primaries) > 0 {
		b.WriteString(`<div class="tab-toolbar-actions"><a class="btn btn-sm" href="databases/new">Create database</a></div>`)
	}
	b.WriteString(`</div><div class="card table-card"><table><tr><th>Database</th><th>Instance</th><th>Role</th><th>Host</th></tr>`)
	rows := 0
	for _, inst := range insts {
		role := string(inst.Role)
		if role == "" {
			role = string(postgres.RolePrimary)
		}
		host := dashInstanceHost(inst)
		dbs := inst.Databases
		if len(dbs) == 0 {
			fmt.Fprintf(&b, `<tr><td class="muted">—</td><td><code>%s</code></td><td>%s</td><td><code>%s</code></td></tr>`, html.EscapeString(inst.App), html.EscapeString(role), html.EscapeString(host))
			rows++
			continue
		}
		for _, db := range dbs {
			fmt.Fprintf(&b, `<tr><td><code>%s</code></td><td><code>%s</code></td><td>%s</td><td><code>%s</code></td></tr>`, html.EscapeString(db.Name), html.EscapeString(inst.App), html.EscapeString(role), html.EscapeString(host))
			rows++
		}
	}
	if rows == 0 {
		b.WriteString(`<tr><td colspan="4" class="muted">No Postgres instance is attached yet.</td></tr>`)
	}
	b.WriteString(`</table></div><p class="muted">Same as <code>flynn pg create &lt;name&gt;</code>. Create new databases on the primary only.</p>`)
	if dashNewPanel(r) && len(primaries) > 0 {
		b.WriteString(h.dashCreateDatabasePanel(primaries))
	}
	writeDash(w, sess, "Databases", b.String())
}

func dashWritablePrimaries(insts []*postgres.Instance) []*postgres.Instance {
	var primaries []*postgres.Instance
	for _, inst := range insts {
		if inst == nil || inst.Role == postgres.RoleFollower || inst.ReadOnly {
			continue
		}
		primaries = append(primaries, inst)
	}
	return primaries
}

func dashInstanceHost(inst *postgres.Instance) string {
	if inst == nil {
		return "—"
	}
	if host := strings.TrimSpace(inst.ServiceHost); host != "" {
		return host
	}
	return "—"
}

func (h *handler) dashCreateDatabasePanel(primaries []*postgres.Instance) string {
	if len(primaries) == 0 {
		return ""
	}
	return dashFormPanel(
		"postgres-db-panel",
		"Create database",
		"A logical database on this Postgres server, not a new Flynn resource.",
		"databases",
		"postgres-db-form",
		"..",
		"Create",
		h.dashCreateDatabaseFields(primaries),
	)
}

func (h *handler) dashCreateDatabaseFields(primaries []*postgres.Instance) string {
	var b strings.Builder
	if len(primaries) > 1 {
		b.WriteString(`<label>Instance<select name="instance">`)
		for _, inst := range primaries {
			ref := instanceRef(inst)
			label := inst.App
			if label == "" {
				label = ref
			}
			fmt.Fprintf(&b, `<option value="%s">%s</option>`, html.EscapeString(ref), html.EscapeString(label))
		}
		b.WriteString(`</select></label>`)
	} else if len(primaries) == 1 {
		fmt.Fprintf(&b, `<input type="hidden" name="instance" value="%s">`, html.EscapeString(instanceRef(primaries[0])))
	}
	b.WriteString(`<label for="logical-db-name">Database name</label><input id="logical-db-name" name="name" required pattern="[A-Za-z_][A-Za-z0-9_]{0,62}" placeholder="shop_analytics" autocomplete="off">`)
	return b.String()
}

func dashFormPanel(id, title, hint, closeHref, formID, action, submitLabel, fields string) string {
	return fmt.Sprintf(`<div class="side-panel-layer" id="%s" data-close="%s">
<a class="side-panel-backdrop" href="%s" aria-label="Close panel">Close</a>
<div class="side-panel" role="dialog" aria-modal="true" aria-labelledby="%s-title">
<div class="side-panel-head">
<div class="side-panel-title">
<h2 id="%s-title">%s</h2>
<p class="hint">%s</p>
</div>
<a class="btn btn-ghost btn-sm" href="%s">Close</a>
</div>
<div class="side-panel-body">
<form id="%s" class="form-stack" method="post" action="%s">
%s
</form>
</div>
<div class="side-panel-foot">
<a class="btn btn-ghost btn-sm" href="%s">Cancel</a>
<button type="submit" form="%s" class="btn btn-sm primary">%s</button>
</div>
</div>
</div>`,
		html.EscapeString(id), html.EscapeString(closeHref),
		html.EscapeString(closeHref), html.EscapeString(id),
		html.EscapeString(id), html.EscapeString(title), html.EscapeString(hint),
		html.EscapeString(closeHref),
		html.EscapeString(formID), html.EscapeString(action), fields,
		html.EscapeString(closeHref), html.EscapeString(formID), html.EscapeString(submitLabel),
	)
}

func (h *handler) dashUsers(w http.ResponseWriter, r *http.Request, sess *dashui.Session) {
	notice := ""
	if r.Method == http.MethodPost {
		msg, err := h.createUserFromRequest(r, sess)
		if wantsJSON(r) {
			if err != nil {
				writeAPIError(w, err)
				return
			}
			dashui.WriteJSON(w, 200, map[string]string{"status": "ok", "message": msg})
			return
		}
		if err != nil {
			notice = `<p class="banner">` + html.EscapeString(err.Error()) + `</p>`
		} else {
			notice = `<p class="ok">` + html.EscapeString(msg) + `</p>`
		}
	}
	users := h.collectUsers(sess)
	var b strings.Builder
	b.WriteString(notice)
	b.WriteString(`<div class="card"><h2>Users</h2>`)
	b.WriteString(`<p>Application logins on this Postgres cluster. Followers share the primary's roles, so each user is listed once. The primary PGUSER is listed; replica connection users and the platform superuser are not.</p>`)
	b.WriteString(h.dashCreateUserForm(h.instancesFor(sess)))
	b.WriteString(`<table><tr><th>User</th><th>Database</th><th>Instance</th></tr>`)
	if len(users) == 0 {
		b.WriteString(`<tr><td colspan="3" class="muted">No application users yet.</td></tr>`)
	}
	for _, u := range users {
		fmt.Fprintf(&b, `<tr><td><code>%s</code></td><td><code>%s</code></td><td><code>%s</code></td></tr>`,
			html.EscapeString(u.Name), html.EscapeString(u.Database), html.EscapeString(u.Instance))
	}
	b.WriteString(`</table></div>`)
	writeDash(w, sess, "Users", b.String())
}

func (h *handler) dashCreateUserForm(insts []*postgres.Instance) string {
	var primaries []*postgres.Instance
	for _, inst := range insts {
		if inst == nil || inst.Role == postgres.RoleFollower || inst.ReadOnly {
			continue
		}
		primaries = append(primaries, inst)
	}
	if len(primaries) == 0 {
		return `<p class="muted">Attach a primary Postgres resource before adding a user.</p>`
	}
	var dbs []string
	seen := map[string]bool{}
	for _, inst := range primaries {
		for _, db := range inst.Databases {
			if db.Name == "" || seen[db.Name] {
				continue
			}
			seen[db.Name] = true
			dbs = append(dbs, db.Name)
		}
	}
	var b strings.Builder
	b.WriteString(`<form method="post" action="api/users" class="stack" style="margin:0 0 1rem">`)
	if len(primaries) > 1 {
		b.WriteString(`<label>Instance<select name="instance">`)
		for _, inst := range primaries {
			ref := instanceRef(inst)
			label := inst.App
			if label == "" {
				label = ref
			}
			fmt.Fprintf(&b, `<option value="%s">%s</option>`, html.EscapeString(ref), html.EscapeString(label))
		}
		b.WriteString(`</select></label>`)
	} else {
		fmt.Fprintf(&b, `<input type="hidden" name="instance" value="%s">`, html.EscapeString(instanceRef(primaries[0])))
	}
	b.WriteString(`<label>Username<input name="name" required pattern="[A-Za-z_][A-Za-z0-9_]{0,62}" placeholder="app_reader" autocomplete="off"></label>`)
	b.WriteString(`<label>Password<input name="password" type="password" required autocomplete="new-password"></label>`)
	if len(dbs) > 0 {
		b.WriteString(`<label>Database<select name="database">`)
		for _, db := range dbs {
			fmt.Fprintf(&b, `<option value="%s">%s</option>`, html.EscapeString(db), html.EscapeString(db))
		}
		b.WriteString(`</select></label>`)
	} else {
		b.WriteString(`<label>Database<input name="database" required pattern="[A-Za-z_][A-Za-z0-9_]{0,62}" placeholder="appdb"></label>`)
	}
	b.WriteString(`<button class="primary" type="submit">Create user</button>`)
	b.WriteString(`</form>`)
	return b.String()
}

type userView struct {
	Name     string `json:"name"`
	Database string `json:"database,omitempty"`
	Instance string `json:"instance,omitempty"`
}

func isReplicaInstance(inst *postgres.Instance) bool {
	return inst != nil && (inst.Role == postgres.RoleFollower || inst.ReadOnly)
}

func (h *handler) collectUsers(sess *dashui.Session) []userView {
	insts := append([]*postgres.Instance(nil), h.instancesFor(sess)...)
	sort.SliceStable(insts, func(i, j int) bool {
		ri, rj := isReplicaInstance(insts[i]), isReplicaInstance(insts[j])
		if ri == rj {
			return false
		}
		return !ri && rj
	})
	var out []userView
	seen := map[string]int{}
	followerReader := h.followerReader()
	add := func(u userView) {
		u.Name = strings.TrimSpace(u.Name)
		if u.Name == "" {
			return
		}
		// A follower's own login lives on its leader too (replication
		// copies roles). It belongs to the follower, not this list.
		if followerReader(u.Name) {
			return
		}
		key := strings.ToLower(u.Name)
		if i, ok := seen[key]; ok {
			if strings.TrimSpace(out[i].Database) == "" && strings.TrimSpace(u.Database) != "" {
				out[i].Database = u.Database
			}
			if strings.TrimSpace(out[i].Instance) == "" && strings.TrimSpace(u.Instance) != "" {
				out[i].Instance = u.Instance
			}
			return
		}
		seen[key] = len(out)
		out = append(out, u)
	}
	for _, inst := range insts {
		if inst == nil {
			continue
		}
		db := ""
		if len(inst.Databases) > 0 {
			db = inst.Databases[0].Name
		}
		ref := instanceRef(inst)
		replica := isReplicaInstance(inst)
		if inst.AppUser != "" && !replica {
			add(userView{Name: inst.AppUser, Database: db, Instance: inst.App})
		}
		if h.live() {
			for _, u := range listUsersOnInstance(inst) {
				if replica && inst.AppUser != "" && strings.EqualFold(u.Name, inst.AppUser) {
					continue
				}
				add(userView{Name: u.Name, Database: u.Database, Instance: inst.App})
			}
		}
		if h.store != nil {
			seenKeys := map[string]bool{}
			for _, key := range []string{ref, inst.App, inst.ID} {
				key = strings.TrimSpace(key)
				if key == "" || seenKeys[key] {
					continue
				}
				seenKeys[key] = true
				stored, err := h.store.Users(key)
				if err != nil {
					continue
				}
				for _, u := range stored {
					if replica && inst.AppUser != "" && strings.EqualFold(u.Name, inst.AppUser) {
						continue
					}
					add(userView{Name: u.Name, Database: firstNonEmpty(u.Database, db), Instance: inst.App})
				}
			}
		}
	}
	return out
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if strings.TrimSpace(v) != "" {
			return v
		}
	}
	return ""
}

func (h *handler) dashListUsers(w http.ResponseWriter, _ *http.Request, sess *dashui.Session) {
	out := h.collectUsers(sess)
	if out == nil {
		out = []userView{}
	}
	dashui.WriteJSON(w, 200, out)
}

func (h *handler) dashCreateUser(w http.ResponseWriter, r *http.Request, sess *dashui.Session) {
	msg, err := h.createUserFromRequest(r, sess)
	if err != nil {
		writeAPIError(w, err)
		return
	}
	if wantsJSON(r) {
		dashui.WriteJSON(w, 200, map[string]string{"status": "ok", "message": msg})
		return
	}
	http.Redirect(w, r, "users", http.StatusSeeOther)
}

func (h *handler) dashDropUser(w http.ResponseWriter, r *http.Request, sess *dashui.Session) {
	name, _, database, id, err := h.readUserBody(r)
	if err != nil {
		writeAPIError(w, err)
		return
	}
	if id == "" {
		id = h.primaryRef(sess)
	}
	if id == "" {
		writeAPIError(w, fmt.Errorf("choose a primary instance"))
		return
	}
	if id, err = h.ownedRef(sess, id); err != nil {
		writeAPIError(w, err)
		return
	}
	if err := h.dropUserOnInstance(id, name, database); err != nil {
		writeAPIError(w, err)
		return
	}
	extra := ""
	if sess != nil {
		extra = sess.AppID
	}
	h.notifyInstance(id, "resources", name, extra)
	if wantsJSON(r) {
		dashui.WriteJSON(w, 200, map[string]string{"status": "ok", "message": "Dropped user " + name})
		return
	}
	http.Redirect(w, r, "users", http.StatusSeeOther)
}

func (h *handler) createUserFromRequest(r *http.Request, sess *dashui.Session) (string, error) {
	name, password, database, id, err := h.readUserBody(r)
	if err != nil {
		return "", err
	}
	if id == "" {
		id = h.primaryRef(sess)
	}
	if id == "" {
		return "", fmt.Errorf("choose a primary instance")
	}
	if id, err = h.ownedRef(sess, id); err != nil {
		return "", err
	}
	if err := h.createUserOnInstance(id, name, password, database); err != nil {
		return "", err
	}
	extra := ""
	if sess != nil {
		extra = sess.AppID
	}
	h.notifyInstance(id, "resources", name, extra)
	return "Created user " + name, nil
}

func (h *handler) readUserBody(r *http.Request) (name, password, database, instance string, err error) {
	if r != nil && strings.Contains(strings.ToLower(r.Header.Get("Content-Type")), "json") {
		var body struct {
			Name     string `json:"name"`
			Password string `json:"password"`
			Database string `json:"database"`
			Instance string `json:"instance"`
		}
		if err := decode(r, &body); err != nil {
			return "", "", "", "", err
		}
		return strings.TrimSpace(body.Name), body.Password, strings.TrimSpace(body.Database), strings.TrimSpace(body.Instance), nil
	}
	if r != nil {
		_ = r.ParseForm()
		return strings.TrimSpace(r.FormValue("name")), r.FormValue("password"), strings.TrimSpace(r.FormValue("database")), strings.TrimSpace(r.FormValue("instance")), nil
	}
	return "", "", "", "", fmt.Errorf("missing request")
}

func backupPageApp(sess *dashui.Session) string {
	if sess == nil {
		return ""
	}
	if name := strings.TrimSpace(sess.AppName); name != "" {
		return name
	}
	return strings.TrimSpace(sess.AppID)
}

// backupCommand is the flynn pg line for one database. When the page app is
// that database, -a would repeat the name and the job would be refused.
func backupCommand(appName, resource, verb string) string {
	appName = strings.TrimSpace(appName)
	resource = strings.TrimSpace(resource)
	verb = strings.TrimSpace(verb)
	if resource != "" && (appName == "" || strings.EqualFold(appName, resource)) {
		return "flynn pg " + verb + " " + resource
	}
	if resource != "" && appName != "" {
		return "flynn -a " + appName + " pg " + verb + " " + resource
	}
	if appName != "" {
		return "flynn -a " + appName + " pg " + verb
	}
	return "flynn pg " + verb
}

func writeBackupCommands(b *strings.Builder, appName, resource string, single bool) {
	if strings.TrimSpace(resource) == "" {
		return
	}
	for _, item := range []struct{ title, verb string }{
		{"Back up", "dump"},
		{"List", "backups"},
		{"Restore", "restore"},
	} {
		cmd := backupCommand(appName, resource, item.verb)
		id := ""
		if single && item.verb == "restore" {
			id = ` id="cmd-restore"`
		}
		fmt.Fprintf(b, `<div><p class="hint">%s</p><pre class="mono"%s>%s</pre></div>`, html.EscapeString(item.title), id, html.EscapeString(cmd))
	}
}

func (h *handler) dashBackup(w http.ResponseWriter, _ *http.Request, sess *dashui.Session) {
	insts := h.instancesFor(sess)
	var b strings.Builder
	if len(insts) == 0 {
		b.WriteString(`<div class="card empty-state"><p>Attach a Postgres resource before taking a backup.</p></div>`)
		writeDash(w, sess, "Backup", b.String())
		return
	}
	unavailable, _ := json.Marshal(tenantbackup.ErrBackend.Error())
	appName := backupPageApp(sess)
	var restoreBase string
	named := 0
	for _, inst := range insts {
		if inst != nil && strings.TrimSpace(inst.App) != "" {
			named++
		}
	}
	b.WriteString(`<div id="miss" class="alert-bar" role="status" hidden><span class="alert-bar-label">No current backup</span><span class="alert-bar-detail">The last success is missing or older than 25 hours.</span></div>`)
	b.WriteString(`<div class="card table-card"><div class="card-head"><div class="tab-toolbar is-spread">`)
	b.WriteString(`<div><h2>Backups</h2><p id="dest" class="muted">Loading…</p><p class="hint">Each database is backed up on a schedule. Choose a backup to restore it. There is no file to download.</p></div>`)
	b.WriteString(`<div class="tab-toolbar-actions"><button id="now" class="btn btn-sm" type="button">Back up now</button><button id="restore" class="btn btn-sm" type="button">Restore selected</button></div>`)
	b.WriteString(`</div></div><table class="table"><thead><tr><th>Timestamp</th><th>Databases</th></tr></thead><tbody id="stamps"></tbody></table></div>`)
	b.WriteString(`<div class="card"><h2>Command line</h2><p class="hint">The resource name selects the database.</p><div class="backup-commands">`)
	for _, inst := range insts {
		if inst == nil {
			continue
		}
		writeBackupCommands(&b, appName, inst.App, named == 1)
		if named == 1 {
			restoreBase = backupCommand(appName, inst.App, "restore")
		}
	}
	restoreJSON, _ := json.Marshal(restoreBase)
	b.WriteString(`</div></div><pre id="out" class="muted"></pre>
<script>
const unavailable = ` + string(unavailable) + `;
const restoreBase = ` + string(restoreJSON) + `;
let selected = '';
function showRestore(){
  const el=document.getElementById('cmd-restore');
  if(!el) return;
  el.textContent=restoreBase+(selected?(' '+selected):'');
}
function paint(rows){
  const bodyEl=document.getElementById('stamps');
  bodyEl.innerHTML='';
  if(!rows.length){
    bodyEl.innerHTML='<tr><td colspan="2" class="muted">No backups yet.</td></tr>';
    selected='';
    showRestore();
    return;
  }
  if(!rows.some(row=>row.timestamp===selected)) selected=rows[0].timestamp||'';
  rows.forEach(row=>{
    const tr=document.createElement('tr');
    const on=row.timestamp===selected;
    tr.className='is-clickable'+(on?' is-selected':'');
    tr.onclick=()=>{ selected=row.timestamp||''; paint(rows); };
    const ts=document.createElement('td');
    ts.textContent=row.timestamp||'';
    const dbs=document.createElement('td');
    dbs.textContent=(row.databases||[]).join(', ')||'—';
    tr.appendChild(ts); tr.appendChild(dbs); bodyEl.appendChild(tr);
  });
  showRestore();
}
async function load(){
  const out=document.getElementById('out');
  const r=await fetch('api/backups',{headers:{Accept:'application/json'}});
  const body=await r.json().catch(()=>({}));
  if(!r.ok){ out.textContent=body.error||r.status; return; }
  const d=body.destination||{};
  const where=[d.backend,d.bucket,d.container,d.region,d.endpoint].filter(Boolean).join(' · ');
  document.getElementById('dest').textContent=d.allowed?(where?('Stored in '+where):'Stored in cluster object storage'):unavailable;
  document.getElementById('miss').hidden=!body.miss;
  paint(body.backups||[]);
}
document.getElementById('now').onclick=async()=>{
  const out=document.getElementById('out'); out.textContent='Backing up…';
  const r=await fetch('api/backups',{method:'POST',headers:{Accept:'application/json'}});
  const body=await r.json().catch(()=>({}));
  out.textContent=r.ok?(body.timestamp||'Backup started.'):(body.error||r.status);
  if(r.ok) load();
};
document.getElementById('restore').onclick=async()=>{
  const out=document.getElementById('out');
  if(!selected){ out.textContent='Choose a listed backup.'; return; }
  if(!confirm('Restore '+selected+'? This replaces those databases.')) return;
  out.textContent='Restoring…';
  const r=await fetch('api/backups/restore',{method:'POST',headers:{'Content-Type':'application/json',Accept:'application/json'},body:JSON.stringify({timestamp:selected})});
  const body=await r.json().catch(()=>({}));
  out.textContent=r.ok?'Restore complete.':(body.error||r.status);
};
load();
</script>`)
	writeDash(w, sess, "Backup", b.String())
}

func (h *handler) dashReplication(w http.ResponseWriter, r *http.Request, sess *dashui.Session) {
	notice := ""
	if r.Method == http.MethodPost {
		_ = r.ParseForm()
		msg, err := h.dashReplicationResult(r, sess)
		if wantsJSON(r) {
			if err != nil {
				writeAPIError(w, err)
				return
			}
			dashui.WriteJSON(w, 200, map[string]string{"status": "ok", "message": msg})
			return
		}
		if err != nil {
			notice = `<p class="banner">` + html.EscapeString(err.Error()) + `</p>`
		} else {
			notice = `<p class="ok">` + html.EscapeString(msg) + `</p>`
		}
	}
	if dashRedirectQueryNew(w, r) {
		return
	}
	insts := h.instancesFor(sess)
	var b strings.Builder
	b.WriteString(notice)
	b.WriteString(`<div class="tab-toolbar is-spread"><p class="hint">A follower is a separate read-only resource on another node. Wait until lag is zero, then promote it or unfollow.</p>`)
	b.WriteString(`<div class="tab-toolbar-actions">`)
	if followable := h.dashFollowablePrimaries(insts); len(followable) > 0 {
		b.WriteString(`<a class="btn btn-sm" href="replication/new">Add follower</a>`)
	}
	if primaries := dashWritablePrimaries(insts); len(primaries) > 0 {
		b.WriteString(primaryActionForms(instanceRef(primaries[0]), h.store))
	}
	b.WriteString(`</div></div>`)
	if mode, err := h.currentAvailability(); err == nil && mode == postgres.AvailabilitySystem {
		word := "unprotected"
		for _, inst := range insts {
			if inst != nil && (inst.Role == postgres.RolePrimary || inst.Role == "") && h.platformProtected(inst) {
				word = "protected"
				break
			}
		}
		b.WriteString(`<p class="hint">Failover: ` + word + `. A platform replica is not an add-on. It is protected only while it is streaming within 16 MiB.</p>`)
	}
	b.WriteString(`<div class="card table-card"><table><tr><th>Instance</th><th>Role</th><th>Follows</th><th>Auto-failover</th><th>Status</th><th>Host</th><th></th></tr>`)
	rows := 0
	for _, inst := range insts {
		view := h.replicationView(inst)
		if inst == nil {
			continue
		}
		role := view.Role
		if role == "" {
			role = string(postgres.RolePrimary)
		}
		follows := ""
		if strings.EqualFold(role, string(postgres.RoleFollower)) {
			follows = firstNonEmpty(view.Follows, view.Leader)
		}
		auto := "—"
		if view.AutoFailover {
			auto = "yes"
		}
		if inst.PlatformReplica {
			view.Actions = ""
			auto = "platform"
		}
		if view.ReplicaPending {
			auto = "replica pending"
		}
		status := `<span class="muted">—</span>`
		if strings.EqualFold(role, string(postgres.RoleFollower)) {
			status = `<span class="muted">Starting…</span>`
			ref := instanceRef(inst)
			if h.store != nil {
				if p, err := h.store.Progress(ref); err == nil {
					if p.Ready || p.Available {
						status = `<span class="muted">` + html.EscapeString(firstNonEmpty(p.Message, postgres.FormatProgress(p))) + `</span>`
					} else {
						status = fmt.Sprintf(`<div class="replica-progress"><progress max="100" value="%d" aria-label="%s"></progress><span class="replica-progress-label">%s</span></div>`,
							p.Percent, html.EscapeString(p.Message), html.EscapeString(p.Message))
					}
				}
			}
		}
		if view.ReplicaPending {
			status = `<span class="muted">Replica pending: waiting for another node</span>`
		}
		fmt.Fprintf(&b, `<tr data-instance="%s"><td><code>%s</code></td><td>%s</td><td>%s</td><td>%s</td><td class="replica-status">%s</td><td><code>%s</code></td><td>%s</td></tr>`,
			html.EscapeString(instanceRef(inst)),
			html.EscapeString(view.App), html.EscapeString(role), html.EscapeString(follows), html.EscapeString(auto), status, html.EscapeString(dashInstanceHost(inst)), view.Actions)
		rows++
	}
	if rows == 0 {
		b.WriteString(`<tr><td colspan="7" class="muted">This database has no instances yet.</td></tr>`)
	}
	b.WriteString(`</table></div><p class="muted">Same as <code>flynn addons:create postgres --follow &lt;instance&gt;</code> (always streaming) and <code>flynn pg:upgrade</code>. Copy progress updates live on this page and on <code>flynn pg:wait</code>.</p>`)
	if dashNewPanel(r) {
		if followable := h.dashFollowablePrimaries(insts); len(followable) > 0 {
			b.WriteString(h.dashAddFollowerPanel(followable))
		}
	}
	b.WriteString(dashProgressScript(sess.AppID))
	writeDash(w, sess, "Followers", b.String())
}

func (h *handler) dashSettings(w http.ResponseWriter, r *http.Request, sess *dashui.Session) {
	notice := ""
	if r.Method == http.MethodPost {
		_ = r.ParseForm()
		msg, err := h.dashSettingsResult(sess, r)
		if wantsJSON(r) {
			if err != nil {
				if code := dashLifecycleStatus(err); code != 0 {
					dashui.WriteJSON(w, code, map[string]any{"ok": false, "error": err.Error()})
					return
				}
				writeAPIError(w, err)
				return
			}
			dashui.WriteJSON(w, 200, map[string]string{"status": "ok", "message": msg})
			return
		}
		if err != nil {
			notice = `<p class="banner">` + html.EscapeString(err.Error()) + `</p>`
		} else {
			notice = `<p class="ok">` + html.EscapeString(msg) + `</p>`
		}
	}
	insts := h.instancesFor(sess)
	resources := h.sessionResources(sess)
	app := dashApp(sess.AppID, sess.AppName)
	var b strings.Builder
	b.WriteString(notice)
	b.WriteString(`<div class="card"><h2>Settings</h2>`)
	b.WriteString(`<p>Destroy a Postgres resource this app owns: the controller deletes it, like <code>flynn addons:destroy</code>, and its data is gone for every attached app. A follower can always be destroyed. A primary can be destroyed only when it has no followers. Needs Admin on the app and the instance name typed to confirm. A resource attached from another app can only be detached here, like <code>flynn addons:detach</code>; it keeps running for its owner (needs Manage or Admin).</p>`)
	if len(insts) == 0 {
		b.WriteString(`<p class="muted">No Postgres resource is attached to this app.</p></div>`)
		writeDash(w, sess, "Settings", b.String())
		return
	}
	b.WriteString(`<table><tr><th>Instance</th><th>Role</th><th>Followers</th><th></th></tr>`)
	for _, inst := range insts {
		ref := instanceRef(inst)
		role := string(inst.Role)
		if role == "" {
			role = string(postgres.RolePrimary)
		}
		followers := h.followerApps(inst)
		blocked := postgres.DeleteBlockedBy(inst, followers)
		fmt.Fprintf(&b, `<tr><td><code>%s</code></td><td>%s</td><td>`, html.EscapeString(ref), html.EscapeString(role))
		if len(followers) == 0 {
			b.WriteString(`—`)
		} else {
			b.WriteString(`<code>` + html.EscapeString(strings.Join(followers, ", ")) + `</code>`)
		}
		b.WriteString(`</td><td>`)
		if res := resourceForInstance(resources, inst); res != nil && !res.OwnedByApp(app) {
			b.WriteString(settingsDetachForm(ref))
		} else if len(blocked) == 0 {
			b.WriteString(settingsDestroyForm(ref))
		} else {
			b.WriteString(`<button class="danger" type="button" disabled>Destroy resource</button>`)
		}
		b.WriteString(`</td></tr>`)
		if len(blocked) > 0 {
			fmt.Fprintf(&b, `<tr><td colspan="4" class="muted">Remove or unfollow %s before deleting this primary.</td></tr>`, html.EscapeString(strings.Join(blocked, ", ")))
		}
	}
	b.WriteString(`</table><p class="muted">Same as <code>flynn addons:destroy &lt;instance&gt;</code> and <code>flynn addons:detach</code>.</p></div>`)
	writeDash(w, sess, "Settings", b.String())
}

func settingsDetachForm(ref string) string {
	esc := html.EscapeString(ref)
	return `<form method="post" style="margin:0" data-confirm="Detach Postgres resource ` + esc + ` from this app? The instance keeps running for its owner.">` +
		`<input type="hidden" name="action" value="detach"><input type="hidden" name="instance" value="` + esc + `">` +
		`<span class="muted">Attached from another app; it keeps running for its owner.</span> <button type="submit">Detach</button></form>`
}

func settingsDestroyForm(ref string) string {
	esc := html.EscapeString(ref)
	return `<form method="post" style="margin:0" data-confirm="Destroy Postgres resource ` + esc + ` and all of its data for every attached app? This cannot be undone.">` +
		`<input type="hidden" name="action" value="delete"><input type="hidden" name="instance" value="` + esc + `">` +
		`<input name="confirm" required autocomplete="off" placeholder="` + esc + `" aria-label="Type ` + esc + ` to confirm">` +
		`<button class="danger" type="submit">Destroy resource</button></form>`
}

// dashSettingsResult runs the Settings Destroy (action=delete) and Detach
// (action=detach) with the shared dashres.go rules (dashboard_lifecycle.go).
func (h *handler) dashSettingsResult(sess *dashui.Session, r *http.Request) (string, error) {
	switch strings.TrimSpace(r.FormValue("action")) {
	case "delete":
		ref, err := h.destroyFromSettings(sess, r.FormValue("instance"), r.FormValue("confirm"))
		if err != nil {
			return "", err
		}
		return "Destroyed resource " + ref, nil
	case "detach":
		ref, err := h.detachFromSettings(sess, r.FormValue("instance"))
		if err != nil {
			return "", err
		}
		return "Detached resource " + ref + " from this app", nil
	}
	return "", fmt.Errorf("unknown settings action")
}

// errNotYourInstance is what a dashboard action returns when the named
// instance is not one of the session app's own resources.
var errNotYourInstance = fmt.Errorf("postgres instance not found: it is not attached to this app")

// ownedInstance resolves ref (app name, plugin id, or controller resource id)
// only among the session app's own resources. It never falls back to the
// global store, so one tenant's dashboard cannot name another tenant's
// instance.
func (h *handler) ownedInstance(sess *dashui.Session, ref string) *postgres.Instance {
	ref = strings.TrimSpace(ref)
	if ref == "" {
		return nil
	}
	for _, inst := range h.instancesFor(sess) {
		if inst == nil {
			continue
		}
		if strings.EqualFold(instanceRef(inst), ref) || strings.EqualFold(inst.ID, ref) || strings.EqualFold(inst.App, ref) {
			return inst
		}
	}
	return h.instanceFromResourceRef(sess, ref)
}

// ownedRef is the store key (app name, else id) of the session app's own
// instance named by ref, or errNotYourInstance.
func (h *handler) ownedRef(sess *dashui.Session, ref string) (string, error) {
	inst := h.ownedInstance(sess, ref)
	if inst == nil {
		return "", errNotYourInstance
	}
	return instanceRef(inst), nil
}

// instanceFromResourceRef maps a controller resource id onto the isolated
// instance the store already has (instancesFor dedupes by app name, so the
// UUID is otherwise dropped).
func (h *handler) instanceFromResourceRef(sess *dashui.Session, ref string) *postgres.Instance {
	if h == nil || sess == nil {
		return nil
	}
	app := strings.TrimSpace(sess.AppID)
	if app == "" {
		app = strings.TrimSpace(sess.AppName)
	}
	if app == "" {
		return nil
	}
	resources, err := h.appResources(app)
	if err != nil && sess.AppName != "" && sess.AppName != app {
		resources, err = h.appResources(sess.AppName)
	}
	if err != nil {
		return nil
	}
	for _, r := range resources {
		if !resourceMatchesInstance(r, ref) {
			continue
		}
		inst := instanceFromResource(r, app)
		if inst == nil {
			continue
		}
		if h.store != nil {
			if existing, err := h.store.Get(firstNonEmptyLocal(inst.App, inst.ID)); err == nil && existing != nil {
				return existing
			}
		}
		return inst
	}
	return nil
}

func (h *handler) forgetInstance(inst *postgres.Instance) {
	if h == nil || h.store == nil || inst == nil {
		return
	}
	h.store.Forget(inst.ID)
	if inst.App != "" && inst.App != inst.ID {
		h.store.Forget(inst.App)
	}
}

func wantsJSON(r *http.Request) bool {
	if r == nil {
		return false
	}
	if strings.Contains(strings.ToLower(r.Header.Get("Accept")), "application/json") {
		return true
	}
	return strings.Contains(strings.ToLower(r.Header.Get("Content-Type")), "application/json")
}

func (h *handler) dashReplicationResult(r *http.Request, sess *dashui.Session) (string, error) {
	action := strings.TrimSpace(r.FormValue("action"))
	choose, ok := map[string]string{
		"follow":   "a primary to follow",
		"upgrade":  "a primary to upgrade",
		"promote":  "a follower",
		"unfollow": "a follower",
		"remove":   "a follower",
		"wait":     "a follower",
	}[action]
	if !ok {
		return "", fmt.Errorf("unknown replication action %q; nothing was changed", action)
	}
	id := strings.TrimSpace(r.FormValue("instance"))
	if id == "" {
		return "", fmt.Errorf("choose %s", choose)
	}
	if action != "follow" {
		own, err := h.ownedRef(sess, id)
		if err != nil {
			return "", err
		}
		id = own
	}
	switch action {
	case "follow":
		if err := h.dashFollow(sess, id, r.FormValue("runtime"), r.FormValue("auto_failover") == "1" || r.FormValue("auto_failover") == "on"); err != nil {
			return "", err
		}
		return "Follower started with streaming replication. It is read-only until you promote or unfollow it.", nil
	case "promote":
		res, err := h.promoteFollower(id, promoteOptions{})
		if err != nil {
			return "", err
		}
		if res != nil && res.PreviousLeader != nil && res.PreviousLeader.Role == postgres.RoleDeposed {
			return "Follower promoted. It was restarted as the primary and accepted a write. The previous leader is stopped and a replacement replica is created when another node is available.", nil
		}
		return "Follower promoted. It was restarted as the primary and accepted a write. The previous leader remains as its own resource.", nil
	case "unfollow":
		if _, err := h.unfollowFollower(id); err != nil {
			return "", err
		}
		return "Replication stopped. This instance was restarted as a standalone writable copy.", nil
	case "remove":
		if err := h.removeFollower(id); err != nil {
			return "", err
		}
		return "Follower removed. Replication stopped and the replica was deleted.", nil
	case "wait":
		ctx, cancel := timeoutCtx(r)
		defer cancel()
		if err := h.store.Wait(ctx, id); err != nil {
			return "", err
		}
		return "Follower lag is zero.", nil
	}
	if _, err := h.startUpgrade(id, h.imageRefreshOptions(nil)); err != nil {
		return "", err
	}
	return "Upgrade started. A follower on the current plugin image is promoted, attachments are rewritten, and the old primary is removed.", nil
}

func (h *handler) dashFollow(sess *dashui.Session, leader, runtime string, autoFailover bool) error {
	app := sessApp(sess)
	appRef := app
	if sess != nil && sess.AppID != "" {
		appRef = sess.AppID
	}
	inst := h.resolveFollowLeader(sess, leader)
	if inst == nil {
		return postgres.ErrNotFound
	}
	if inst.Role == postgres.RoleFollower {
		return postgres.ErrFollowFollower
	}
	if inst.Role == postgres.RoleDeposed {
		return fmt.Errorf("cannot add a follower of a deposed primary")
	}
	follow := instanceRef(inst)
	if follow == "" {
		return postgres.ErrNotFound
	}
	if mode, err := h.currentAvailability(); err == nil && mode == postgres.AvailabilitySystem {
		autoFailover = false
	}
	_, err := h.provisionFollow(app, appRef, follow, runtime, autoFailover)
	return err
}

// resolveFollowLeader maps a dashboard instance field (app name, plugin id, or
// controller resource id) onto a primary the store can Follow.
func (h *handler) resolveFollowLeader(sess *dashui.Session, ref string) *postgres.Instance {
	ref = strings.TrimSpace(ref)
	if ref == "" {
		return nil
	}
	inst := h.ownedInstance(sess, ref)
	if inst == nil {
		return nil
	}
	if h.store != nil {
		if adopted := h.store.Adopt(inst); adopted != nil {
			inst = adopted
		}
	}
	return inst
}

func (h *handler) syncResourceEnv(sess *dashui.Session, inst *postgres.Instance) {
	if h == nil || inst == nil || strings.TrimSpace(inst.App) == "" || h.client == nil {
		return
	}
	app := sessApp(sess)
	if sess != nil && strings.TrimSpace(sess.AppID) != "" {
		app = sess.AppID
	}
	if app == "" {
		app = strings.TrimSpace(inst.Tenant)
	}
	if app == "" && len(inst.Attachments) > 0 {
		app = strings.TrimSpace(inst.Attachments[0].App)
	}
	if app == "" {
		return
	}
	resources, err := h.appResources(app)
	if err != nil {
		return
	}
	for _, r := range resources {
		if r == nil || r.Env == nil {
			continue
		}
		if strings.TrimSpace(r.Env["FLYNN_POSTGRES"]) != inst.App {
			continue
		}
		applyPostgresResourceEnv(inst, r.Env, nil)
		stripTenantPostgresCredentials(r.Env)
		_ = h.client.PutResource(r)
		return
	}
}

func sessApp(sess *dashui.Session) string {
	if sess == nil {
		return ""
	}
	if strings.TrimSpace(sess.AppName) != "" {
		return sess.AppName
	}
	return sess.AppID
}

type replicationView struct {
	App            string
	Role           string
	Leader         string
	Follows        string
	Followers      []string
	Lag            int64
	Runtime        string
	Mode           string
	AutoFailover   bool
	ReplicaPending bool
	Actions        string
}

func (h *handler) replicationView(inst *postgres.Instance) replicationView {
	v := replicationView{
		App:       inst.App,
		Role:      string(inst.Role),
		Leader:    inst.LeaderID,
		Followers: inst.Followers,
		Lag:       inst.LagBytes,
		Runtime:   inst.Runtime,
		Mode:      string(inst.Mode),
	}
	if v.Role == "" {
		v.Role = string(postgres.RolePrimary)
	}
	ref := instanceRef(inst)
	if h.store != nil {
		if info, err := h.store.Info(ref); err == nil {
			v.Role = string(info.Role)
			v.Leader = info.LeaderID
			v.Follows = info.Follows
			v.Followers = info.Followers
			v.Lag = info.LagBytes
			v.Runtime = info.Runtime
			v.Mode = string(info.Mode)
			v.AutoFailover = info.AutoFailover
			v.ReplicaPending = info.ReplicaPending
			if info.App != "" {
				v.App = info.App
			}
		}
	}
	follower := strings.EqualFold(v.Role, string(postgres.RoleFollower))
	if follower {
		v.Actions = followerActionForms(ref, v.AutoFailover)
		return v
	}
	v.Actions = primaryActionForms(ref, h.store)
	return v
}

func instanceRef(inst *postgres.Instance) string {
	if inst == nil {
		return ""
	}
	if inst.App != "" {
		return inst.App
	}
	return inst.ID
}

func primaryActionForms(ref string, store *postgres.Store) string {
	if store != nil {
		if task := store.LatestUpgrade(ref); task != nil && task.Status != postgres.TaskDone && task.Status != postgres.TaskFailed {
			msg := html.EscapeString(task.Status)
			if task.Progress != nil {
				msg = html.EscapeString(formatWaitLine(task.Status, *task.Progress))
			}
			bar := ""
			if task.Progress != nil && !task.Progress.Ready {
				bar = fmt.Sprintf(`<div class="replica-progress"><progress max="100" value="%d" aria-label="%s"></progress></div>`, task.Progress.Percent, msg)
			}
			return `<div class="replica-progress">` + bar + `<span class="pill">` + msg + `</span></div>`
		}
	}
	esc := html.EscapeString(ref)
	return `<form method="post" style="margin:0" data-confirm="Upgrade ` + esc + `? A copy on the current image takes over, and apps lose their connections for a moment."><input type="hidden" name="action" value="upgrade"><input type="hidden" name="instance" value="` + esc + `"><button class="primary" type="submit">Upgrade</button></form>`
}

func followerActionForms(ref string, autoFailover bool) string {
	esc := html.EscapeString(ref)
	confirm := "Promote this follower to primary? The previous primary is stopped and retired, and its apps are moved to this one."
	if autoFailover {
		confirm = "Promote this auto-failover follower to primary? The previous leader is fenced and a replacement replica is created."
	}
	return `<div class="row" style="display:flex;gap:.75rem;flex-wrap:wrap;align-items:center">` +
		`<form method="post" style="margin:0" data-confirm="` + html.EscapeString(confirm) + `"><input type="hidden" name="action" value="promote"><input type="hidden" name="instance" value="` + esc + `"><button class="primary" type="submit">Promote</button></form>` +
		`<form method="post" style="margin:0" data-confirm="Stop replication and leave a standalone writable copy?"><input type="hidden" name="action" value="unfollow"><input type="hidden" name="instance" value="` + esc + `"><button class="danger" type="submit">Unfollow</button></form>` +
		`<form method="post" style="margin:0" data-confirm="Remove this follower? Replication stops and the replica is deleted."><input type="hidden" name="action" value="remove"><input type="hidden" name="instance" value="` + esc + `"><button class="danger" type="submit">Remove</button></form>` +
		`</div>`
}

func (h *handler) removeFollower(id string) error {
	if err := h.rejectPlatformReplicaControl(id); err != nil {
		return err
	}
	id = strings.TrimSpace(id)
	if h == nil || h.store == nil || id == "" {
		return fmt.Errorf("choose a follower")
	}
	inst, err := h.store.Get(id)
	if err != nil && !errors.Is(err, postgres.ErrNotFound) {
		return err
	}
	if inst != nil {
		if !replicaCanBeRemoved(string(inst.Role)) {
			return fmt.Errorf("only a follower can be removed this way")
		}
		if err := postgres.CanDeleteResource(inst, h.followerApps(inst)); err != nil {
			return err
		}
		h.deleteIsolatedReplica(inst)
		h.store.Forget(inst.ID)
		h.emitFollowerRemoved(inst, "reason=deleted")
		return nil
	}
	if h.client == nil || !postgres.IsolatedInstanceApp(id) {
		return postgres.ErrNotFound
	}
	rel, relErr := h.client.GetAppRelease(id)
	if relErr != nil || rel == nil || !envIsRemovableReplica(rel.Env, []string{"FLYNN_POSTGRES_ROLE", "POSTGRES_ROLE"}, "FLYNN_POSTGRES_LEADER") {
		if relErr != nil || rel == nil {
			return postgres.ErrNotFound
		}
		return fmt.Errorf("only a follower can be removed this way")
	}
	startIsolatedAppDeletion(h.client, id)
	return nil
}

func (h *handler) deleteIsolatedReplica(inst *postgres.Instance) {
	if h == nil || h.client == nil || inst == nil {
		return
	}
	name := strings.TrimSpace(inst.App)
	if name == "" {
		name = strings.TrimSpace(inst.ID)
	}
	if name == "" {
		return
	}
	startIsolatedAppDeletion(h.client, name)
}

func replicaCanBeRemoved(role string) bool {
	switch strings.ToLower(strings.TrimSpace(role)) {
	case "follower", "deposed":
		return true
	default:
		return false
	}
}

func envIsRemovableReplica(env map[string]string, roleKeys []string, leaderKey string) bool {
	if len(env) == 0 {
		return false
	}
	for _, key := range roleKeys {
		role := strings.ToLower(strings.TrimSpace(env[key]))
		if role == "" {
			continue
		}
		return role == "follower" || role == "deposed"
	}
	return strings.TrimSpace(env[leaderKey]) != ""
}

func (h *handler) dashFollowablePrimaries(insts []*postgres.Instance) []*postgres.Instance {
	var primaries []*postgres.Instance
	for _, inst := range insts {
		if inst == nil {
			continue
		}
		role := inst.Role
		if h.store != nil {
			if info, err := h.store.Info(instanceRef(inst)); err == nil {
				role = info.Role
			}
		}
		if role == postgres.RoleFollower || role == postgres.RoleDeposed {
			continue
		}
		primaries = append(primaries, inst)
	}
	return primaries
}

func (h *handler) dashAddFollowerPanel(primaries []*postgres.Instance) string {
	if len(primaries) == 0 {
		return ""
	}
	return dashFormPanel(
		"postgres-follow-panel",
		"Add follower",
		"A separate read-only replica. Choose options, then add it.",
		"replication",
		"add-follower-form",
		"..",
		"Add follower",
		dashAddFollowerFields(primaries, h.offerAutoFailover()),
	)
}

func (h *handler) offerAutoFailover() bool {
	mode, err := h.currentAvailability()
	return err != nil || mode != postgres.AvailabilitySystem
}

func (h *handler) platformProtected(primary *postgres.Instance) bool {
	if h == nil || h.store == nil || primary == nil || primary.ReplicaPending {
		return false
	}
	for _, fol := range h.store.PlatformReplicas() {
		if fol == nil || (fol.LeaderID != primary.ID && fol.LeaderID != primary.App) {
			continue
		}
		if h.client == nil {
			return false
		}
		return h.replicaHealthy(fol, primary)
	}
	return false
}

func dashAddFollowerFields(primaries []*postgres.Instance, auto bool) string {
	var b strings.Builder
	b.WriteString(`<input type="hidden" name="action" value="follow">`)
	if len(primaries) == 1 {
		fmt.Fprintf(&b, `<input type="hidden" name="instance" value="%s">`, html.EscapeString(instanceRef(primaries[0])))
	} else {
		b.WriteString(`<label for="follow-primary">Primary</label><select id="follow-primary" name="instance">`)
		for _, inst := range primaries {
			ref := instanceRef(inst)
			label := inst.App
			if label == "" {
				label = ref
			}
			fmt.Fprintf(&b, `<option value="%s">%s</option>`, html.EscapeString(ref), html.EscapeString(label))
		}
		b.WriteString(`</select>`)
	}
	if auto {
		b.WriteString(`<label><input type="checkbox" name="auto_failover" value="1"> Automatic failover</label>`)
		b.WriteString(`<p class="hint">Place the replica on another host and promote it if the primary job is lost. Needs two or more live nodes. A replacement replica is then created to keep the pair.</p>`)
	} else {
		b.WriteString(`<p class="hint">Cluster availability is system. This follower stays read-only. The platform replica is the failover target.</p>`)
	}
	return b.String()
}

func dashProgressScript(appID string) string {
	// Unlike strconv.Quote, this leaves no "</script>" in the page.
	topic, _ := json.Marshal("app:" + strings.TrimSpace(appID) + "/progress")
	return `<script>
(function(){
  async function tick(){
    try {
      const r = await fetch('api/progress', {headers:{Accept:'application/json'}, credentials:'same-origin'});
      if(r.ok){
        const data = await r.json();
        const items = data.followers || [];
        document.querySelectorAll('tr[data-instance]').forEach(row => {
          const inst = row.getAttribute('data-instance');
          const cell = row.querySelector('.replica-status');
          if(!cell || !inst) return;
          const p = items.find(x => (x.follower||'').toLowerCase() === inst.toLowerCase());
          if(!p) return;
          if(p.ready){
            cell.innerHTML = '<span class="muted">'+(p.message||'ready')+'</span>';
            return;
          }
          const msg = p.message || (p.percent+'%');
          cell.innerHTML = '<div class="replica-progress"><progress max="100" value="'+(p.percent||0)+'" aria-label="'+msg.replace(/"/g,'')+'"></progress><span class="replica-progress-label">'+msg.replace(/</g,'')+'</span></div>';
        });
      }
    } catch(e) {}
  }
  tick();
  var topic = ` + string(topic) + `;
  var s = document.createElement('script');
  s.src = '/api/live.js';
  s.onload = function(){
    if (window.FlynnLive && window.FlynnLive.watch) window.FlynnLive.watch(topic, tick);
  };
  document.head.appendChild(s);
})();
</script>`
}

type logicalDatabaseView struct {
	Name     string `json:"name"`
	Instance string `json:"instance,omitempty"`
	Role     string `json:"role,omitempty"`
}

func (h *handler) dashListDatabases(w http.ResponseWriter, _ *http.Request, sess *dashui.Session) {
	var out []logicalDatabaseView
	for _, inst := range h.instancesFor(sess) {
		if inst == nil {
			continue
		}
		role := string(inst.Role)
		if role == "" {
			role = string(postgres.RolePrimary)
		}
		for _, name := range h.databasesFor(inst) {
			out = append(out, logicalDatabaseView{Name: name, Instance: inst.App, Role: role})
		}
	}
	if out == nil {
		out = []logicalDatabaseView{}
	}
	dashui.WriteJSON(w, 200, out)
}

func (h *handler) databasesFor(inst *postgres.Instance) []string {
	if inst == nil {
		return nil
	}
	seen := map[string]bool{}
	var out []string
	add := func(name string) {
		name = strings.TrimSpace(name)
		if name == "" || seen[name] {
			return
		}
		seen[name] = true
		out = append(out, name)
	}
	if h.live() {
		for _, name := range listDatabasesOnInstance(inst) {
			add(name)
		}
	}
	for _, db := range inst.Databases {
		add(db.Name)
	}
	if h.store != nil {
		if stored, err := h.store.Get(instanceRef(inst)); err == nil {
			for _, db := range stored.Databases {
				add(db.Name)
			}
		}
	}
	return out
}

func (h *handler) dashCreateDatabase(w http.ResponseWriter, r *http.Request, sess *dashui.Session) {
	msg, err := h.createDatabaseFromRequest(r, sess)
	if err != nil {
		writeAPIError(w, err)
		return
	}
	if wantsJSON(r) {
		dashui.WriteJSON(w, 200, map[string]string{"status": "ok", "message": msg})
		return
	}
	http.Redirect(w, r, "databases", http.StatusSeeOther)
}

func (h *handler) createDatabaseFromRequest(r *http.Request, sess *dashui.Session) (string, error) {
	name := strings.TrimSpace(r.FormValue("name"))
	id := strings.TrimSpace(r.FormValue("instance"))
	if name == "" && strings.Contains(strings.ToLower(r.Header.Get("Content-Type")), "json") {
		var body struct {
			Name     string `json:"name"`
			Instance string `json:"instance"`
		}
		if err := decode(r, &body); err != nil {
			return "", err
		}
		name = strings.TrimSpace(body.Name)
		if id == "" {
			id = strings.TrimSpace(body.Instance)
		}
	}
	if id == "" {
		id = h.primaryRef(sess)
	}
	if id == "" {
		return "", fmt.Errorf("choose a primary instance")
	}
	own, err := h.ownedRef(sess, id)
	if err != nil {
		return "", err
	}
	id = own
	if err := h.createLogicalDatabase(id, name); err != nil {
		return "", err
	}
	extra := ""
	if sess != nil {
		extra = sess.AppID
	}
	h.notifyInstance(id, "resources", name, extra)
	return "Created database " + name, nil
}

func (h *handler) primaryRef(sess *dashui.Session) string {
	for _, inst := range h.instancesFor(sess) {
		if inst == nil || inst.Role == postgres.RoleFollower || inst.ReadOnly {
			continue
		}
		return instanceRef(inst)
	}
	return ""
}

func (h *handler) dumpTarget(sess *dashui.Session) (*postgres.Instance, error) {
	var primary *postgres.Instance
	for _, inst := range h.instancesFor(sess) {
		if inst == nil {
			continue
		}
		if inst.Role != postgres.RoleFollower && !inst.ReadOnly {
			primary = inst
			break
		}
		if primary == nil {
			primary = inst
		}
	}
	if primary == nil {
		return nil, fmt.Errorf("attach a Postgres resource before taking a backup")
	}
	if h.store != nil {
		if got, err := h.store.Get(instanceRef(primary)); err == nil {
			return got, nil
		}
	}
	return primary, nil
}

func (h *handler) fileBackups() bool {
	dest, err := h.backupDestination()
	return err != nil || !dest.Allowed
}

// refuseDumpGET answers GET on the dump with 405. The dump is a full copy of
// the tenant's data, so only POST (with app:resources:write) runs it: a link,
// prefetch or image tag cannot start one.
func refuseDumpGET(w http.ResponseWriter, _ *http.Request, _ httprouter.Params) {
	w.Header().Set("Allow", http.MethodPost)
	http.Error(w, "dump needs POST", http.StatusMethodNotAllowed)
}

// maxDumpUpload bounds a dashboard file restore; tests shorten it.
var maxDumpUpload int64 = pluginui.MaxDumpUpload

func (h *handler) dashDump(w http.ResponseWriter, r *http.Request, sess *dashui.Session) {
	if !h.fileBackups() {
		rejectFileBackup(w)
		return
	}
	inst, err := h.dumpTarget(sess)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	pluginui.ServeDump(w, r, "postgres.dump", func(ctx context.Context, out io.Writer) error {
		return runDump(ctx, inst.MaintenanceURL(), out)
	})
}

func (h *handler) dashRestore(w http.ResponseWriter, r *http.Request, sess *dashui.Session) {
	if !h.fileBackups() {
		rejectFileBackup(w)
		return
	}
	inst, err := h.dumpTarget(sess)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	src, err := pluginui.ReadDumpUpload(r, maxDumpUpload)
	if err != nil {
		pluginui.WriteUploadError(w, err)
		return
	}
	defer src.Close()
	// A closed browser tab, or the dashboard's own timeout, does not stop a
	// restore that has started.
	if err := runRestore(context.WithoutCancel(r.Context()), inst.MaintenanceURL(), src); err != nil {
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}
	dashui.WriteJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func overviewHTML(insts []*postgres.Instance) string {
	var b strings.Builder
	if len(insts) == 0 {
		b.WriteString(`<div class="card"><p class="muted">No Postgres resource is attached to this app.</p></div>`)
		return b.String()
	}
	for _, inst := range insts {
		health := "ok"
		if inst.Nodes != 1 {
			health = "unexpected node count"
		}
		fmt.Fprintf(&b, `<div class="card"><p class="ok">Health: %s</p>`, html.EscapeString(health))
		b.WriteString(`<p>TLS: on. The attachment URLs use <code>sslmode=require</code>. The server also accepts a client that asks for a connection without TLS, so use TLS in every client, above all through <code>addons:expose</code>.</p>`)
		fmt.Fprintf(&b, `<p>Nodes: <code>%d</code> · volume <code>%s</code> · app <code>%s</code></p>`, inst.Nodes, html.EscapeString(inst.Volume), html.EscapeString(inst.App))
		b.WriteString(`<table><tr><th>Env</th><th>Value</th></tr>`)
		for _, att := range inst.Attachments {
			label := attachmentDisplay(att)
			if label == "" {
				continue
			}
			fmt.Fprintf(&b, `<tr><td><code>%s</code></td><td><code>%s</code></td></tr>`, html.EscapeString(label), html.EscapeString(maskURL(att.URL)))
		}
		b.WriteString(`</table><p>Attached apps</p><table><tr><th>App</th><th>Attachment</th></tr>`)
		if len(inst.Attachments) == 0 {
			b.WriteString(`<tr><td colspan="2" class="muted">none</td></tr>`)
		}
		for _, att := range inst.Attachments {
			label := attachmentDisplay(att)
			if label == "" {
				label = "—"
			}
			fmt.Fprintf(&b, `<tr><td><code>%s</code></td><td><code>%s</code></td></tr>`, html.EscapeString(att.App), html.EscapeString(label))
		}
		b.WriteString(`</table><p class="muted">Same as <code>flynn pg:info</code>. Detach with <code>flynn addons:detach &lt;attachment&gt;</code> from that app, or from the dashboard overview.</p></div>`)
	}
	return b.String()
}

func attachmentDisplay(att postgres.Attachment) string {
	keys := postgres.AttachmentURLKeys(att.Env, att.Env)
	if len(keys) > 0 {
		return strings.Join(keys, ", ")
	}
	as := strings.TrimSpace(att.As)
	if as == "" {
		return ""
	}
	if strings.HasSuffix(as, "_URL") {
		return as
	}
	return as + "_URL"
}

func envCount(insts []*postgres.Instance, apps ...string) int {
	refs := map[string]bool{}
	for _, app := range apps {
		if strings.TrimSpace(app) != "" {
			refs[app] = true
		}
	}
	n := 0
	for _, inst := range insts {
		matched := false
		for _, att := range inst.Attachments {
			if len(refs) == 0 || refs[att.App] {
				if len(att.Env) > 0 {
					n += len(att.Env)
				} else {
					n++
				}
				matched = true
				break
			}
		}
		if !matched && len(inst.Attachments) > 0 && len(refs) > 0 {
			n++
		}
	}
	return n
}

func maskURL(raw string) string {
	if i := strings.Index(raw, ":"); i >= 0 {
		if at := strings.Index(raw, "@"); at > i {
			return raw[:i+3] + ":***" + raw[at:]
		}
	}
	return raw
}
