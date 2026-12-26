// Package dashui is the copy-paste kit for a Flynn plugin dashboard UI.
// Serve it under the manifest dashboard.base_url path (usually /dashboard).
// Copy this directory into each plugin; do not import this template module.
package dashui

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"html"
	"io"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/randy-girard/flynn/pkg/pluginui"
)

// Session is the signed-in dashboard user scoped to one app.
type Session struct {
	UserID      string
	Email       string
	AppID       string
	AppName     string
	Plugin      string
	Permissions []string
	ResourceID  string
	Base        string
	Theme       string
	// ControllerToken is the user's own controller access token (the SSO
	// controller_token, else the proxy's X-Flynn-Access-Token). Controller
	// calls made for the user use it, never the plugin key. Never log it.
	ControllerToken string
}

// Card is GET /card JSON for the Resources tab tile.
type Card struct {
	Status   string            `json:"status"`
	Attached bool              `json:"attached"`
	Summary  string            `json:"summary"`
	EnvCount int               `json:"env_count"`
	Details  map[string]string `json:"details,omitempty"`
}

// MetricEvent is one per-app datastore sample for the dashboard.
type MetricEvent struct {
	AppID      string             `json:"app_id"`
	ResourceID string             `json:"resource_id,omitempty"`
	Plugin     string             `json:"plugin"`
	Timestamp  time.Time          `json:"timestamp"`
	JobID      string             `json:"job_id,omitempty"`
	Series     map[string]float64 `json:"series"`
}

// FlynnEvent is one flynn-host-shaped row for POST /webhooks/flynn (EventSwimlane).
type FlynnEvent struct {
	EventID     string            `json:"event_id"`
	Timestamp   time.Time         `json:"timestamp"`
	HostID      string            `json:"host_id"`
	Code        string            `json:"code"`
	Description string            `json:"description"`
	Severity    string            `json:"severity"`
	JobID       string            `json:"job_id,omitempty"`
	AppID       string            `json:"app_id"`
	ProcessType string            `json:"process_type,omitempty"`
	ReleaseID   string            `json:"release_id,omitempty"`
	Metadata    map[string]string `json:"metadata,omitempty"`
}

// FromRequest authenticates the request (fromRequest) and adds the user's
// controller token from X-Flynn-Access-Token when the SSO token has none.
func FromRequest(r *http.Request) (*Session, error) {
	sess, err := fromRequest(r)
	if err != nil || sess == nil {
		return sess, err
	}
	if sess.ControllerToken == "" {
		sess.ControllerToken = strings.TrimSpace(r.Header.Get("X-Flynn-Access-Token"))
	}
	return sess, nil
}

// fromRequest authenticates a dashboard SSO JWT or optional dev headers.
func fromRequest(r *http.Request) (*Session, error) {
	base := strings.TrimSpace(r.Header.Get("X-Flynn-Dashboard-Base"))
	if base == "" {
		base = "/dashboard/"
	}
	if !strings.HasSuffix(base, "/") {
		base += "/"
	}
	theme := requestTheme(r)
	if optionalSSO() {
		if app := strings.TrimSpace(r.Header.Get("X-Flynn-Dashboard-App")); app != "" {
			return &Session{
				UserID:      strings.TrimSpace(first(r.Header.Get("X-Flynn-Dashboard-User"), "dev")),
				Email:       strings.TrimSpace(r.Header.Get("X-Flynn-Dashboard-Email")),
				AppID:       app,
				Plugin:      strings.TrimSpace(r.Header.Get("X-Flynn-Dashboard-Plugin")),
				Permissions: devPermissions(r),
				Base:        base,
				Theme:       theme,
			}, nil
		}
		if app := strings.TrimSpace(r.URL.Query().Get("app_id")); app != "" {
			return &Session{UserID: "dev", AppID: app, Permissions: devPermissions(r), Base: base, Theme: theme}, nil
		}
	}
	token := bearer(r.Header.Get("Authorization"))
	if token == "" {
		return nil, fmt.Errorf("missing dashboard SSO token")
	}
	sess, err := parseJWT(token)
	if err != nil {
		return nil, err
	}
	sess.Base = base
	sess.Theme = theme
	if sess.AppID == "" {
		return nil, fmt.Errorf("SSO token missing app_id")
	}
	return sess, nil
}

// devPermissions are the permissions of a header-only (DASHBOARD_SSO_OPTIONAL)
// session: the comma-separated X-Flynn-Dashboard-Permissions header, or full
// access in the local docker-compose mode (DASHBOARD_DEV). Otherwise none, and
// write routes refuse an empty permission set.
func devPermissions(r *http.Request) []string {
	if v := strings.TrimSpace(r.Header.Get("X-Flynn-Dashboard-Permissions")); v != "" {
		var out []string
		for _, p := range strings.Split(v, ",") {
			if p = strings.TrimSpace(p); p != "" {
				out = append(out, p)
			}
		}
		return out
	}
	if DevEnabled() {
		return []string{"*"}
	}
	return nil
}

func optionalSSO() bool {
	v := strings.TrimSpace(os.Getenv("DASHBOARD_SSO_OPTIONAL"))
	return v == "1" || strings.EqualFold(v, "true")
}

func bearer(h string) string {
	h = strings.TrimSpace(h)
	if strings.HasPrefix(strings.ToLower(h), "bearer ") {
		return strings.TrimSpace(h[7:])
	}
	return ""
}

func first(vals ...string) string {
	for _, v := range vals {
		if strings.TrimSpace(v) != "" {
			return v
		}
	}
	return ""
}

func requestTheme(r *http.Request) string {
	t := strings.ToLower(strings.TrimSpace(first(r.URL.Query().Get("theme"), r.Header.Get("X-Flynn-Dashboard-Theme"))))
	if t == "light" || t == "dark" {
		return t
	}
	return ""
}

// PluginName is the manifest name of this plugin. A dashboard SSO token is
// accepted only when it was minted for this plugin, so a token handed to one
// plugin cannot be replayed against another. Keep it equal to
// flynn-plugin.json "name" (a unit test checks).
var PluginName = "postgres"

var verifiers sync.Map // jwksURL|plugin -> *pluginui.Verifier

func verifier(jwksURL string) *pluginui.Verifier {
	key := jwksURL + "|" + PluginName
	if v, ok := verifiers.Load(key); ok {
		return v.(*pluginui.Verifier)
	}
	v, _ := verifiers.LoadOrStore(key, pluginui.NewVerifier(jwksURL, PluginName))
	return v.(*pluginui.Verifier)
}

// parseJWT verifies the dashboard SSO token (signature, kid, iss, aud, exp and
// plugin binding) with the shared pkg/pluginui verifier.
func parseJWT(raw string) (*Session, error) {
	c, err := verifier(strings.TrimSpace(os.Getenv("DASHBOARD_SSO_JWKS_URL"))).Verify(raw)
	if err != nil {
		return nil, err
	}
	return &Session{
		UserID:      c.Sub,
		Email:       c.Email,
		AppID:       c.AppID,
		AppName:     c.AppName,
		Plugin:      c.Plugin,
		Permissions: c.Permissions,
		ResourceID:  c.ResourceID,
		// The user's own controller token: dashboard writes act as the user.
		ControllerToken: c.ControllerToken,
	}, nil
}

// WriteJSON writes v as application/json.
func WriteJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

// AppHref is the dashboard SPA URL for the session app (open with target=_parent).
func AppHref(sess *Session) string {
	if sess == nil {
		return "/apps"
	}
	id := first(sess.AppName, sess.AppID)
	if id == "" {
		return "/apps"
	}
	return "/apps/" + url.PathEscape(id)
}

func hostedInDashboard(sess *Session) bool {
	return sess != nil && strings.Contains(sess.Base, "/api/plugin-ui/")
}

// Hosted is true when the Flynn dashboard SPA embeds this page in an iframe.
func Hosted(sess *Session) bool {
	return hostedInDashboard(sess)
}

// Nav is section links for standalone / docker-compose viewing. The dashboard
// SPA already owns tabs, so this is empty when Hosted.
func Nav(sess *Session, items ...[2]string) string {
	if Hosted(sess) || len(items) == 0 {
		return ""
	}
	var b strings.Builder
	b.WriteString(`<nav class="row muted" aria-label="Add-on sections">`)
	for i, it := range items {
		if i > 0 {
			b.WriteByte(' ')
		}
		fmt.Fprintf(&b, `<a href="%s">%s</a>`, html.EscapeString(it[0]), html.EscapeString(it[1]))
	}
	b.WriteString(`</nav>`)
	return b.String()
}

// DevEnabled is set by local docker compose (never by flynn-plugin.json).
func DevEnabled() bool {
	v := strings.TrimSpace(os.Getenv("DASHBOARD_DEV"))
	return v == "1" || strings.EqualFold(v, "true")
}

// DevAddr is the HTTP listen address for docker-compose dashboard-dev.
func DevAddr() string {
	p := strings.TrimSpace(os.Getenv("PORT"))
	if p == "" {
		return ":8090"
	}
	if strings.HasPrefix(p, ":") {
		return p
	}
	return ":" + p
}

// DevHandler redirects `/` to the overview with a demo app_id so a browser can
// open the UI without SSO headers. Production plugin binaries ignore this.
func DevHandler(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/" {
			http.Redirect(w, r, "/dashboard/?app_id=demo", http.StatusFound)
			return
		}
		next.ServeHTTP(w, r)
	})
}

// liveScopes are the dashboard topics this page follows.
// An invalidation reloads the page. The page does not poll.
var liveScopes = []string{"resources", "scale"}

func liveAppID(id string) bool {
	if id == "" || len(id) > 128 {
		return false
	}
	for i, r := range id {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9':
		case (r == '_' || r == '-' || r == '.') && i > 0:
		default:
			return false
		}
	}
	return true
}

func liveBoot(sess *Session) string {
	if sess == nil || !liveAppID(strings.TrimSpace(sess.AppID)) {
		return ""
	}
	app := strings.TrimSpace(sess.AppID)
	var topics []string
	for _, scope := range liveScopes {
		topics = append(topics, strconv.Quote("app:"+app+"/"+scope))
	}
	if len(topics) == 0 {
		return ""
	}
	return `<script>
(function(){
  var topics = [` + strings.Join(topics, ",") + `];
  var dirty = false;
  function typing(){
    var el = document.activeElement;
    return !!(el && (el.tagName === "INPUT" || el.tagName === "TEXTAREA" || el.tagName === "SELECT"));
  }
  function refresh(){
    if (typing()) { dirty = true; return; }
    dirty = false;
    if (typeof window.flynnLiveRefresh === "function") { window.flynnLiveRefresh(); return; }
    location.reload();
  }
  document.addEventListener("focusout", function(){
    if (!dirty) return;
    setTimeout(function(){ if (!typing()) refresh(); }, 0);
  });
  var s = document.createElement("script");
  s.src = "/api/live.js";
  s.onload = function(){
    if (window.FlynnLive && window.FlynnLive.watch) window.FlynnLive.watch(topics, refresh);
  };
  document.head.appendChild(s);
})();
</script>`
}

// WriteHTML writes a page that matches Flynn dashboard chrome.
// When the dashboard hosts this UI in an iframe it omits the extra heading so
// the SPA can own the page title and back-link.
func WriteHTML(w http.ResponseWriter, sess *Session, title, body string) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	base := "/"
	theme := ""
	kicker := ""
	if sess != nil {
		base = html.EscapeString(sess.Base)
		theme = sess.Theme
		if !hostedInDashboard(sess) {
			app := html.EscapeString(first(sess.AppName, sess.AppID))
			kicker = fmt.Sprintf(
				`<header class="plugin-ui-head"><h1>%s</h1><p class="muted"><a href="%s" target="_parent">Back to app</a> · <code>%s</code></p></header>`,
				html.EscapeString(title), html.EscapeString(AppHref(sess)), app,
			)
		}
	}
	attr := ""
	if theme != "" {
		attr = ` data-theme="` + html.EscapeString(theme) + `"`
	}
	bodyClass := "plugin-ui"
	if strings.Contains(body, "side-panel-layer") {
		bodyClass += " has-panel"
	}
	_, _ = fmt.Fprintf(w, `<!doctype html>
<html%s>
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<base href="%s">
<title>%s</title>
%s
</head>
<body class="%s">
%s
%s

<script>
(function(){
  function labelTables(){
    document.querySelectorAll("table").forEach(function(table){
      if(table.classList.contains("definition-table")) return;
      var headers=[].map.call(table.querySelectorAll("thead th"), function(th){return (th.textContent||"").trim();});
      if(!headers.length) return;
      table.querySelectorAll("tbody tr").forEach(function(tr){
        if(tr.classList.contains("job-log-row")) return;
        [].forEach.call(tr.children, function(td,i){
          if(td.tagName!=="TD"||td.getAttribute("data-label")||!headers[i]) return;
          if((td.colSpan||1)>1) return;
          td.setAttribute("data-label", headers[i]);
        });
      });
    });
  }
  if(document.readyState==="loading"){
    document.addEventListener("DOMContentLoaded", labelTables);
  } else {
    labelTables();
  }
  if(window.MutationObserver && document.body){
    new MutationObserver(labelTables).observe(document.body,{childList:true,subtree:true});
  }
  document.addEventListener("submit", function(e){
    var q=(e.submitter&&e.submitter.getAttribute("data-confirm"))||e.target.getAttribute("data-confirm");
    if(q&&!window.confirm(q)) e.preventDefault();
  });
})();
</script>
%s</body></html>`, attr, base, html.EscapeString(title), pluginui.Style(), bodyClass, kicker, body, liveBoot(sess))
}

// Require is middleware that attaches *Session or writes 401.
func Require(next func(http.ResponseWriter, *http.Request, *Session)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		sess, err := FromRequest(r)
		if err != nil {
			http.Error(w, err.Error(), http.StatusUnauthorized)
			return
		}
		next(w, r, sess)
	}
}

// RequireWrite is Require for routes that change state or export data: the
// session needs app:resources:write, and an empty permission set is refused.
func RequireWrite(next func(http.ResponseWriter, *http.Request, *Session)) http.HandlerFunc {
	return Require(func(w http.ResponseWriter, r *http.Request, sess *Session) {
		if !pluginui.CanWrite(sess.Permissions) {
			pluginui.Forbid(w)
			return
		}
		next(w, r, sess)
	})
}

var metricsHTTPClient = &http.Client{Timeout: 8 * time.Second}

// ResolveMetricsEnv copies the dashboard webhook secret/URL from a live
// dashboard release when this plugin was installed before the dashboard.
func ResolveMetricsEnv(lookup func(app string) map[string]string) {
	if lookup == nil {
		return
	}
	needSecret := strings.TrimSpace(os.Getenv("DASHBOARD_METRICS_SECRET")) == ""
	needURL := strings.TrimSpace(os.Getenv("DASHBOARD_METRICS_URL")) == ""
	if !needSecret && !needURL {
		return
	}
	for _, name := range []string{"dashboard-plugin", "dashboard"} {
		env := lookup(name)
		if len(env) == 0 {
			continue
		}
		if needSecret {
			s := strings.TrimSpace(env["WEBHOOK_INGEST_SECRET"])
			if s == "" {
				s = strings.TrimSpace(env["DASHBOARD_METRICS_SECRET"])
			}
			if s != "" {
				os.Setenv("DASHBOARD_METRICS_SECRET", s)
			}
		}
		if needURL {
			if v := strings.TrimSpace(env["DASHBOARD_METRICS_URL"]); v != "" {
				os.Setenv("DASHBOARD_METRICS_URL", v)
			}
		}
		return
	}
}

func webhookSecret() string {
	for _, k := range []string{"DASHBOARD_METRICS_SECRET", "WEBHOOK_INGEST_SECRET"} {
		if s := strings.TrimSpace(os.Getenv(k)); s != "" {
			return s
		}
	}
	return ""
}

func liveEndpoint() string {
	raw := strings.TrimSpace(os.Getenv("DASHBOARD_METRICS_URL"))
	endpoint := "http://dashboard.discoverd/webhooks/live"
	if raw == "" {
		return endpoint
	}
	if i := strings.Index(raw, "/webhooks/"); i >= 0 {
		return raw[:i] + "/webhooks/live"
	}
	return strings.TrimRight(raw, "/") + "/webhooks/live"
}

// LiveConfigured reports whether this process can publish dashboard topics.
func LiveConfigured() bool {
	return webhookSecret() != ""
}

// NotifyLive tells the dashboard that an app topic changed. The dashboard
// chooses the topic from plugin, app, and kind. An empty secret does nothing.
func NotifyLive(plugin, appID, kind, id string) {
	secret := webhookSecret()
	plugin = strings.TrimSpace(plugin)
	appID = strings.TrimSpace(appID)
	kind = strings.TrimSpace(kind)
	if strings.ContainsAny(appID, ":/") {
		return
	}
	if secret == "" || plugin == "" || appID == "" || kind == "" {
		return
	}
	body, err := json.Marshal(map[string]string{
		"app_id": appID,
		"plugin": plugin,
		"kind":   kind,
		"id":     strings.TrimSpace(id),
	})
	if err != nil {
		return
	}
	req, err := http.NewRequest(http.MethodPost, liveEndpoint(), strings.NewReader(string(body)))
	if err != nil {
		return
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Flynn-Webhook-Secret", secret)
	res, err := metricsHTTPClient.Do(req)
	if err != nil {
		return
	}
	io.Copy(io.Discard, res.Body)
	res.Body.Close()
}

// PostMetrics best-effort posts a sample to the dashboard plugin-metrics webhook.
func PostMetrics(ev MetricEvent) {
	url := strings.TrimSpace(os.Getenv("DASHBOARD_METRICS_URL"))
	if url == "" {
		url = "http://dashboard.discoverd/webhooks/plugin-metrics"
	}
	if ev.Timestamp.IsZero() {
		ev.Timestamp = time.Now().UTC()
	}
	if strings.TrimSpace(ev.AppID) == "" || strings.TrimSpace(ev.Plugin) == "" {
		return
	}
	raw, err := json.Marshal(ev)
	if err != nil {
		fmt.Fprintf(os.Stderr, "dashui: PostMetrics marshal: %v\n", err)
		return
	}
	req, err := http.NewRequest(http.MethodPost, url, strings.NewReader(string(raw)))
	if err != nil {
		fmt.Fprintf(os.Stderr, "dashui: PostMetrics request: %v\n", err)
		return
	}
	req.Header.Set("Content-Type", "application/json")
	if s := webhookSecret(); s != "" {
		req.Header.Set("X-Flynn-Webhook-Secret", s)
	}
	res, err := metricsHTTPClient.Do(req)
	if err != nil {
		fmt.Fprintf(os.Stderr, "dashui: PostMetrics %s: %v\n", url, err)
		return
	}
	io.Copy(io.Discard, res.Body)
	res.Body.Close()
	if res.StatusCode < 200 || res.StatusCode >= 300 {
		fmt.Fprintf(os.Stderr, "dashui: PostMetrics %s: HTTP %d\n", url, res.StatusCode)
	}
}

func eventsURL() string {
	if u := strings.TrimSpace(os.Getenv("DASHBOARD_EVENTS_URL")); u != "" {
		return u
	}
	m := strings.TrimSpace(os.Getenv("DASHBOARD_METRICS_URL"))
	if strings.Contains(m, "plugin-metrics") {
		return strings.Replace(m, "plugin-metrics", "flynn", 1)
	}
	return "http://dashboard.discoverd/webhooks/flynn"
}

func newEventID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return fmt.Sprintf("%d", time.Now().UnixNano())
	}
	return hex.EncodeToString(b[:])
}

// PostFlynnEvent best-effort posts a topology/job event to POST /webhooks/flynn.
func PostFlynnEvent(ev FlynnEvent) {
	if strings.TrimSpace(ev.AppID) == "" || strings.TrimSpace(ev.Code) == "" {
		return
	}
	if strings.TrimSpace(ev.EventID) == "" {
		ev.EventID = newEventID()
	}
	if ev.Timestamp.IsZero() {
		ev.Timestamp = time.Now().UTC()
	}
	if strings.TrimSpace(ev.HostID) == "" {
		ev.HostID = "plugin"
	}
	raw, err := json.Marshal(ev)
	if err != nil {
		fmt.Fprintf(os.Stderr, "dashui: PostFlynnEvent marshal: %v\n", err)
		return
	}
	req, err := http.NewRequest(http.MethodPost, eventsURL(), strings.NewReader(string(raw)))
	if err != nil {
		fmt.Fprintf(os.Stderr, "dashui: PostFlynnEvent request: %v\n", err)
		return
	}
	req.Header.Set("Content-Type", "application/json")
	if s := webhookSecret(); s != "" {
		req.Header.Set("X-Flynn-Webhook-Secret", s)
	}
	res, err := metricsHTTPClient.Do(req)
	if err != nil {
		fmt.Fprintf(os.Stderr, "dashui: PostFlynnEvent %s: %v\n", eventsURL(), err)
		return
	}
	io.Copy(io.Discard, res.Body)
	res.Body.Close()
	if res.StatusCode < 200 || res.StatusCode >= 300 {
		fmt.Fprintf(os.Stderr, "dashui: PostFlynnEvent %s: HTTP %d\n", eventsURL(), res.StatusCode)
	}
}

// dashuiHTTPClient is the one client for dashboard notifications. It always has a timeout.
var dashuiHTTPClient = &http.Client{Timeout: 8 * time.Second}
