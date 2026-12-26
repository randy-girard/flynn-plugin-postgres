package dashui

import (
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/randy-girard/flynn/pkg/pluginui"
)

func TestFromRequestOptionalHeaders(t *testing.T) {
	t.Setenv("DASHBOARD_SSO_OPTIONAL", "1")
	req := httptest.NewRequest(http.MethodGet, "/dashboard/?app_id=demo", nil)
	req.Header.Set("X-Flynn-Dashboard-App", "demo")
	req.Header.Set("X-Flynn-Dashboard-User", "u1")
	req.Header.Set("X-Flynn-Dashboard-Base", "/api/plugin-ui/example")
	sess, err := FromRequest(req)
	if err != nil {
		t.Fatal(err)
	}
	if sess.AppID != "demo" || sess.UserID != "u1" || sess.Base != "/api/plugin-ui/example/" {
		t.Fatalf("%+v", sess)
	}
}

func TestFromRequestJWTWithoutJWKS(t *testing.T) {
	t.Setenv("DASHBOARD_SSO_OPTIONAL", "")
	t.Setenv("DASHBOARD_SSO_JWKS_URL", "")
	payload, _ := json.Marshal(map[string]any{
		"aud":    "flynn-plugin-ui",
		"sub":    "user-1",
		"app_id": "demo",
		"email":  "a@b.c",
		"exp":    time.Now().Add(time.Hour).Unix(),
	})
	tok := "eyJhbGciOiJFUzI1NiJ9." + base64.RawURLEncoding.EncodeToString(payload) + ".AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
	req := httptest.NewRequest(http.MethodGet, "/dashboard/", nil)
	req.Header.Set("Authorization", "Bearer "+tok)
	if _, err := FromRequest(req); err == nil {
		t.Fatal("unsigned SSO JWT must be rejected when JWKS is not configured")
	}
}

func TestFromRequestRejectsMissingToken(t *testing.T) {
	t.Setenv("DASHBOARD_SSO_OPTIONAL", "")
	req := httptest.NewRequest(http.MethodGet, "/dashboard/", nil)
	if _, err := FromRequest(req); err == nil {
		t.Fatal("expected error")
	}
}

func TestWriteJSONAndHTML(t *testing.T) {
	rec := httptest.NewRecorder()
	WriteJSON(rec, 200, Card{Status: "ok", Attached: true, Summary: "ready", EnvCount: 2})
	if rec.Code != 200 || !strings.Contains(rec.Body.String(), `"attached":true`) {
		t.Fatalf("%d %s", rec.Code, rec.Body.String())
	}
	rec = httptest.NewRecorder()
	WriteHTML(rec, &Session{AppID: "demo", AppName: "demo", Base: "/dashboard/", Theme: "dark"}, "Overview", `<div class="card">hello</div>`)
	if rec.Code != 200 || !strings.Contains(rec.Body.String(), "<base href=\"/dashboard/\">") || !strings.Contains(rec.Body.String(), "hello") {
		t.Fatalf("%s", rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), `data-theme="dark"`) || !strings.Contains(rec.Body.String(), "Back to app") {
		t.Fatalf("standalone chrome missing: %s", rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "@media (max-width: 720px)") {
		t.Fatalf("mobile chrome missing: %s", rec.Body.String())
	}
	rec = httptest.NewRecorder()
	WriteHTML(rec, &Session{AppID: "demo", AppName: "demo", Base: "/api/plugin-ui/example/"}, "Overview", `<div class="card">hello</div>`)
	if strings.Contains(rec.Body.String(), "Back to app") || strings.Contains(rec.Body.String(), "<h1>") {
		t.Fatalf("dashboard iframe should not duplicate the SPA heading: %s", rec.Body.String())
	}
	rec = httptest.NewRecorder()
	WriteHTML(rec, &Session{AppID: "demo", Base: "/dashboard/"}, "Databases", `<div class="side-panel-layer"><div class="side-panel">form</div></div>`)
	page := rec.Body.String()
	if !strings.Contains(page, "has-panel") || !strings.Contains(page, "tab-toolbar") || !strings.Contains(page, "table-card") {
		t.Fatalf("plugin chrome missing toolbar/table/panel styles: %s", page)
	}
}

func TestNavStandaloneVsHosted(t *testing.T) {
	links := [][2]string{{"./", "Overview"}, {"metrics", "Metrics"}}
	got := Nav(&Session{Base: "/dashboard/"}, links...)
	if !strings.Contains(got, "href=\"./\"") || !strings.Contains(got, "metrics") {
		t.Fatalf("standalone nav: %s", got)
	}
	if Nav(&Session{Base: "/api/plugin-ui/example/"}, links...) != "" {
		t.Fatal("hosted pages must not duplicate SPA tabs")
	}
}

func TestDevHandlerRedirectsRoot(t *testing.T) {
	inner := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})
	h := DevHandler(inner)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
	if rec.Code != http.StatusFound || rec.Header().Get("Location") != "/dashboard/?app_id=demo" {
		t.Fatalf("redirect %d %s", rec.Code, rec.Header().Get("Location"))
	}
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/dashboard/?app_id=demo", nil))
	if rec.Code != 200 || rec.Body.String() != "ok" {
		t.Fatalf("pass-through %d %s", rec.Code, rec.Body.String())
	}
}

func TestDevEnabledAndAddr(t *testing.T) {
	t.Setenv("DASHBOARD_DEV", "")
	if DevEnabled() {
		t.Fatal("empty must be off")
	}
	t.Setenv("DASHBOARD_DEV", "1")
	if !DevEnabled() {
		t.Fatal("1 must be on")
	}
	t.Setenv("PORT", "8091")
	if DevAddr() != ":8091" {
		t.Fatalf("addr %s", DevAddr())
	}
}

func TestRequireUnauthorized(t *testing.T) {
	t.Setenv("DASHBOARD_SSO_OPTIONAL", "")
	h := Require(func(w http.ResponseWriter, r *http.Request, s *Session) {
		t.Fatal("should not run")
	})
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("code %d", rec.Code)
	}
}

func TestPostMetricsNoPanic(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusAccepted)
	}))
	defer ts.Close()
	os.Setenv("DASHBOARD_METRICS_URL", ts.URL)
	t.Cleanup(func() { os.Unsetenv("DASHBOARD_METRICS_URL") })
	PostMetrics(MetricEvent{AppID: "demo", Plugin: "example", Series: map[string]float64{"x": 1}})
}

func TestPostFlynnEventPostsHostShapedBody(t *testing.T) {
	var got FlynnEvent
	var secret string
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		secret = r.Header.Get("X-Flynn-Webhook-Secret")
		_ = json.NewDecoder(r.Body).Decode(&got)
		w.WriteHeader(http.StatusAccepted)
	}))
	t.Cleanup(ts.Close)
	t.Setenv("DASHBOARD_EVENTS_URL", ts.URL)
	t.Setenv("WEBHOOK_INGEST_SECRET", "from-dashboard")
	t.Setenv("DASHBOARD_METRICS_SECRET", "")
	PostFlynnEvent(FlynnEvent{
		Code:        "P13",
		AppID:       "app-uuid",
		HostID:      "node-a",
		Description: "Auto-failover",
		Severity:    "warning",
		ProcessType: "postgres",
	})
	if secret != "from-dashboard" {
		t.Fatalf("secret %q", secret)
	}
	if got.Code != "P13" || got.AppID != "app-uuid" || got.HostID != "node-a" || got.EventID == "" {
		t.Fatalf("%+v", got)
	}
}

func TestPostMetricsUsesWebhookIngestSecret(t *testing.T) {
	var got string
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = r.Header.Get("X-Flynn-Webhook-Secret")
		w.WriteHeader(http.StatusAccepted)
	}))
	t.Cleanup(ts.Close)
	t.Setenv("DASHBOARD_METRICS_URL", ts.URL)
	t.Setenv("DASHBOARD_METRICS_SECRET", "")
	t.Setenv("WEBHOOK_INGEST_SECRET", "from-dashboard")
	PostMetrics(MetricEvent{AppID: "demo", Plugin: "postgres", Series: map[string]float64{"x": 1}})
	if got != "from-dashboard" {
		t.Fatalf("secret header %q", got)
	}
}

func TestResolveMetricsEnvCopiesDashboardSecret(t *testing.T) {
	t.Setenv("DASHBOARD_METRICS_SECRET", "")
	t.Setenv("DASHBOARD_METRICS_URL", "")
	ResolveMetricsEnv(func(app string) map[string]string {
		if app != "dashboard-plugin" {
			t.Fatalf("lookup %q", app)
		}
		return map[string]string{"WEBHOOK_INGEST_SECRET": "ingest"}
	})
	if os.Getenv("DASHBOARD_METRICS_SECRET") != "ingest" {
		t.Fatalf("secret %q", os.Getenv("DASHBOARD_METRICS_SECRET"))
	}
}

// The app asks the question of a form itself, and a dashboard of today lets a
// page that is opened itself send no form. This is for older dashboards. No Go
// test can run it, so a change here needs a look in a browser.
func TestWriteHTMLAsksBeforeAForm(t *testing.T) {
	rec := httptest.NewRecorder()
	WriteHTML(rec, nil, "Overview", `<form data-confirm="Sure?"></form>`)
	if page := rec.Body.String(); !strings.Contains(page, `
  document.addEventListener("submit", function(e){
    var q=(e.submitter&&e.submitter.getAttribute("data-confirm"))||e.target.getAttribute("data-confirm");
    if(q&&!window.confirm(q)) e.preventDefault();
  });
`) {
		t.Fatal("the handler for data-confirm changed")
	}
}

func TestWriteHTMLLoadsLiveClient(t *testing.T) {
	rec := httptest.NewRecorder()
	WriteHTML(rec, &Session{AppID: "demo"}, "Overview", `<div class="card">hello</div>`)
	page := rec.Body.String()
	if !strings.Contains(page, "/api/live.js") || !strings.Contains(page, "FlynnLive.watch") {
		t.Fatalf("live client missing")
	}
	if strings.Contains(page, "setInterval") || strings.Contains(page, "watch(topics, refresh,") {
		t.Fatal("live page must not poll")
	}
	if strings.Contains(page, "tenant:") {
		t.Fatal("tenant in live boot")
	}
	rec = httptest.NewRecorder()
	WriteHTML(rec, &Session{AppID: `abc");alert(1)`}, "Overview", `<div></div>`)
	if strings.Contains(rec.Body.String(), "FlynnLive.watch") {
		t.Fatal("rejected app id still subscribed")
	}
}

// The user's controller token reaches the session, so controller calls made
// for the user act as the user.
func TestFromRequestCarriesControllerToken(t *testing.T) {
	t.Setenv("DASHBOARD_SSO_OPTIONAL", "1")
	req := httptest.NewRequest(http.MethodGet, "/dashboard/", nil)
	req.Header.Set("X-Flynn-Dashboard-App", "demo")
	req.Header.Set("X-Flynn-Access-Token", "user-token")
	sess, err := FromRequest(req)
	if err != nil || sess.ControllerToken != "user-token" {
		t.Fatalf("session %+v err %v", sess, err)
	}
}

// NEW-15: the pages of all plugins share one stylesheet.
func TestWriteHTMLUsesTheSharedStyle(t *testing.T) {
	rec := httptest.NewRecorder()
	WriteHTML(rec, &Session{AppID: "demo"}, "Overview", `<div class="card">hello</div>`)
	if page := rec.Body.String(); !strings.Contains(page, pluginui.Style()) || strings.Count(page, "<style") != 1 {
		t.Error("the page has a stylesheet of its own")
	}
}
