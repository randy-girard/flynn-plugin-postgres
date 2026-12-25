package main

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/randy-girard/flynn-plugin-postgres"
)

// REF-PLUGINKIT: POST /databases/:id/env-set checks env:unset too.
func TestEnvSetEndpointRefusesUnsetOfAttachedURL(t *testing.T) {
	h := newHandler(postgres.NewStore())
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/databases", bytes.NewReader([]byte(`{"app":"shop"}`))))
	var created struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &created); err != nil || created.ID == "" {
		t.Fatalf("create: %d %s %v", rec.Code, rec.Body, err)
	}
	for body, want := range map[string]bool{
		`{"app":"shop","unset":["DATABASE_URL"]}`: false,
		`{"app":"shop","unset":["FOO"]}`:          true,
	} {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/databases/"+created.ID+"/env-set", bytes.NewReader([]byte(body))))
		if (rec.Code == http.StatusOK) != want {
			t.Fatalf("%s: status %d %s", body, rec.Code, rec.Body)
		}
	}
}

// A failed adopt must leave the instance record as it was: postgres used to
// set next.TLSCA to the new CA before the switch had succeeded.
func TestAdoptAppNameFailureLeavesTLSCAUnchanged(t *testing.T) {
	f, prev, next := res08Setup()
	f.releases["new"].Env = map[string]string{postgres.EnvTLSServerCert: "old-cert", postgres.EnvTLSCACert: "old-ca"}
	next.TLSCA = "old-ca"
	f.failSet = true
	if _, err := adoptAppName(f, instanceAdoption(), prev, next); err == nil {
		t.Fatal("expected error")
	}
	if next.TLSCA != "old-ca" || next.App != "temp-2" || prev.App != "orig-1" {
		t.Fatalf("instance changed by a failed adopt: next=%+v prev=%+v", *next, *prev)
	}
}
