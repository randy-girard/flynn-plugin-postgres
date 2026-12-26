package postgres

import (
	"bytes"
	"strings"
	"testing"
)

func TestEngineVersionDefault(t *testing.T) {
	t.Setenv("ENGINE_VERSION", "")
	if got := EngineVersion(); got != DefaultEngineVersion {
		t.Fatalf("EngineVersion()=%q", got)
	}
}

func TestEngineVersionFromEnv(t *testing.T) {
	t.Setenv("ENGINE_VERSION", "17")
	if got := EngineVersion(); got != "17" {
		t.Fatalf("EngineVersion()=%q", got)
	}
}

func TestLogEngineVersion(t *testing.T) {
	t.Setenv("ENGINE_VERSION", "16")
	var buf bytes.Buffer
	LogEngineVersion(&buf)
	if !strings.Contains(buf.String(), "engine version 16") {
		t.Fatalf("log: %s", buf.String())
	}
}

func TestNeedsEngineUpgrade(t *testing.T) {
	if NeedsEngineUpgrade("16", "16") {
		t.Fatal("same version")
	}
	if !NeedsEngineUpgrade("16", "17") {
		t.Fatal("major bump")
	}
	if NeedsEngineUpgrade("", "16") {
		t.Fatal("unknown installed version is not an upgrade")
	}
	if NeedsEngineUpgrade("16", "") {
		t.Fatal("plugin must provide the available engine version")
	}
}

func TestSameEngineVersion(t *testing.T) {
	for _, tc := range []struct {
		a, b string
		want bool
	}{
		{"16.9", "16.16", true},
		{"16", "16.16", true}, // images before DATA-42 recorded the major version only
		{"", "16.16", true},
		{"16.16", "17.1", false},
		{"15", "16.16", false},
		{"1", "16", false},
	} {
		if got := SameEngineVersion(tc.a, tc.b); got != tc.want {
			t.Errorf("SameEngineVersion(%q, %q)=%v", tc.a, tc.b, got)
		}
		if got := SameEngineVersion(tc.b, tc.a); got != tc.want {
			t.Errorf("SameEngineVersion(%q, %q)=%v", tc.b, tc.a, got)
		}
	}
}

// A follower on the new image streams from a leader that is one patch release
// behind: this is how maintenance moves an instance.
func TestFollowAcrossPatchReleases(t *testing.T) {
	s := NewStore()
	leader, _, err := s.Provision(ProvisionRequest{App: "shop"})
	if err != nil {
		t.Fatal(err)
	}
	s.byID[leader.ID].EngineVersion = "16"
	t.Setenv("ENGINE_VERSION", "16.16")
	if _, _, err := s.Provision(ProvisionRequest{App: "shop", Follow: leader.ID}); err != nil {
		t.Fatalf("16.16 follower of a leader that recorded 16: %v", err)
	}
}

func TestAdoptTakesTheEngineVersionOfTheRelease(t *testing.T) {
	s := NewStore()
	inst, _, err := s.Provision(ProvisionRequest{App: "shop"})
	if err != nil {
		t.Fatal(err)
	}
	live := *inst
	live.EngineVersion = "16.99"
	if got := s.Adopt(&live); got.EngineVersion != "16.99" {
		t.Fatalf("EngineVersion=%q after a refresh to 16.99", got.EngineVersion)
	}
	live.EngineVersion = ""
	if got := s.Adopt(&live); got.EngineVersion != "16.99" {
		t.Fatalf("EngineVersion=%q, an empty release value must not erase it", got.EngineVersion)
	}
}

func TestVersionReportMarksStaleInstance(t *testing.T) {
	t.Setenv("ENGINE_VERSION", "17")
	s := NewStore()
	leader, _, err := s.Provision(ProvisionRequest{App: "shop"})
	if err != nil {
		t.Fatal(err)
	}
	s.mu.Lock()
	s.byID[leader.ID].EngineVersion = "16"
	s.mu.Unlock()
	rep := s.VersionReport()
	if !rep.UpgradeAvailable || rep.ImageVersion != "17" {
		t.Fatalf("%+v", rep)
	}
	if len(rep.Instances) != 1 || !rep.Instances[0].UpgradeAvailable || rep.Instances[0].Version != "16" {
		t.Fatalf("%+v", rep.Instances)
	}
}

func TestVersionReportNoUpgradeWhenInstanceVersionUnknown(t *testing.T) {
	t.Setenv("ENGINE_VERSION", "16")
	s := NewStore()
	leader, _, err := s.Provision(ProvisionRequest{App: "shop"})
	if err != nil {
		t.Fatal(err)
	}
	s.mu.Lock()
	s.byID[leader.ID].EngineVersion = ""
	s.mu.Unlock()
	rep := s.VersionReport()
	if rep.UpgradeAvailable {
		t.Fatalf("blank instance version must not advertise an upgrade: %+v", rep)
	}
}
