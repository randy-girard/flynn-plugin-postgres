package postgres

import (
	"strings"
	"testing"
)

func TestFormatTopologyLine(t *testing.T) {
	got := FormatTopologyLine("postgresql-basin-73690", "failover", "from=postgresql-basin-73690 to=postgresql-upland-22935")
	want := "flynn-postgres source=postgresql-basin-73690 event#failover from=postgresql-basin-73690 to=postgresql-upland-22935"
	if got != want {
		t.Fatalf("got %q", got)
	}
	if TopologyEventName(CodeFailover) != "failover" || TopologySeverity(CodeFailover) != "warning" {
		t.Fatalf("%s %s", TopologyEventName(CodeFailover), TopologySeverity(CodeFailover))
	}
	if TopologySeverity(CodeSwapFailed) != "error" || TopologySeverity(CodePromoted) != "info" {
		t.Fatal("severity")
	}
	desc := TopologyDescription(CodeFailover, "postgresql-basin-73690", "postgresql-upland-22935", "")
	if !strings.Contains(desc, "postgresql-upland-22935") || !strings.Contains(desc, "postgresql-basin-73690") {
		t.Fatalf("desc %q", desc)
	}
}

func TestSwitchUnfinishedTopology(t *testing.T) {
	if TopologyEventName(CodeSwitchUnfinished) != "switch-unfinished" || TopologySeverity(CodeSwitchUnfinished) != "error" {
		t.Fatalf("%s %s", TopologyEventName(CodeSwitchUnfinished), TopologySeverity(CodeSwitchUnfinished))
	}
	desc := TopologyDescription(CodeSwitchUnfinished, "", "postgresql-basin-73690", "no host; pg:promote postgresql-basin-73690 does the rest")
	if desc != "postgresql-basin-73690 has its new role, but something that follows is not done (no host; pg:promote postgresql-basin-73690 does the rest)" {
		t.Fatalf("desc %q", desc)
	}
}

func TestFollowerRemovedTopology(t *testing.T) {
	if TopologyEventName(CodeFollowerRemoved) != "follower-removed" || TopologySeverity(CodeFollowerRemoved) != "info" {
		t.Fatalf("%s %s", TopologyEventName(CodeFollowerRemoved), TopologySeverity(CodeFollowerRemoved))
	}
	desc := TopologyDescription(CodeFollowerRemoved, "postgresql-basin-73690", "postgresql-upland-22935", "reason=deleted")
	if desc != "Follower postgresql-upland-22935 stopped replicating from postgresql-basin-73690 (reason=deleted)" {
		t.Fatalf("desc %q", desc)
	}
}
