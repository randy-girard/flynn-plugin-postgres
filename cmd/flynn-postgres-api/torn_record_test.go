package main

import (
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/randy-girard/flynn-plugin-postgres"
	"github.com/randy-girard/flynn/pkg/pluginkit"
)

// The primary was killed during a bulk load. What its follower received ends in a part of a
// record, and postgres never replays that. All before it is replayed.
func tornRig(t *testing.T, target int64) (*promoteRig, *postgres.Instance, *postgres.Instance, time.Time) {
	rig, leader, fol := newPromoteRig(t, true)
	n := rig.node(fol.App)
	n.replay, n.received, n.torn = 5000, 5100, true
	start := time.Now()
	rig.h.sightings.Record(leader.App, pluginkit.Sighting{Position: strconv.FormatInt(target, 10), At: start.Add(-time.Second)})
	killPrimary(rig, leader)
	return rig, leader, fol, start
}

func TestAPartOfARecordDoesNotHoldUpAPromote(t *testing.T) {
	// The last sighting of the primary can be inside that record.
	for _, target := range []int64{5000, 5050} {
		rig, _, fol, start := tornRig(t, target)
		runOutage(rig, fol, start, autoFailoverGrace+2*autoFailoverTick)
		if got := mustGet(t, rig.store, fol.ID); got.Role != postgres.RolePrimary {
			t.Errorf("the primary was seen at %d: no failover, it is a %s", target, got.Role)
		}
	}
	rig, _, fol, _ := tornRig(t, 5000)
	if _, err := rig.h.promoteFollower(fol.ID, promoteOptions{Force: true}); err != nil {
		t.Errorf("pg:promote --force: %v", err)
	}
	// An instance on an image without records is asked for its position. As a primary it writes
	// from before the record.
	rig, _, fol, _ = tornRig(t, 5050)
	rig.ctl.releases[rig.ctl.current[fol.App]].ArtifactIDs = []string{oldImage}
	rig.records.Forget(fol.App)
	if _, err := rig.h.promoteFollower(fol.ID, promoteOptions{PrimaryDown: true, Target: 5050}); err != nil {
		t.Errorf("an old image: %v", err)
	}
}

// The follower still replays, or something holds it up. Or the primary had more than it received.
func TestAPromoteWaitsForTheReplay(t *testing.T) {
	for name, tc := range map[string]struct {
		target int64
		breaks func(n *pgNode)
	}{
		"a query holds up the replay":     {5000, func(n *pgNode) { n.torn = false }},
		"the primary had more":            {5200, func(*pgNode) {}},
		"it is connected to some primary": {5000, func(n *pgNode) { n.severed = false }},
	} {
		rig, leader, fol, start := tornRig(t, tc.target)
		tc.breaks(rig.node(fol.App))
		if strings.HasPrefix(name, "it is connected") {
			run := runSQL
			runSQL = func(connURL, query string) (string, error) {
				out, err := run(connURL, query)
				if query == sqlReceiveReplay && err == nil {
					out = strings.TrimSuffix(out, "1") + "0"
				}
				return out, err
			}
		}
		runOutage(rig, fol, start, autoFailoverGrace+2*autoFailoverTick)
		if got := mustGet(t, rig.store, fol.ID); got.Role != postgres.RoleFollower {
			t.Errorf("%s: a failover from %s", name, leader.App)
		}
	}
}

// The primary had more than the follower received, or the follower still replays what it needs.
func TestAPartOfARecordIsNotEnough(t *testing.T) {
	rig, _, fol, _ := tornRig(t, 5000)
	if at, err := rig.h.waitApplied(fol, 5200, true); err == nil || !strings.Contains(err.Error(), "of the primary's 5200") {
		t.Errorf("%+v %v", at, err)
	}
	rig.node(fol.App).torn = false
	if behind, why := rig.h.failoverTargetBehind(fol, 5050); !behind || !strings.Contains(why, "still applying") {
		t.Errorf("behind %v: %q", behind, why)
	}
}

// Two looks have to say the same: what one look finds can be from the moment before the follower
// gets or replays the rest.
func TestOneLookIsNoProofOfAPartOfARecord(t *testing.T) {
	rig, _, fol, _ := tornRig(t, 5000)
	n, run, looks := rig.node(fol.App), runSQL, 0
	runSQL = func(connURL, query string) (string, error) {
		out, err := run(connURL, query)
		if query == sqlReceiveReplay {
			if looks++; looks < 5 {
				rig.mu.Lock()
				n.received += 10
				n.replay += 10
				rig.mu.Unlock()
			}
		}
		return out, err
	}
	at, err := rig.h.waitApplied(fol, 5000, true)
	if err != nil || at.replayed != 5040 || at.received != 5140 {
		t.Errorf("%+v %v, want what it had at the end", at, err)
	}
}

// Another follower received a part of the same record, or a longer part. It has no more than the
// promoted one. One that has the whole record has more.
func TestAPartOfARecordIsNotMoreData(t *testing.T) {
	for name, tc := range map[string]struct {
		received, replayed int64
		torn               bool
		want               string
	}{
		"the same part":                         {5100, 5000, true, ""},
		"a longer part":                         {5150, 5000, true, ""},
		"a shorter part":                        {5050, 5000, true, ""},
		"the same bytes, a query holds it up":   {5100, 4000, false, ""},
		"the whole record":                      {5200, 5200, false, "5000 5200"},
		"the whole record, and a part":          {5300, 5200, true, "5000 5300"},
		"more bytes, a query holds up a replay": {5200, 5000, false, "5000 5200"},
	} {
		r := newCutOffRig(t)
		r.onRestart = nil
		promoted, other := r.addFollower(r.leader, false), r.fol
		n := r.node(promoted.App)
		n.replay, n.received, n.torn = 5000, 5100, true
		n = r.node(other.App)
		n.replay, n.received, n.torn = tc.replayed, tc.received, tc.torn
		killPrimary(r.promoteRig, r.leader)
		if _, err := r.h.promoteFollower(promoted.ID, promoteOptions{Force: true}); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if got := r.ctl.currentRelease(t, other.App).Env[postgres.EnvHadMore]; got != tc.want {
			t.Errorf("%s: %q, want %q", name, got, tc.want)
		}
		if started := len(r.opsWith("scale "+other.App)) != 0; started != (tc.want == "") {
			t.Errorf("%s: started again: %v", name, started)
		}
	}
}
