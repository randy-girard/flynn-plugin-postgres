package postgres

import (
	"testing"
	"time"
)

func TestSynchronousReplicationAtAStart(t *testing.T) {
	now := time.Date(2026, 12, 28, 8, 0, 0, 0, time.UTC)
	before := now.Add(-time.Hour)
	on, off := &SyncOrder{On: true, Standby: "fol", Of: "r1"}, &SyncOrder{}
	complete := &SyncState{On: true, Standby: "fol", Of: "r1"}
	for _, c := range []struct {
		what, role, names string
		order             *SyncOrder
		was               *SyncState
		wantNames         string
		want              SyncState
	}{
		{what: "never on", role: "primary"},
		{what: "off was ordered while it was down", role: "primary", names: "fol", order: off, was: complete},
		{what: "a restart", role: "primary", names: "fol", order: on, was: complete, wantNames: "fol", want: *complete},
		{what: "a restart without an order", role: "primary", names: "fol", was: complete, wantNames: "fol", want: *complete},
		{what: "an older image ran in between: its commits did not wait", role: "primary", names: "fol", order: on, wantNames: "fol", want: SyncState{On: true, Waits: &now}},
		{what: "a restart while writes wait", role: "primary", names: NoStandby, order: &SyncOrder{On: true}, was: &SyncState{On: true, Waits: &before}, wantNames: NoStandby, want: SyncState{On: true, Waits: &before}},
		// An upgrade: the copy has the name, and the record, of the old primary.
		{what: "a promoted follower under the name of its primary", role: "primary", names: NoStandby, order: on, was: complete, wantNames: NoStandby, want: SyncState{On: true, Waits: &now}},
		{what: "a promoted follower", role: "primary", names: NoStandby, order: &SyncOrder{On: true}, was: &SyncState{On: true}, wantNames: NoStandby, want: SyncState{On: true, Waits: &now}},
		// Nobody has been promised anything yet.
		{what: "on was ordered while it was down", role: "primary", order: on, was: &SyncState{}, wantNames: NoStandby},
		{what: "a follower with the file of its primary", role: "follower", names: "fol", wantNames: NoStandby, want: SyncState{On: true}},
		{what: "a follower that has to know it", role: "follower", order: &SyncOrder{On: true}, was: &SyncState{}, wantNames: NoStandby, want: SyncState{On: true}},
		{what: "a follower, off", role: "follower", names: NoStandby, order: off, was: &SyncState{On: true}},
		{what: "a follower, never on", role: "follower"},
	} {
		names, state := SyncAtStart(InstanceRecord{Sync: c.order, SyncState: c.was}, c.role, c.names, now)
		if names != c.wantNames || !state.Equal(c.want) {
			t.Errorf("%s: names %q, state %+v, want %q, %+v", c.what, names, state, c.wantNames, c.want)
		}
	}
}
