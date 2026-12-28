package postgres

import "time"

// Synchronous replication is an option of a database (DATA-151), off by default: a commit then
// waits until one follower has it on its disk. The API gives the order in the record of the
// instance, and the instance does it and says how far it is.

// SyncOrder is what the API wants. An instance without an order stays as it is: an API from
// before the option removes the order when it writes the record.
type SyncOrder struct {
	On bool `json:"on,omitempty"`
	// Standby is the app of the follower that has to confirm each commit: the one that a failover
	// promotes. Without one no commit is confirmed, so writes wait. For a follower it is always
	// empty: On is for the time after its promote.
	Standby string `json:"standby,omitempty"`
	// Of is the release of Standby's job. A follower that is replaced keeps its name, and has other
	// data.
	Of string `json:"of,omitempty"`
	// Offs counts the orders that were off. pg:sync on takes long, and off has no lock: an on that
	// began before an off does not count, also when it was off all the time.
	Offs int64 `json:"offs,omitempty"`
}

// SyncState is what the instance says about it. An image from before the option has none.
type SyncState struct {
	// On is that the option is in force. From then on no commit is confirmed that only this
	// instance has.
	On bool `json:"on,omitempty"`
	// Standby, on its release Of, has every commit that was ever confirmed. It is empty while that
	// is not certain, and then no failover may count on it.
	Standby string `json:"standby,omitempty"`
	Of      string `json:"of,omitempty"`
	// Waits is since when a write would wait, because Standby is not there.
	Waits *time.Time `json:"waits,omitempty"`
}

// Equal tells whether both say the same.
func (s SyncState) Equal(o SyncState) bool {
	return s.On == o.On && s.Standby == o.Standby && s.Of == o.Of &&
		(s.Waits == nil) == (o.Waits == nil) && (s.Waits == nil || s.Waits.Equal(*o.Waits))
}

// SyncWanted tells whether the option is on for the database of r. known is false when the
// instance is on an image from before the option.
func (r InstanceRecord) SyncWanted() (on, known bool) {
	switch {
	case r.SyncState == nil:
		return false, false
	case r.Sync != nil:
		return r.Sync.On, true
	}
	return r.SyncState.On, true
}

// Offs is that of the order of r.
func (r InstanceRecord) Offs() int64 {
	if r.Sync == nil {
		return 0
	}
	return r.Sync.Offs
}

// NoStandby is a name that no standby has. A primary that asks it to confirm its commits waits.
const NoStandby = "flynn no follower"

// SyncAtStart is the setting of a job that starts on a volume with names, and what its record says.
func SyncAtStart(rec InstanceRecord, role, names string, now time.Time) (string, SyncState) {
	order, was := rec.Sync, rec.SyncState
	on := names != ""
	if order != nil {
		on = order.On
	}
	switch {
	case !on:
		return "", SyncState{}
	case role == "follower": // As a primary it has no follower at first.
		return NoStandby, SyncState{On: true}
	case names == "":
		return NoStandby, SyncState{} // It is being turned on.
	case was != nil && was.Standby != "" && names == StandbyName(was.Standby):
		return names, *was
	}
	state := SyncState{On: true, Waits: &now}
	if was != nil && was.Waits != nil {
		state.Waits = was.Waits
	}
	return names, state
}
