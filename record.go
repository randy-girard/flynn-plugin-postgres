package postgres

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	discoverd "github.com/randy-girard/flynn/discoverd/client"
	"github.com/randy-girard/flynn/pkg/httphelper"
)

// InstanceRecord is what an instance says about its postgres, in the meta of
// its own discoverd service (FLYNN_POSTGRES). A switch of the primary decides
// with it (DATA-21): the API can read it when the instance is gone, and when
// the tenants use every connection.
type InstanceRecord struct {
	// Release and Role are those of the job that started postgres last. The
	// job writes them before it starts postgres.
	Release string `json:"release,omitempty"`
	Role    string `json:"role,omitempty"`
	// Open is set before the job registers with discoverd, thus before a
	// client can find it. A primary opens after it accepted a write.
	Open bool `json:"open,omitempty"`
	// Stopped is set after a clean shutdown and removed by the next start. WAL
	// is then the position of the shutdown checkpoint, the last thing postgres
	// writes: a replica that replayed past it has every write.
	Stopped bool  `json:"stopped,omitempty"`
	WAL     int64 `json:"wal,omitempty"`
	// System and Timeline are with Stopped the identifier of its data and the timeline of that
	// checkpoint, as pg_controldata names them (DATA-144). The job of an older image writes
	// neither, and removes them.
	System   string `json:"system,omitempty"`
	Timeline uint32 `json:"timeline,omitempty"`
	// TLSOnly says that the job that started postgres last takes no connection of another
	// host without TLS (DATA-36). The job of an older image removes it.
	TLSOnly bool `json:"tls_only,omitempty"`
	// CutOffAfter is after how many seconds without an answer of discoverd and of its Followers
	// a primary stops itself (DATA-138). An older image does not do that, and removes it.
	CutOffAfter int `json:"cut_off_after,omitempty"`
	// CutOffAt is when it did that last. It has started again since.
	CutOffAt *time.Time `json:"cut_off_at,omitempty"`
	// Followers are the apps that can be promoted in place of this primary. The API writes
	// them. A primary without any goes on when it is cut off.
	Followers []string `json:"followers,omitempty"`
	// Knows are the Followers that the primary has read. It stops itself only for these. The
	// API can have written the others after its host was cut off.
	Knows []string `json:"knows,omitempty"`
	// CountsNames says that the job that started postgres last can tell its followers by their
	// StandbyName (DATA-153). An older image counts only those with the default name, and removes
	// this.
	CountsNames bool `json:"counts_names,omitempty"`
	// Named says that this follower connects to its primary with its StandbyName. An older image
	// has the default name, and removes this.
	Named bool `json:"named,omitempty"`
	// NewTimeline says that a promote of this instance goes on with the newest timeline that it has,
	// and begins a new one (DATA-112). An older image removes this (TimelineSaved).
	NewTimeline bool `json:"new_timeline,omitempty"`
	// Sync is what the API wants of synchronous replication, and SyncState what the instance does
	// (DATA-151).
	Sync      *SyncOrder `json:"sync,omitempty"`
	SyncState *SyncState `json:"sync_state,omitempty"`
	// Yield is the release that has to stop and must not start, because a follower takes its
	// place and the controller cannot stop its job. The API writes and removes it.
	Yield string `json:"yield,omitempty"`
	// Closed are the releases that the API gave up before they opened. They
	// must not open any more.
	Closed []string `json:"closed,omitempty"`
}

// IsClosed tells whether release must not open.
func (r InstanceRecord) IsClosed(release string) bool {
	return release != "" && slices.Contains(r.Closed, release)
}

// StandbyName is the application_name of the follower app at its primary. postgres cuts a longer
// one there.
func StandbyName(app string) string { return app[:min(len(app), 63)] }

// TimelinesSQL asks a follower for the timeline that its data directory names, and for the newest
// one of which it has WAL. The login of the app may ask that.
const TimelinesSQL = `SELECT GREATEST(c.timeline_id, r.min_recovery_end_timeline), COALESCE((SELECT max(substr(name, 1, 8)) FROM pg_ls_waldir() WHERE name ~ '^[0-9A-F]{24}$'), '0') FROM pg_control_checkpoint() c, pg_control_recovery() r`

// TimelineSaved reads the answer to TimelinesSQL. It is false for a while after a follower has
// changed to a new timeline, until its next restartpoint or clean stop: when its processes are
// killed then, and an image from before DATA-112 starts it as a primary, postgres takes the old
// timeline, and all since the promote before is lost.
func TimelineSaved(answer string) (bool, error) {
	saved, newest, _ := strings.Cut(strings.TrimSpace(answer), "|")
	has, err := strconv.ParseUint(saved, 10, 32)
	wal, werr := strconv.ParseUint(newest, 16, 32)
	if err := errors.Join(err, werr); err != nil {
		return false, fmt.Errorf("read the timelines of a follower: %w", err)
	}
	return has >= wal, nil
}

// closedMax bounds Closed. An app has one switch at a time, so the job of an
// older release is long gone.
const closedMax = 10

// Close adds release to Closed.
func (r *InstanceRecord) Close(release string) {
	if r.IsClosed(release) {
		return
	}
	r.Closed = append(slices.Clone(r.Closed), release)
	if n := len(r.Closed); n > closedMax {
		r.Closed = r.Closed[n-closedMax:]
	}
}

// InstanceRecords reads and writes the record of a service.
type InstanceRecords interface {
	// Get returns a zero record with index 0 when there is none. The answer can
	// be a little old.
	Get(service string) (rec InstanceRecord, index uint64, err error)
	// Put writes rec if nobody has written since index was read. So an old
	// answer of Get cannot lead to a wrong decision.
	Put(service string, rec InstanceRecord, index uint64) error
}

// recordRetry is the pause between two tries of UpdateInstanceRecord.
var recordRetry = 200 * time.Millisecond

// UpdateInstanceRecord changes the record of service. It tries for timeout
// when discoverd fails or somebody else writes at the same time, and then
// calls change again with the new record. An error of change ends it.
func UpdateInstanceRecord(r InstanceRecords, service string, timeout time.Duration, change func(*InstanceRecord) error) (InstanceRecord, error) {
	deadline := time.Now().Add(timeout)
	for {
		rec, index, err := r.Get(service)
		if err == nil {
			if err := change(&rec); err != nil {
				return rec, err
			}
			if err = r.Put(service, rec, index); err == nil {
				return rec, nil
			}
		}
		if !time.Now().Before(deadline) {
			return InstanceRecord{}, WrapDiscoverdAuth(err)
		}
		time.Sleep(recordRetry)
	}
}

type discoverdRecords struct{ client *discoverd.Client }

// NewInstanceRecords keeps the records in discoverd. The services must exist.
func NewInstanceRecords(client *discoverd.Client) InstanceRecords { return discoverdRecords{client} }

func (d discoverdRecords) Get(service string) (InstanceRecord, uint64, error) {
	var rec InstanceRecord
	meta, err := d.client.Service(service).GetMeta()
	if httphelper.IsObjectNotFoundError(err) {
		return rec, 0, nil
	}
	if err != nil {
		return rec, 0, err
	}
	if json.Unmarshal(meta.Data, &rec) != nil {
		// It proves nothing, and the next start of the instance replaces it.
		rec = InstanceRecord{}
	}
	return rec, meta.Index, nil
}

func (d discoverdRecords) Put(service string, rec InstanceRecord, index uint64) error {
	data, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	return d.client.Service(service).SetMeta(&discoverd.ServiceMeta{Data: data, Index: index})
}
