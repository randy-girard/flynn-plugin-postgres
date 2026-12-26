package main

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/randy-girard/flynn-plugin-postgres"
	ct "github.com/randy-girard/flynn/controller/types"
	"github.com/randy-girard/flynn/pkg/tenantbackup"
	"github.com/randy-girard/flynn/pkg/tenantbackup/tenantbackuptest"
)

// NEW-109: what a deprovision could not delete, the daily schedule deletes
// later: the backups of this plugin's deleted resources, and no others.
func TestScheduleDeletesBackupsOfDeletedResources(t *testing.T) {
	mem, blobs := tenantbackuptest.NewStatus(), tenantbackuptest.NewBlobs()
	gone := time.Now().Add(-time.Hour)
	for id, deleted := range map[string]struct {
		provider string
		at       time.Time
	}{
		"res-gone":  {"postgres", gone},
		"res-live":  {"postgres", time.Time{}},
		"res-other": {"other", gone},
	} {
		if _, err := tenantbackup.RunBackup(context.Background(), tenantbackup.Input{
			Policy:      postgres.BackupPolicy,
			Target:      tenantbackup.Target{ResourceID: id, OwnerAccount: "user:shop", Role: "primary"},
			Destination: tenantbackup.Destination{Backend: "s3", Allowed: true},
			Blobs:       blobs,
			Status:      mem,
			Dump:        &tenantbackuptest.Dump{Names: []string{"appdb"}},
		}); err != nil {
			t.Fatal(err)
		}
		mem.MarkDeleted(id, deleted.provider, "user:shop", deleted.at)
	}
	h := newHandler(postgres.NewStore())
	h.backupResources = func() ([]*ct.Resource, error) { return nil, nil }
	s := h.backupScheduler()
	s.Statuses, s.Catalog, s.Blobs = mem.StatusMap, mem, blobs
	s.SetLeader(func() bool { return true })
	s.Pass(time.Now())
	for end := time.Now().Add(5 * time.Second); s.Sweeping(); time.Sleep(time.Millisecond) {
		if time.Now().After(end) {
			t.Fatal("the pass does not end")
		}
	}
	keys := strings.Join(blobs.Keys(), " ")
	if strings.Contains(keys, "/res-gone/") || !strings.Contains(keys, "/res-live/") || !strings.Contains(keys, "/res-other/") {
		t.Fatalf("objects left: %s", keys)
	}
	if _, err := mem.Get("res-gone"); err == nil {
		t.Fatal("the status row of the deleted resource is left")
	}
}
