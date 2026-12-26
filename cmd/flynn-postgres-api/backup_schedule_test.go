package main

import (
	"github.com/randy-girard/flynn/pkg/tenantbackup"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/randy-girard/flynn-plugin-postgres"
	ct "github.com/randy-girard/flynn/controller/types"
)

func TestBackupSchedulerSkipsFollowersAndSpreadsHosts(t *testing.T) {
	now := time.Date(2026, 11, 11, 12, 0, 0, 0, time.UTC)
	var resources []*ct.Resource
	releases := map[string]map[string]string{}
	add := func(id, app, role, leader string) {
		releases[app] = backupReleaseEnv(app, role, map[string]string{"FLYNN_POSTGRES_LEADER": leader})
		resources = append(resources, &ct.Resource{ID: id, Env: map[string]string{"FLYNN_POSTGRES": app}})
	}
	add("b", "postgresql-host-10002", "primary", "")
	add("a", "postgresql-host-10001", "primary", "")
	add("c", "postgresql-host-10003", "", "")
	add("f", "postgresql-host-10004", "follower", "postgresql-host-10001")
	add("d", "postgresql-host-10005", "deposed", "postgresql-host-10001")
	h := newHandler(postgres.NewStore())
	h.client = backupJobs{releases: releases}
	hosts := map[string]string{"a": "host-a", "b": "host-a", "c": "host-b", "f": "host-c", "d": "host-d"}
	h.backupHost = func(res *ct.Resource) string { return hosts[res.ID] }
	got := tenantbackup.Plan(now, resources, nil, map[string]bool{"b": true}, h.backupScheduler().Host)
	if strings.Join(got, ",") != "c" {
		t.Fatalf("host-a is full, admitted %v", got)
	}
}

func TestRunBackupPassSkipsFollowersOfTheLease(t *testing.T) {
	h := newHandler(postgres.NewStore())
	rec := &recordingBackups{}
	h.backupAPI = rec
	sched := h.backupScheduler()
	sched.SetLeader(func() bool { return false })
	h.backupResources = func() ([]*ct.Resource, error) {
		return []*ct.Resource{{ID: "a", Env: map[string]string{"FLYNN_POSTGRES": backupPG}}}, nil
	}
	h.backupStatuses = func() (map[string]tenantbackup.Status, error) {
		return map[string]tenantbackup.Status{}, nil
	}
	sched.Pass(time.Now())
	if got := rec.list(); len(got) != 0 {
		t.Fatalf("follower of the lease dumped: %v", got)
	}
	sched.SetLeader(func() bool { return true })
	sched.Pass(time.Now())
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && strings.Join(rec.list(), ",") != "a" {
		time.Sleep(10 * time.Millisecond)
	}
	if strings.Join(rec.list(), ",") != "a" {
		t.Fatalf("leader created %v", rec.list())
	}
}

type recordingBackups struct {
	mu      sync.Mutex
	created []string
}

func (r *recordingBackups) list() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.created...)
}

func (r *recordingBackups) View(string) (tenantbackup.View, error) { return tenantbackup.View{}, nil }
func (r *recordingBackups) Create(ref string) (tenantbackup.Result, error) {
	r.mu.Lock()
	r.created = append(r.created, ref)
	r.mu.Unlock()
	return tenantbackup.Result{Timestamp: "20261111T120000Z"}, nil
}
func (r *recordingBackups) Restore(_, timestamp string) error {
	if _, err := tenantbackup.ParseTimestamp(timestamp); err != nil {
		return tenantbackup.ErrNotListed
	}
	return nil
}
