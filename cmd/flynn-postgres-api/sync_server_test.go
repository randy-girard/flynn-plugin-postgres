package main

import (
	"strings"
	"testing"
	"time"

	"github.com/randy-girard/flynn-plugin-postgres"
	"github.com/randy-girard/flynn-plugin-postgres/internal/fakerecords"
)

// What a real server does while its commits wait for a follower that is gone (DATA-151): the
// statements of the plugin end, and a user gets no OK for what only the primary has.
func TestChangesOnAServerWhoseCommitsWait(t *testing.T) {
	const name = "postgresql-mist-20145"
	p := startServer(t)
	app := p.Resource("a")
	fol := p.Follow(app, "-c cluster_name="+name)
	p.Admin("postgres", "ALTER SYSTEM SET synchronous_standby_names = '\""+name+"\"'")
	p.Admin("postgres", "SELECT pg_reload_conf()")
	run := runSQL
	change := syncChangeWait
	syncChangeWait = 2 * time.Second
	t.Cleanup(func() { runSQL, syncChangeWait = run, change })
	// The URL of an instance has port 5432 and needs TLS.
	runSQL = func(_, sql string) (string, error) { return run(app, sql) }

	h := &handler{records: &fakerecords.Records{}}
	inst := &postgres.Instance{App: "postgresql-dew-10001", ServiceHost: "127.0.0.1", AppUser: "app_a"}
	if err := h.records.Put(inst.App, postgres.InstanceRecord{Role: "primary", SyncState: &postgres.SyncState{On: true, Standby: name}}, 0); err != nil {
		t.Fatal(err)
	}
	user := func(name string) (time.Duration, error) {
		start := time.Now()
		err := h.confirmed(inst, func() error { return createUserOnInstance(inst, name, "secretsecret", "") })
		return time.Since(start), err
	}
	if _, err := user("one"); err != nil {
		t.Errorf("with the follower: %v", err)
	}
	if got := fol.Admin("postgres", "SELECT count(*) FROM pg_roles WHERE rolname = 'one'"); got != "1" {
		t.Errorf("the follower has %s users", got)
	}
	fol.Stop("fast")
	took, err := user("two")
	if err == nil || !strings.Contains(err.Error(), "has not confirmed") || took < syncChangeWait || took > 15*time.Second {
		t.Errorf("without the follower: %v after %s", err, took)
	}
	if got := p.Admin("postgres", "SELECT count(*) FROM pg_roles WHERE rolname = 'two'"); got != "1" {
		t.Errorf("the primary has %s users", got)
	}
}
