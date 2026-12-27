package main

import (
	"strings"
	"testing"

	"github.com/randy-girard/flynn-plugin-postgres"
)

// platformOutage is an outage whose follower is the replica of the availability "system", and
// lacks something that the primary had.
func platformOutage(t *testing.T) *outage {
	t.Helper()
	o := newOutage(t)
	o.h.availability = func() (string, error) { return postgres.AvailabilitySystem, nil }
	env := o.ctl.releases[o.ctl.current[o.fol.App]].Env
	env[postgres.EnvPlatformReplica] = "true"
	delete(env, postgres.EnvAutoFailover)
	fol := *o.fol
	fol.PlatformReplica, fol.AutoFailover = true, false
	o.store.Forget(o.fol.ID)
	o.fol = o.store.Adopt(&fol)
	o.ticks(o.h, true, 3*autoFailoverTick)
	if len(o.store.PlatformReplicas()) != 1 {
		t.Fatal("the watch does not see the replica of the platform")
	}
	o.node(o.leader.App).wal += 5000
	return o
}

func (o *outage) forcedCommand() string {
	return "flynn -a postgres-plugin run /bin/flynn-postgres-api task promote " + o.fol.App + " --force (by a cluster admin)"
}

// DATA-104: the watch does not promote the platform's replica when it lacks something that its
// lost primary had. The log named pg:promote --force, which was refused, so nobody could use
// the data.
func TestAForcedPromoteOfThePlatformsReplica(t *testing.T) {
	for _, reason := range []string{"not promotable", "no sighting"} {
		o := platformOutage(t)
		said := o.logged(o.h)
		if reason == "no sighting" {
			o.now = o.now.Add(4 * failoverSampleMaxAge)
		} else {
			o.ticks(o.h, true, 3*autoFailoverTick)
		}
		promote := func(force bool) error {
			_, err := o.h.promoteFollower(o.fol.ID, promoteOptions{Force: force})
			return err
		}
		// While the primary answers, the plugin decides.
		for _, force := range []bool{false, true} {
			if err := promote(force); err == nil || !strings.Contains(err.Error(), "managed by the cluster") {
				t.Errorf("--force %v while the primary answers: %v", force, err)
			}
		}
		o.kill()
		o.ticks(o.h, true, 3*autoFailoverGrace)
		if o.promoted() {
			t.Fatalf("%s: not the state to test: the watch promoted it", reason)
		}
		if said(reason) == 0 || (said(o.forcedCommand()) > 0) != (reason == "no sighting") || said("pg:promote") > 0 {
			t.Errorf("%s: the log does not name the reason, or not the right command", reason)
		}
		if err := promote(false); err == nil || !strings.Contains(err.Error(), o.forcedCommand()) || len(o.opsWith("scale ")) > 0 {
			t.Errorf("%s, without --force: %v, %v", reason, err, o.opsWith("scale "))
		}
		if err := promote(true); err != nil {
			t.Fatalf("%s, with --force: %v", reason, err)
		}
		if got := mustGet(t, o.store, o.fol.ID); got.Role != postgres.RolePrimary || got.StableService() != o.leader.App || !o.promoted() {
			t.Errorf("%s: %s is %s and serves %s", reason, got.App, got.Role, got.StableService())
		}
	}
}
