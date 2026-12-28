package main

import (
	"testing"

	"github.com/randy-girard/flynn-plugin-postgres"
	ct "github.com/randy-girard/flynn/controller/types"
)

// replicaCtl makes a replica when the plugin asks for one. The other API process looks for
// primaries without a replica while the first one is made.
type replicaCtl struct {
	*promoteCtl
	during func()
	made   []string
	leader string
}

func (*replicaCtl) GetProvider(name string) (*ct.Provider, error) {
	return &ct.Provider{ID: name, Name: name}, nil
}

func (c *replicaCtl) ProvisionResource(*ct.ResourceReq) (*ct.Resource, error) {
	app := []string{"postgresql-new-00001", "postgresql-new-00002"}[len(c.made)]
	c.made = append(c.made, app)
	if during := c.during; during != nil {
		c.during = nil
		during()
	}
	c.addApp(app, map[string]string{"FLYNN_POSTGRES": app, "FLYNN_POSTGRES_ROLE": "follower", "FLYNN_POSTGRES_LEADER": c.leader, postgres.EnvAutoFailover: "true"})
	*c.rig.node(app) = pgNode{up: true, recovery: true, replay: 5000}
	return &ct.Resource{}, nil
}

// DATA-168, seen live: pg:promote made a replacement replica in the process that answered it, and the
// watch in the other process made one as well. Nothing removes the second.
func TestTwoProcessesMakeOneReplacement(t *testing.T) {
	rig, _, fol := newPromoteRig(t, true)
	rig.ctl.listApps = true
	ctl := &replicaCtl{promoteCtl: rig.ctl, leader: fol.App}
	rig.h.client = ctl
	other := rig.otherProcess()
	look := func() {
		primary, err := other.refreshInstance(fol.App)
		must(t, err)
		must(t, other.ensureAutoFailoverReplica(nil, primary))
	}
	ctl.during = look
	if _, err := rig.h.promoteFollower(fol.ID, promoteOptions{}); err != nil {
		t.Fatal(err)
	}
	if len(ctl.made) != 1 {
		t.Fatalf("made %v, want one replica", ctl.made)
	}
	look()
	if len(ctl.made) != 1 {
		t.Fatalf("made %v after the first one was there", ctl.made)
	}
}
