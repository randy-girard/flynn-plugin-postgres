package postgres

import (
	"maps"
	"testing"
)

// A promote rewrites the URLs of the apps while others read the instance.
func TestASnapshotKeepsItsURLs(t *testing.T) {
	s := NewStore()
	leader, _, err := s.Provision(ProvisionRequest{App: "shop"})
	if err != nil {
		t.Fatal(err)
	}
	fol, _, err := s.Provision(ProvisionRequest{App: "shop", Follow: leader.ID})
	if err != nil {
		t.Fatal(err)
	}
	before, err := s.Get(leader.ID)
	if err != nil {
		t.Fatal(err)
	}
	env := maps.Clone(before.Attachments[0].Env)
	if len(env) == 0 {
		t.Fatal("the app has no URL")
	}
	res, err := s.Promote(fol.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Rewritten) == 0 || maps.Equal(res.Rewritten[0].Env, env) {
		t.Fatalf("the promote rewrote %v", res.Rewritten)
	}
	if got := before.Attachments[0].Env; !maps.Equal(got, env) {
		t.Errorf("the snapshot changed from %v to %v", env, got)
	}
}
