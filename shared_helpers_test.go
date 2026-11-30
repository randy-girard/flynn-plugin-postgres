package postgres

import (
	"strings"
	"testing"

	"github.com/randy-girard/flynn/pkg/plugincheck"
)

// REF-APPLIANCE: the instance admin key helpers live in
// flynn/pkg/appliancehttp and the datastore delete guard in
// flynn/pkg/datastoreguard. A local copy (adminauth.go, keepdata.go, a
// function of the same name or a crypto/subtle key compare) fails here.
func TestNoLocalCopiesOfSharedHelpers(t *testing.T) {
	found, err := plugincheck.SharedHelperCopies(".")
	if err != nil {
		t.Fatal(err)
	}
	if len(found) != 0 {
		t.Fatalf("use flynn/pkg/appliancehttp and flynn/pkg/datastoreguard instead of local copies:\n%s", strings.Join(found, "\n"))
	}
}
