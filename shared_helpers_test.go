package postgres

import (
	"strings"
	"testing"

	"github.com/randy-girard/flynn/pkg/plugincheck"
)

// REF-APPLIANCE: the instance admin key helpers live in
// flynn/pkg/appliancehttp and the datastore delete guard in
// flynn/pkg/datastoreguard. A local copy (adminauth.go, keepdata.go, a
// function of the same name or a crypto/subtle key compare) fails here, as
// does a copy of the flynn/pkg/pluginkit code (REF-PLUGINKIT): envguard.go,
// instance_log.go, the maintenance/adopt/log helpers or rfc6587 framing,
// and of the flynn/pkg/tenantbackup code (REF-BACKUP): backup_client.go,
// backup_schedule.go or a backup core function, type or constant.
func TestNoLocalCopiesOfSharedHelpers(t *testing.T) {
	found, err := plugincheck.SharedHelperCopies(".")
	if err != nil {
		t.Fatal(err)
	}
	if len(found) != 0 {
		t.Fatalf("use flynn/pkg/appliancehttp, flynn/pkg/datastoreguard, flynn/pkg/pluginkit and flynn/pkg/tenantbackup instead of local copies:\n%s", strings.Join(found, "\n"))
	}
}
