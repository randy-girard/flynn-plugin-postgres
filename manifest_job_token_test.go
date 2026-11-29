package postgres

import (
	"strings"
	"testing"

	flynnplugin "github.com/randy-girard/flynn/pkg/plugin"
)

// NEW-88: the API takes plugin CLI jobs (cmd/flynn-postgres-api
// plugin_auth.go), so the manifest says so and the CLI sends a job token
// instead of copying the plugin key into a job on the user app. No pg
// action reads ${resource.X}, so every task action runs as a plugin job.
func TestManifestDeclaresJobToken(t *testing.T) {
	m, err := flynnplugin.LoadManifest(".")
	if err != nil {
		t.Fatal(err)
	}
	if m.CLI == nil || !m.CLI.JobToken {
		t.Fatalf("cli.job_token must be true, got %+v", m.CLI)
	}
	for _, a := range m.CLI.Actions {
		for _, arg := range a.Args {
			if strings.Contains(arg, "${resource.") {
				t.Errorf("action %s reads %s: it would stay an operator command", a.Name, arg)
			}
		}
	}
}
