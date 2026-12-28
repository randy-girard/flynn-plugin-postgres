package postgres

import (
	"slices"
	"strings"
	"testing"

	"github.com/flynn/go-docopt"

	flynnplugin "github.com/randy-girard/flynn/pkg/plugin"
)

// The controller takes an image without a version for older than any minimum.
// Without image_version, the first min_image_version of an action would refuse
// every resource that exists by then, whatever its image has (NEW-98).
func TestManifestVersionsItsImage(t *testing.T) {
	m, err := flynnplugin.LoadManifest(".")
	if err != nil {
		t.Fatal(err)
	}
	if m.ImageVersion < 1 {
		t.Fatalf("image_version must be at least 1, got %d", m.ImageVersion)
	}
	needs := map[string]int{
		"sync": 2, // Older images have no task sync, and their primary cannot wait for a follower (DATA-151).
	}
	for _, a := range m.CLI.Actions {
		if a.MinImageVersion != needs[a.Name] {
			t.Errorf("%s sets min_image_version %d: say in this test why it needs that image", a.Name, a.MinImageVersion)
		}
		delete(needs, a.Name)
		if a.MinImageVersion > m.ImageVersion {
			t.Errorf("%s needs image version %d, and this image has %d", a.Name, a.MinImageVersion, m.ImageVersion)
		}
	}
	if len(needs) > 0 {
		t.Errorf("no action %v", needs)
	}
}

// The CLI reads the resource and the state from these two operands (DATA-151).
func TestManifestSync(t *testing.T) {
	m, err := flynnplugin.LoadManifest(".")
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(m.CLI.Subcommands, "sync") {
		t.Error("no subcommand sync")
	}
	for _, line := range []string{"flynn pg:sync <resource> [<state>]", "flynn pg sync <resource> [<state>]"} {
		if !slices.Contains(strings.Split(strings.ReplaceAll(m.CLI.Doc, "       ", ""), "\n"), line) {
			t.Errorf("no usage line %q", line)
		}
	}
	for _, argv := range [][]string{{"pg:sync", "postgresql-mist-20145", "on"}, {"pg", "sync", "postgresql-mist-20145", "on"}, {"pg", "sync", "postgresql-mist-20145"}} {
		args, err := docopt.Parse(m.CLI.Doc, argv, true, "", false)
		if err != nil || args.String["<resource>"] != "postgresql-mist-20145" || (args.String["<state>"] == "on") != (argv[len(argv)-1] == "on") {
			t.Errorf("%q: %v, %v", argv, args, err)
		}
	}
	for _, a := range m.CLI.Actions {
		if a.Name == "sync" && (a.Append != "<state>" || !slices.Equal(a.Args, []string{"/bin/flynn-postgres-api", "task", "sync", "${resource}"})) {
			t.Errorf("action %+v", a)
		}
	}
	for _, said := range []string{"writes pause", "round trip", "off ends"} {
		if !strings.Contains(m.CLI.Doc, said) {
			t.Errorf("the help does not say %q", said)
		}
	}
}
