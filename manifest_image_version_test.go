package postgres

import (
	"testing"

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
	for _, a := range m.CLI.Actions {
		if a.MinImageVersion > 0 {
			t.Errorf("%s sets min_image_version %d: say in this test why it needs that image", a.Name, a.MinImageVersion)
		}
	}
}
