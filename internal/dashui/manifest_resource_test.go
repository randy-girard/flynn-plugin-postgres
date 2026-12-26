package dashui

import (
	"encoding/json"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/randy-girard/flynn/pkg/plugin"
)

// The dashboard draws the datastore pages from dashboard.resource and has no
// other source for it. flynn checks the form of the block. This checks that the
// commands, variables and metrics it names are the ones of this plugin.
func TestManifestDashboardResource(t *testing.T) {
	const root = "../.."
	if _, err := plugin.LoadManifest(root); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(filepath.Join(root, plugin.ManifestName))
	if err != nil {
		t.Fatal(err)
	}
	var m struct {
		CLI struct {
			Command string
			Actions []struct{ Name string }
		}
		Dashboard struct {
			Resource struct {
				Env      map[string]any
				Commands map[string]string
				Scale    struct {
					CountKey string `json:"count_key"`
				}
				Metrics struct {
					Overview []string
					Alerts   []struct{ Key string }
				}
			}
		}
	}
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Fatal(err)
	}
	res := m.Dashboard.Resource
	if res.Commands["connect"] == "" {
		t.Fatal("no dashboard.resource.commands.connect")
	}

	for what, command := range res.Commands {
		words := strings.Fields(strings.Replace(command, ":", " ", 1))
		if !slices.ContainsFunc(m.CLI.Actions, func(a struct{ Name string }) bool {
			action := append([]string{m.CLI.Command}, strings.Fields(a.Name)...)
			return len(words) >= len(action) && slices.Equal(words[:len(action)], action)
		}) {
			t.Errorf("commands.%s: this plugin has no `flynn %s`", what, command)
		}
	}

	var code strings.Builder
	err = filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() && (d.Name() == "node_modules" || d.Name() == "cluster" || path != root && strings.HasPrefix(d.Name(), ".")) {
			return fs.SkipDir
		}
		if strings.HasSuffix(path, ".go") && !strings.HasSuffix(path, "_test.go") {
			src, err := os.ReadFile(path)
			code.Write(src)
			return err
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for field, v := range res.Env {
		if field == "client" {
			continue // flynn copies these when they are there, not each plugin sets all
		}
		switch v := v.(type) {
		case string:
			names = append(names, v)
		case []any:
			for _, name := range v {
				names = append(names, name.(string))
			}
		}
	}
	names = append(names, res.Metrics.Overview...)
	for _, a := range res.Metrics.Alerts {
		names = append(names, a.Key)
	}
	if res.Scale.CountKey != "" {
		names = append(names, res.Scale.CountKey)
	}
	for _, name := range names {
		if !regexp.MustCompile(`\b` + name).MatchString(code.String()) {
			t.Errorf("%s is in dashboard.resource but not in the code", name)
		}
	}
}
