package postgres

import (
	"encoding/json"
	"os"
	"testing"

	ct "github.com/randy-girard/flynn/controller/types"
)

// DATA-16: a job's /tmp is memory unless it has a volume there. The API keeps
// uploaded and downloaded dumps in /tmp, so one tenant's file could use up the
// memory of the API that serves all of them.
func TestAPITempDirIsOnDisk(t *testing.T) {
	raw, err := os.ReadFile("flynn-plugin.json")
	if err != nil {
		t.Fatal(err)
	}
	var m struct {
		App struct {
			Processes map[string]ct.ProcessType `json:"processes"`
		} `json:"app"`
	}
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Fatal(err)
	}
	for _, v := range m.App.Processes["web"].Volumes {
		if v.Path == "/tmp" && v.DeleteOnStop {
			return
		}
	}
	t.Fatalf("web has volumes %v, want /tmp with delete_on_stop", m.App.Processes["web"].Volumes)
}
