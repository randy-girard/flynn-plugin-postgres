package main

import (
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/randy-girard/flynn-plugin-postgres/internal/pgtest"
)

// DATA-144: what the job records at a clean stop is what a real pg_controldata says, and the
// identifier is the one that the server gives its followers. The API compares the two.
func TestServerControlDataNamesTheDataOfACleanStop(t *testing.T) {
	pg := pgtest.Start(t)
	want := pg.Admin("postgres", "SELECT system_identifier FROM pg_control_system()")
	timeline := pg.Admin("postgres", "SELECT timeline_id FROM pg_control_checkpoint()")
	pg.Stop("fast")
	cmd := exec.Command(filepath.Join(pg.Bin(), "pg_controldata"), "-D", pg.Dir())
	cmd.Env = append(cmd.Environ(), "LC_ALL=C")
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("%v: %s", err, out)
	}
	state, wal, err := parseControlData(string(out))
	if err != nil || state != "shut down" || wal == 0 {
		t.Fatalf("%q %d %v", state, wal, err)
	}
	system, on := controlIdentity(string(out))
	if system != want || want == "" || strings.TrimSpace(timeline) != "1" || on != 1 {
		t.Fatalf("pg_controldata names %q on timeline %d, the server said %q on %s", system, on, want, timeline)
	}
}
