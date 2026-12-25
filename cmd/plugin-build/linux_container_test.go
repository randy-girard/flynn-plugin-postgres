package main

import (
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// script/lib/linux-container.sh names the dev image after the checkout
// directory. Docker refuses uppercase letters and most punctuation in an
// image name, so a worktree such as NEW-49-flynn-plugin-x needs a cleaned-up
// name or run-unit-tests and plugin-build fail before they start.
func TestLinuxImageNameIsValidForAnyCheckoutDir(t *testing.T) {
	lib, err := filepath.Abs(filepath.Join("..", "..", "script", "lib", "linux-container.sh"))
	if err != nil {
		t.Fatal(err)
	}
	// One repository path component plus a tag, from Docker's reference grammar.
	valid := regexp.MustCompile(`^[a-z0-9]+(?:(?:\.|__?|-+)[a-z0-9]+)*:[A-Za-z0-9_][A-Za-z0-9_.-]{0,127}$`)
	for _, tc := range []struct{ dir, image, want string }{
		{dir: "flynn-plugin-example", want: "flynn-plugin-example-dev:24.04-arm64"},
		{dir: "NEW-49-flynn-plugin-example", want: "new-49-flynn-plugin-example-dev:24.04-arm64"},
		{dir: "Flynn Plugin_(v2).x", want: "flynn-plugin-v2-x-dev:24.04-arm64"},
		{dir: "-_Été_-", want: "t-dev:24.04-arm64"},
		{dir: "___", want: "flynn-plugin-dev:24.04-arm64"},
		{dir: "Ignored", image: "custom:1", want: "custom:1-arm64"},
	} {
		cmd := exec.Command("bash", "-c", `set -euo pipefail; source "$1"; printf '%s' "$PLUGIN_LINUX_IMAGE"`, "bash", lib)
		// Not the test's own environment: inside the dev container it already
		// has FLYNN_PLUGIN_* and maybe PLUGIN_LINUX_* set.
		cmd.Env = []string{
			"PATH=" + os.Getenv("PATH"),
			"ROOT=" + filepath.Join(t.TempDir(), tc.dir),
			"PLUGIN_LINUX_PLATFORM=linux/arm64",
		}
		if tc.image != "" {
			cmd.Env = append(cmd.Env, "PLUGIN_LINUX_IMAGE="+tc.image)
		}
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Errorf("%q: %v\n%s", tc.dir, err, out)
			continue
		}
		got := strings.TrimSpace(string(out))
		if got != tc.want {
			t.Errorf("checkout dir %q: image %q, want %q", tc.dir, got, tc.want)
		}
		if !valid.MatchString(got) {
			t.Errorf("checkout dir %q: Docker refuses image name %q", tc.dir, got)
		}
	}
}
