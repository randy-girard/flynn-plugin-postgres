package postgres

import (
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/randy-girard/flynn-plugin-postgres/internal/pgtest"
)

// accessRules is the pg_hba.conf that start.sh writes over one with the lines of before.
func accessRules(t *testing.T, before string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "pg_hba.conf")
	if err := os.WriteFile(path, []byte(before), 0o600); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command("bash", "-c", "set -euo pipefail\n"+startFunction(t, "access_rules")+"\naccess_rules \"$1\"", "bash", path)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("%v: %s", err, out)
	}
	if info, err := os.Stat(path); err != nil || info.Mode().Perm() != 0o600 {
		t.Fatalf("mode %v (%v)", info.Mode(), err)
	}
	return string(mustRead(t, path))
}

// oldRules are those of an instance on an older image.
const oldRules = `local   all             all                                     trust
host    all             all             127.0.0.1/32            md5
host    replication     all             ::1/128                 md5
host all all 0.0.0.0/0 md5
host all all ::/0 md5
host replication all 0.0.0.0/0 md5
host replication all ::/0 md5
`

// DATA-36: nothing but TLS gets in from another host, also not on a volume of an older image.
func TestStartScriptUsesHostsslOnly(t *testing.T) {
	loopback := regexp.MustCompile(`^host\s+\S+\s+all\s+(127\.0\.0\.1/32|::1/128)\s+md5$`)
	for _, before := range []string{"", oldRules} {
		remote := map[string]bool{}
		for _, line := range strings.Split(strings.TrimSpace(accessRules(t, before)), "\n") {
			f := strings.Fields(line)
			switch {
			case f[0] == "local" || loopback.MatchString(line):
			case f[0] == "hostssl":
				remote[f[1]+" "+f[3]+" "+f[4]] = true
			default:
				t.Errorf("another host gets in without TLS: %s", line)
			}
		}
		for _, want := range []string{"all 0.0.0.0/0 md5", "all ::/0 md5", "replication 0.0.0.0/0 md5", "replication ::/0 md5"} {
			if !remote[want] {
				t.Errorf("no rule %q", want)
			}
		}
	}
	src := string(mustRead(t, "start.sh"))
	call, copied, start := strings.Index(src, "\naccess_rules /data/pg_hba.conf\n"), strings.Index(src, "\n  copy_primary "), strings.Index(src, `pg_ctl" -D /data -o "${promotes}" -w start`)
	if call < copied || call > start {
		t.Fatalf("access_rules at %d has to come after the copy of a primary (%d) and before the first start (%d)", call, copied, start)
	}
}

func query(url, sql string) (string, error) {
	out, err := exec.Command("psql", url, "-XAtc", sql).CombinedOutput()
	return strings.TrimSpace(string(out)), err
}

// The rules and the certificates on a real server, as a client on another host sees them.
func TestServerRefusesPlaintext(t *testing.T) {
	bundle, err := GenerateTLSBundle(TLSHosts("postgresql-oak-10000"))
	if err != nil {
		t.Fatal(err)
	}
	other, err := GenerateTLSBundle(TLSHosts("postgresql-oak-10000"))
	if err != nil {
		t.Fatal(err)
	}
	ca, otherCA := filepath.Join(t.TempDir(), "ca.pem"), filepath.Join(t.TempDir(), "ca.pem")
	for path, body := range map[string]string{ca: bundle.CACert, otherCA: other.CACert} {
		if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	s := pgtest.StartTLS(t, bundle.ServerCert, bundle.ServerKey)
	url := s.Resource("tls")
	s.SetRules(accessRules(t, oldRules))
	for name, tc := range map[string]struct{ params, want string }{
		"sslmode=disable":                      {"sslmode=disable", "no encryption"},
		"no sslmode":                           {"", "t"},
		"sslmode=allow":                        {"sslmode=allow", "t"},
		"sslmode=require":                      {"sslmode=require", "t"},
		"the CA of the instance":               {"sslmode=verify-ca&sslrootcert=" + ca, "t"},
		"the CA of another one":                {"sslmode=verify-ca&sslrootcert=" + otherCA, "certificate verify failed"},
		"a replica with sslmode=disable":       {"replication=true&sslmode=disable", "no encryption"},
		"a replica with sslmode=require":       {"replication=true&sslmode=require", "|1|"},
		"a replica that checks the server":     {"replication=true&sslmode=verify-ca&sslrootcert=" + ca, "|1|"},
		"a replica that knows another primary": {"replication=true&sslmode=verify-ca&sslrootcert=" + otherCA, "certificate verify failed"},
	} {
		sql := "SELECT ssl FROM pg_stat_ssl WHERE pid = pg_backend_pid()"
		if strings.Contains(tc.params, "replication") {
			sql = "IDENTIFY_SYSTEM"
		}
		out, err := query(s.HostURL(url, tc.params), sql)
		refused := tc.want == "no encryption" || tc.want == "certificate verify failed"
		if (err != nil) != refused || !strings.Contains(out, tc.want) {
			t.Errorf("%s: %v %s", name, err, out)
		}
	}
	// Inside the job.
	if out, err := query(url, "SELECT 1"); err != nil || out != "1" {
		t.Errorf("on the loopback address: %v %s", err, out)
	}
}

// primaryTLS is what start.sh makes of the URL of the primary.
func primaryTLS(t *testing.T, url string, env ...string) (got, ca string) {
	t.Helper()
	file := filepath.Join(t.TempDir(), "primary-ca.pem")
	for _, v := range env {
		if name, ok := strings.CutPrefix(v, "CA_FILE="); ok {
			file = name
		}
	}
	cmd := exec.Command("bash", "-c", "set -euo pipefail\nprimary_ca=\"$2\"\n"+startFunction(t, "primary_tls")+"\nprimary_tls \"$1\"", "bash", url, file)
	cmd.Env = append([]string{"PATH=" + os.Getenv("PATH")}, env...)
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("%q: %v", url, err)
	}
	b, _ := os.ReadFile(file)
	return strings.ReplaceAll(string(out), file, "CAFILE"), string(b)
}

// Whatever the release says, a follower talks to its primary over TLS, and to nobody else
// when it knows the CA of that primary.
func TestStartScriptConnectsToThePrimaryWithTLS(t *testing.T) {
	const base = "postgres://app_a:pw@leader.pg-x.discoverd:5432/db_x"
	const ca = "-----BEGIN CERTIFICATE-----\nMIIB\n-----END CERTIFICATE-----"
	known := []string{EnvPrimaryCA + "=" + ca, EnvPrimaryCAOf + "=pg-x", "FLYNN_POSTGRES_LEADER=pg-x"}
	for name, tc := range map[string]struct {
		url, want string
		env       []string
	}{
		"as the plugin writes it":            {base + "?sslmode=require", "?sslmode=require", nil},
		"without sslmode":                    {base, "?sslmode=require", nil},
		"sslmode=disable":                    {base + "?sslmode=disable", "?sslmode=require", nil},
		"sslmode=prefer with another one":    {base + "?connect_timeout=5&sslmode=prefer&application_name=a", "?connect_timeout=5&application_name=a&sslmode=require", nil},
		"the CA of the primary":              {base + "?sslmode=require", "?sslmode=verify-ca&sslrootcert=CAFILE", known},
		"the CA of the primary, no sslmode":  {base, "?sslmode=verify-ca&sslrootcert=CAFILE", known},
		"an empty query":                     {base + "?", "?sslmode=require", nil},
		"the CA of an earlier primary":       {base + "?sslmode=require", "?sslmode=require", []string{EnvPrimaryCA + "=" + ca, EnvPrimaryCAOf + "=pg-x", "FLYNN_POSTGRES_LEADER=pg-y"}},
		"a CA, and nobody says whose it is":  {base + "?sslmode=require", "?sslmode=require", []string{EnvPrimaryCA + "=" + ca, "FLYNN_POSTGRES_LEADER=pg-y"}},
		"a CA, and no name of the primary":   {base + "?sslmode=require", "?sslmode=require", []string{EnvPrimaryCA + "=" + ca}},
		"a name of the primary, and no CA":   {base + "?sslmode=require", "?sslmode=require", known[1:]},
		"another sslrootcert and sslmode":    {base + "?sslrootcert=/x&sslmode=verify-full", "?sslmode=require", nil},
		"a parameter that ends like sslmode": {base + "?xsslmode=disable", "?xsslmode=disable&sslmode=require", nil},
	} {
		got, file := primaryTLS(t, tc.url, tc.env...)
		if got != base+tc.want {
			t.Errorf("%s: got %s", name, strings.TrimPrefix(got, base))
		}
		if want := strings.Contains(tc.want, "CAFILE"); (strings.TrimSpace(file) == ca) != want {
			t.Errorf("%s: the CA file has %q", name, file)
		}
	}
	src := string(mustRead(t, "start.sh"))
	set, tls := strings.Index(src, "\nprimary_url=\"${FLYNN_POSTGRES_PRIMARY_URL"), strings.Index(src, `primary_url="$(primary_tls "${primary_url}")"`)
	if set < 0 || tls < set || strings.Contains(src[set+1:tls], `"${primary_url}" /data`) || strings.Count(src, "primary_url=") != 2 {
		t.Fatal("start.sh has to use the URL of the primary only as primary_tls returns it")
	}
}

// A follower and its primary can be on images from before and after DATA-36. All four pairs
// stream, with TLS. One that knows the CA of its primary does not take the WAL of another server.
func TestReplicationBetweenOldAndNewImages(t *testing.T) {
	bundle, err := GenerateTLSBundle(TLSHosts("pg-x"))
	if err != nil {
		t.Fatal(err)
	}
	other, err := GenerateTLSBundle(TLSHosts("pg-x"))
	if err != nil {
		t.Fatal(err)
	}
	s := pgtest.StartTLS(t, bundle.ServerCert, bundle.ServerKey)
	url := s.Resource("tls")
	asNew := func(url string) string {
		// The server can run as another user, who has to read the file.
		dir, err := os.MkdirTemp("", "flynn-ca-")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { os.RemoveAll(dir) })
		if err := os.Chmod(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		got, _ := primaryTLS(t, url, EnvPrimaryCA+"="+bundle.CACert, EnvPrimaryCAOf+"=pg-x", "FLYNN_POSTGRES_LEADER=pg-x", "CA_FILE="+filepath.Join(dir, "ca.pem"))
		return strings.ReplaceAll(got, "CAFILE", filepath.Join(dir, "ca.pem"))
	}
	fromPlugin := s.HostURL(url, "sslmode=require") // what an older image uses as it is
	s.SetRules(oldRules)
	names := []string{"old_to_old", "new_to_old", "old_to_new", "new_to_new"}
	follow := func(name string, url string) { s.Follow(url + "&application_name=" + name) }
	follow(names[0], fromPlugin)
	follow(names[1], asNew(fromPlugin))
	s.SetRules(accessRules(t, oldRules))
	follow(names[2], fromPlugin)
	follow(names[3], asNew(fromPlugin))
	streams := func(want ...string) {
		t.Helper()
		got := ""
		for deadline := time.Now().Add(20 * time.Second); time.Now().Before(deadline); time.Sleep(100 * time.Millisecond) {
			got, _ = query(url, "SELECT string_agg(application_name||' '||ssl, ',' ORDER BY application_name) FROM pg_stat_replication JOIN pg_stat_ssl USING (pid) WHERE state = 'streaming'")
			if got == strings.Join(want, " true,")+" true" {
				return
			}
		}
		t.Fatalf("streams: %s, want %v", got, want)
	}
	streams("new_to_new", "new_to_old", "old_to_new", "old_to_old")
	s.SetCertificate(other.ServerCert, other.ServerKey)
	streams("old_to_new", "old_to_old")
	time.Sleep(time.Second) // They have tried again by now.
	streams("old_to_new", "old_to_old")
	s.SetCertificate(bundle.ServerCert, bundle.ServerKey)
	streams("new_to_new", "new_to_old", "old_to_new", "old_to_old")
}

func TestCertificateIsHandedOnWhileItIsGoodForAYear(t *testing.T) {
	b, err := GenerateTLSBundle(TLSHosts("pg-x"))
	if err != nil {
		t.Fatal(err)
	}
	env := map[string]string{EnvTLSCACert: b.CACert, EnvTLSServerCert: b.ServerCert, EnvTLSServerKey: b.ServerKey}
	const year = 365 * 24 * time.Hour
	if got := BundleOf(env, "pg-x", time.Now()); got == nil || *got != *b {
		t.Fatalf("a new one: %v", got)
	}
	if BundleOf(env, "pg-x", time.Now().Add(3*year)) == nil {
		t.Error("two years before its end it is not handed on")
	}
	if BundleOf(env, "pg-x", time.Now().Add(4*year+48*time.Hour)) != nil {
		t.Error("it is handed on in its last year")
	}
	if BundleOf(env, "pg-y", time.Now()) != nil || BundleOf(nil, "pg-x", time.Now()) != nil {
		t.Error("handed on for another name, or without one")
	}
}

// A router that ends TLS itself talks to postgres without TLS, which postgres refuses. libpq
// cannot use such a route anyway: it asks postgres for TLS first. "off" suggests a connection
// without TLS, and there is none.
func TestExposeOnlyPassesTLSThrough(t *testing.T) {
	var m struct {
		Addon struct {
			Expose struct {
				Modes   []string `json:"tls_modes"`
				Default string   `json:"default_tls"`
			}
		}
	}
	if err := json.Unmarshal(mustRead(t, "flynn-plugin.json"), &m); err != nil {
		t.Fatal(err)
	}
	if e := m.Addon.Expose; e.Default != "passthrough" || len(e.Modes) != 1 || e.Modes[0] != "passthrough" {
		t.Fatalf("%+v", e)
	}
}
