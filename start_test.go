package postgres

import (
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/flynn/go-docopt"
)

func TestPluginDocParsesPsql(t *testing.T) {
	b, err := os.ReadFile("flynn-plugin.json")
	if err != nil {
		t.Fatal(err)
	}
	var manifest struct {
		CLI struct {
			Doc string `json:"doc"`
		} `json:"cli"`
	}
	if err := json.Unmarshal(b, &manifest); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(strings.ToLower(manifest.CLI.Doc), "canonical") || !strings.Contains(strings.ToLower(manifest.CLI.Doc), "fallback") {
		t.Fatal("cli.doc must say colon form is canonical and space form is a fallback")
	}
	usage, _, ok := strings.Cut(manifest.CLI.Doc, "\n\n")
	if !ok {
		t.Fatal("cli.doc must have a usage block followed by a blank line")
	}
	if !strings.Contains(usage, "flynn pg:psql") {
		t.Fatal("docopt usage must list colon form (canonical)")
	}
	if !strings.Contains(usage, "flynn pg psql") {
		t.Fatal("docopt usage must list space form as a fallback")
	}
	if i, j := strings.Index(usage, "flynn pg:psql"), strings.Index(usage, "flynn pg psql"); i > j {
		t.Fatal("colon form must be listed before the space fallback")
	}
	args, err := docopt.Parse(manifest.CLI.Doc, []string{"pg:psql", "--", "-c", "SELECT 1"}, true, "", false)
	if err != nil {
		t.Fatal(err)
	}
	if !args.Bool["pg:psql"] && !args.Bool["psql"] {
		t.Fatalf("colon argv did not select psql: %#v", args.Bool)
	}
	args, err = docopt.Parse(manifest.CLI.Doc, []string{"pg", "psql", "--", "-c", "SELECT 1"}, true, "", false)
	if err != nil {
		t.Fatal(err)
	}
	if !args.Bool["psql"] {
		t.Fatalf("psql not selected: %#v", args)
	}
	if strings.Contains(manifest.CLI.Doc, "psql [<name>]") {
		t.Fatal("a bare <name> before psql arguments captures redis-cli PING and other console args")
	}
	if !strings.Contains(manifest.CLI.Doc, "postgresql-<word>-<5 digits>") {
		t.Fatal("psql help should describe the resource app name")
	}
	var cli struct {
		CLI struct {
			ResourceEnv string `json:"resource_env"`
			Actions     []struct {
				Name        string   `json:"name"`
				Args        []string `json:"args"`
				Append      string   `json:"append"`
				Passthrough bool     `json:"passthrough"`
			} `json:"actions"`
		} `json:"cli"`
	}
	if err := json.Unmarshal(b, &cli); err != nil {
		t.Fatal(err)
	}
	if cli.CLI.ResourceEnv != "FLYNN_POSTGRES" {
		t.Fatalf("resource_env=%q, want the instance app name", cli.CLI.ResourceEnv)
	}
	var dash struct {
		Dashboard struct {
			Routes []struct {
				Path  string `json:"path"`
				Title string `json:"title"`
			} `json:"routes"`
		} `json:"dashboard"`
	}
	if err := json.Unmarshal(b, &dash); err != nil {
		t.Fatal(err)
	}
	hasSettings := false
	for _, r := range dash.Dashboard.Routes {
		if r.Path == "/settings" && strings.EqualFold(r.Title, "Settings") {
			hasSettings = true
		}
	}
	if !hasSettings {
		t.Fatal("dashboard must declare a Settings route for resource delete")
	}
	var psqlArgs []string
	var hasUpgrade, hasCreate, hasDump, hasFollow, hasInfo bool
	var restoreAppend string
	var restorePassthrough bool
	for _, a := range cli.CLI.Actions {
		joined := strings.Join(a.Args, " ")
		if strings.Contains(joined, "DATABASE_URL") && a.Name == "psql" {
			psqlArgs = a.Args
		}
		if strings.Contains(joined, "task upgrade") {
			hasUpgrade = true
		}
		if a.Name == "create" && strings.Contains(joined, "task create-db") {
			hasCreate = true
		}
		if a.Name == "dump" && strings.Contains(joined, "task dump") && !strings.Contains(joined, "pg_dump") && !strings.Contains(joined, "DATABASE_URL") {
			hasDump = true
		}
		if strings.Contains(joined, "task follow") {
			hasFollow = true
		}
		if a.Name == "info" && strings.Contains(joined, "task info") {
			hasInfo = true
		}
		if a.Name == "restore" && strings.Contains(joined, "task restore") {
			restoreAppend = a.Append
			restorePassthrough = a.Passthrough
		}
	}
	if len(psqlArgs) == 0 {
		t.Fatal("psql action missing DATABASE_URL")
	}
	if !hasUpgrade {
		t.Fatal("upgrade action must run flynn-postgres-api task upgrade")
	}
	if !hasCreate {
		t.Fatal("create action must run flynn-postgres-api task create-db")
	}
	if !hasDump {
		t.Fatal("dump action must run flynn-postgres-api task dump without DATABASE_URL")
	}
	if !hasFollow {
		t.Fatal("follow action must run flynn-postgres-api task follow")
	}
	if !hasInfo {
		t.Fatal("info action must run flynn-postgres-api task info")
	}
	if restorePassthrough || restoreAppend != "<timestamp>" {
		t.Fatalf("restore must append <timestamp> and not pass the whole argv (that repeats the resource name); append=%q passthrough=%v", restoreAppend, restorePassthrough)
	}
	if _, err := docopt.Parse(manifest.CLI.Doc, []string{"pg", "upgrade"}, true, "", false); err != nil {
		t.Fatal(err)
	}
	if _, err := docopt.Parse(manifest.CLI.Doc, []string{"pg", "create", "shop_analytics"}, true, "", false); err != nil {
		t.Fatal(err)
	}
	if _, err := docopt.Parse(manifest.CLI.Doc, []string{"pg", "dump", "-f", "postgres.dump"}, true, "", false, false); err == nil {
		t.Fatal("pg dump -f must be rejected")
	}
	for _, argv := range [][]string{
		{"pg", "dump"},
		{"pg", "dump", "postgresql-reef-55266"},
		{"pg", "backups"},
		{"pg", "backups", "postgresql-reef-55266"},
		{"pg", "restore"},
		{"pg", "restore", "20261111T160405Z"},
	} {
		if _, err := docopt.Parse(manifest.CLI.Doc, argv, true, "", false); err != nil {
			t.Fatalf("%v: %v", argv, err)
		}
	}
	if _, err := docopt.Parse(manifest.CLI.Doc, []string{"pg", "follow"}, true, "", false); err != nil {
		t.Fatal(err)
	}
	// That the task posts to /databases/<leader>/follow and what it sends is in
	// TestFollowCommandSendsItsRuntime of the API.
	main, err := os.ReadFile("cmd/flynn-postgres-api/main.go")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(main), "ProvisionResource") {
		t.Fatal("follow must attach the replica through controller ProvisionResource")
	}
	if strings.Contains(manifest.CLI.Doc, "[--replication") {
		t.Fatal("followers always stream; replication mode is not a follow flag")
	}
	commands := manifest.CLI.Doc
	if i := strings.Index(commands, "Commands:"); i >= 0 {
		commands = commands[i:]
	} else {
		t.Fatal("cli.doc must include a Commands: section")
	}
	if j := strings.Index(commands, "\nExamples:"); j >= 0 {
		commands = commands[:j]
	}
	for _, verb := range []string{"list", "help", "info", "create", "follow", "wait", "promote", "unfollow", "upgrade", "dump", "backups", "restore", "psql"} {
		if !strings.Contains(commands, "\t"+verb) {
			t.Fatalf("Commands: missing %s", verb)
		}
	}
	for _, phrase := range []string{
		"Show leader, followers, lag, plugin image, and attached apps",
		"Create a logical database on this instance",
		"Create a streaming read-only follower",
		"Print live copy progress and block until follower lag is zero",
		"Switchover: refuse unless the follower has the primary's position, stop and retire the primary",
		"Restart the follower as a standalone writable copy, verify it accepts a write, and give it its own writable login. Attach the resource again for a writable URL",
		"Follow, wait with live progress, promote, then recreate followers",
		"Write a custom-format dump of each database on this instance to object storage",
		"List backup timestamps for this instance",
		"Restore a listed timestamp into this instance",
		"Open psql against this instance",
	} {
		if !strings.Contains(commands, phrase) {
			t.Fatalf("Commands: missing description %q", phrase)
		}
	}
	examples := manifest.CLI.Doc
	if i := strings.Index(examples, "Examples:"); i >= 0 {
		examples = examples[i:]
	} else {
		t.Fatal("cli.doc must include Examples")
	}
	for _, ex := range []string{"pg:create shop_analytics", "pg:info", "pg:backups", "pg:restore", "pg:unfollow", "pg:upgrade"} {
		if !strings.Contains(examples, ex) {
			t.Fatalf("Examples missing %q", ex)
		}
	}
	if !strings.Contains(manifest.CLI.Doc, "flynn-host pg:psql") || !strings.Contains(manifest.CLI.Doc, "flynn-host pg:dump") {
		t.Fatal("cli.doc must distinguish tenant pg from flynn-host pg")
	}
}

func TestStartScriptDoesNotExecAShellFunction(t *testing.T) {
	b, err := os.ReadFile("start.sh")
	if err != nil {
		t.Fatal(err)
	}
	src := string(b)
	if strings.Contains(src, "exec as_postgres") {
		t.Fatal("exec cannot invoke a shell function; the job exits 127 after initdb")
	}
	if !strings.Contains(src, "exec /bin/flynn-postgres serve") {
		t.Fatal("the postgres process must stay up under the discoverd supervisor")
	}
	if !strings.Contains(src, "FLYNN_POSTGRES_ROLE") || !strings.Contains(src, "standby.signal") {
		t.Fatal("start.sh must drop standby.signal when POSTGRES_ROLE=primary so follower-swap can promote")
	}
	serve, err := os.ReadFile("cmd/flynn-postgres/serve.go")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(serve), "serveInstanceMetrics") || !strings.Contains(string(serve), "FormatFlynnPostgresLine") {
		t.Fatal("the isolated postgres job must serve the flynn-postgres sample line on GET /metrics/log for flynn-host")
	}
	if strings.Contains(string(serve), "runInstanceMetrics") || strings.Contains(string(serve), "NewTicker") {
		t.Fatal("the isolated postgres job must not print its own periodic sample line; flynn-host combines it once a minute")
	}
	if strings.Contains(string(serve), "Fprintln(os.Stderr, line)") {
		t.Fatal("topology lines on stderr show as red app[] errors; write them to stdout")
	}
	if !strings.Contains(string(serve), "Fprintln(os.Stdout, line)") {
		t.Fatal("topology lines must go to stdout so flynn-host can promote them to flynn[postgres.N]")
	}
	if strings.Contains(string(serve), "RAISE LOG") {
		t.Fatal("instance metrics must not RAISE LOG into the postgres server log")
	}
	if !strings.Contains(src, "ssl = on") || !strings.Contains(src, "ssl_cert_file") {
		t.Fatal("connection strings use sslmode=require, so the server must speak TLS")
	}
	if !strings.Contains(src, "timescaledb") || !strings.Contains(src, "pg_stat_statements") {
		t.Fatal("timescaledb and pg_stat_statements must be preloaded")
	}
	if !strings.Contains(src, "CREATE EXTENSION IF NOT EXISTS pg_stat_statements") {
		t.Fatal("bootstrap must create pg_stat_statements for slow-query metrics")
	}
	reset := strings.Index(src, "SELECT pg_stat_statements_reset()")
	note := strings.Index(src, "Resetting stats there")
	if reset < 0 || note < 0 || note > reset || !strings.Contains(src[note:reset], "CREATE EXTENSION IF NOT EXISTS pg_stat_statements") {
		t.Fatal("bootstrap must create pg_stat_statements in the postgres database before resetting it")
	}
	if strings.Contains(src, "CREATE ROLE ${user} LOGIN") || strings.Contains(src, "CREATE DATABASE ${db} OWNER") {
		t.Fatal("bootstrap must skip CREATE ROLE and CREATE DATABASE when an older image already created them")
	}
	follow := strings.Index(src, `elif [[ "${role}" == "follower" ]]`)
	boot := strings.Index(src, ".flynn-bootstrapped")
	if follow < 0 || boot < follow {
		t.Fatal("a follower must restore standby.signal before primary bootstrap")
	}
	if !strings.Contains(src[follow:boot], "touch /data/standby.signal") {
		t.Fatal("followers must restore standby.signal after a primary-stamped bounce")
	}
	deposed := strings.Index(src, `role}" == "deposed"`)
	execPostgres := strings.Index(src, "exec /bin/flynn-postgres serve")
	if deposed < 0 || execPostgres < deposed || !strings.Contains(src[deposed:execPostgres], "exit 1") {
		t.Fatal("a deposed role must exit before postgres can start writable")
	}
	rewrite := strings.Index(src, "grep -v '^primary_conninfo'")
	if rewrite < 0 || rewrite > execPostgres {
		t.Fatal("a restarted follower must rewrite primary_conninfo from FLYNN_POSTGRES_PRIMARY_URL before postgres starts; pg_basebackup does not run again")
	}
	if !strings.Contains(src[follow:boot+80], `role}" != "follower"`) {
		t.Fatal("primary bootstrap must not run when the job is a follower")
	}
	if !strings.Contains(src, "pg_roles") || !strings.Contains(src, "pg_database") || !strings.Contains(src, ".flynn-bootstrapped") {
		t.Fatal("bootstrap must notice an existing role and database, then record .flynn-bootstrapped")
	}
	if !strings.Contains(src, "-d template1") {
		t.Fatal("bootstrap must install pg_stat_statements in template1 for later CREATE DATABASE")
	}
	if !strings.Contains(src, "pg_basebackup") || !strings.Contains(src, "FLYNN_POSTGRES_PRIMARY_URL") {
		t.Fatal("followers must pg_basebackup from POSTGRES_PRIMARY_URL")
	}
	backup := strings.Index(src, `copy_primary "${primary_url}" /data`)
	if backup < 0 {
		t.Fatal("followers must seed with copy_primary")
	}
	if gate := strings.Index(src, `primary_url="${FLYNN_POSTGRES_PRIMARY_URL:-`); gate < 0 || gate > backup {
		t.Fatal("pg_basebackup must run when FLYNN_POSTGRES_PRIMARY_URL is set; gating on POSTGRES_PRIMARY_URL initdb's the follower, which enters standby with no primary_conninfo and the image swap waits forever")
	}
	if ask := strings.Index(src, `until same_database "${primary_url}" /data && same_database "${primary_url}" /data/.flynn-copy; do`); ask < 0 || backup < ask {
		t.Fatal("a follower may drop its data only when the primary answers, and must copy it again after that (DATA-21)")
	}
	if !strings.Contains(src, "--checkpoint=fast") {
		t.Fatal("pg_basebackup must force a fast checkpoint; spread waits up to checkpoint_timeout on idle primaries")
	}
	if !strings.Contains(src, "host replication") || !strings.Contains(src, "REPLICATION;") {
		t.Fatal("primaries must allow streaming replication")
	}
	if !strings.Contains(src, "wal_keep_size") {
		t.Fatal("primaries must keep WAL so a follower-swap basebackup does not recycle segments a live replica still needs")
	}
	if !strings.Contains(src, "GRANT pg_monitor") {
		t.Fatal("tenant role must read replication/basebackup progress")
	}
	hook, err := os.ReadFile("script/install.sh")
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(hook), "http://") || strings.Contains(string(hook), "curl") {
		t.Fatal("host hook cannot HTTP the plugin API; flynn-host and the API start upgrades")
	}
	mainSrc, err := os.ReadFile("cmd/flynn-postgres-api/main.go")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(mainSrc), "autoStartClusterUpgrades") {
		t.Fatal("plugin API must start cluster upgrades on boot")
	}
	upgSrc, err := os.ReadFile("cmd/flynn-postgres-api/upgrade.go")
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(upgSrc), "ArtifactIDs[0]") || strings.Contains(string(upgSrc), "rel.ArtifactIDs") {
		t.Fatal("boot cluster upgrades must not compare release image ids; plugin:update --rebuild would logical-upgrade every instance")
	}
	liveSrc, err := os.ReadFile("cmd/flynn-postgres-api/live.go")
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(liveSrc), "CreateDeployment") || strings.Contains(string(upgSrc), "CreateDeployment") {
		t.Fatal("start/refresh of isolated jobs must not CreateDeployment on tenant apps")
	}
	cutoverSrc, err := os.ReadFile("cmd/flynn-postgres-api/cutover_deploy.go")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(cutoverSrc), "DeployAppRelease") {
		t.Fatal("follower-swap must deploy attached apps with the new URL and wait before dropping the old primary")
	}
	if !strings.Contains(string(liveSrc), "h.swapCopies().Of(") {
		t.Fatal("HA postgres-plugin workers must skip a second swap when a refresh replica already exists")
	}
	if !strings.Contains(string(liveSrc), "claimImageSwap") {
		t.Fatal("HA postgres-plugin workers must claim the primary before starting a second swap")
	}
	swapStart := strings.Index(string(liveSrc), "CodeSwapStarted")
	startUp := strings.Index(string(liveSrc), "h.startUpgrade(inst.ID, opts)")
	if swapStart < 0 || startUp < 0 || swapStart > startUp {
		t.Fatal("image refresh must log swap-start on the original instance before StartUpgrade (pg_basebackup/checkpoint)")
	}
	progSrc, err := os.ReadFile("cmd/flynn-postgres-api/progress.go")
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(progSrc), "pg_stat_replication LIMIT 1") {
		t.Fatal("Wait must not treat an existing replica's lag as the upgrade copy being ready")
	}
	pkgs, err := os.ReadFile("img/packages.sh")
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{
		"postgresql-16-postgis-3",
		"postgresql-16-pgrouting",
		"timescaledb-2-postgresql-16",
		"postgis.control",
		"pgrouting.control",
		"timescaledb.control",
		"aarch64",
		"x86_64",
	} {
		if !strings.Contains(string(pkgs), name) {
			t.Fatalf("packages.sh missing %s", name)
		}
	}
	if strings.Contains(string(pkgs), "apt.postgresql.org") || strings.Contains(string(pkgs), "packagecloud.io/timescale") {
		t.Fatal("plugin postgres must build from vendored tarballs, not PGDG/Timescale apt")
	}
	fetch, err := os.ReadFile("img/fetch-engine.sh")
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"postgresql-16.16.tar.gz", "postgis-3.5.2.tar.gz", "pgrouting-3.7.3.tar.gz", "timescaledb-2.17.2.tar.gz"} {
		if !strings.Contains(string(fetch), name) {
			t.Fatalf("fetch-engine.sh missing %s", name)
		}
		if _, err := os.Stat("img/" + name); err != nil {
			if _, err2 := os.Stat("img/" + name + ".0"); err2 != nil {
				t.Fatalf("img/ must store %s in the repo", name)
			}
		}
	}
}

func TestServeRegistersAfterPostgresListens(t *testing.T) {
	b, err := os.ReadFile("cmd/flynn-postgres/serve.go")
	if err != nil {
		t.Fatal(err)
	}
	src := string(b)
	listen := strings.Index(src, "waitLocalPort(")
	reg := strings.Index(src, "RegisterInstance(")
	if !strings.Contains(src, "ensurePgStatStatements") {
		t.Fatal("isolated instances must create pg_stat_statements after postgres listens")
	}
	if !strings.Contains(src, "ensureWalKeepSize") {
		t.Fatal("primaries must set wal_keep_size after postgres listens so a running job picks it up without rewriting postgresql.conf first")
	}
	if !strings.Contains(src, "template1") {
		t.Fatal("pg_stat_statements must be created in template1 so new databases inherit it")
	}
	if listen < 0 || reg < 0 || reg < listen {
		t.Fatal("discoverd registration must follow a listening postgres")
	}
	if open := strings.Index(src, "inst.open()"); open < listen || reg < open {
		t.Fatal("an instance must record that clients can find it before they can (DATA-21)")
	}
	if !strings.Contains(src, `"flynn-datastore": "true"`) {
		t.Fatal("isolated instances must advertise flynn-datastore so user jobs can resolve leader.<name>.discoverd")
	}
	if !strings.Contains(src, "LeaderType: discoverd.LeaderTypeManual") || !strings.Contains(src, ".SetLeader(reg.ID)") {
		t.Fatal("primaries must claim the manual discoverd leader so leader.<name>.discoverd resolves after a reboot")
	}
	if strings.Index(src, "SetLeader(") < strings.Index(src, "RegisterInstance(") {
		t.Fatal("SetLeader must follow RegisterInstance so the instance id exists")
	}
	regDepth := braceDepthAt(src, strings.Index(src, "RegisterInstance("))
	// SetLeader runs inside the claimServiceLeader retry closure; the claim
	// call itself must sit at the registration depth.
	claimDepth := braceDepthAt(src, strings.Index(src, "claimServiceLeader(func() error { return disc.Service(name).SetLeader(reg.ID) })"))
	if regDepth != claimDepth {
		t.Fatal("every instance must claim leader.<FLYNN_POSTGRES>.discoverd, including a follower; a follower registers its own service, and without that claim image-swap cannot read its replay LSN")
	}
	if !strings.Contains(src, "postgres.EnvServiceAlias") || !strings.Contains(src, "range postgres.LeaderServices(role, service,") {
		t.Fatal("a promoted primary must claim leader.<original>.discoverd so DATABASE_URL does not change")
	}
}

func TestStartInstanceDoesNotWaitOnScaleStallProbes(t *testing.T) {
	b, err := os.ReadFile("cmd/flynn-postgres-api/live.go")
	if err != nil {
		t.Fatal(err)
	}
	src := string(b)
	if !strings.Contains(src, "NoWait:") || !strings.Contains(src, "NoWait") {
		t.Fatal("resource:add must scale with NoWait; a 5m wait enables 30s stall probes during initdb")
	}
	if !strings.Contains(src, "true") {
		t.Fatal("NoWait must be true")
	}
	if strings.Contains(src, "wait(service, instanceReadyTimeout)") {
		t.Fatal("provision must return after scale; pg:wait / the dashboard poll discoverd")
	}
}

func braceDepthAt(src string, idx int) int {
	depth := 0
	if idx < 0 {
		return -1
	}
	if idx > len(src) {
		idx = len(src)
	}
	for i := 0; i < idx; i++ {
		switch src[i] {
		case '{':
			depth++
		case '}':
			depth--
		}
	}
	return depth
}

func TestCIPushCoverageBadgeRetriesRejectedPush(t *testing.T) {
	b, err := os.ReadFile("script/ci-push-coverage-badge")
	if err != nil {
		t.Fatal(err)
	}
	src := string(b)
	for _, need := range []string{
		"COVERAGE_BADGE_REMOTE",
		"git fetch",
		"git reset --hard FETCH_HEAD",
		"failed to push coverage badge after retries",
	} {
		if !strings.Contains(src, need) {
			t.Fatalf("ci-push-coverage-badge must %q so a concurrent main push does not fail CI", need)
		}
	}
}

// RES-14: the start script installs the release certificate before it falls
// back to a self-signed one, and before postgres reads ssl_cert_file.
func TestStartScriptInstallsReleaseTLS(t *testing.T) {
	b, err := os.ReadFile("start.sh")
	if err != nil {
		t.Fatal(err)
	}
	src := string(b)
	install := strings.Index(src, "/bin/flynn-postgres install-tls /data")
	fallback := strings.Index(src, "openssl req -new -x509")
	basebackup := strings.Index(src, "pg_basebackup")
	if install < 0 || fallback < 0 || install > fallback || install < basebackup {
		t.Fatalf("install-tls at %d, self-signed fallback at %d, basebackup at %d", install, fallback, basebackup)
	}
	main, err := os.ReadFile("cmd/flynn-postgres/main.go")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(main), `case "install-tls":`) || !strings.Contains(string(main), "InstallTLSFiles") {
		t.Fatal("flynn-postgres must implement install-tls with InstallTLSFiles")
	}
}

// startFunction is the body of a shell function defined in start.sh.
func startFunction(t *testing.T, name string) string {
	t.Helper()
	b, err := os.ReadFile("start.sh")
	if err != nil {
		t.Fatal(err)
	}
	src := string(b)
	i := strings.Index(src, name+"() {")
	if i < 0 {
		t.Fatalf("start.sh has no %s function", name)
	}
	j := strings.Index(src[i:], "\n}\n")
	if j < 0 {
		t.Fatalf("%s is not closed", name)
	}
	return src[i : i+j+3]
}

// start.sh sizes shared_buffers and effective_cache_size from the release
// env (dbruntime.EngineMemoryEnv, NEW-26) on every start, replacing what
// initdb or the leader's copied postgresql.conf had, and leaves the file
// alone when the env is unset.
func TestStartScriptAppliesMemorySettings(t *testing.T) {
	fn := startFunction(t, "apply_memory_settings")
	if !strings.Contains(string(mustRead(t, "start.sh")), "\napply_memory_settings \"${conf}\"\n") {
		t.Fatal("start.sh must call apply_memory_settings on its postgresql.conf")
	}
	run := func(env map[string]string, conf string) string {
		t.Helper()
		dir := t.TempDir()
		path := dir + "/postgresql.conf"
		if err := os.WriteFile(path, []byte(conf), 0600); err != nil {
			t.Fatal(err)
		}
		cmd := exec.Command("bash", "-c", "set -euo pipefail\n"+fn+"\napply_memory_settings \"$1\"", "bash", path)
		cmd.Env = []string{"PATH=" + os.Getenv("PATH")}
		for k, v := range env {
			cmd.Env = append(cmd.Env, k+"="+v)
		}
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("%v: %s", err, out)
		}
		return string(mustRead(t, path))
	}
	initdb := "max_connections = 100\nshared_buffers = 128MB\t\t# min 128kB\n#effective_cache_size = 4GB\n"
	got := run(map[string]string{"FLYNN_DB_SHARED_BUFFERS": "96MB", "FLYNN_DB_EFFECTIVE_CACHE_SIZE": "288MB"}, initdb)
	if strings.Count(got, "\nshared_buffers") != 1 || !strings.Contains(got, "shared_buffers = '96MB'") || !strings.Contains(got, "effective_cache_size = '288MB'") || !strings.Contains(got, "max_connections = 100") {
		t.Fatalf("conf after apply:\n%s", got)
	}
	again := run(map[string]string{"FLYNN_DB_SHARED_BUFFERS": "256MB", "FLYNN_DB_EFFECTIVE_CACHE_SIZE": "768MB"}, got)
	if strings.Contains(again, "96MB") || strings.Count(again, "shared_buffers = ") != 1 || !strings.Contains(again, "shared_buffers = '256MB'") {
		t.Fatalf("second start must replace the earlier lines:\n%s", again)
	}
	if unset := run(nil, initdb); unset != initdb {
		t.Fatalf("no env must leave the conf as is:\n%s", unset)
	}
	if bad := run(map[string]string{"FLYNN_DB_SHARED_BUFFERS": "1'; drop"}, initdb); bad != initdb {
		t.Fatalf("a malformed value must be ignored:\n%s", bad)
	}
}

// postgres does not replay on a follower whose max_locks_per_transaction is lower than the
// value its primary has, or had when it wrote the WAL (DATA-80). So a follower always gets
// 1024, and a primary only what its data had before, or what the plugin asks for once all
// its followers have it.
func TestStartScriptSetsTheLockLimit(t *testing.T) {
	src := string(mustRead(t, "start.sh"))
	fn := startFunction(t, "apply_lock_limit")
	call, start := strings.Index(src, "\napply_lock_limit \"${conf}\""), strings.Index(src, `pg_ctl" -D /data -w start`)
	if signal := strings.Index(src, "touch /data/standby.signal"); call < signal || call > start {
		t.Fatal("start.sh must call apply_lock_limit when it knows the role, and before the first start")
	}
	const old, raised = "max_locks_per_transaction = 1024\n", "max_locks_per_transaction = 1024 # follower\n"
	for what, tc := range map[string]struct {
		conf, follower, recorded, env, want string
	}{
		"an old primary":                       {conf: "a = 1\n", recorded: "64", want: "a = 1\n"},
		"the comment of initdb":                {conf: "#max_locks_per_transaction = 64\t\t# min 10\n", want: "#max_locks_per_transaction = 64\t\t# min 10\n"},
		"a new primary":                        {conf: old, recorded: "64", want: old},
		"a primary with ready followers":       {conf: "a = 1\n", recorded: "64", env: "1024", want: "a = 1\n" + old},
		"and again":                            {conf: "a = 1\n" + old, recorded: "1024", env: "1024", want: "a = 1\n" + old},
		"not a number":                         {conf: "a = 1\n", recorded: "x", env: "1024; b", want: "a = 1\n"},
		"a follower of an old primary":         {conf: "a = 1\n", follower: "yes", recorded: "64", want: "a = 1\n" + raised},
		"and again as a follower":              {conf: "a = 1\n" + raised, follower: "yes", recorded: "64", want: "a = 1\n" + raised},
		"a follower does not take the env":     {conf: "a = 1\n", follower: "yes", env: "2048", want: "a = 1\n" + raised},
		"a follower of a new primary":          {conf: old, follower: "yes", recorded: "1024", want: old},
		"a follower of one with more":          {conf: old, follower: "yes", recorded: "2048", want: old + "max_locks_per_transaction = 2048 # follower\n"},
		"its promote, the others have 64":      {conf: "a = 1\n" + raised, recorded: "64", want: "a = 1\n"},
		"its promote after the primary has it": {conf: "a = 1\n" + raised, recorded: "1024", want: "a = 1\n" + old},
		"its promote by an upgrade":            {conf: "a = 1\n" + raised, recorded: "64", env: "1024", want: "a = 1\n" + old},
		"a file without a last newline":        {conf: "a = 1", follower: "yes", want: "a = 1\n" + raised},
	} {
		path := filepath.Join(t.TempDir(), "postgresql.conf")
		if err := os.WriteFile(path, []byte(tc.conf), 0o600); err != nil {
			t.Fatal(err)
		}
		cmd := exec.Command("bash", "-c", "set -euo pipefail\n"+fn+"\napply_lock_limit \"$@\"", "bash", path, tc.follower, tc.recorded)
		cmd.Env = append(os.Environ(), "FLYNN_POSTGRES_MAX_LOCKS="+tc.env)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("%s: %v %s", what, err, out)
		}
		if got := string(mustRead(t, path)); got != tc.want {
			t.Errorf("%s: got\n%s\nwant\n%s", what, got, tc.want)
		}
	}
}

func mustRead(t *testing.T, path string) []byte {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// DATA-40/NEW-40: a follower's pg_basebackup gets the primary password in
// PGPASSWORD and a URL without it, never on argv (/proc/<pid>/cmdline is
// readable by every process in the job).
func TestStartScriptKeepsPrimaryPasswordOffArgv(t *testing.T) {
	src := string(mustRead(t, "start.sh"))
	if strings.Contains(src, `pg_basebackup" -d "${primary_url}"`) {
		t.Fatal("start.sh passes the primary URL, password included, to pg_basebackup on argv")
	}
	fn := startFunction(t, "primary_auth") + startFunction(t, "follower_basebackup")
	if !strings.Contains(src, "\n  follower_basebackup \"$1\" \"${copy}\"\n") {
		t.Fatal("start.sh must seed a follower with follower_basebackup")
	}
	bin := t.TempDir()
	rec := t.TempDir()
	fake := "#!/bin/sh\nprintf '%s\\n' \"$@\" > " + rec + "/argv\nprintf '%s' \"${PGPASSWORD:-}\" > " + rec + "/pw\n"
	if err := os.WriteFile(bin+"/pg_basebackup", []byte(fake), 0o755); err != nil {
		t.Fatal(err)
	}
	run := func(url string) (argv, pw string) {
		t.Helper()
		script := "set -euo pipefail\nas_postgres() { \"$@\"; }\n" + fn + "\nfollower_basebackup \"$1\" \"$2\""
		cmd := exec.Command("bash", "-c", script, "bash", url, t.TempDir())
		cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "PG_BIN=" + bin}
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("%v: %s", err, out)
		}
		return string(mustRead(t, rec+"/argv")), string(mustRead(t, rec+"/pw"))
	}
	argv, pw := run("postgres://app_abc:s3cr%40t_pw@leader.pg-x.discoverd:5432/db_x?sslmode=require")
	if strings.Contains(argv, "s3cr") {
		t.Fatalf("password on pg_basebackup argv:\n%s", argv)
	}
	if !strings.Contains(argv, "-d\npostgres://app_abc@leader.pg-x.discoverd:5432/db_x?sslmode=require\n") {
		t.Fatalf("argv does not carry the URL without its password:\n%s", argv)
	}
	if pw != "s3cr@t_pw" {
		t.Fatalf("PGPASSWORD = %q", pw)
	}
	for _, want := range []string{"-Xs", "-R", "--checkpoint=fast", "--no-password"} {
		if !strings.Contains(argv, want+"\n") {
			t.Fatalf("argv lost %s:\n%s", want, argv)
		}
	}
	argv, pw = run("postgres://app_abc@leader.pg-x.discoverd:5432/db_x")
	if pw != "" || !strings.Contains(argv, "postgres://app_abc@leader.pg-x.discoverd:5432/db_x\n") {
		t.Fatalf("URL without password: argv %q pw %q", argv, pw)
	}
}

// A follower that has to copy again deletes its data first. When the primary came back on an
// empty volume these can be the only copy, so they stay until the primary has the same
// database (NEW-213).
func TestStartScriptReseedsOnlyFromTheSameDatabase(t *testing.T) {
	fn := startFunction(t, "primary_auth") + startFunction(t, "same_database")
	for name, tc := range map[string]struct {
		psql string
		data bool
		want bool
	}{
		"the same":                          {"echo '7723852938881523740|1|0/3000018|'", true, true},
		"another one":                       {"echo '7723852964524408860|1|0/3000018|'", true, false},
		"it does not answer":                {"exit 2", true, false},
		"an answer without a word":          {"exit 0", true, false},
		"no database here":                  {"echo '7723852964524408860|1|0/3000018|'", false, true},
		"no database here, no answer":       {"exit 2", false, false},
		"no database here, nothing is said": {"exit 0", false, false},
	} {
		bin, dir := t.TempDir(), t.TempDir()
		if tc.data {
			writeFiles(t, dir, "global/pg_control", "x")
		}
		for file, body := range map[string]string{
			"psql":           "printf '%s\\n' \"$@\" > " + bin + "/argv\n" + tc.psql,
			"pg_controldata": "echo 'pg_control version number:            1300'\necho 'Database system identifier:           7723852938881523740'",
		} {
			if err := os.WriteFile(bin+"/"+file, []byte("#!/bin/sh\n"+body+"\n"), 0o755); err != nil {
				t.Fatal(err)
			}
		}
		cmd := exec.Command("bash", "-c", "set -euo pipefail\nas_postgres() { \"$@\"; }\n"+fn+"\nif same_database \"$1\" \"$2\"; then echo same; fi", "bash", "postgres://app_abc:s3cr%40t@leader.pg-x.discoverd:5432/db_x?sslmode=require", dir)
		cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "PG_BIN=" + bin}
		out, err := cmd.CombinedOutput()
		if err != nil || (strings.TrimSpace(string(out)) == "same") != tc.want {
			t.Errorf("%s: %v %s", name, err, out)
		}
		if argv := string(mustRead(t, bin+"/argv")); strings.Contains(argv, "s3cr") || !strings.Contains(argv, "sslmode=require&replication=true\n") {
			t.Errorf("%s: argv %s", name, argv)
		}
	}
}

// killAt kills the start before the step KILL_AT of those that come after a whole copy.
const killAt = `ended="${0%/*}/ended"
if [ -n "$KILL_AT" ] && [ -e "$ended" ]; then
  n=$(($(cat "$ended") + 1)); echo $n > "$ended"
  [ $n -ne "$KILL_AT" ] || { kill -9 $PPID; exit 1; }
fi
`

// seedStart runs the part of start.sh that fills the data directory, with dir for /data. The
// primary has the database 77. breaks is more of the script of pg_basebackup, which has written
// PG_VERSION by then. It writes global/pg_control late, and backup_manifest last.
func seedStart(t *testing.T, dir, role, reseed, breaks string) (string, error) {
	t.Helper()
	src := string(mustRead(t, "start.sh"))
	from, to := strings.Index(src, "primary_auth() {"), strings.Index(src, "\nconf=/data/postgresql.conf\n")
	if from < 0 || to < from {
		t.Fatal("start.sh has another form")
	}
	part := strings.ReplaceAll(strings.ReplaceAll(src[from:to], "install -d -o postgres -g postgres -m 0700 /data\n", ""), "/data", dir)
	bin := t.TempDir()
	for file, body := range map[string]string{
		"psql":           `[ -z "$PRIMARY_AWAY" ] || { echo "could not connect" >&2; exit 2; }; echo '77|1|0/3000018|'`,
		"pg_controldata": `[ -s "$2/global/pg_control" ] && echo "Database system identifier:           $(cat "$2/global/pg_control")" || exit 1`,
		"initdb":         "echo initdb",
		"pg_basebackup": `while [ "$1" != -D ]; do shift; done
[ -z "$PRIMARY_AWAY" ] || { echo "could not connect" >&2; exit 1; }
[ -z "$(ls -A "$2" 2>/dev/null)" ] || { echo "directory $2 exists but is not empty" >&2; exit 1; }
mkdir -p "$2/global" "$2/base"; echo 16 > "$2/PG_VERSION"; echo new > "$2/base/1"; echo yes > "$2/.flynn-bootstrapped"
` + breaks + `
echo 77 > "$2/global/pg_control"; echo > "$2/standby.signal"; echo {} > "$2/backup_manifest"; echo 0 > "${0%/*}/ended"`,
		"find": `[ -z "$FIND_DIES" ] || { /bin/rm -rf "$1/.flynn-copy/base"; kill -9 $PPID; exit 1; }; exec /usr/bin/find "$@"`,
		"mv":   killAt + `exec /bin/mv "$@"`,
		"rm":   killAt + `exec /bin/rm "$@"`,
	} {
		if err := os.WriteFile(bin+"/"+file, []byte("#!/bin/sh\n"+body+"\n"), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	cmd := exec.Command("bash", "-c", "set -euo pipefail\nas_postgres() { \"$@\"; }\nchown() { :; }\nsleep() { echo waits; exit 9; }\n"+part)
	cmd.Env = []string{"PATH=" + bin + ":" + os.Getenv("PATH"), "PG_BIN=" + bin, "PRIMARY_AWAY=" + os.Getenv("PRIMARY_AWAY"), "KILL_AT=" + os.Getenv("KILL_AT"), "FIND_DIES=" + os.Getenv("FIND_DIES"), "FLYNN_POSTGRES_ROLE=" + role, "FLYNN_POSTGRES_RESEED=" + reseed, "FLYNN_POSTGRES_PRIMARY_URL=postgres://app@leader.pg-x.discoverd:5432/db_x"}
	out, err := cmd.CombinedOutput()
	return string(out), err
}

// A job can be killed at any point of the copy. The next one has to see that there is only a
// part of a database (NEW-213).
func TestStartScriptCopiesAgainAfterACopyThatDidNotEnd(t *testing.T) {
	whole := []string{"PG_VERSION", "16", "global/pg_control", "77", "base/1", "old", "base/2", "old"}
	const killed = "kill -9 $PPID; exit 1"
	for name, tc := range map[string]struct {
		has            []string
		role, reseed   string
		breaks         []string // of each start before the last one, which works
		base1          string
		fails, waiting bool
	}{
		"a new follower":                     {role: "follower", base1: "new"},
		"it was killed in its first copy":    {role: "follower", breaks: []string{killed, killed}, base1: "new"},
		"it was killed before the sync":      {role: "follower", breaks: []string{`echo 77 > "$2/global/pg_control"; ` + killed}, base1: "new"},
		"a restart":                          {has: whole, role: "follower", base1: "old"},
		"a new copy":                         {has: whole, role: "follower", reseed: "r1", base1: "new"},
		"the new copy was made":              {has: append([]string{".flynn-reseed", "r1"}, whole...), role: "follower", reseed: "r1", base1: "old"},
		"it was killed in the new copy":      {has: whole, role: "follower", reseed: "r1", breaks: []string{killed, killed}, base1: "new"},
		"an older start.sh was killed":       {has: []string{"PG_VERSION", "16", "base/1", "half", "base/2", "half"}, role: "follower", reseed: "r1", base1: "new"},
		"an older one, in its first copy":    {has: []string{"PG_VERSION", "16", "base/1", "half", "base/2", "half"}, role: "follower", base1: "new"},
		"the primary has another database":   {has: []string{"PG_VERSION", "16", "global/pg_control", "78", "base/1", "old"}, role: "follower", reseed: "r1", base1: "old", fails: true, waiting: true},
		"a primary without its control file": {has: []string{"PG_VERSION", "16", "base/1", "old"}, role: "primary", base1: "old"},
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			writeFiles(t, dir, tc.has...)
			for i, breaks := range tc.breaks {
				if out, err := seedStart(t, dir, tc.role, tc.reseed, breaks); err == nil {
					t.Fatalf("start %d was not killed: %s", i, out)
				}
			}
			for range 2 { // The second one finds a whole copy.
				out, err := seedStart(t, dir, tc.role, tc.reseed, "")
				if (err != nil) != tc.fails || strings.Contains(out, "waits") != tc.waiting {
					t.Fatalf("%v: %s", err, out)
				}
				if b, _ := os.ReadFile(dir + "/base/1"); strings.TrimSpace(string(b)) != tc.base1 {
					t.Errorf("base/1 is %q, want %q: %s", b, tc.base1, out)
				}
				if tc.base1 != "new" {
					continue
				}
				for _, gone := range []string{"base/2", ".flynn-copy"} {
					if _, err := os.Stat(filepath.Join(dir, gone)); err == nil {
						t.Errorf("%s is still there", gone)
					}
				}
				for _, there := range []string{"PG_VERSION", "global/pg_control", ".flynn-bootstrapped", "standby.signal"} {
					if _, err := os.Stat(filepath.Join(dir, there)); err != nil {
						t.Error(err)
					}
				}
				if b, _ := os.ReadFile(dir + "/.flynn-reseed"); strings.TrimSpace(string(b)) != tc.reseed {
					t.Errorf("copied for %q, want %q", b, tc.reseed)
				}
			}
		})
	}
}

func writeFiles(t *testing.T, dir string, names ...string) {
	t.Helper()
	for i := 0; i < len(names); i += 2 {
		path := filepath.Join(dir, names[i])
		if err := errors.Join(os.MkdirAll(filepath.Dir(path), 0o755), os.WriteFile(path, []byte(names[i+1]+"\n"), 0o644)); err != nil {
			t.Fatal(err)
		}
	}
}

func fileIs(dir, name string) string {
	b, _ := os.ReadFile(filepath.Join(dir, name))
	return strings.TrimSpace(string(b))
}

// The primary is lost in the event that kills the job, so the copy is the only one. No start
// may delete it, and each one has to serve.
func TestStartScriptKeepsAWholeCopyWhileThePrimaryIsAway(t *testing.T) {
	for _, reseed := range []string{"", "r1"} {
		for step := 1; ; step++ {
			dir := t.TempDir()
			if reseed != "" {
				writeFiles(t, dir, "PG_VERSION", "16", "global/pg_control", "77", "base/1", "old", "base/2", "old")
			}
			t.Setenv("PRIMARY_AWAY", "")
			t.Setenv("KILL_AT", strconv.Itoa(step))
			first, err := seedStart(t, dir, "follower", reseed, "")
			t.Setenv("KILL_AT", "")
			if err == nil {
				if step < 5 {
					t.Errorf("only %d steps", step-1)
				}
				break
			}
			if step > 30 {
				t.Fatalf("no start ends: %s", first)
			}
			t.Setenv("PRIMARY_AWAY", "1")
			for _, role := range []string{"follower", "primary"} {
				out, err := seedStart(t, dir, role, reseed, "")
				if err != nil || fileIs(dir, "base/1") != "new" || fileIs(dir, "PG_VERSION") != "16" || fileIs(dir, "global/pg_control") != "77" || fileIs(dir, ".flynn-reseed") != reseed {
					t.Errorf("reseed %q, killed before step %d, as %s: %v: %s", reseed, step, role, err, out)
				}
				for _, side := range []string{".flynn-copy", ".flynn-copied"} {
					if _, err := os.Stat(filepath.Join(dir, side)); err == nil {
						t.Errorf("reseed %q, killed before step %d: %s is still there", reseed, step, side)
					}
				}
			}
		}
	}
}

// pg_basebackup can be killed after its last file, before start.sh has noted anything.
func TestStartScriptTakesACopyWithItsManifest(t *testing.T) {
	copied := []string{".flynn-copy/PG_VERSION", "16", ".flynn-copy/global/pg_control", "77", ".flynn-copy/base/1", "mine", ".flynn-copy/backup_manifest", "{}"}
	for _, reseed := range []string{"", "r1"} {
		for _, away := range []string{"", "1"} {
			dir := t.TempDir()
			writeFiles(t, dir, copied...)
			t.Setenv("PRIMARY_AWAY", away)
			for range 2 {
				if out, err := seedStart(t, dir, "follower", reseed, ""); err != nil || fileIs(dir, "base/1") != "mine" || fileIs(dir, ".flynn-reseed") != reseed {
					t.Errorf("reseed %q, away %q: %v, copied for %q: %s", reseed, away, err, fileIs(dir, ".flynn-reseed"), out)
				}
			}
		}
	}
	// A job that is killed while it deletes one leaves no manifest.
	dir := t.TempDir()
	writeFiles(t, dir, append([]string{"PG_VERSION", "16", "base/1", "half"}, copied...)...)
	t.Setenv("PRIMARY_AWAY", "")
	t.Setenv("FIND_DIES", "1")
	if out, err := seedStart(t, dir, "follower", "", ""); err == nil {
		t.Fatalf("it was not killed: %s", out)
	}
	t.Setenv("FIND_DIES", "")
	if out, err := seedStart(t, dir, "follower", "", ""); err != nil || fileIs(dir, "base/1") != "new" {
		t.Errorf("%v, base/1 %q: %s", err, fileIs(dir, "base/1"), out)
	}
}

// Where the last start got to is not known. The primary has to answer, with the same database,
// before anything is deleted.
func TestStartScriptAsksThePrimaryBeforeItDeletesACopy(t *testing.T) {
	for name, tc := range map[string]struct {
		dir, id string
		away    bool
		base1   string // in dir afterwards
	}{
		"in the side directory, and the primary is away":           {".flynn-copy", "77", true, "mine"},
		"in the side directory, and the primary has another one":   {".flynn-copy", "78", false, "mine"},
		"in place without PG_VERSION, and the primary is away":     {".", "77", true, "mine"},
		"in place without PG_VERSION, the primary has another one": {".", "78", false, "mine"},
		"no database yet, and the primary is away":                 {".flynn-copy", "", true, "mine"},
		"no database yet":       {".flynn-copy", "", false, ""},
		"in the side directory": {".flynn-copy", "77", false, ""},
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			writeFiles(t, filepath.Join(dir, tc.dir), "base/1", "mine")
			if tc.id != "" {
				writeFiles(t, filepath.Join(dir, tc.dir), "global/pg_control", tc.id)
			}
			if tc.away {
				t.Setenv("PRIMARY_AWAY", "1")
			}
			out, err := seedStart(t, dir, "follower", "", "")
			if got := fileIs(filepath.Join(dir, tc.dir), "base/1"); tc.base1 != "" && (got != tc.base1 || err == nil || !strings.Contains(out, "waits")) {
				t.Errorf("%q %v: %s", got, err, out)
			}
			if tc.base1 == "" && (err != nil || fileIs(dir, "base/1") != "new") {
				t.Errorf("%v: %s", err, out)
			}
		})
	}
}

// The primary was a follower that was killed at the end of its copy. Each new follower copied
// its side directory too, and then could not start.
func TestStartScriptLeavesNoSideDirectory(t *testing.T) {
	dir := t.TempDir()
	for i := range 2 {
		if out, err := seedStart(t, dir, "follower", "", `mkdir "$2/.flynn-copy" "$2/.flynn-copied"; echo x > "$2/.flynn-copied/PG_VERSION"`); err != nil {
			t.Fatalf("start %d: %v: %s", i, err, out)
		}
	}
	for _, role := range []string{"primary", "follower"} {
		writeFiles(t, dir, ".flynn-copy/base/1", "left", ".flynn-copied/PG_VERSION", "15")
		if out, err := seedStart(t, dir, role, "", ""); err != nil {
			t.Fatalf("%s: %v: %s", role, err, out)
		}
		for _, side := range []string{".flynn-copy", ".flynn-copied"} {
			if _, err := os.Stat(filepath.Join(dir, side)); err == nil {
				t.Errorf("%s: %s stays", role, side)
			}
		}
		if fileIs(dir, "base/1") != "new" || fileIs(dir, "PG_VERSION") != "16" {
			t.Errorf("%s: %q %q", role, fileIs(dir, "base/1"), fileIs(dir, "PG_VERSION"))
		}
	}
}
