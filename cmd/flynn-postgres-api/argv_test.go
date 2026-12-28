package main

import (
	"bytes"
	"context"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/randy-girard/flynn-plugin-postgres"
)

const argvTestPassword = "s3cret-argv-pw"

// fakePGTools puts psql, pg_dump and pg_restore shims first on PATH. Each shim
// records its argv (one per line) and the PGPASSWORD it saw, then prints "ok".
func fakePGTools(t *testing.T) (argvFile, envFile string) {
	t.Helper()
	dir := t.TempDir()
	argvFile = filepath.Join(dir, "argv")
	envFile = filepath.Join(dir, "env")
	script := "#!/bin/sh\n" +
		"for a in \"$0\" \"$@\"; do printf '%s\\n' \"$a\"; done > '" + argvFile + "'\n" +
		"printf '%s' \"$PGPASSWORD\" > '" + envFile + "'\n" +
		"cat >/dev/null\n" +
		"echo ok\n"
	for _, name := range []string{"psql", "pg_dump", "pg_restore"} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(script), 0700); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv("PGPASSWORD", "")
	return argvFile, envFile
}

func readArgv(t *testing.T, argvFile, envFile string) ([]string, string) {
	t.Helper()
	raw, err := os.ReadFile(argvFile)
	if err != nil {
		t.Fatalf("tool not run: %v", err)
	}
	env, _ := os.ReadFile(envFile)
	return strings.Split(strings.TrimRight(string(raw), "\n"), "\n"), string(env)
}

func checkOffArgv(t *testing.T, argv []string, env, wantDB string) {
	t.Helper()
	line := strings.Join(argv, " ")
	if strings.Contains(line, argvTestPassword) {
		t.Errorf("password on argv: %s", strings.ReplaceAll(line, argvTestPassword, "<PASSWORD>"))
	}
	if env != argvTestPassword {
		t.Errorf("PGPASSWORD not set from the URL (len %d)", len(env))
	}
	if !strings.Contains(line, "postgres://flynn@pg-a.discoverd:5432/"+wantDB+"?") {
		t.Errorf("URL user, host or database lost: %s", strings.ReplaceAll(line, argvTestPassword, "<PASSWORD>"))
	}
	if !strings.Contains(line, "sslmode=verify-full") {
		t.Errorf("TLS query lost: %s", line)
	}
}

func argvURL(db string) string {
	return "postgres://flynn:" + argvTestPassword + "@pg-a.discoverd:5432/" + db + "?sslmode=verify-full&sslrootcert=%2Ftmp%2Fca.pem"
}

func TestRunSQLKeepsPasswordOffArgv(t *testing.T) {
	argvFile, envFile := fakePGTools(t)
	// The catalog database "postgres" is a legal target for maintenance SQL.
	for _, db := range []string{"postgres", "appdb"} {
		out, err := runSQL(argvURL(db), "SELECT 1")
		if err != nil {
			t.Fatalf("%s: %v", db, err)
		}
		if strings.TrimSpace(out) != "ok" {
			t.Errorf("%s: stdout %q", db, out)
		}
		argv, env := readArgv(t, argvFile, envFile)
		checkOffArgv(t, argv, env, db)
		if argv[len(argv)-1] != "SELECT 1" {
			t.Errorf("%s: query not last: %v", db, argv)
		}
	}
}

func TestRunDumpKeepsPasswordOffArgv(t *testing.T) {
	argvFile, envFile := fakePGTools(t)
	var buf bytes.Buffer
	if err := runDump(context.Background(), argvURL("appdb"), &buf); err != nil {
		t.Fatal(err)
	}
	argv, env := readArgv(t, argvFile, envFile)
	checkOffArgv(t, argv, env, "appdb")
	if filepath.Base(argv[0]) != "pg_dump" {
		t.Errorf("tool %s", argv[0])
	}
	if strings.TrimSpace(buf.String()) != "ok" {
		t.Errorf("dump body %q", buf.String())
	}
}

func TestRunRestoreKeepsPasswordOffArgv(t *testing.T) {
	argvFile, envFile := fakePGTools(t)
	// Only pg_restore writes the files that the test reads.
	tools := strings.SplitN(os.Getenv("PATH"), string(os.PathListSeparator), 2)[0]
	if err := os.WriteFile(filepath.Join(tools, "psql"), []byte("#!/bin/sh\n"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := runRestore(context.Background(), argvURL("appdb"), strings.NewReader("DUMP")); err != nil {
		t.Fatal(err)
	}
	argv, env := readArgv(t, argvFile, envFile)
	checkOffArgv(t, argv, env, "appdb")
	if filepath.Base(argv[0]) != "pg_restore" {
		t.Errorf("tool %s", argv[0])
	}
}

func TestRunSQLRedactsPasswordInErrors(t *testing.T) {
	dir := t.TempDir()
	script := "#!/bin/sh\necho \"connection to $1 failed: $PGPASSWORD\" >&2\nexit 2\n"
	if err := os.WriteFile(filepath.Join(dir, "psql"), []byte(script), 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	_, err := runSQL(argvURL("appdb"), "SELECT 1")
	if err == nil {
		t.Fatal("want error")
	}
	if strings.Contains(err.Error(), argvTestPassword) {
		t.Error("password in error text")
	}
	if !strings.Contains(err.Error(), "failed") {
		t.Errorf("error lost psql output: %v", err)
	}
}

// The statements of the plugin must not hang while writes wait for a follower (DATA-151). A dump
// that is restored is the data of a user.
func TestOnlyStatementsOfThePluginWaitForNoFollower(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "psql"), []byte("#!/bin/sh\nprintf '%s' \"$PGOPTIONS\"\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv("PGOPTIONS", "-c a.b=c")
	got, err := runSQL(argvURL("appdb"), "SELECT 1")
	if err != nil || !strings.HasPrefix(got, "-c a.b=c -c synchronous_commit=local -c statement_timeout=") {
		t.Errorf("%q, %v", got, err)
	}
	cmd, err := postgres.PsqlStatement(argvURL("appdb"), "appdb", "-c", "SELECT 1")
	if err != nil {
		t.Fatal(err)
	}
	var out strings.Builder
	if _, err := execPG(context.Background(), cmd, nil, &out); err != nil || out.String() != "-c a.b=c" {
		t.Errorf("a restore has %q, %v", out.String(), err)
	}
}

// EDGE-82: a client that read the dump slowly had more than waitDelay to go when
// pg_dump had ended, and the export of a whole database failed at its last bytes.
func TestPgDumpWaitsForItsReader(t *testing.T) {
	dir := t.TempDir()
	tool := "#!/bin/sh\nexec head -c 200000 /dev/zero\n"
	for _, name := range []string{"pg_dump", "psql"} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(tool), 0700); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	was := waitDelay
	waitDelay = 10 * time.Millisecond
	t.Cleanup(func() { waitDelay = was })
	var w slowWriter
	if err := (execDump{}).DumpDatabase(context.Background(), argvURL("appdb"), "appdb", &w); err != nil || w.n != 200000 {
		t.Errorf("%d bytes, %v", w.n, err)
	}
	// Any other command ends in time.
	cmd := postgres.PGCommand{Args: []string{"psql"}}
	if _, err := execPG(context.Background(), cmd, nil, &w); err == nil {
		t.Error("psql has no limit")
	}
}

type slowWriter struct{ n int }

func (w *slowWriter) Write(p []byte) (int, error) {
	time.Sleep(100 * time.Millisecond)
	w.n += len(p)
	return len(p), nil
}

// fakeRestoreTools: pg_restore -l prints an instance dump TOC; a real restore
// records its argv, its -L list and its stdin; psql records its argv.
func fakeRestoreTools(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	toc := "4; 3079 16434 EXTENSION - pg_stat_statements \n" +
		"3479; 0 0 COMMENT - EXTENSION pg_stat_statements \n" +
		"2; 3079 16386 EXTENSION - uuid-ossp \n" +
		"3481; 0 0 COMMENT - EXTENSION \"uuid-ossp\" \n" +
		"220; 1259 16465 TABLE public r19 app\n" +
		"3472; 0 16465 TABLE DATA public r19 app\n" +
		"3473; 0 0 ACL public TABLE r19 app\n"
	if err := os.WriteFile(filepath.Join(dir, "toc"), []byte(toc), 0600); err != nil {
		t.Fatal(err)
	}
	extensions := "CREATE EXTENSION IF NOT EXISTS \"uuid-ossp\" WITH SCHEMA public;\nCREATE EXTENSION IF NOT EXISTS pg_stat_statements WITH SCHEMA public;\n"
	if err := os.WriteFile(filepath.Join(dir, "extensions"), []byte(extensions), 0600); err != nil {
		t.Fatal(err)
	}
	restore := "#!/bin/sh\n" +
		"if [ \"$1\" = -l ]; then cat '" + dir + "/toc'; exit 0; fi\n" +
		"case \"$*\" in *extensions.sql*) cp '" + dir + "/extensions' \"$5\"; exit 0;; *\" -f \"*) while [ \"$1\" != -f ]; do shift; done; : > \"$2\"; exit 0;; esac\n" +
		"printf '%s\\n' \"$@\" > '" + dir + "/restore.argv'\n" +
		"while [ $# -gt 0 ]; do if [ \"$1\" = -L ]; then cp \"$2\" '" + dir + "/restore.list'; fi; shift; done\n" +
		"cat > '" + dir + "/restore.stdin'\n"
	psql := "#!/bin/sh\nprintf '%s\\n' \"$@\" >> '" + dir + "/psql.argv'\n"
	for name, body := range map[string]string{"pg_restore": restore, "psql": psql} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0700); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	return dir
}

func checkRestoreSkipsExtensions(t *testing.T, dir string) {
	t.Helper()
	argv, err := os.ReadFile(filepath.Join(dir, "restore.argv"))
	if err != nil {
		t.Fatalf("pg_restore never ran a restore: %v", err)
	}
	if !strings.Contains(string(argv), "-L\n") || !strings.Contains(string(argv), "--exit-on-error\n") {
		t.Errorf("restore without a filtered list: %q", argv)
	}
	list, _ := os.ReadFile(filepath.Join(dir, "restore.list"))
	if strings.Contains(string(list), "EXTENSION") || !strings.Contains(string(list), "TABLE DATA public r19 app") {
		t.Errorf("list %q", list)
	}
	if in, _ := os.ReadFile(filepath.Join(dir, "restore.stdin")); string(in) != "PGDMP-archive" {
		t.Errorf("restore stdin %q", in)
	}
	psql, _ := os.ReadFile(filepath.Join(dir, "psql.argv"))
	for _, want := range []string{`CREATE EXTENSION IF NOT EXISTS "uuid-ossp" WITH SCHEMA public`, `CREATE EXTENSION IF NOT EXISTS pg_stat_statements WITH SCHEMA public`} {
		if !strings.Contains(string(psql), want) {
			t.Errorf("psql never ran %s: %q", want, psql)
		}
	}
}

func TestRunRestoreSkipsInstanceExtensions(t *testing.T) {
	dir := fakeRestoreTools(t)
	if err := runRestore(context.Background(), argvURL("appdb"), strings.NewReader("PGDMP-archive")); err != nil {
		t.Fatal(err)
	}
	checkRestoreSkipsExtensions(t, dir)
}

func TestRestoreDatabaseSkipsInstanceExtensions(t *testing.T) {
	dir := fakeRestoreTools(t)
	if err := (execDump{}).RestoreDatabase(context.Background(), argvURL("appdb"), "shop", strings.NewReader("PGDMP-archive")); err != nil {
		t.Fatal(err)
	}
	checkRestoreSkipsExtensions(t, dir)
}

// DATA-20: the grants run after the restore, one by one, so one to a role
// that is gone does not take the others or the data with it.
func TestRestoreReappliesGrants(t *testing.T) {
	origPG, origStatements := runPG, runPGStatements
	t.Cleanup(func() { runPG, runPGStatements = origPG, origStatements })
	logged := logRestore(t)
	var steps []string
	acl := "3473; 0 0 ACL public TABLE r19 app\n"
	script := "SET search_path = '';\n--\n-- Name: TABLE r19; Type: ACL\n--\nGRANT SELECT ON TABLE public.r19 TO ro_old;\nGRANT SELECT ON TABLE public.r19 TO alice;\n"
	runPG = func(_ context.Context, cmd postgres.PGCommand, _ io.Reader, out io.Writer) error {
		args := strings.Join(cmd.Args, " ")
		switch {
		case strings.HasPrefix(args, "pg_restore -l "):
			_, err := io.WriteString(out, "220; 1259 16465 TABLE public r19 app\n"+acl)
			return err
		case cmd.Args[0] == "pg_restore" && strings.Contains(args, " -f "):
			for i, a := range cmd.Args {
				if a == "-L" {
					if b, err := os.ReadFile(cmd.Args[i+1]); err != nil || string(b) != acl {
						t.Errorf("privileges list %q %v", b, err)
					}
				}
				if a == "-f" {
					if err := os.WriteFile(cmd.Args[i+1], []byte(script), 0o600); err != nil {
						t.Error(err)
					}
				}
			}
			steps = append(steps, "script")
		case cmd.Args[0] == "pg_restore":
			steps = append(steps, "restore")
		}
		return nil
	}
	stderr := `ERROR:  role "ro_old" does not exist`
	runPGStatements = func(_ context.Context, cmd postgres.PGCommand) (string, error) {
		if args := strings.Join(cmd.Args, " "); strings.Contains(args, argvTestPassword) || strings.Contains(args, "ON_ERROR_STOP=1") {
			t.Errorf("argv %s", args)
		}
		for _, sql := range []string{"SET search_path = ''", "GRANT SELECT ON TABLE public.r19 TO ro_old", "GRANT SELECT ON TABLE public.r19 TO alice"} {
			if i := slices.Index(cmd.Args, sql); i < 1 || cmd.Args[i-1] != "-c" {
				t.Errorf("%q is not an argument of its own: %q", sql, cmd.Args)
			}
		}
		steps = append(steps, "grants")
		return stderr, nil
	}
	restore := func() error {
		steps = nil
		return (execDump{}).RestoreDatabase(context.Background(), argvURL("appdb"), "shop", strings.NewReader("PGDMP"))
	}
	if err := restore(); err != nil || strings.Join(steps, ",") != "restore,script,grants" {
		t.Fatalf("steps %v, err %v", steps, err)
	}
	if len(logged()) != 0 {
		t.Fatalf("logged %v", logged())
	}
	// Another error is reported, but the data is there and RunRestore must go on
	// with the next database.
	stderr = "ERROR:  permission denied for schema audit"
	if err := restore(); err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(logged(), "\n"); !strings.Contains(got, "not every privilege") || !strings.Contains(got, "schema audit") {
		t.Fatalf("logged %q", got)
	}
	acl = ""
	if err := restore(); err != nil || strings.Join(steps, ",") != "restore" {
		t.Fatalf("no grants in the dump: steps %v, err %v", steps, err)
	}
}

// The ACL text comes from an uploaded file. As a psql script it could run
// commands in the API, which has the cluster's keys.
func TestRestoreRunsNoShellCommandFromTheDump(t *testing.T) {
	dir := fakeRestoreTools(t)
	extensions := "CREATE EXTENSION IF NOT EXISTS \"uuid-ossp\" WITH SCHEMA public;\nCREATE EXTENSION IF NOT EXISTS pg_stat_statements WITH SCHEMA public;\n"
	if err := os.WriteFile(filepath.Join(dir, "extensions"), []byte(extensions), 0600); err != nil {
		t.Fatal(err)
	}
	restore := "#!/bin/sh\n" +
		"if [ \"$1\" = -l ]; then cat '" + dir + "/toc'; exit 0; fi\n" +
		"while [ $# -gt 0 ]; do if [ \"$1\" = -f ]; then printf '%s\\n' 'GRANT SELECT ON TABLE a TO b;' '\\! touch pwned' 'GRANT SELECT ON TABLE c TO d;' > \"$2\"; fi; shift; done\n"
	if err := os.WriteFile(filepath.Join(dir, "pg_restore"), []byte(restore), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "psql"), []byte("#!/bin/sh\nenv >> '"+dir+"/psql.env'\nprintf '%s\\n' \"$@\" >> '"+dir+"/psql.argv'\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("CONTROLLER_KEY", "cluster-key")
	if err := runRestore(context.Background(), argvURL("appdb"), strings.NewReader("PGDMP")); err != nil {
		t.Fatal(err)
	}
	argv, _ := os.ReadFile(filepath.Join(dir, "psql.argv"))
	if !strings.Contains(string(argv), "-c\nGRANT SELECT ON TABLE a TO b\n") {
		t.Fatalf("the grants did not run: %q", argv)
	}
	for _, line := range strings.Split(string(argv), "\n") {
		if strings.HasPrefix(line, `\`) || line == "-f" {
			t.Errorf("psql got %q", line)
		}
	}
	env, _ := os.ReadFile(filepath.Join(dir, "psql.env"))
	if strings.Contains(string(env), "cluster-key") || !strings.Contains(string(env), "PATH=") {
		t.Errorf("environment of psql: %q", env)
	}
}

// Followers made after the dump, and all of them in a database that the
// restore had to create, get their access from here.
func TestRestoreReappliesFollowerReaderGrants(t *testing.T) {
	orig := runPG
	t.Cleanup(func() { runPG = orig })
	const reader = "ro_0123456789abcdef"
	var got []string
	runPG = func(_ context.Context, cmd postgres.PGCommand, _ io.Reader, out io.Writer) error {
		args := strings.Join(cmd.Args, " ")
		if strings.Contains(args, followerReadersSQL) {
			_, err := io.WriteString(out, reader+"\n")
			return err
		}
		if strings.Contains(args, reader) {
			got = cmd.Args
		} else if cmd.Args[0] == "pg_restore" && len(got) > 0 {
			t.Error("granted before the restore")
		}
		return nil
	}
	if err := (execDump{}).RestoreDatabase(context.Background(), argvURL("appdb"), "shop", strings.NewReader("PGDMP")); err != nil {
		t.Fatal(err)
	}
	args := strings.Join(got, "\n")
	for _, want := range []string{"/shop", "GRANT CONNECT ON DATABASE shop TO " + reader, "GRANT SELECT ON ALL TABLES IN SCHEMA public TO " + reader} {
		if !strings.Contains(args, want) {
			t.Errorf("no %q in %q", want, args)
		}
	}
}
