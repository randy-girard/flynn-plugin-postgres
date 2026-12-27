package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/randy-girard/flynn-plugin-postgres"
)

const appCopyURL = "postgres://app:secret@leader.postgresql-a-1.discoverd:5432/maindb"

// fakePG answers the commands of an export or an import. databases is what
// psql lists, and full has the ones with something in them.
type fakePG struct {
	t         *testing.T
	databases []string
	full      map[string]bool
	fail      func(args string) error
	ran       []string
	restored  map[string]string
}

func withFakePG(t *testing.T, databases ...string) *fakePG {
	f := &fakePG{t: t, databases: databases, full: map[string]bool{}, restored: map[string]string{}}
	was, wasStmts, wasSpace, wasWait := runPG, runPGStatements, instanceDiskSpace, connectRetryWait
	t.Cleanup(func() {
		runPG, runPGStatements, instanceDiskSpace, connectRetryWait = was, wasStmts, wasSpace, wasWait
	})
	connectRetryWait = time.Millisecond
	runPG = f.run
	runPGStatements = func(ctx context.Context, cmd postgres.PGCommand) (string, error) { return "", nil }
	instanceDiskSpace = func(context.Context, string) (postgres.DiskSpace, error) {
		t.Error("an app job cannot reach the port that reports the disk space")
		return postgres.DiskSpace{}, errors.New("timeout")
	}
	return f
}

func (f *fakePG) run(_ context.Context, cmd postgres.PGCommand, stdin io.Reader, stdout io.Writer) error {
	args := strings.Join(cmd.Args, " ")
	f.ran = append(f.ran, args)
	if strings.Contains(args, ":secret@") {
		f.t.Errorf("the password is in the arguments: %s", args)
	}
	if f.fail != nil {
		if err := f.fail(args); err != nil {
			return err
		}
	}
	database := func() string {
		for _, a := range cmd.Args {
			if _, rest, ok := strings.Cut(a, "discoverd:5432/"); ok {
				if cmd.Password != "secret" {
					f.t.Errorf("not the login of the app: %s", args)
				}
				return rest
			}
		}
		return ""
	}
	if db := database(); db != "" && !slices.Contains(f.databases, db) {
		return fmt.Errorf("psql: exit status 2: database %q does not exist", db)
	}
	if _, sql, ok := strings.Cut(args, "CREATE DATABASE "); ok {
		name, quoted := strings.CutPrefix(sql, `"`)
		if name = strings.TrimSuffix(name, `"`); !quoted {
			name = strings.ToLower(name)
		}
		if slices.Contains(f.databases, name) {
			return errors.New("psql: exit status 1: ERROR:  database already exists")
		}
		f.databases = append(f.databases, name)
	}
	switch {
	case cmd.Args[0] == "pg_dump":
		_, err := io.WriteString(stdout, "dump of "+database())
		return err
	case cmd.Args[0] == "pg_restore" && slices.Contains(cmd.Args, "--dbname"):
		b, err := io.ReadAll(stdin)
		f.restored[database()] = string(b)
		return err
	case cmd.Args[0] == "pg_restore" && slices.Contains(cmd.Args, "-f"):
		return os.WriteFile(cmd.Args[slices.Index(cmd.Args, "-f")+1], nil, 0600)
	case strings.Contains(args, appDatabasesSQL):
		_, err := io.WriteString(stdout, strings.Join(f.databases, "\x00")+"\x00")
		return err
	case strings.Contains(args, databaseContentSQL):
		if f.full[database()] {
			_, err := io.WriteString(stdout, "public.orders\x00")
			return err
		}
	}
	return nil
}

func exportFrom(t *testing.T, databases ...string) []byte {
	t.Helper()
	withFakePG(t, databases...)
	var out bytes.Buffer
	if err := runAppCopy(context.Background(), "export", appCopyURL, nil, &out); err != nil {
		t.Fatal(err)
	}
	return out.Bytes()
}

// EDGE-82: apps:export could not include a postgres resource. Every database in
// it goes along, with the login that the app has.
func TestExportAndImportOfAResource(t *testing.T) {
	raw := exportFrom(t, "analytics", "maindb")
	f := withFakePG(t, "newdb", "other")
	url := strings.ReplaceAll(appCopyURL, "maindb", "newdb")
	if err := runAppCopy(context.Background(), "import", url, bytes.NewReader(raw), io.Discard); err != nil {
		t.Fatal(err)
	}
	if len(f.restored) != 2 || f.restored["newdb"] != "dump of maindb" || f.restored["analytics"] != "dump of analytics" {
		t.Errorf("restored %v", f.restored)
	}
	for _, args := range f.ran {
		if strings.HasPrefix(args, "pg_restore") && strings.Contains(args, "--dbname") && (!strings.Contains(args, "--no-owner --no-privileges") || !strings.Contains(args, " -L ") || strings.Contains(args, "--single-transaction")) {
			t.Errorf("%s", args)
		}
	}
}

func TestImportNeedsAnEmptyResource(t *testing.T) {
	raw := exportFrom(t, "analytics", "maindb")
	for _, tc := range []struct {
		databases []string
		full      string
	}{
		{[]string{"maindb"}, "maindb"},
		{[]string{"maindb", "analytics"}, "analytics"},
	} {
		f := withFakePG(t, tc.databases...)
		f.full[tc.full] = true
		err := runAppCopy(context.Background(), "import", appCopyURL, bytes.NewReader(raw), io.Discard)
		if err == nil || !strings.Contains(err.Error(), tc.full) || !strings.Contains(err.Error(), "public.orders") || len(f.restored) != 0 {
			t.Errorf("%s has a table: %v, restored %v", tc.full, err, f.restored)
		}
		if slices.ContainsFunc(f.ran, func(a string) bool { return strings.Contains(a, "CREATE DATABASE") }) {
			t.Errorf("%s has a table, and a database was made: %v", tc.full, f.ran)
		}
	}
}

// A server that refuses something during an import fails it, and nothing is loaded
// into the database that it was about.
func TestImportFailsWithTheServer(t *testing.T) {
	raw := exportFrom(t, "analytics", "maindb")
	for _, tc := range []struct {
		refuses  string
		restored int
	}{
		{appDatabasesSQL, 0},
		{databaseContentSQL, 0},
		{`CREATE DATABASE "analytics"`, 1},
		{"REVOKE CONNECT", 0},
		{"pg_restore --create -l", 0},
		{postgres.DatabaseOptionsSQL, 0},
	} {
		f := withFakePG(t, "maindb")
		f.fail = func(args string) error {
			if strings.Contains(args, tc.refuses) {
				return errors.New("exit status 1: ERROR:  out of luck")
			}
			return nil
		}
		err := runAppCopy(context.Background(), "import", appCopyURL, bytes.NewReader(raw), io.Discard)
		if err == nil || !strings.Contains(err.Error(), "out of luck") || len(f.restored) != tc.restored {
			t.Errorf("%s fails: error %v, restored %v", tc.refuses, err, f.restored)
		}
	}
}

// Postgres makes "Orders" and orders two databases, and CREATE DATABASE Orders the
// second one.
func TestImportKeepsTheCaseOfAName(t *testing.T) {
	raw := exportFrom(t, "maindb", "Orders", "orders")
	f := withFakePG(t, "maindb")
	if err := runAppCopy(context.Background(), "import", appCopyURL, bytes.NewReader(raw), io.Discard); err != nil {
		t.Fatal(err)
	}
	if f.restored["Orders"] != "dump of Orders" || f.restored["orders"] != "dump of orders" {
		t.Errorf("restored %v", f.restored)
	}
}

// The first connection to a new instance fails for a while: its name does not
// resolve, then the server starts, then its login does not exist yet.
func TestImportWaitsForTheInstance(t *testing.T) {
	raw := exportFrom(t, "maindb")
	f := withFakePG(t, "maindb")
	refusals := []string{"could not translate host name", "the database system is starting up", `role "app" does not exist`, "password authentication failed"}
	f.fail = func(string) error {
		if len(refusals) == 0 {
			return nil
		}
		err := errors.New("psql: exit status 2: " + refusals[0])
		refusals = refusals[1:]
		return err
	}
	if err := runAppCopy(context.Background(), "import", appCopyURL, bytes.NewReader(raw), io.Discard); err != nil || len(refusals) != 0 {
		t.Errorf("%v, %d refusals left", err, len(refusals))
	}

	f = withFakePG(t, "maindb")
	was := importWait
	importWait = 20 * time.Millisecond
	t.Cleanup(func() { importWait = was })
	f.fail = func(string) error { return errors.New("psql: exit status 2: connection refused") }
	err := runAppCopy(context.Background(), "import", appCopyURL, bytes.NewReader(raw), io.Discard)
	if err == nil || !strings.Contains(err.Error(), "connection refused") || len(f.restored) != 0 {
		t.Errorf("an instance that never starts: %v", err)
	}
}

// The login is refused by the server: a follower's ro_ login without access to
// a database, or a table of another role.
func TestExportFailsForWhatTheLoginCannotRead(t *testing.T) {
	for _, sql := range []string{leftOutSQL, notExportedSQL, appDatabasesSQL} {
		f := withFakePG(t, "maindb")
		f.fail = func(args string) error {
			if strings.Contains(args, sql) {
				return errors.New("exit status 1: ERROR:  out of luck")
			}
			return nil
		}
		if err := runAppCopy(context.Background(), "export", appCopyURL, nil, io.Discard); err == nil || !strings.Contains(err.Error(), "out of luck") {
			t.Errorf("%s fails: %v", sql, err)
		}
	}
	// The app took the last connection between the queries and pg_dump.
	busy := withFakePG(t, "maindb")
	refused := 0
	busy.fail = func(args string) error {
		if strings.HasPrefix(args, "pg_dump") && refused < 3 {
			refused++
			return errors.New(`pg_dump: exit status 1: pg_dump: error: connection to server failed: FATAL:  too many connections for role "app"`)
		}
		return nil
	}
	var copied bytes.Buffer
	if err := runAppCopy(context.Background(), "export", appCopyURL, nil, &copied); err != nil || refused != 3 || !strings.Contains(copied.String(), "dump of maindb") {
		t.Errorf("refused %d times, %v", refused, err)
	}
	// What a try wrote before it was refused is not a part of the answer.
	for _, tc := range []struct{ of, half string }{{appDatabasesSQL, "maindb\x00an"}, {"pg_dump", "half a dump"}} {
		half := withFakePG(t, "maindb")
		run, tries := runPG, 0
		runPG = func(ctx context.Context, cmd postgres.PGCommand, stdin io.Reader, stdout io.Writer) error {
			if strings.Contains(strings.Join(cmd.Args, " "), tc.of) {
				if tries++; tries == 1 {
					io.WriteString(stdout, tc.half)
					return errors.New(`exit status 1: FATAL:  too many connections for role "app"`)
				}
			}
			return run(ctx, cmd, stdin, stdout)
		}
		err := runAppCopy(context.Background(), "export", appCopyURL, nil, io.Discard)
		if tc.of == "pg_dump" && (err == nil || !strings.Contains(err.Error(), "too many connections") || tries != 1) {
			t.Errorf("a dump that was written in part: %d tries, %v", tries, err)
		} else if tc.of != "pg_dump" && (err != nil || tries < 2) {
			t.Errorf("a list that was written in part: %d tries, %v, ran %q", tries, err, half.ran)
		}
	}

	f := withFakePG(t, "maindb", "secrets")
	f.fail = func(args string) error {
		if strings.HasPrefix(args, "pg_dump") && strings.Contains(args, "/secrets") {
			return errors.New(`pg_dump: exit status 1: permission denied for database "secrets"`)
		}
		return nil
	}
	var out bytes.Buffer
	err := runAppCopy(context.Background(), "export", appCopyURL, nil, &out)
	if err == nil || !strings.Contains(err.Error(), "secrets: ") {
		t.Errorf("error %v", err)
	}
	f = withFakePG(t, "maindb")
	if err := runAppCopy(context.Background(), "import", appCopyURL, &out, io.Discard); err == nil {
		t.Error("the part that was written can be imported")
	}
}

func TestAppCopyWithoutAURL(t *testing.T) {
	withFakePG(t)
	for _, verb := range []string{"export", "import"} {
		if err := runAppCopy(context.Background(), verb, "", strings.NewReader(""), io.Discard); err == nil || !strings.Contains(err.Error(), "DATABASE_URL") {
			t.Errorf("%s: %v", verb, err)
		}
	}
}

// apps:export finds the two actions in the manifest. The job has the login of the
// app, and room for a dump on disk: its /tmp is memory.
func TestManifestExportAndImport(t *testing.T) {
	raw, err := os.ReadFile("../../flynn-plugin.json")
	if err != nil {
		t.Fatal(err)
	}
	var m struct {
		CLI struct {
			Doc     string
			Actions []struct {
				Name, Scope string
				Args        []string
				Env         map[string]string
				StdoutFile  string `json:"stdout_file"`
				StdinFile   string `json:"stdin_file"`
				Data        bool
			}
		}
	}
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Fatal(err)
	}
	found := 0
	for _, a := range m.CLI.Actions {
		if a.Name != "export" && a.Name != "import" {
			continue
		}
		found++
		if strings.Join(a.Args, " ") != "/bin/flynn-postgres-api task "+a.Name+" ${resource}" || a.Env["DATABASE_URL"] != "${app.DATABASE_URL}" || a.Scope != "app" {
			t.Errorf("%+v", a)
		}
		if a.Name == "export" && a.StdoutFile == "" || a.Name == "import" && (a.StdinFile == "" || !a.Data || a.Env["TMPDIR"] != "/data") {
			t.Errorf("%+v", a)
		}
		if strings.Contains(m.CLI.Doc, "pg:"+a.Name) {
			t.Errorf("%s is in the usage", a.Name)
		}
	}
	if found != 2 {
		t.Errorf("%d of the 2 actions", found)
	}
}

func TestSettingNameHasNoValue(t *testing.T) {
	for sql, want := range map[string]string{
		`ALTER DATABASE "db" SET "app.jwt_secret" TO 'x TO y'`:             `the setting "app.jwt_secret"`,
		`ALTER ROLE CURRENT_USER IN DATABASE "db" SET work_mem TO '1 IS '`: "the setting work_mem",
		`ALTER DATABASE "db" CONNECTION LIMIT 7`:                           "the option CONNECTION LIMIT",
		`ALTER DATABASE "db" IS_TEMPLATE true`:                             "the option IS_TEMPLATE",
		`COMMENT ON DATABASE "db" IS 'secret'`:                             "the comment",
		`ALTER DATABASE secret`:                                            "a setting",
	} {
		if got := settingName(sql); got != want {
			t.Errorf("%s: %s", sql, got)
		}
	}
}
