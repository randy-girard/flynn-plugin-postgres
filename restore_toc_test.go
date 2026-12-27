package postgres

import (
	"slices"
	"strings"
	"testing"
)

// pg_restore -l of a dump of an instance database: start.sh creates these
// extensions as the OS postgres role, so the instance login cannot drop or
// comment on them.
const instanceDumpTOC = `;
; Archive created at 2026-11-19 23:00:00 UTC
;     dbname: appdb
;
4; 3079 16434 EXTENSION - pg_stat_statements 
3479; 0 0 COMMENT - EXTENSION pg_stat_statements 
3; 3079 16397 EXTENSION - pgcrypto 
3480; 0 0 COMMENT - EXTENSION pgcrypto 
2; 3079 16386 EXTENSION - uuid-ossp 
3481; 0 0 COMMENT - EXTENSION "uuid-ossp" 
220; 1259 16465 TABLE public r19 app
221; 1259 16470 TABLE public "EXTENSION - x" app
3472; 0 16465 TABLE DATA public r19 app
`

func TestRestoreTOCListSkipsExtensions(t *testing.T) {
	list := RestoreTOCList(instanceDumpTOC, nil)
	for _, line := range strings.Split(list, "\n") {
		if strings.Contains(line, "3079 ") || strings.Contains(line, "COMMENT - EXTENSION") {
			t.Errorf("extension entry kept: %q", line)
		}
	}
	for _, want := range []string{"220; 1259 16465 TABLE public r19 app", `221; 1259 16470 TABLE public "EXTENSION - x" app`, "3472; 0 16465 TABLE DATA public r19 app"} {
		if !strings.Contains(list, want+"\n") {
			t.Errorf("list lost %q:\n%s", want, list)
		}
	}
	if got := ExtensionsTOCList(instanceDumpTOC); strings.Count(got, "\n") != 3 || strings.Contains(got, "COMMENT") || strings.Contains(got, "TABLE") {
		t.Errorf("extensions %q", got)
	}
}

// EDGE-82: the extensions were created in public, and a column of a type of an
// extension in another schema failed the restore.
func TestDumpExtensionsKeepTheirSchema(t *testing.T) {
	toc := instanceDumpTOC + "6; 2615 16500 SCHEMA - extensions app\n7; 2615 16501 SCHEMA - Odd \"one app\n8; 2615 16502 SCHEMA - extensions2 app\n" +
		"3490; 0 0 COMMENT - SCHEMA extensions app\n222; 1259 16471 TABLE public SCHEMA - extensions app\n"
	script := "SET statement_timeout = 0;\n\n--\n-- Name: citext; Type: EXTENSION; Schema: -; Owner: -\n--\n\n" +
		"CREATE EXTENSION IF NOT EXISTS citext WITH SCHEMA extensions;\n" +
		"CREATE EXTENSION IF NOT EXISTS \"uuid-ossp\" WITH SCHEMA public;\n" +
		"CREATE EXTENSION IF NOT EXISTS hstore WITH SCHEMA \"Odd \"\"one\";\n" +
		"CREATE EXTENSION IF NOT EXISTS cube WITH SCHEMA extensions CASCADE;\nDROP TABLE t;\n"
	exts := DumpExtensions(toc, script)
	want := [][]string{
		{"citext", "CREATE SCHEMA IF NOT EXISTS extensions", "CREATE EXTENSION IF NOT EXISTS citext WITH SCHEMA extensions"},
		// public is not in the dump.
		{"uuid-ossp", `CREATE EXTENSION IF NOT EXISTS "uuid-ossp" WITH SCHEMA public`},
		{"hstore", `CREATE SCHEMA IF NOT EXISTS "Odd ""one"`, `CREATE EXTENSION IF NOT EXISTS hstore WITH SCHEMA "Odd ""one"`},
	}
	if len(exts) != len(want) {
		t.Fatalf("extensions %+v", exts)
	}
	for i, ext := range exts {
		if got := append([]string{ext.Name}, ext.SQL...); !slices.Equal(got, want[i]) {
			t.Errorf("got %q, want %q", got, want[i])
		}
	}
	list := RestoreTOCList(toc, exts)
	for line, kept := range map[string]bool{"SCHEMA - extensions app\n3": false, "SCHEMA - Odd": false, "SCHEMA - extensions2 app": true, "COMMENT - SCHEMA extensions": true, "TABLE public SCHEMA - extensions app": true, "6; 2615": false} {
		if strings.Contains(list, line) != kept {
			t.Errorf("%q in the list is not %v:\n%s", line, kept, list)
		}
	}
}

func TestReadDumpDatabase(t *testing.T) {
	toc := instanceDumpTOC + "3483; 1262 16384 DATABASE - db_src app\n3484; 0 0 DATABASE PROPERTIES - db_src app\n3485; 0 0 COMMENT - DATABASE db_src app\n3486; 0 0 ACL - DATABASE db_src app\n"
	if got := DatabaseTOCList(toc); strings.Count(got, "\n") != 3 || strings.Contains(got, "ACL") {
		t.Errorf("entries %q", got)
	}
	script := "SET statement_timeout = 0;\nCREATE DATABASE db_src WITH TEMPLATE = template0 ENCODING = 'UTF8' LOCALE_PROVIDER = libc LOCALE = 'C';\n\n" +
		"ALTER DATABASE db_src OWNER TO app;\n\n\\connect db_src\n\nSET statement_timeout = 0;\n" +
		"COMMENT ON DATABASE db_src IS 'a;\nb''s';\nALTER DATABASE db_src CONNECTION LIMIT = 7;\nALTER DATABASE db_src IS_TEMPLATE = true;\n" +
		"ALTER DATABASE db_src SET default_transaction_read_only TO 'on';\nALTER DATABASE db_src SET search_path TO 'app', 'public';\n" +
		"ALTER ROLE app IN DATABASE db_src SET work_mem TO '8MB';\nALTER ROLE \"An alyst\" IN DATABASE db_src SET work_mem TO '9MB';\nALTER ROLE \"An alyst\" IN DATABASE db_src SET jit TO 'off';\n" +
		"ALTER DATABASE db_src RENAME TO other;\nDROP DATABASE db_src;\n"
	d := ReadDumpDatabase(script, "")
	if d.Login != "app" || d.Options != "ENCODING = 'UTF8' LOCALE_PROVIDER = libc LOCALE = 'C'" || !slices.Equal(d.Users, []string{"An alyst"}) {
		t.Errorf("%+v", d)
	}
	before, after := d.Settings("New")
	if want := []string{"COMMENT ON DATABASE \"New\" IS 'a;\nb''s'", `ALTER DATABASE "New" CONNECTION LIMIT = 7`, `ALTER DATABASE "New" IS_TEMPLATE = true`,
		`ALTER DATABASE "New" SET search_path TO 'app', 'public'`, `ALTER ROLE CURRENT_USER IN DATABASE "New" SET work_mem TO '8MB'`}; !slices.Equal(before, want) {
		t.Errorf("before %q", before)
	}
	if want := []string{`ALTER DATABASE "New" SET default_transaction_read_only TO 'on'`}; !slices.Equal(after, want) {
		t.Errorf("after %q", after)
	}
	// The app gave the database to another role.
	if d := ReadDumpDatabase(script, "An alyst"); d.Login != "An alyst" || !slices.Equal(d.Users, []string{"app"}) {
		t.Errorf("%+v", d)
	}
}

func TestPgRestoreListCommandNeedsNoConnection(t *testing.T) {
	cmd := PgRestoreListCommand("/tmp/x/dump")
	if strings.Join(cmd.Args, " ") != "pg_restore -l /tmp/x/dump" || cmd.Password != "" {
		t.Fatalf("%#v", cmd)
	}
}

func TestPrivilegesTOCList(t *testing.T) {
	const acl = "3473; 0 0 ACL public TABLE a app\n" +
		"3474; 0 0 ACL public COLUMN a.id app\n" +
		"2070; 826 16490 DEFAULT ACL public DEFAULT PRIVILEGES FOR TABLES app\n"
	toc := instanceDumpTOC + "222; 1259 16471 TABLE public \"ACL x\" app\n" + acl
	if got := PrivilegesTOCList(toc); got != acl {
		t.Fatalf("list %q", got)
	}
	if got := PrivilegesTOCList(instanceDumpTOC); got != "" {
		t.Fatalf("a dump without grants gave %q", got)
	}
}

func TestPrivilegeErrors(t *testing.T) {
	missing := "psql:/tmp/x/privileges.sql:12: ERROR:  role \"ro_old\" does not exist\n"
	if err := PrivilegeErrors(missing + "NOTICE:  no privileges were granted\n" + missing); err != nil {
		t.Fatalf("grants to a role that is gone: %v", err)
	}
	err := PrivilegeErrors(missing + "psql:/tmp/x/privileges.sql:14: ERROR:  permission denied for schema audit\n")
	if err == nil || !strings.Contains(err.Error(), "permission denied for schema audit") || strings.Contains(err.Error(), "ro_old") {
		t.Fatalf("err %v", err)
	}
}

func TestRenameRole(t *testing.T) {
	for in, want := range map[string]string{
		"REVOKE ALL ON TABLE public.a FROM app_1":                                          `REVOKE ALL ON TABLE public.a FROM "app 2"`,
		"GRANT SELECT(app_1) ON TABLE app_1.app_1 TO app_1 WITH GRANT OPTION":              `GRANT SELECT(app_1) ON TABLE app_1.app_1 TO "app 2" WITH GRANT OPTION`,
		`GRANT ALL ON FUNCTION public.f(a text, OUT "b TO app_1" text) TO "app_1"`:         `GRANT ALL ON FUNCTION public.f(a text, OUT "b TO app_1" text) TO "app 2"`,
		"ALTER DEFAULT PRIVILEGES FOR ROLE app_1 REVOKE ALL ON FUNCTIONS FROM PUBLIC":      `ALTER DEFAULT PRIVILEGES FOR ROLE "app 2" REVOKE ALL ON FUNCTIONS FROM PUBLIC`,
		"ALTER DEFAULT PRIVILEGES FOR ROLE app_1 IN SCHEMA s GRANT ALL ON TABLES TO app_1": `ALTER DEFAULT PRIVILEGES FOR ROLE "app 2" IN SCHEMA s GRANT ALL ON TABLES TO "app 2"`,
		"SET SESSION AUTHORIZATION app_1":                                                  `SET SESSION AUTHORIZATION "app 2"`,
		// Another role, and names of objects.
		"GRANT SELECT ON TABLE public.app_1 TO other":            "",
		`GRANT SELECT ON TABLE public."x TO app_1" TO other`:     "",
		`GRANT SELECT ON TABLE public.a TO "x TO app_1"`:         "",
		`GRANT SELECT ON TABLE public.a TO "x TO ""app_1"`:       "",
		"GRANT SELECT ON TABLE public.a TO app_10":               "",
		`GRANT SELECT ON TABLE public.a TO "APP_1"`:              "",
		"ALTER DEFAULT PRIVILEGES FOR ROLE app_10 GRANT x TO y":  "",
		"SET search_path = app_1":                                "",
		"SELECT pg_catalog.set_config('search_path', '', false)": "",
	} {
		if want == "" {
			want = in
		}
		if got := RenameRole(in, "app_1", "app 2"); got != want {
			t.Errorf("%s\n got %s\nwant %s", in, got, want)
		}
	}
	if got := RenameRole(`GRANT a ON b TO "x""y"`, `x"y`, `p"q`); got != `GRANT a ON b TO "p""q"` {
		t.Error(got)
	}
}

func TestMissingRoles(t *testing.T) {
	stderr := `ERROR:  role "a"b" does not exist` + "\nNOTICE:  x\n  psql:1: ERROR:  role \"c\" does not exist\n" + `ERROR:  role "c" does not exist` + "\nERROR:  relation \"d\" does not exist"
	if got := MissingRoles(stderr); !slices.Equal(got, []string{`a"b`, "c"}) {
		t.Errorf("%q", got)
	}
}

func TestPrivilegeErrorsSkipsTheGrantorSwitch(t *testing.T) {
	if err := PrivilegeErrors(`ERROR:  permission denied to set session authorization "alice"` + "\n"); err != nil {
		t.Fatal(err)
	}
}

func TestPrivilegeStatements(t *testing.T) {
	script := "--\n-- PostgreSQL database dump\n--\n\nSET statement_timeout = 0;\nSELECT pg_catalog.set_config('search_path', '', false);\n\n" +
		"--\n-- Name: TABLE \"a;b\"; Type: ACL; it's\n--\n\n" +
		"GRANT SELECT ON TABLE public.\"a;b--c\" TO alice;\n" +
		"SET SESSION AUTHORIZATION bob;\nGRANT SELECT ON TABLE public.d TO \"o\"\"; x\";\nRESET SESSION AUTHORIZATION;\n" +
		"ALTER DEFAULT PRIVILEGES FOR ROLE app IN SCHEMA public GRANT SELECT ON TABLES TO alice;\n" +
		"REVOKE ALL ON SCHEMA public FROM PUBLIC;\n"
	batches, skipped := PrivilegeStatements(script)
	want := []string{
		"SET statement_timeout = 0", "SELECT pg_catalog.set_config('search_path', '', false)",
		`GRANT SELECT ON TABLE public."a;b--c" TO alice`,
		"SET SESSION AUTHORIZATION bob", `GRANT SELECT ON TABLE public.d TO "o""; x"`, "RESET SESSION AUTHORIZATION",
		"ALTER DEFAULT PRIVILEGES FOR ROLE app IN SCHEMA public GRANT SELECT ON TABLES TO alice",
		"REVOKE ALL ON SCHEMA public FROM PUBLIC",
	}
	if len(batches) != 1 || !slices.Equal(batches[0], want) || skipped != 0 {
		t.Fatalf("batches %q, skipped %d", batches, skipped)
	}
}

// pg_restore since August 2025 puts the script between \restrict and \unrestrict.
func TestPrivilegeStatementsOfARestrictedScript(t *testing.T) {
	script := "--\n-- PostgreSQL database dump\n--\n\n\\restrict 3cXWwbY0Kq\n\n-- Dumped by pg_dump version 16.16\n\nSET statement_timeout = 0;\n" +
		"GRANT SELECT ON TABLE public.a TO alice;\n\n--\n-- PostgreSQL database dump complete\n--\n\n\\unrestrict 3cXWwbY0Kq\n\n"
	batches, skipped := PrivilegeStatements(script)
	want := []string{"SET statement_timeout = 0", "GRANT SELECT ON TABLE public.a TO alice"}
	if len(batches) != 1 || !slices.Equal(batches[0], want) || skipped != 0 {
		t.Fatalf("batches %q, skipped %d", batches, skipped)
	}
}

// The script comes from an uploaded dump.
func TestPrivilegeStatementsTakesNothingElse(t *testing.T) {
	for _, bad := range []string{`\! id`, "\n \\! id\n", "DROP TABLE a", "COPY a FROM PROGRAM 'id'", "SELECT 1", "GRANT \x00", "GRANT " + strings.Repeat("x", maxPrivilegeStatement)} {
		batches, skipped := PrivilegeStatements("GRANT a TO b;\n" + bad + ";\nGRANT c TO d;")
		if skipped != 1 || len(batches) != 1 || !slices.Equal(batches[0], []string{"GRANT a TO b", "GRANT c TO d"}) {
			t.Errorf("%.40q: batches %.200q, skipped %d", bad, batches, skipped)
		}
	}
	if batches, _ := PrivilegeStatements("SET a = 1;"); len(batches) != 0 {
		t.Errorf("settings alone: %q", batches)
	}
	if _, err := PsqlStatements("postgres://u:p@h:5432/d", "shop", []string{`\! id`}); err == nil {
		t.Error("psql would run a shell command")
	}
}

func TestPrivilegeStatementsBatches(t *testing.T) {
	one := "GRANT SELECT ON TABLE public." + strings.Repeat("t", 1000) + " TO alice"
	batches, _ := PrivilegeStatements("SET a = 1;" + strings.Repeat(one+";\n", 600))
	total := 0
	for _, b := range batches {
		if b[0] != "SET a = 1" {
			t.Fatalf("batch starts with %.40q", b[0])
		}
		size := 0
		for _, sql := range b[1:] {
			size += len(sql)
		}
		if size > maxPrivilegeBatch {
			t.Fatalf("batch of %d bytes", size)
		}
		total += len(b) - 1
	}
	if len(batches) < 2 || total != 600 {
		t.Fatalf("%d batches with %d statements", len(batches), total)
	}
}

func TestPsqlStatementsReadsNoConfigAndGoesOn(t *testing.T) {
	cmd, err := PsqlStatements("postgres://u:p@h:5432/d", "shop", []string{"GRANT a TO b"})
	if err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(cmd.Args, " "); !strings.HasPrefix(got, "psql postgres://u@h:5432/shop -X -q -v ON_ERROR_STOP=0 -c GRANT a TO b -c ") || cmd.Password != "p" {
		t.Fatalf("args %q", got)
	}
}
