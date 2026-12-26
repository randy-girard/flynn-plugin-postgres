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
	list, exts := RestoreTOCList(instanceDumpTOC)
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
	if strings.Join(exts, ",") != "pg_stat_statements,pgcrypto,uuid-ossp" {
		t.Errorf("extensions %q", exts)
	}
}

func TestCreateExtensionSQLQuotesName(t *testing.T) {
	sql, err := CreateExtensionSQL("uuid-ossp")
	if err != nil || sql != `CREATE EXTENSION IF NOT EXISTS "uuid-ossp"` {
		t.Fatalf("%q %v", sql, err)
	}
	for _, bad := range []string{"", `x"; DROP TABLE t; --`, "a b"} {
		if _, err := CreateExtensionSQL(bad); err == nil {
			t.Errorf("accepted %q", bad)
		}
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
