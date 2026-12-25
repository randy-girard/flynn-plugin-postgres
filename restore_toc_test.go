package postgres

import (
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
