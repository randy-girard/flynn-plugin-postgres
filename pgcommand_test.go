package postgres

import (
	"strings"
	"testing"

	"github.com/randy-girard/flynn/pkg/tenantbackup"
)

func TestPgDumpCommandKeepsPasswordOffArgv(t *testing.T) {
	const password = "s3cret-pass"
	raw := "postgres://appuser:" + password + "@leader.postgresql-oak-10000.discoverd:5432/appdb?sslmode=require"
	cmd, err := PgDumpCommand(raw, "shop")
	if err != nil {
		t.Fatal(err)
	}
	joined := strings.Join(cmd.Args, " ")
	if cmd.Password != password {
		t.Fatalf("password = %q", cmd.Password)
	}
	if strings.Contains(joined, password) {
		t.Fatalf("argv contains the password: %s", joined)
	}
	if !strings.Contains(joined, "pg_dump") || !strings.Contains(joined, "--format=custom") || !strings.Contains(joined, "/shop") {
		t.Fatalf("args = %#v", cmd.Args)
	}
	if strings.Contains(joined, "pg_dumpall") {
		t.Fatal("dump uses pg_dumpall")
	}
	psql, err := PsqlStatement(raw, "shop", "-t", "-A", "-c", "SELECT 1")
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(strings.Join(psql.Args, " "), password) || psql.Password != password {
		t.Fatalf("psql command leaked or dropped the password: %#v", psql)
	}
	restore, err := PgRestoreCommand(raw, "shop")
	if err != nil {
		t.Fatal(err)
	}
	rjoined := strings.Join(restore.Args, " ")
	if strings.Contains(rjoined, password) {
		t.Fatalf("restore argv contains the password: %s", rjoined)
	}
	for _, flag := range []string{"--exit-on-error", "--clean", "--if-exists", "--dbname"} {
		if !strings.Contains(rjoined, flag) {
			t.Fatalf("restore missing %s: %s", flag, rjoined)
		}
	}
}

func TestFilterBackupDatabasesSkipsCatalogAndTemplates(t *testing.T) {
	got, skipped := tenantbackup.FilterNames(BackupPolicy, []string{"postgres", "template0", "template1", "shop", "appdb", "shop", ""})
	if strings.Join(got, ",") != "appdb,shop" || len(skipped) != 0 {
		t.Fatalf("got %v skipped %v", got, skipped)
	}
}

// pg_dump by the instance login must read every tenant database.
func TestAdminPrivilegesGrantReadAllData(t *testing.T) {
	sql, err := AdminPrivilegesSQL("flynn")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(sql, "GRANT pg_read_all_data TO flynn") {
		t.Fatalf("backup role cannot read other roles' tables: %s", sql)
	}
}

func TestFilterBackupDatabasesSkipsUnsupportedName(t *testing.T) {
	kept, skipped := tenantbackup.FilterNames(BackupPolicy, []string{"postgres", "template0", "shop", "bad-name", "appdb", "shop", "", "bad-name"})
	if strings.Join(kept, ",") != "appdb,shop" {
		t.Fatalf("kept = %v", kept)
	}
	if strings.Join(skipped, ",") != "bad-name" {
		t.Fatalf("skipped = %v, want [bad-name]", skipped)
	}
}

// DATA-11: without a transaction the first error left the live database with
// its tables dropped and only some of them restored.
func TestPgRestoreCommandIsSingleTransaction(t *testing.T) {
	cmd, err := PgRestoreCommand("postgres://u:p@leader.postgresql-a-1.discoverd:5432/appdb", "shop")
	if err != nil {
		t.Fatal(err)
	}
	args := strings.Join(cmd.Args, " ")
	if !strings.Contains(args, "--single-transaction") {
		t.Fatalf("a failed restore is not rolled back: %s", args)
	}
	// pg_restore refuses these together with --single-transaction.
	if strings.Contains(args, "--jobs") || strings.Contains(args, "--create") {
		t.Fatalf("conflicting flag: %s", args)
	}
}

// DATA-20: the dump's GRANT to a follower login or user that is gone by now
// stopped the restore.
func TestPgRestoreCommandSkipsACL(t *testing.T) {
	cmd, err := PgRestoreCommand("postgres://u:p@leader.postgresql-a-1.discoverd:5432/appdb", "shop")
	if err != nil {
		t.Fatal(err)
	}
	if args := strings.Join(cmd.Args, " "); !strings.Contains(args, "--no-privileges") {
		t.Fatalf("GRANTs run inside the restore: %s", args)
	}
}
