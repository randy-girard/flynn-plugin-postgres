package postgres

import (
	"fmt"
	"net/url"
	"regexp"
	"strings"

	"github.com/randy-girard/flynn/pkg/tenantbackup"
)

// BackupPolicy is postgres's tenant backup segment rule (the core is
// flynn/pkg/tenantbackup): one object per database named by
// ValidDatabaseName; the catalog database and the templates are not dumped.
var BackupPolicy = tenantbackup.PolicyFuncs{
	Valid: ValidDatabaseName,
	Ignore: func(name string) bool {
		switch strings.ToLower(strings.TrimSpace(name)) {
		case "template0", "template1", "postgres":
			return true
		}
		return false
	},
}

// PGCommand is a pg_dump or pg_restore invocation. Password is for
// PGPASSWORD or a pgpass file, never for Args.
type PGCommand struct {
	Args     []string
	Password string
}

// PgDumpCommand builds pg_dump --format=custom for one database. The
// password is returned separately so it is not placed on argv.
func PgDumpCommand(connURL, database string) (PGCommand, error) {
	raw, password, err := libpqCommandURL(connURL, database)
	if err != nil {
		return PGCommand{}, err
	}
	return PGCommand{
		Args:     []string{"pg_dump", "--no-owner", "--format=custom", raw},
		Password: password,
	}, nil
}

// PsqlStatement runs one statement against database. The password is not placed on argv.
func PsqlStatement(connURL, database string, extra ...string) (PGCommand, error) {
	raw, password, err := libpqCommandURL(connURL, database)
	if err != nil {
		return PGCommand{}, err
	}
	args := []string{"psql", raw, "-v", "ON_ERROR_STOP=1"}
	args = append(args, extra...)
	return PGCommand{Args: args, Password: password}, nil
}

// PgRestoreCommand builds a restore bound to one database. --clean stays
// because the target database is explicit. --exit-on-error stops on the
// first error, and --single-transaction then rolls back the drops too, so a
// failed restore leaves the database as it was (DATA-11). --no-privileges
// leaves the GRANTs to PgRestorePrivilegesCommand. The password is not placed
// on argv.
func PgRestoreCommand(connURL, database string) (PGCommand, error) {
	raw, password, err := libpqCommandURL(connURL, database)
	if err != nil {
		return PGCommand{}, err
	}
	return PGCommand{
		Args: []string{
			"pg_restore",
			"--no-owner",
			"--no-privileges",
			"--clean",
			"--if-exists",
			"--exit-on-error",
			"--single-transaction",
			"--dbname",
			raw,
		},
		Password: password,
	}, nil
}

// PsqlURLStatement runs psql against connURL's own database, which may be the
// catalog database postgres (maintenance and metrics SQL). connURL must be the
// plugin's own instance URL. The password is not placed on argv.
func PsqlURLStatement(connURL string, extra ...string) (PGCommand, error) {
	u, password, err := splitLibpqPassword(connURL)
	if err != nil {
		return PGCommand{}, err
	}
	args := []string{"psql", u.String(), "-v", "ON_ERROR_STOP=1"}
	args = append(args, extra...)
	return PGCommand{Args: args, Password: password}, nil
}

// PgRestoreListCommand prints the table of contents of a dump file. It reads
// only the file, so it needs no URL and no password.
func PgRestoreListCommand(archive string) PGCommand {
	return PGCommand{Args: []string{"pg_restore", "-l", archive}}
}

// PgRestorePrivilegesCommand writes the GRANT, REVOKE and ALTER DEFAULT
// PRIVILEGES statements of archive (list is their PrivilegesTOCList) to the
// SQL file out. A dump grants to every role that had access when it was made,
// and one of them may be gone: a removed follower's login or a dropped user.
// Inside the restore the first such GRANT failed it (DATA-20).
func PgRestorePrivilegesCommand(archive, list, out string) PGCommand {
	return PGCommand{Args: []string{"pg_restore", "--no-owner", "-L", list, "-f", out, archive}}
}

// PsqlScript runs the SQL file against database and goes on after an error.
// The caller reads the errors from stderr (PrivilegeErrors). The password is
// not placed on argv.
func PsqlScript(connURL, database, file string) (PGCommand, error) {
	raw, password, err := libpqCommandURL(connURL, database)
	if err != nil {
		return PGCommand{}, err
	}
	return PGCommand{Args: []string{"psql", raw, "-X", "-q", "-v", "ON_ERROR_STOP=0", "-f", file}, Password: password}, nil
}

// PrivilegesTOCList keeps only the privilege entries of a pg_restore -l
// listing.
func PrivilegesTOCList(toc string) string {
	var b strings.Builder
	for _, line := range strings.Split(toc, "\n") {
		if strings.HasPrefix(line, ";") || !tocDescribes(line, "ACL ") && !tocDescribes(line, "DEFAULT ACL ") {
			continue
		}
		b.WriteString(line)
		b.WriteString("\n")
	}
	return b.String()
}

var missingRoleRE = regexp.MustCompile(`ERROR:  role ".*" does not exist$`)

// PrivilegeErrors returns the errors in the stderr of a PsqlScript run, apart
// from grants to roles that no longer exist.
func PrivilegeErrors(stderr string) error {
	var lines []string
	for _, line := range strings.Split(stderr, "\n") {
		line = strings.TrimSpace(line)
		if strings.Contains(line, "ERROR:  ") && !missingRoleRE.MatchString(line) {
			lines = append(lines, line[strings.Index(line, "ERROR:  "):])
		}
	}
	if len(lines) == 0 {
		return nil
	}
	if len(lines) > 3 {
		lines = append(lines[:3], fmt.Sprintf("and %d more", len(lines)-3))
	}
	return fmt.Errorf("%s", strings.Join(lines, "; "))
}

// RestoreTOCList drops the EXTENSION entries and their comments from a
// pg_restore -l listing and returns the extension names. Every instance
// database has uuid-ossp, pgcrypto and pg_stat_statements created by the OS
// postgres role, so the instance login can neither DROP (--clean) nor COMMENT
// on them, and --exit-on-error would stop the restore at the first one.
func RestoreTOCList(toc string) (string, []string) {
	var b strings.Builder
	var exts []string
	for _, line := range strings.Split(toc, "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		if !strings.HasPrefix(line, ";") {
			if name, ok := tocExtension(line); ok {
				exts = append(exts, name)
				continue
			}
			if tocDescribes(line, "COMMENT - EXTENSION ") {
				continue
			}
		}
		b.WriteString(line)
		b.WriteString("\n")
	}
	return b.String(), exts
}

// tocDescribes reports whether a TOC line ("<id>; <tableoid> <oid> <desc>")
// starts its description with prefix.
func tocDescribes(line, prefix string) bool {
	_, rest, ok := strings.Cut(line, "; ")
	if !ok {
		return false
	}
	fields := strings.SplitN(rest, " ", 3)
	return len(fields) == 3 && strings.HasPrefix(fields[2], prefix)
}

func tocExtension(line string) (string, bool) {
	if !tocDescribes(line, "EXTENSION - ") {
		return "", false
	}
	_, rest, _ := strings.Cut(line, "; ")
	desc := strings.SplitN(rest, " ", 3)[2]
	return strings.TrimSpace(strings.TrimPrefix(desc, "EXTENSION - ")), true
}

// CreateExtensionSQL re-creates an extension skipped by RestoreTOCList when
// the target database lacks it. IF NOT EXISTS makes it a no-op (without an
// ownership check) for one the instance already has.
func CreateExtensionSQL(name string) (string, error) {
	if name == "" {
		return "", fmt.Errorf("extension name is required")
	}
	for i := 0; i < len(name); i++ {
		c := name[i]
		if c >= '0' && c <= '9' || c >= 'A' && c <= 'Z' || c >= 'a' && c <= 'z' || c == '_' || c == '-' {
			continue
		}
		return "", fmt.Errorf("unsupported extension name %q", name)
	}
	return `CREATE EXTENSION IF NOT EXISTS "` + name + `"`, nil
}

func libpqCommandURL(connURL, database string) (string, string, error) {
	if err := ValidDatabaseName(database); err != nil {
		return "", "", err
	}
	u, password, err := splitLibpqPassword(connURL)
	if err != nil {
		return "", "", err
	}
	u.Path = "/" + database
	return u.String(), password, nil
}

// splitLibpqPassword parses connURL and moves its password out of the URL.
// libpq reads it from PGPASSWORD instead.
func splitLibpqPassword(connURL string) (*url.URL, string, error) {
	u, err := url.Parse(strings.TrimSpace(connURL))
	if err != nil || u.Scheme == "" || u.Host == "" {
		return nil, "", fmt.Errorf("missing postgres URL")
	}
	var password string
	if u.User != nil {
		password, _ = u.User.Password()
		user := u.User.Username()
		if user != "" {
			u.User = url.User(user)
		} else {
			u.User = nil
		}
	}
	return u, password, nil
}
