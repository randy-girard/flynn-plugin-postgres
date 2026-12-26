package postgres

import (
	"fmt"
	"net/url"
	"regexp"
	"slices"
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
	return pgRestoreCommand(connURL, database, "--single-transaction")
}

// PgRestoreStepwiseCommand is PgRestoreCommand without the transaction, for an
// instance that has no room for one: an error leaves the database half
// restored.
func PgRestoreStepwiseCommand(connURL, database string) (PGCommand, error) {
	return pgRestoreCommand(connURL, database)
}

func pgRestoreCommand(connURL, database string, extra ...string) (PGCommand, error) {
	raw, password, err := libpqCommandURL(connURL, database)
	if err != nil {
		return PGCommand{}, err
	}
	args := append([]string{"pg_restore", "--no-owner", "--no-privileges", "--clean", "--if-exists", "--exit-on-error"}, extra...)
	return PGCommand{Args: append(args, "--dbname", raw), Password: password}, nil
}

// Atomic reports whether a failed c changes nothing.
func (c PGCommand) Atomic() bool { return slices.Contains(c.Args, "--single-transaction") }

// WithRestoreSession names the session of c in pg_stat_activity, and lets the
// server end it soon after the client is gone: by default postgres first
// finishes the statement, for example a long CREATE INDEX. The connection URL
// must be the value of --dbname.
func (c PGCommand) WithRestoreSession(name string) (PGCommand, error) {
	i := slices.Index(c.Args, "--dbname") + 1
	if i == 0 || i == len(c.Args) {
		return PGCommand{}, fmt.Errorf("no --dbname in the command")
	}
	u, err := url.Parse(c.Args[i])
	if err != nil {
		return PGCommand{}, fmt.Errorf("bad postgres URL")
	}
	q := u.Query()
	q.Set("application_name", name)
	q.Set("options", strings.TrimSpace(q.Get("options")+" -c client_connection_check_interval=500ms"))
	// libpq does not read "+" as a space.
	u.RawQuery = strings.ReplaceAll(q.Encode(), "+", "%20")
	c.Args = slices.Clone(c.Args)
	c.Args[i] = u.String()
	return c, nil
}

// PgRestoreCheckCommand reads the whole dump and restores nothing. It fails
// for a dump that was cut short.
func PgRestoreCheckCommand(archive string) PGCommand {
	return PGCommand{Args: []string{"pg_restore", "-f", "/dev/null", archive}}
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

// PsqlStatements sends each statement to the server and goes on after an
// error. The caller reads the errors from stderr (PrivilegeErrors). The text
// comes from an uploaded dump, so it must not reach psql as a script: psql
// runs the shell commands (\!) in one. It sends a -c argument to the server as
// it is, unless that starts with a backslash; PrivilegeStatements gives none
// that does.
func PsqlStatements(connURL, database string, stmts []string) (PGCommand, error) {
	raw, password, err := libpqCommandURL(connURL, database)
	if err != nil {
		return PGCommand{}, err
	}
	args := []string{"psql", raw, "-X", "-q", "-v", "ON_ERROR_STOP=0"}
	for _, sql := range stmts {
		if strings.HasPrefix(sql, `\`) {
			return PGCommand{}, fmt.Errorf("not an SQL statement: %.40q", sql)
		}
		args = append(args, "-c", sql)
	}
	// psql exits with the result of the last one.
	return PGCommand{Args: append(args, "-c", "SET client_min_messages = notice"), Password: password}, nil
}

// Limits of one PsqlStatements command. Linux takes 128 KiB in one argument.
const (
	maxPrivilegeStatement = 100 << 10
	maxPrivilegeBatch     = 256 << 10
)

var (
	privilegeRE = regexp.MustCompile(`^(GRANT|REVOKE|ALTER DEFAULT PRIVILEGES)\s`)
	// The session settings that pg_restore puts before them.
	privilegeSettingRE = regexp.MustCompile(`^(SET|RESET)\s|^SELECT pg_catalog\.set_config\(`)
)

// PrivilegeStatements splits the output of PgRestorePrivilegesCommand into
// batches for PsqlStatements. Each batch starts with the session settings of
// the dump. skipped counts what is neither a privilege nor a setting.
func PrivilegeStatements(script string) (batches [][]string, skipped int) {
	var settings, batch []string
	size := 0
	flush := func() {
		if len(batch) > 0 {
			batches = append(batches, append(append([]string{}, settings...), batch...))
		}
		batch, size = nil, 0
	}
	started := false
	for _, sql := range splitStatements(script) {
		setting := privilegeSettingRE.MatchString(sql)
		if !setting && !privilegeRE.MatchString(sql) || len(sql) > maxPrivilegeStatement || strings.ContainsRune(sql, 0) {
			skipped++
			continue
		}
		if setting && !started {
			settings = append(settings, sql)
			continue
		}
		started = true
		if size+len(sql) > maxPrivilegeBatch {
			flush()
		}
		batch = append(batch, sql)
		size += len(sql)
	}
	flush()
	return batches, skipped
}

// restrictRE is a line that pg_restore (since August 2025) writes for psql before
// and after the SQL.
var restrictRE = regexp.MustCompile(`^\\(un)?restrict [0-9A-Za-z]+(\n|$)`)

// splitStatements splits SQL at its semicolons, apart from those in quotes and
// comments, and drops the comments and the \restrict lines.
func splitStatements(script string) []string {
	var out []string
	var b strings.Builder
	var quote byte
	add := func() {
		if sql := strings.TrimSpace(b.String()); sql != "" {
			out = append(out, sql)
		}
		b.Reset()
	}
	for i := 0; i < len(script); i++ {
		c := script[i]
		switch {
		case quote != 0:
			if c == quote {
				quote = 0
			}
		case c == '"' || c == '\'':
			quote = c
		case c == '-' && strings.HasPrefix(script[i:], "--"):
			end := strings.IndexByte(script[i:], '\n')
			if end < 0 {
				end = len(script) - i
			}
			i += end - 1
			continue
		case c == ';':
			add()
			continue
		case c == '\\' && strings.TrimSpace(b.String()) == "":
			if line := restrictRE.FindString(script[i:]); line != "" {
				i += len(line) - 1
				continue
			}
		}
		b.WriteByte(c)
	}
	add()
	return out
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

// Errors that lose nothing. A dump sets the session user for a grant that
// another role made; the instance login may not, and makes the grant itself.
var harmlessPrivilegeErrorRE = regexp.MustCompile(`ERROR:  (role ".*" does not exist|permission denied to set session authorization.*)$`)

// PrivilegeErrors returns the errors in the stderr of a PsqlStatements run,
// apart from grants to roles that no longer exist.
func PrivilegeErrors(stderr string) error {
	var lines []string
	for _, line := range strings.Split(stderr, "\n") {
		line = strings.TrimSpace(line)
		if strings.Contains(line, "ERROR:  ") && !harmlessPrivilegeErrorRE.MatchString(line) {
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
