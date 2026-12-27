package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"regexp"
	"slices"
	"strings"
	"time"
	"unicode"

	"github.com/randy-girard/flynn-plugin-postgres"
	"github.com/randy-girard/flynn/pkg/tenantbackup"
)

// flynn apps:export and apps:import run the actions export and import in a job
// of the app, with the login that the app has for the resource (EDGE-82). They
// call no route of this API, so the server decides what the app may read and
// write: a follower's login only reads, and a database that the login cannot
// open fails the export.

// appDatabasesSQL lists every database apart from the three of postgres itself,
// with a zero byte after each: a name can have a line break. One that takes no
// connections and a template are databases of the tenant like any other.
const appDatabasesSQL = `SELECT datname FROM pg_database WHERE datname NOT IN ('postgres', 'template0', 'template1') ORDER BY datname`

// databaseContentSQL names one thing that is in a database and that no extension
// put there. A new database has the schema public and extensions.
const databaseContentSQL = `SELECT name FROM (
SELECT 'pg_class'::regclass AS class, c.oid, n.nspname || '.' || c.relname AS name, n.nspname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
UNION ALL SELECT 'pg_proc'::regclass, p.oid, n.nspname || '.' || p.proname, n.nspname FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace
UNION ALL SELECT 'pg_type'::regclass, t.oid, n.nspname || '.' || t.typname, n.nspname FROM pg_type t JOIN pg_namespace n ON n.oid = t.typnamespace WHERE t.typtype IN ('d', 'e', 'r')
UNION ALL SELECT 'pg_namespace'::regclass, n.oid, 'schema ' || n.nspname, n.nspname FROM pg_namespace n WHERE n.nspname <> 'public'
UNION ALL SELECT 'pg_largeobject'::regclass, l.oid, 'large object ' || l.oid, '' FROM pg_largeobject_metadata l
) o
WHERE nspname <> 'information_schema' AND nspname !~ '^pg_'
AND NOT EXISTS (SELECT 1 FROM pg_depend d WHERE d.classid = o.class AND d.objid = o.oid AND d.deptype = 'e')
ORDER BY name LIMIT 1`

// notExportedSQL names what a new resource could not load with the login of its app,
// and a subscription, which pg_dump leaves out. Every database of an instance has
// pg_stat_statements, which an administrator put there. The dump of an extension with
// tables of its own, such as timescaledb, writes to them. Postgres makes a function in
// the language internal for each aggregate and for each range type.
const notExportedSQL = `WITH own AS (SELECT classid, objid FROM pg_depend WHERE deptype = 'e')
SELECT format('the extension %s, which only an administrator can create', e.extname) FROM pg_extension e
WHERE e.extname <> 'pg_stat_statements' AND NOT EXISTS (SELECT 1 FROM pg_available_extensions a JOIN pg_available_extension_versions v ON v.name = a.name AND v.version = a.default_version
	WHERE a.name = e.extname AND (v.trusted OR NOT v.superuser))
UNION ALL SELECT DISTINCT format('the extension %s, whose tables only an administrator can load', e.extname) FROM pg_extension e, unnest(e.extconfig) t
WHERE NOT has_table_privilege(t, 'INSERT')
UNION ALL SELECT format('the event trigger %s, which only an administrator can create', evtname) FROM pg_event_trigger
WHERE oid NOT IN (SELECT objid FROM own WHERE classid = 'pg_event_trigger'::regclass)
UNION ALL SELECT format('the publication %s of all tables or of a schema, which only an administrator can create', pubname) FROM pg_publication
WHERE puballtables OR oid IN (SELECT pnpubid FROM pg_publication_namespace)
UNION ALL SELECT format('the subscription %s, which is not in a dump', subname) FROM pg_subscription
WHERE subdbid = (SELECT oid FROM pg_database WHERE datname = current_database())
UNION ALL SELECT format('the function %s in the language %s, which only an administrator can create', p.oid::regprocedure, l.lanname) FROM pg_proc p JOIN pg_language l ON l.oid = p.prolang
WHERE NOT l.lanpltrusted AND p.pronamespace NOT IN ('pg_catalog'::regnamespace, 'information_schema'::regnamespace) AND p.prokind <> 'a'
AND NOT EXISTS (SELECT 1 FROM pg_depend d WHERE d.classid = 'pg_proc'::regclass AND d.objid = p.oid AND d.deptype IN ('e', 'i'))
UNION ALL SELECT format('the policy %s on %s for the user %s, who is not in a new resource', p.polname, p.polrelid::regclass, r.rolname) FROM pg_policy p JOIN pg_roles r ON r.oid = ANY (p.polroles)
WHERE r.rolname !~ '^pg_'
ORDER BY 1`

// notInMainSQL names what the main database of a new resource could not load: it has
// pgcrypto and uuid-ossp in public, and the login of an app can neither move nor drop
// them. Those of the administrator are only in another schema when the app renamed public.
// No other database has them at first.
const notInMainSQL = `SELECT format('the extension %s in the schema %s, and a new resource has it in public. ', e.extname, n.nspname) || CASE WHEN pg_has_role(e.extowner, 'USAGE')
	THEN format('Change what uses it, then drop it and create it there (CREATE EXTENSION %I SCHEMA public)', e.extname)
	ELSE 'It belongs to the administrator and cannot be dropped, so ' || CASE WHEN to_regnamespace('public') IS NULL THEN '' ELSE 'rename or drop the schema public that is there now, then ' END ||
		format('give this one its name back (ALTER SCHEMA %I RENAME TO public)', n.nspname) END
FROM pg_extension e JOIN pg_namespace n ON n.oid = e.extnamespace WHERE e.extname IN ('pgcrypto', 'uuid-ossp') AND n.nspname <> 'public'
UNION ALL SELECT format('the function %s, and a new resource has the one of the extension pgcrypto or uuid-ossp', p.oid::regprocedure) FROM pg_proc p
WHERE p.pronamespace = to_regnamespace('public') AND p.proname || '(' || oidvectortypes(p.proargtypes) || ')' IN (` + instanceFunctions + `)
AND NOT EXISTS (SELECT 1 FROM pg_depend d WHERE d.classid = 'pg_proc'::regclass AND d.objid = p.oid AND d.deptype = 'e')
ORDER BY 1`

// instanceFunctions are those of pgcrypto and uuid-ossp.
const instanceFunctions = `'armor(bytea)', 'armor(bytea, text[], text[])', 'crypt(text, text)', 'dearmor(text)', ` +
	`'decrypt(bytea, bytea, text)', 'decrypt_iv(bytea, bytea, bytea, text)', 'digest(bytea, text)', ` +
	`'digest(text, text)', 'encrypt(bytea, bytea, text)', 'encrypt_iv(bytea, bytea, bytea, text)', ` +
	`'gen_random_bytes(integer)', 'gen_random_uuid()', 'gen_salt(text)', 'gen_salt(text, integer)', ` +
	`'hmac(bytea, bytea, text)', 'hmac(text, text, text)', 'pgp_armor_headers(text)', ` +
	`'pgp_key_id(bytea)', 'pgp_pub_decrypt(bytea, bytea)', 'pgp_pub_decrypt(bytea, bytea, text)', ` +
	`'pgp_pub_decrypt(bytea, bytea, text, text)', 'pgp_pub_decrypt_bytea(bytea, bytea)', ` +
	`'pgp_pub_decrypt_bytea(bytea, bytea, text)', 'pgp_pub_decrypt_bytea(bytea, bytea, text, text)', ` +
	`'pgp_pub_encrypt(text, bytea)', 'pgp_pub_encrypt(text, bytea, text)', ` +
	`'pgp_pub_encrypt_bytea(bytea, bytea)', 'pgp_pub_encrypt_bytea(bytea, bytea, text)', ` +
	`'pgp_sym_decrypt(bytea, text)', 'pgp_sym_decrypt(bytea, text, text)', ` +
	`'pgp_sym_decrypt_bytea(bytea, text)', 'pgp_sym_decrypt_bytea(bytea, text, text)', ` +
	`'pgp_sym_encrypt(text, text)', 'pgp_sym_encrypt(text, text, text)', ` +
	`'pgp_sym_encrypt_bytea(bytea, text)', 'pgp_sym_encrypt_bytea(bytea, text, text)', ` +
	`'uuid_generate_v1()', 'uuid_generate_v1mc()', 'uuid_generate_v3(uuid, text)', 'uuid_generate_v4()', ` +
	`'uuid_generate_v5(uuid, text)', 'uuid_nil()', 'uuid_ns_dns()', 'uuid_ns_oid()', 'uuid_ns_url()', ` +
	`'uuid_ns_x500()'`

// leftOutSQL names what belongs to the instance and not to a database, so no dump has
// it. The ro_ logins are those of the followers.
const leftOutSQL = `SELECT 'the users ' || string_agg(rolname, ', ' ORDER BY rolname) || ' and what they may do' FROM pg_roles
WHERE NOT rolsuper AND rolname <> current_user AND rolname !~ '^(pg_|ro_[0-9a-f]{16}$)' HAVING count(*) > 0
UNION ALL SELECT 'the settings of the login ' || current_user || ' (ALTER ROLE ... SET): ' || string_agg(split_part(c, '=', 1), ', ' ORDER BY c) || '. An export has those of a database (ALTER DATABASE ... SET)'
FROM pg_db_role_setting s, unnest(setconfig) c WHERE setdatabase = 0 AND setrole = (SELECT oid FROM pg_roles WHERE rolname = current_user) HAVING count(*) > 0`

// importWait is how long a new instance may take to start. Tests shorten it.
var importWait = 10 * time.Minute

// appCopyLog gets the warnings of an export or an import. The CLI shows them. Tests
// replace it.
var appCopyLog io.Writer = os.Stderr

func warnAppCopy(format string, args ...any) {
	text := strings.ReplaceAll(fmt.Sprintf(format, args...), "\n", " ")
	fmt.Fprintf(appCopyLog, "WARNING: %s\n", printable(text))
}

// printable replaces what a terminal takes as a command: a name in a database can have
// any character.
func printable(s string) string {
	return strings.Map(func(r rune) rune {
		if unicode.IsControl(r) && r != '\n' && r != '\t' {
			return '?'
		}
		return r
	}, s)
}

// runAppCopy writes the resource of connURL to out, or loads it from in.
func runAppCopy(ctx context.Context, verb, connURL string, in io.Reader, out io.Writer) error {
	main, err := connDatabase(connURL)
	if err != nil {
		return fmt.Errorf("DATABASE_URL: %w", err)
	}
	d := &appDump{}
	s := tenantbackup.Stream{
		Dump:    d,
		Policy:  postgres.BackupPolicy,
		ConnURL: connURL,
		Main:    main,
		Check: func(ctx context.Context, database string) error {
			return canExport(ctx, connURL, database, database == main)
		},
		Source: func(login string) { d.login = login },
		Ready:  func(ctx context.Context) error { return waitForInstance(ctx, connURL, main) },
		Empty:  func(ctx context.Context, database string) error { return databaseIsEmpty(ctx, connURL, database) },
	}
	if verb == "import" {
		if err := s.Import(ctx, in); err != nil {
			return err
		}
		return d.finish(ctx, connURL)
	}
	left, err := queryRows(ctx, connURL, main, leftOutSQL)
	if err != nil {
		return err
	}
	for _, what := range left {
		warnAppCopy("the export does not have %s", what)
	}
	login, err := queryRows(ctx, connURL, main, "SELECT current_user")
	if err != nil {
		return err
	}
	s.Login = strings.Join(login, "")
	return s.Export(ctx, out)
}

// queryRows returns the rows of a query with one column.
func queryRows(ctx context.Context, connURL, database, sql string) ([]string, error) {
	cmd, err := postgres.PsqlStatement(connURL, database, "-X", "-A", "-t", "-0", "-c", sql)
	if err != nil {
		return nil, err
	}
	var out bytes.Buffer
	if err := whenFree(ctx, func() error { out.Reset(); return runPG(ctx, cmd, nil, &out) }); err != nil {
		return nil, err
	}
	return strings.FieldsFunc(out.String(), func(r rune) bool { return r == 0 }), nil
}

// whenFree is whenConnected for the login of an app that runs: the app can use every
// connection that the login may have.
func whenFree(ctx context.Context, fn func() error) error {
	err := connectAgain(ctx, time.Now().Add(connectRetryTimeout), noFreeConnection, fn)
	if noFreeConnection(err) {
		return fmt.Errorf("the app uses every connection that its login may have. Try again when it uses fewer, or scale it to 0 for this: %w", err)
	}
	return err
}

func noFreeConnection(err error) bool {
	return err != nil && (strings.Contains(err.Error(), "too many connections for role") || strings.Contains(err.Error(), "too many connections for database") ||
		strings.Contains(err.Error(), "too many clients already") || strings.Contains(err.Error(), "remaining connection slots are reserved"))
}

// canExport is an error if a new resource could not load database. main is whether it is
// the one in the URL of the app.
func canExport(ctx context.Context, connURL, database string, main bool) error {
	found, err := queryRows(ctx, connURL, database, notExportedSQL)
	if err != nil {
		return err
	}
	if main {
		more, err := queryRows(ctx, connURL, database, notInMainSQL)
		if err != nil {
			return err
		}
		found = append(found, more...)
	}
	if len(found) > 0 {
		return fmt.Errorf("a new resource could not load it: it has %s. Drop what you do not need", strings.Join(found, "; "))
	}
	return nil
}

// waitForInstance waits until the login of the app can connect. Before that the
// name does not resolve, the server is not there, or it has no such login.
func waitForInstance(ctx context.Context, connURL, main string) error {
	cmd, err := postgres.PsqlStatement(connURL, main, "-c", "SELECT 1")
	if err != nil {
		return err
	}
	deadline := time.Now().Add(importWait)
	for {
		err := runPG(ctx, cmd, nil, io.Discard)
		if err == nil {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("the instance does not answer after %s: %w", importWait, err)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(connectRetryWait):
		}
	}
}

func databaseIsEmpty(ctx context.Context, connURL, database string) error {
	names, err := (&appDump{}).ListDatabases(ctx, connURL)
	if err != nil {
		return err
	}
	if !slices.Contains(names, database) {
		return nil
	}
	found, err := queryRows(ctx, connURL, database, databaseContentSQL)
	if err != nil {
		return err
	}
	if len(found) > 0 {
		return errors.New("it has " + found[0])
	}
	return nil
}

// appDump is execDump in a job of the app, for a database that is empty. Such a
// job reaches the postgres port of the instance and not its free disk space, and
// there is nothing that a transaction would keep.
type appDump struct {
	execDump
	// last are the settings to make when every database is loaded.
	last []lastSetting
	// login is the one of the source. The export of an older plugin does not have it:
	// then it is the owner of the main database, which comes first.
	login string
}

type lastSetting struct{ database, sql string }

func (*appDump) ListDatabases(ctx context.Context, connURL string) ([]string, error) {
	db, err := connDatabase(connURL)
	if err != nil {
		return nil, err
	}
	return queryRows(ctx, connURL, db, appDatabasesSQL)
}

// DumpDatabase waits for a connection. It does not try again once it has written a part
// of the dump: the second one would come after that part.
func (d *appDump) DumpDatabase(ctx context.Context, connURL, database string, w io.Writer) error {
	var broken error
	err := whenFree(ctx, func() error {
		out := &writtenTo{Writer: w}
		err := d.execDump.DumpDatabase(ctx, connURL, database, out)
		if out.written {
			broken = err
			return nil
		}
		return err
	})
	if broken != nil {
		return broken
	}
	return err
}

// writtenTo knows whether anything was written.
type writtenTo struct {
	io.Writer
	written bool
}

func (w *writtenTo) Write(p []byte) (int, error) {
	w.written = w.written || len(p) > 0
	return w.Writer.Write(p)
}

// RestoreDatabase also gives database the encoding, the collation and the settings
// that it had.
func (d *appDump) RestoreDatabase(ctx context.Context, connURL, database string, r io.Reader) error {
	dir, err := os.MkdirTemp("", "flynn-postgres-import-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	archive, err := archiveFile(dir, r)
	if err != nil {
		return err
	}
	var toc bytes.Buffer
	if err := runPG(ctx, postgres.PgRestoreDatabaseListCommand(archive), nil, &toc); err != nil {
		return err
	}
	script, err := dumpScript(ctx, dir, "database", postgres.DatabaseTOCList(toc.String()), func(list, out string) postgres.PGCommand {
		return postgres.PgRestoreDatabaseCommand(archive, list, out)
	})
	if err != nil {
		return err
	}
	had := postgres.ReadDumpDatabase(script, d.login)
	d.login = had.Login
	if _, err := ensureDatabase(ctx, connURL, database, had.Options); err != nil {
		return err
	}
	has, err := queryRows(ctx, connURL, database, postgres.DatabaseOptionsSQL)
	if err != nil {
		return err
	}
	if had.Options != "" && !slices.Contains(has, had.Options) {
		warnAppCopy("%s: the source had the options %s, and this database was made before with %s. Text can sort in another order", database, had.Options, strings.Join(has, ""))
	}
	if len(had.Users) > 0 {
		warnAppCopy("%s: the settings of the users %s for this database are left out: a new resource does not have these users", database, strings.Join(had.Users, ", "))
	}
	before, after := had.Settings(database)
	for _, sql := range before {
		if err := makeSetting(ctx, connURL, database, sql); err != nil {
			return err
		}
	}
	for _, sql := range after {
		d.last = append(d.last, lastSetting{database, sql})
	}
	return restoreFile(ctx, connURL, database, dir, archive, had.Login, loadData, func(msg string) { warnAppCopy("%s: %s", database, msg) })
}

func (d *appDump) finish(ctx context.Context, connURL string) error {
	for _, s := range d.last {
		if err := makeSetting(ctx, connURL, s.database, s.sql); err != nil {
			return err
		}
	}
	return nil
}

var settingRE = regexp.MustCompile(`^[A-Z_ ]+ "[^"]+" (?:SET ("(?:[^"]|"")+"|\S+) TO|CONNECTION LIMIT|IS_TEMPLATE|IS) `)

// settingName is what the statement sql of postgres.DumpDatabase makes, without its
// value: an app can keep a secret in a setting.
func settingName(sql string) string {
	m := settingRE.FindStringSubmatch(sql)
	switch {
	case m != nil && m[1] != "":
		return "the setting " + m[1]
	case m != nil && strings.HasSuffix(m[0], " IS "):
		return "the comment"
	case m != nil:
		return "the option " + strings.TrimSpace(m[0][strings.LastIndex(m[0], `"`)+1:])
	}
	return "a setting"
}

// makeSetting warns about a setting that the server refuses: only an administrator
// can make some.
func makeSetting(ctx context.Context, connURL, database, sql string) error {
	cmd, err := postgres.PsqlStatement(connURL, database, "-c", sql)
	if err != nil {
		return err
	}
	if err := runPG(ctx, cmd, nil, io.Discard); pgConnectionFailed(err) {
		return err
	} else if err != nil {
		reason := "this server does not take its value"
		if strings.Contains(err.Error(), "permission denied") {
			reason = "only an administrator can make it"
		}
		warnAppCopy("%s: %s of the source is left out: %s", database, settingName(sql), reason)
	}
	return nil
}

func loadData(ctx context.Context, connURL, database, archive, list string) error {
	cmd, err := postgres.PgRestoreStepwiseCommand(connURL, database)
	if err != nil {
		return err
	}
	cmd.Args = append(cmd.Args, "-L", list)
	in, err := os.Open(archive)
	if err != nil {
		return err
	}
	defer in.Close()
	return runPG(ctx, cmd, in, io.Discard)
}
