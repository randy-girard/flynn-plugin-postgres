package main

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/randy-girard/flynn-plugin-postgres/internal/pgtest"
)

// These tests export and import with a real postgres: its rules decide what the
// login of an app can load.

// startServer is a postgres that is there: an import does not have to wait for it.
func startServer(t *testing.T) *pgtest.Server {
	t.Helper()
	was := importWait
	importWait = 10 * time.Second
	t.Cleanup(func() { importWait = was })
	return pgtest.Start(t)
}

// inDatabase is url with another database.
func inDatabase(url, db string) string {
	i, j := strings.LastIndex(url, "/"), strings.Index(url, "?")
	return url[:i+1] + db + url[j:]
}

// logAppCopy returns the warnings of the job, which the CLI shows.
func logAppCopy(t *testing.T) *strings.Builder {
	var b strings.Builder
	was := appCopyLog
	appCopyLog = &b
	t.Cleanup(func() { appCopyLog = was })
	return &b
}

func copyResource(t *testing.T, from, to string) error {
	t.Helper()
	var b bytes.Buffer
	if err := runAppCopy(context.Background(), "export", from, nil, &b); err != nil {
		return fmt.Errorf("export: %w", err)
	}
	if err := runAppCopy(context.Background(), "import", to, &b, io.Discard); err != nil {
		return fmt.Errorf("import: %w", err)
	}
	return nil
}

func TestServerCopyKeepsADatabase(t *testing.T) {
	s, dstServer := startServer(t), startServer(t)
	src, dst := s.Resource("src"), dstServer.Resource("dst")
	pgtest.Exec(t, src,
		"CREATE TABLE plain (id serial PRIMARY KEY, name text)", "INSERT INTO plain (name) VALUES ('a'), ('b')",
		// An extension outside public, in a schema that the app made and that has more in it.
		"CREATE SCHEMA extensions", "COMMENT ON SCHEMA extensions IS 'not in public'",
		"CREATE EXTENSION citext SCHEMA extensions", "CREATE EXTENSION cube SCHEMA extensions",
		"CREATE TABLE extensions.people (mail extensions.citext UNIQUE)", "INSERT INTO extensions.people VALUES ('A@b.c')",
		`CREATE SCHEMA "Odd one"`, `CREATE EXTENSION hstore SCHEMA "Odd one"`,
		"CREATE FUNCTION same(a text, b text) RETURNS bool LANGUAGE sql AS $$ SELECT a::extensions.citext OPERATOR(extensions.=) b::extensions.citext $$",
		"SELECT lo_from_bytea(4711, 'large')",
		// The settings of the database.
		"ALTER DATABASE db_src SET search_path TO app, public", "ALTER DATABASE db_src SET timezone TO 'Europe/Berlin'",
		"ALTER DATABASE db_src SET default_transaction_read_only TO on",
		"ALTER DATABASE db_src CONNECTION LIMIT 7", "COMMENT ON DATABASE db_src IS 'it''s; mine'",
		"SET default_transaction_read_only TO off", "ALTER ROLE app_src IN DATABASE db_src SET work_mem TO '8MB'",
		// The day of this view depends on the time zone.
		"SET timezone TO 'Europe/Berlin'",
		"CREATE MATERIALIZED VIEW days AS SELECT date_trunc('day', '2026-06-01 23:30Z'::timestamptz)::date::text AS day",
		`CREATE DATABASE "Second" TEMPLATE template0 ENCODING 'LATIN1' LC_COLLATE 'C' LC_CTYPE 'C'`,
		`ALTER DATABASE "Second" IS_TEMPLATE true`, `ALTER DATABASE "Second" SET search_path TO "x y"`)
	pgtest.Exec(t, inDatabase(src, "Second"), "CREATE TABLE public.t (a text)", "INSERT INTO public.t VALUES ('é')")

	logged := logAppCopy(t)
	if err := copyResource(t, src, dst); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(logged.String(), "db_") {
		t.Errorf("warnings: %s", logged)
	}
	settings := `SELECT array_agg(c ORDER BY c) FROM pg_db_role_setting s JOIN pg_database d ON d.oid = s.setdatabase, unnest(setconfig) c WHERE datname = current_database()`
	for _, tc := range []struct{ db, sql, want string }{
		{"db_dst", "SELECT string_agg(name, ',' ORDER BY id) FROM public.plain", "a,b"},
		{"db_dst", "SELECT public.same('a@B.c', mail::text) FROM extensions.people", "t"},
		{"db_dst", "SELECT string_agg(extname || '=' || nspname, ',' ORDER BY extname) FROM pg_extension e JOIN pg_namespace n ON n.oid = extnamespace WHERE extname IN ('citext', 'cube', 'hstore')",
			"citext=extensions,cube=extensions,hstore=Odd one"},
		{"db_dst", "SELECT obj_description('extensions'::regnamespace)", "not in public"},
		{"db_dst", "SELECT convert_from(lo_get(4711), 'UTF8')", "large"},
		{"db_dst", "SELECT day FROM public.days", "2026-06-02"},
		{"db_dst", settings, `{TimeZone=Europe/Berlin,default_transaction_read_only=on,"search_path=app, public",work_mem=8MB}`},
		{"db_dst", "SELECT datconnlimit || shobj_description(oid, 'pg_database') FROM pg_database WHERE datname = current_database()", "7it's; mine"},
		{"db_dst", "SELECT pg_encoding_to_char(encoding) || datcollate || datctype || datistemplate FROM pg_database WHERE datname = 'Second'", "LATIN1CCtrue"},
		{"Second", "SELECT a FROM public.t", "é"},
		{"Second", settings, `{"search_path=\"x y\""}`},
	} {
		if got := pgtest.Exec(t, inDatabase(dst, tc.db), tc.sql); got != tc.want {
			t.Errorf("%s: %s\n got %s\nwant %s", tc.db, tc.sql, got, tc.want)
		}
	}

	// A template and a database with the same rights as postgres itself: all of them
	// are found again.
	var again bytes.Buffer
	if err := runAppCopy(context.Background(), "export", src, nil, &again); err != nil {
		t.Fatal(err)
	}
	pgtest.Exec(t, dst, "SET default_transaction_read_only TO off", "DROP TABLE public.plain CASCADE", "DROP MATERIALIZED VIEW public.days",
		`DROP EXTENSION hstore`, `DROP SCHEMA "Odd one"`, "DROP FUNCTION public.same", "DROP EXTENSION cube", "DROP EXTENSION citext CASCADE", "DROP SCHEMA extensions CASCADE", "SELECT lo_unlink(4711)")
	err := runAppCopy(context.Background(), "import", dst, &again, io.Discard)
	if err == nil || !strings.Contains(err.Error(), "Second is not empty") || !strings.Contains(err.Error(), "public.t") {
		t.Errorf("a template with a table is replaced: %v", err)
	}
}

// An import does not replace anything, so each kind of thing counts.
func TestServerImportNeedsAnEmptyDatabase(t *testing.T) {
	s := startServer(t)
	src := s.Resource("src")
	var dump bytes.Buffer
	if err := runAppCopy(context.Background(), "export", src, nil, &dump); err != nil {
		t.Fatal(err)
	}
	for i, tc := range []struct{ sql, want string }{
		{"CREATE TABLE a (id int)", "public.a"},
		{"CREATE VIEW v AS SELECT 1", "public.v"},
		{"CREATE SEQUENCE s", "public.s"},
		{"CREATE FUNCTION f() RETURNS int LANGUAGE sql AS 'SELECT 1'", "public.f"},
		{"CREATE TYPE e AS ENUM ('a')", "public.e"},
		{"CREATE DOMAIN d AS int", "public.d"},
		{"CREATE SCHEMA app", "schema app"},
		{"SELECT lo_create(4711)", "large object 4711"},
		{"CREATE EXTENSION citext", ""},
	} {
		dst := s.Resource(fmt.Sprintf("dst%d", i))
		pgtest.Exec(t, dst, tc.sql)
		err := runAppCopy(context.Background(), "import", dst, bytes.NewReader(dump.Bytes()), io.Discard)
		if tc.want == "" && err != nil || tc.want != "" && (err == nil || !strings.HasSuffix(err.Error(), "it has "+tc.want)) {
			t.Errorf("%s: %v", tc.sql, err)
		}
	}
}

// A new resource could not load these, so the export says so before it writes
// anything.
func TestServerExportRefusesWhatCannotBeLoaded(t *testing.T) {
	s := startServer(t)
	for i, tc := range []struct {
		name, admin, app, want string
	}{
		{"an extension that only an administrator can create", "CREATE EXTENSION dblink", "", "extension dblink"},
		{"an event trigger", "CREATE FUNCTION public.ev() RETURNS event_trigger LANGUAGE plpgsql AS 'BEGIN END'; CREATE EVENT TRIGGER watch ON ddl_command_end EXECUTE FUNCTION public.ev()", "", "event trigger watch"},
		{"a publication of every table", "CREATE PUBLICATION everything FOR ALL TABLES", "", "publication everything"},
		{"a publication of a schema", "CREATE PUBLICATION whole FOR TABLES IN SCHEMA public", "", "publication whole"},
		{"a subscription", "CREATE SUBSCRIPTION feed CONNECTION 'host=nowhere' PUBLICATION p WITH (connect = false)", "", "subscription feed"},
		{"a function in C", "CREATE FUNCTION public.low(text) RETURNS text LANGUAGE internal AS 'lower'", "", "function low"},
		{"a policy for a user", "", "CREATE ROLE analyst; CREATE TABLE t (id int); CREATE POLICY mine ON t TO analyst USING (true)", "policy mine on t"},
		{"a policy for the login", "", "CREATE TABLE t (id int); CREATE POLICY own ON t TO current_user USING (true)", "policy own on t"},
	} {
		name := fmt.Sprintf("src%d", i)
		src := s.Resource(name)
		if tc.admin != "" {
			s.Admin("db_"+name, tc.admin)
		}
		if tc.app != "" {
			pgtest.Exec(t, src, tc.app)
		}
		logAppCopy(t)
		var b bytes.Buffer
		err := runAppCopy(context.Background(), "export", src, nil, &b)
		if err == nil || !strings.Contains(err.Error(), "db_"+name+": ") || !strings.Contains(err.Error(), tc.want) || b.Len() != 0 {
			t.Errorf("%s: %v, %d bytes", tc.name, err, b.Len())
		}
	}
	// pg_dump finds this one.
	src := startServer(t).Resource("forced")
	pgtest.Exec(t, src, "CREATE TABLE t (id int)", "ALTER TABLE t ENABLE ROW LEVEL SECURITY", "ALTER TABLE t FORCE ROW LEVEL SECURITY")
	if err := runAppCopy(context.Background(), "export", src, nil, io.Discard); err == nil || !strings.Contains(err.Error(), "row-level security") {
		t.Errorf("forced row level security: %v", err)
	}
	// It stays after the test if the slot is not taken from it.
	s.Admin("db_src4", "ALTER SUBSCRIPTION feed SET (slot_name = NONE)", "DROP SUBSCRIPTION feed")
}

// What looks like the above and can be loaded.
func TestServerExportRefusesNothingElse(t *testing.T) {
	s, dstServer := startServer(t), startServer(t)
	src, dst := s.Resource("src"), dstServer.Resource("dst")
	pgtest.Exec(t, src, "CREATE TABLE t (id int)", "ALTER TABLE t ENABLE ROW LEVEL SECURITY", "CREATE POLICY everyone ON t USING (true)",
		"CREATE POLICY readers ON t TO pg_read_all_data USING (true)", "CREATE PUBLICATION p FOR TABLE t", "CREATE EXTENSION citext",
		"CREATE ROLE other", "GRANT other TO app_src", "GRANT CREATE ON SCHEMA public TO other", "SET ROLE other", "CREATE TABLE of_other (id int)",
		"INSERT INTO of_other VALUES (1)", "RESET ROLE", "CREATE TABLE of_app (id int)", "GRANT SELECT ON of_app TO other")
	pgtest.Exec(t, src, "CREATE AGGREGATE total(int) (sfunc = int4pl, stype = int, initcond = '0')",
		"CREATE TYPE span AS RANGE (subtype = float8, subtype_diff = float8mi)",
		"CREATE TABLE spans (s span)", "INSERT INTO spans VALUES ('[1,2]'), ('[3,5]')")
	if err := copyResource(t, src, dst); err != nil {
		t.Fatal(err)
	}
	if got := pgtest.Exec(t, dst, "SELECT count(*) FROM of_other", "SELECT string_agg(polname, ',' ORDER BY polname) FROM pg_policy", "SELECT pubname FROM pg_publication"); got != "1\neveryone,readers\np" {
		t.Errorf("the copy has %q", got)
	}
	if got := pgtest.Exec(t, dst, "SELECT total(upper(s)::int), span(1, 2) @> 1.5::float8 FROM spans"); got != "7|t" {
		t.Errorf("the aggregate and the range: %q", got)
	}
}

// An app can use all the connections of its login.
func TestServerExportWaitsForAConnection(t *testing.T) {
	s := startServer(t)
	src := s.Resource("src")
	was := connectRetryTimeout
	t.Cleanup(func() { connectRetryTimeout = was })
	take := func(seconds string) (free func()) {
		var apps []*exec.Cmd
		for range 20 {
			c := exec.Command("psql", src, "-c", "SELECT pg_sleep("+seconds+")")
			if err := c.Start(); err != nil {
				t.Fatal(err)
			}
			apps = append(apps, c)
		}
		for range 100 {
			if s.Admin("postgres", "SELECT count(*) FROM pg_stat_activity WHERE usename = 'app_src'") == "20" {
				break
			}
			time.Sleep(50 * time.Millisecond)
		}
		return func() {
			s.Admin("postgres", "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE usename = 'app_src'")
			for _, c := range apps {
				_ = c.Wait()
			}
		}
	}
	free := take("2")
	if err := runAppCopy(context.Background(), "export", src, nil, io.Discard); err != nil {
		t.Errorf("the app needed its connections for 2 seconds: %v", err)
	}
	free()

	connectRetryTimeout = 300 * time.Millisecond
	free = take("60")
	defer free()
	err := runAppCopy(context.Background(), "export", src, nil, io.Discard)
	if err == nil || !strings.Contains(err.Error(), "too many connections") || !strings.Contains(err.Error(), "scale it to 0") {
		t.Errorf("no free connection: %v", err)
	}
}

// Only the postgres of the image has it.
func TestServerExportRefusesTimescaleDB(t *testing.T) {
	s := startServer(t)
	s.NeedsExtension("timescaledb")
	src := s.Resource("src")
	pgtest.Exec(t, src, "CREATE EXTENSION timescaledb")
	err := runAppCopy(context.Background(), "export", src, nil, io.Discard)
	if err == nil || !strings.Contains(err.Error(), "extension timescaledb") {
		t.Errorf("error %v", err)
	}
}

func TestServerExportFindsEveryDatabase(t *testing.T) {
	s := startServer(t)
	src := s.Resource("src")
	for _, tc := range []struct{ create, drop, want string }{
		{`CREATE DATABASE "Postgres"`, `DROP DATABASE "Postgres"`, `"Postgres"`},
		{`CREATE DATABASE "Template1"`, `DROP DATABASE "Template1"`, `"Template1"`},
		{`CREATE DATABASE " shop"`, `DROP DATABASE " shop"`, `" shop"`},
		{"CREATE DATABASE \"a\nb\"", "DROP DATABASE \"a\nb\"", `"a\nb"`},
		{"CREATE DATABASE closed ALLOW_CONNECTIONS false", "DROP DATABASE closed", "closed"},
	} {
		pgtest.Exec(t, src, tc.create)
		err := runAppCopy(context.Background(), "export", src, nil, io.Discard)
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: %v", tc.create, err)
		}
		pgtest.Exec(t, src, tc.drop)
	}
}

// The login has another name in the new resource, and what it may do goes along.
func TestServerCopyKeepsThePrivileges(t *testing.T) {
	s, dstServer := startServer(t), startServer(t)
	src, dst := s.Resource("src"), dstServer.Resource("dst")
	pgtest.Exec(t, src, `CREATE ROLE "other TO app_src"`, "CREATE ROLE ro_0123456789abcdef",
		"ALTER DEFAULT PRIVILEGES REVOKE EXECUTE ON FUNCTIONS FROM PUBLIC", "ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO pg_monitor",
		"CREATE TABLE audit (id int, who text)", "REVOKE UPDATE, DELETE ON audit FROM current_user", "GRANT SELECT ON audit TO ro_0123456789abcdef",
		`GRANT SELECT (who) ON audit TO "other TO app_src"`,
		// These names are not a login.
		`CREATE TABLE "app_src TO app_src" (app_src int)`, `REVOKE TRUNCATE ON "app_src TO app_src" FROM app_src`,
		"CREATE TABLE app_src (id int)", "GRANT SELECT ON app_src TO PUBLIC", "GRANT INSERT ON app_src TO app_src WITH GRANT OPTION",
		"CREATE FUNCTION app_src(app_src int) RETURNS text LANGUAGE sql AS $$ SELECT 'GRANT x TO app_src; REVOKE x FROM app_src' $$")
	logged := logAppCopy(t)
	if err := copyResource(t, src, dst); err != nil {
		t.Fatal(err)
	}
	pgtest.Exec(t, src, `REVOKE ALL (who) ON audit FROM "other TO app_src"`, "REVOKE ALL ON audit FROM ro_0123456789abcdef")
	for _, sql := range []string{
		"SELECT defaclobjtype, defaclnamespace::regnamespace, (SELECT string_agg(replace(a::text, current_user, 'me'), ' ' ORDER BY replace(a::text, current_user, 'me')) FROM unnest(defaclacl) a) FROM pg_default_acl ORDER BY 1",
		"SELECT relname, (SELECT string_agg(replace(a::text, current_user, 'me'), ' ' ORDER BY replace(a::text, current_user, 'me')) FROM unnest(relacl) a) FROM pg_class WHERE relkind = 'r' AND relnamespace = 'public'::regnamespace ORDER BY 1",
		"SELECT proname, prosrc, (SELECT string_agg(replace(a::text, current_user, 'me'), ' ' ORDER BY replace(a::text, current_user, 'me')) FROM unnest(proacl) a) FROM pg_proc WHERE proname = 'app_src'",
		"SELECT has_table_privilege('audit', 'UPDATE'), has_table_privilege('audit', 'INSERT')",
	} {
		if got, want := pgtest.Exec(t, dst, sql), pgtest.Exec(t, src, sql); got != want || want == "" {
			t.Errorf("%s\n got %s\nwant %s", sql, got, want)
		}
	}
	if got := logged.String(); !strings.Contains(got, "WARNING: db_dst: ") || !strings.Contains(got[strings.Index(got, "db_dst: "):], "other TO app_src") || strings.Contains(got, "ro_") {
		t.Errorf("warnings: %s", got)
	}
}

// What is not an object of a database is not in a dump of one. The job says so.
func TestServerCopySaysWhatItLeavesOut(t *testing.T) {
	s, dstServer := startServer(t), startServer(t)
	src, dst := s.Resource("src"), dstServer.Resource("dst")
	pgtest.Exec(t, src, "CREATE ROLE analyst", "CREATE ROLE ro_0123456789abcdef",
		"ALTER ROLE app_src SET statement_timeout TO '31s'",
		"ALTER ROLE analyst IN DATABASE db_src SET work_mem TO '9MB'",
		// The main database of a new resource is there already.
		"CREATE DATABASE other", "CREATE TABLE t (id int)")
	s.Admin("postgres", "ALTER DATABASE db_src SET log_statement TO 'all'", "ALTER DATABASE db_src SET app.jwt_secret TO 'topsecret'", "CREATE ROLE \"bell\a\x1b[2J\nWARNING: x\"")
	logged := logAppCopy(t)
	var b bytes.Buffer
	if err := runAppCopy(context.Background(), "export", src, nil, &b); err != nil {
		t.Fatal(err)
	}
	if got := logged.String(); !strings.Contains(got, "analyst") || !strings.Contains(got, "statement_timeout") || strings.Contains(got, "31s") || strings.Contains(got, "ro_") || strings.Count(got, "\n") != 2 || strings.ContainsAny(got, "\a\x1b") || !strings.Contains(got, "bell") {
		t.Errorf("the export says:\n%s", got)
	}
	logged.Reset()
	if err := runAppCopy(context.Background(), "import", dst, &b, io.Discard); err != nil {
		t.Fatal(err)
	}
	if got := logged.String(); !strings.Contains(got, "db_dst: ") || !strings.Contains(got, "log_statement") || !strings.Contains(got, "app.jwt_secret") || strings.Contains(got, "topsecret") || !strings.Contains(got, "analyst") || strings.Count(got, "WARNING: ") != 3 {
		t.Errorf("the import says:\n%s", got)
	}
}

// The main database of a new resource has the collation of its server.
func TestServerImportSaysThatTheCollationIsAnother(t *testing.T) {
	s, dstServer := startServer(t), startServer(t)
	src, dst := s.Resource("src"), dstServer.Resource("dst")
	pgtest.Exec(t, src, "CREATE DATABASE other")
	pgtest.Exec(t, inDatabase(src, "other"), "DROP DATABASE db_src", "CREATE DATABASE db_src TEMPLATE template0 LOCALE 'C'")
	logged := logAppCopy(t)
	if err := copyResource(t, src, dst); err != nil {
		t.Fatal(err)
	}
	if got := logged.String(); !strings.Contains(got, "LOCALE = 'C', ") || !strings.Contains(got, "'C.UTF-8'. ") || strings.Contains(got, "other: ") {
		t.Errorf("warnings: %q", got)
	}
}

// The main database of a new resource has pgcrypto and uuid-ossp in public, and only an
// administrator can move them.
func TestServerExportKnowsTheExtensionsOfANewResource(t *testing.T) {
	s, dstServer := startServer(t), startServer(t)
	src, dst := s.Resource("src"), dstServer.Resource("dst")
	inExtensions := []string{"CREATE SCHEMA extensions", "CREATE EXTENSION pgcrypto SCHEMA extensions",
		"CREATE TABLE tokens (token bytea DEFAULT extensions.gen_random_bytes(8))"}
	pgtest.Exec(t, src, append([]string{"CREATE DATABASE other", "DROP SCHEMA public CASCADE", "CREATE SCHEMA public"}, inExtensions...)...)
	pgtest.Exec(t, src, `CREATE EXTENSION "uuid-ossp" SCHEMA extensions`)
	pgtest.Exec(t, inDatabase(src, "other"), inExtensions...)
	err := runAppCopy(context.Background(), "export", src, nil, io.Discard)
	if err == nil || !strings.Contains(err.Error(), "CREATE EXTENSION pgcrypto SCHEMA public") || !strings.Contains(err.Error(), `CREATE EXTENSION "uuid-ossp" SCHEMA public`) || !strings.HasPrefix(err.Error(), "db_src: ") {
		t.Errorf("pgcrypto in another schema: %v", err)
	}
	pgtest.Exec(t, src, `DROP EXTENSION "uuid-ossp"`)
	// A dump of an older plugin. Nothing fails while it is loaded: only the body of a
	// function has the schema.
	src2 := s.Resource("src2")
	pgtest.Exec(t, src2, "DROP SCHEMA public CASCADE", "CREATE SCHEMA public", "CREATE SCHEMA extensions", "CREATE EXTENSION pgcrypto SCHEMA extensions",
		"CREATE FUNCTION token() RETURNS bytea LANGUAGE plpgsql AS 'BEGIN RETURN extensions.gen_random_bytes(8); END'")
	var body bytes.Buffer
	if err := (&appDump{}).DumpDatabase(context.Background(), src2, "db_src2", &body); err != nil {
		t.Fatal(err)
	}
	function := body.Bytes()
	err = (&appDump{}).RestoreDatabase(context.Background(), dstServer.Resource("dst2"), "db_dst2", bytes.NewReader(function))
	if err == nil || !strings.Contains(err.Error(), "the extension pgcrypto is in the schema public here") {
		t.Errorf("import of a function that names the schema: %v", err)
	}
	// pg:restore puts it in the log and goes on.
	restored := logRestore(t)
	if err := (execDump{}).RestoreDatabase(context.Background(), inDatabase(dstServer.Resource("dst3"), "db_dst3"), "db_dst3", bytes.NewReader(function)); err != nil || !strings.Contains(strings.Join(restored(), ""), "the extension pgcrypto is in the schema public here") {
		t.Errorf("restore of a function that names the schema: %v, log %q", err, restored())
	}
	dstServer.Admin("postgres", "DROP DATABASE db_dst3")
	dstServer.Admin("postgres", "DROP DATABASE db_dst2")
	s.Admin("postgres", "DROP DATABASE db_src2")
	var old bytes.Buffer
	if err := (&appDump{}).DumpDatabase(context.Background(), src, "db_src", &old); err != nil {
		t.Fatal(err)
	}
	err = (&appDump{}).RestoreDatabase(context.Background(), dst, "db_dst", &old)
	if err == nil || !strings.Contains(err.Error(), "the extension pgcrypto is in the schema public here, and the dump has it in extensions") {
		t.Errorf("import of pgcrypto in another schema: %v", err)
	}
	pgtest.Exec(t, dst, "DROP SCHEMA extensions CASCADE")

	// What the error says.
	pgtest.Exec(t, src, "DROP EXTENSION pgcrypto CASCADE", "CREATE EXTENSION pgcrypto SCHEMA public", "ALTER TABLE tokens ALTER token SET DEFAULT gen_random_bytes(8)",
		"CREATE EXTENSION citext SCHEMA extensions")
	if err := copyResource(t, src, dst); err != nil {
		t.Fatal(err)
	}
	const where = "SELECT string_agg(extname || '=' || nspname, ',' ORDER BY extname) FROM pg_extension e JOIN pg_namespace n ON n.oid = extnamespace WHERE extname IN ('citext', 'pgcrypto')"
	if got := pgtest.Exec(t, dst, where); got != "citext=extensions,pgcrypto=public" {
		t.Error(got)
	}
	if got := pgtest.Exec(t, inDatabase(dst, "other"), where, "INSERT INTO tokens DEFAULT VALUES", "SELECT length(token) FROM tokens"); got != "pgcrypto=extensions\n8" {
		t.Error(got)
	}

	// A function with the name of one of theirs.
	pgtest.Exec(t, src, "DROP EXTENSION pgcrypto CASCADE", "CREATE FUNCTION digest(a text, b text) RETURNS text LANGUAGE sql AS 'SELECT a'",
		"CREATE FUNCTION digest(a text) RETURNS text LANGUAGE sql AS 'SELECT a'")
	err = runAppCopy(context.Background(), "export", src, nil, io.Discard)
	if err == nil || !strings.Contains(err.Error(), "function digest(text,text)") || strings.Contains(err.Error(), "digest(text),") {
		t.Errorf("a function of its own: %v", err)
	}
	pgtest.Exec(t, src, "DROP FUNCTION digest(text, text)")
	if err := runAppCopy(context.Background(), "export", src, nil, io.Discard); err != nil {
		t.Error(err)
	}
	have := s.Admin("db_src", "DROP EXTENSION IF EXISTS pgcrypto", `CREATE EXTENSION pgcrypto`, `CREATE EXTENSION "uuid-ossp"`,
		"SELECT string_agg(quote_literal(p.proname || '(' || oidvectortypes(p.proargtypes) || ')'), ', ' ORDER BY p.proname || '(' || oidvectortypes(p.proargtypes) || ')' COLLATE \"C\") FROM pg_proc p JOIN pg_depend d ON d.objid = p.oid AND d.deptype = 'e' JOIN pg_extension e ON e.oid = d.refobjid WHERE extname IN ('pgcrypto', 'uuid-ossp')")
	if have != instanceFunctions {
		t.Errorf("the extensions have\n%s\nand not\n%s", have, instanceFunctions)
	}
}

// An extension that a new resource has in another schema than the source.
func TestServerImportNamesTheExtensionThatIsMissing(t *testing.T) {
	s, dstServer := startServer(t), startServer(t)
	src, dst := s.Resource("src"), dstServer.Resource("dst")
	pgtest.Exec(t, src, "CREATE EXTENSION citext", "CREATE TABLE t (a citext)")
	var b bytes.Buffer
	if err := runAppCopy(context.Background(), "export", src, nil, &b); err != nil {
		t.Fatal(err)
	}
	// The administrator of the other cluster took the right to create one.
	dstServer.Admin("db_dst", "ALTER DATABASE db_dst OWNER TO postgres", "GRANT CONNECT ON DATABASE db_dst TO app_dst", "GRANT CREATE ON SCHEMA public TO app_dst")
	err := runAppCopy(context.Background(), "import", dst, &b, io.Discard)
	if err == nil || !strings.Contains(err.Error(), "citext") || !strings.Contains(err.Error(), "permission denied to create extension") {
		t.Errorf("error %v", err)
	}
}

// The login cannot move or drop the extensions of the administrator, but they go along
// with a schema that it renames.
func TestServerCopyOfARenamedPublicSchema(t *testing.T) {
	s, dstServer := startServer(t), startServer(t)
	src, dst := s.Resource("src"), dstServer.Resource("dst")
	rename := []string{"CREATE TABLE old (id int)", "ALTER SCHEMA public RENAME TO legacy", "CREATE SCHEMA public", "CREATE TABLE new (id int)"}
	pgtest.Exec(t, src, "CREATE DATABASE other")
	pgtest.Exec(t, inDatabase(src, "other"), rename...)
	pgtest.Exec(t, inDatabase(src, "other"), "CREATE VIEW slow AS SELECT queryid FROM legacy.pg_stat_statements", "CREATE VIEW pg_stat_statements AS SELECT 'own' AS whose")
	logged := logAppCopy(t)
	if err := copyResource(t, src, dst); err != nil {
		t.Fatal(err)
	}
	if got := pgtest.Exec(t, inDatabase(dst, "other"), "SELECT count(*), (SELECT whose FROM public.pg_stat_statements), to_regclass('public.slow'), has_schema_privilege('pg_monitor', 'legacy', 'USAGE') FROM legacy.old, public.new"); got != "0|own|slow|t" {
		t.Error(got)
	}
	if got := logged.String(); got != "" {
		t.Errorf("warnings: %q", got)
	}

	// The schema cannot be renamed there.
	pgtest.Exec(t, inDatabase(src, "other"), "DROP VIEW slow, pg_stat_statements")
	var b bytes.Buffer
	if err := (&appDump{}).DumpDatabase(context.Background(), src, "other", &b); err != nil {
		t.Fatal(err)
	}
	dst2 := dstServer.Resource("dst2")
	pgtest.Exec(t, dst2, "CREATE SCHEMA legacy")
	if err := (&appDump{}).RestoreDatabase(context.Background(), dst2, "db_dst2", &b); err != nil {
		t.Fatal(err)
	}
	if got := logged.String(); !strings.Contains(got, "WARNING: db_dst2: the extension pg_stat_statements is in the schema public here") || strings.Count(got, "WARNING: ") != 1 {
		t.Errorf("warnings: %q", got)
	}

	pgtest.Exec(t, src, rename[:2]...)
	const first, back = "rename or drop the schema public that is there now", "(ALTER SCHEMA legacy RENAME TO public)"
	err := runAppCopy(context.Background(), "export", src, nil, io.Discard)
	if err == nil || strings.Count(err.Error(), back) != 2 || strings.Contains(err.Error(), first) || strings.Contains(err.Error(), "CREATE EXTENSION") || strings.Contains(err.Error(), "pg_stat_statements") {
		t.Errorf("a renamed schema: %v", err)
	}
	pgtest.Exec(t, src, rename[2:]...)
	err = runAppCopy(context.Background(), "export", src, nil, io.Discard)
	if err == nil || strings.Count(err.Error(), back) != 2 || strings.Count(err.Error(), first) != 2 {
		t.Errorf("a renamed schema and a new one: %v", err)
	}
	pgtest.Exec(t, src, "ALTER SCHEMA public RENAME TO app", "ALTER SCHEMA legacy RENAME TO public")
	if err := runAppCopy(context.Background(), "export", src, nil, io.Discard); err != nil {
		t.Error(err)
	}
}

// The login can give a database to another role, and has its own privileges there.
func TestServerCopyOfADatabaseOfAnotherRole(t *testing.T) {
	for _, given := range []string{"db_src", "other"} {
		s, dstServer := startServer(t), startServer(t)
		src, dst := s.Resource("src"), dstServer.Resource("dst")
		pgtest.Exec(t, src, "CREATE ROLE team", "GRANT team TO app_src", "CREATE DATABASE other")
		for _, db := range []string{"db_src", "other"} {
			pgtest.Exec(t, inDatabase(src, db), "CREATE TABLE audit (id int)", "REVOKE UPDATE ON audit FROM current_user",
				"ALTER ROLE app_src IN DATABASE "+db+" SET work_mem TO '9MB'", "ALTER ROLE team IN DATABASE "+db+" SET work_mem TO '7MB'")
		}
		pgtest.Exec(t, src, "ALTER DATABASE "+given+" OWNER TO team")
		logged := logAppCopy(t)
		if err := copyResource(t, src, dst); err != nil {
			t.Fatal(err)
		}
		for _, db := range []string{"db_dst", "other"} {
			if got := pgtest.Exec(t, inDatabase(dst, db), "SELECT has_table_privilege('audit', 'UPDATE'), has_table_privilege('audit', 'INSERT'), current_setting('work_mem')"); got != "f|t|9MB" {
				t.Errorf("%s of team: privileges and setting in %s: %s", given, db, got)
			}
		}
		if got := logged.String(); strings.Count(got, "the settings of the users team for") != 2 || strings.Contains(got, "app_src") {
			t.Errorf("%s of team: warnings: %q", given, got)
		}
		if given == "db_src" {
			continue
		}

		// An export of an older plugin does not have the login: it is the owner of the
		// main database, which comes first.
		old, dst2 := &appDump{}, dstServer.Resource("dst2")
		dstServer.Admin("postgres", "DROP DATABASE other")
		for _, db := range [][2]string{{"db_src", "db_dst2"}, {"other", "other"}} {
			var b bytes.Buffer
			if err := old.DumpDatabase(context.Background(), src, db[0], &b); err != nil {
				t.Fatal(err)
			}
			if err := old.RestoreDatabase(context.Background(), dst2, db[1], &b); err != nil {
				t.Fatal(err)
			}
			if got := pgtest.Exec(t, inDatabase(dst2, db[1]), "SELECT has_table_privilege('audit', 'UPDATE'), current_setting('work_mem')"); got != "f|9MB" {
				t.Errorf("an older export: privileges and setting in %s: %s", db[1], got)
			}
		}
	}
}
