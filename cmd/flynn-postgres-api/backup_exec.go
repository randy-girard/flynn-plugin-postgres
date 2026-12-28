package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/randy-girard/flynn-plugin-postgres"
	"github.com/randy-girard/flynn/pkg/pluginui"
	"github.com/randy-girard/flynn/pkg/tenantbackup"
)

const listBackupDatabasesSQL = `SELECT datname FROM pg_database WHERE datallowconn AND NOT datistemplate AND datname <> 'postgres' ORDER BY datname`

type execDump struct{}

func (execDump) ListDatabases(ctx context.Context, connURL string) ([]string, error) {
	db, err := connDatabase(connURL)
	if err != nil {
		return nil, err
	}
	cmd, err := postgres.PsqlStatement(connURL, db, "-t", "-A", "-c", listBackupDatabasesSQL)
	if err != nil {
		return nil, err
	}
	var stdout bytes.Buffer
	if err := runPG(ctx, cmd, nil, &stdout); err != nil {
		return nil, err
	}
	var names []string
	for _, line := range strings.Split(stdout.String(), "\n") {
		line = strings.TrimSpace(line)
		if line != "" {
			names = append(names, line)
		}
	}
	return names, nil
}

func (execDump) DumpDatabase(ctx context.Context, connURL, database string, w io.Writer) error {
	cmd, err := postgres.PgDumpCommand(connURL, database)
	if err != nil {
		return err
	}
	return runPG(ctx, cmd, nil, w)
}

func (execDump) RestoreDatabase(ctx context.Context, connURL, database string, r io.Reader) error {
	created, err := ensureDatabase(ctx, connURL, database, "")
	if err == nil {
		err = restoreArchive(ctx, connURL, database, r, restoreData)
	}
	return restoreFailed(database, created, err)
}

// ensureDatabase creates database unless it exists. options are those of a
// postgres.DumpDatabase, or empty.
func ensureDatabase(ctx context.Context, connURL, database, options string) (created bool, err error) {
	db, err := connDatabase(connURL)
	if err != nil {
		return false, err
	}
	stmts, err := postgres.RecreateDatabaseSQL(database)
	if err != nil {
		return false, err
	}
	tries, err := postgres.CreateDatabaseLikeSQL(database, options)
	if err != nil {
		return false, err
	}
	for _, sql := range tries {
		create, cmdErr := postgres.PsqlStatement(connURL, db, "-c", sql)
		if cmdErr != nil {
			return false, cmdErr
		}
		if err = runPG(ctx, create, nil, io.Discard); !postgres.TemplateDiffers(err) {
			break
		}
	}
	created = err == nil
	if err != nil && !strings.Contains(strings.ToLower(err.Error()), "already exists") {
		return false, err
	}
	// Close the database to PUBLIC whether this call or an earlier one made it.
	var isolate []string
	for _, sql := range stmts[1:] {
		isolate = append(isolate, "-c", sql)
	}
	revoke, err := postgres.PsqlStatement(connURL, db, isolate...)
	if err != nil {
		return created, err
	}
	return created, runPG(ctx, revoke, nil, io.Discard)
}

// restoreArchive runs pg_restore into database without the dump's EXTENSION
// entries, which the instance login cannot drop or comment on. The dump is
// read more than once (TOC, then data), so it has to be a file. Skipped
// extensions are created IF NOT EXISTS first, in the schema that they had; one
// the login may not create is left to fail the restore if anything needs it.
// load runs pg_restore with the entries in the file list: restoreData, or
// loadData for an empty database.
func restoreArchive(ctx context.Context, connURL, database string, r io.Reader, load func(ctx context.Context, connURL, database, archive, list string) error) error {
	dir, err := os.MkdirTemp("", "flynn-postgres-restore-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	archive, err := archiveFile(dir, r)
	if err != nil {
		return err
	}
	return restoreFile(ctx, connURL, database, dir, archive, "", load, func(msg string) { restoreLog.Warn(msg, "database", database) })
}

// restoreFile is restoreArchive for a file. Its own files go into dir, and warn gets
// what does not fail the restore. The login of connURL gets the privileges of owner, the
// login of the source, unless that is empty.
func restoreFile(ctx context.Context, connURL, database, dir, archive, owner string, load func(ctx context.Context, connURL, database, archive, list string) error, warn func(string)) error {
	var toc bytes.Buffer
	if err := runPG(ctx, postgres.PgRestoreListCommand(archive), nil, &toc); err != nil {
		return err
	}
	exts, err := dumpExtensions(ctx, dir, archive, toc.String())
	if err != nil {
		return err
	}
	listPath := filepath.Join(dir, "list")
	if err := os.WriteFile(listPath, []byte(postgres.RestoreTOCList(toc.String(), exts)), 0600); err != nil {
		return err
	}
	if owner != "" {
		renamePublic(ctx, connURL, database, exts)
	}
	var missing []string
	for _, ext := range exts {
		var args []string
		for _, sql := range ext.SQL {
			args = append(args, "-c", sql)
		}
		create, err := postgres.PsqlStatement(connURL, database, args...)
		if err != nil {
			return err
		}
		if err := runPG(ctx, create, nil, io.Discard); err != nil {
			missing = append(missing, fmt.Sprintf("the extension %s could not be created: %s", ext.Name, err))
		}
	}
	elsewhere, err := movedExtensions(ctx, connURL, database, exts)
	if err != nil {
		return err
	}
	var wrong []string
	for _, ext := range elsewhere {
		// The source cannot be changed for pg_stat_statements. The load fails if a view
		// needs it where it was.
		if owner == "" || ext.name == "pg_stat_statements" {
			missing = append(missing, ext.where)
		} else {
			wrong = append(wrong, ext.where)
		}
	}
	if len(wrong) > 0 {
		return fmt.Errorf("%s. The login of an app cannot move it. Create it in that schema in the source, and export again", strings.Join(wrong, "; "))
	}
	if err := load(ctx, connURL, database, archive, listPath); err != nil {
		if len(missing) > 0 {
			return fmt.Errorf("%w\n%s", err, strings.Join(missing, "\n"))
		}
		return err
	}
	for _, m := range missing {
		warn(m)
	}
	// The data is in place. A privilege that the server refuses does not fail the
	// restore, but a restore that could not run the GRANTs at all did not work.
	deadline := time.Now().Add(connectRetryTimeout)
	var missingRoles []string
	err = whenConnected(ctx, deadline, func() (err error) {
		missingRoles, err = restorePrivileges(ctx, connURL, database, dir, archive, toc.String(), owner)
		return err
	})
	readersErr := whenConnected(ctx, deadline, func() error { return grantFollowerReaders(ctx, connURL, database) })
	for _, err := range []error{err, readersErr} {
		if pgConnectionFailed(err) {
			return &restoreChanged{"has the data of the dump, but the GRANTs that say who may read it did not run. Run them yourself, or restore again when the instance has a free connection, which also replaces everything written since this restore", err}
		}
	}
	if err != nil {
		warn("restored the data, but not every privilege: " + err.Error())
	}
	// A restore into the instance of the dump loses only what a dropped user could do.
	if owner != "" && len(missingRoles) > 0 {
		warn(fmt.Sprintf("what the users %s may do is left out: this resource does not have them", strings.Join(missingRoles, ", ")))
	}
	if readersErr != nil {
		warn("grant the followers' logins after a restore: " + readersErr.Error())
	}
	return nil
}

const extensionSchemasSQL = `SELECT unnest(ARRAY[e.extname, n.nspname]) FROM pg_extension e JOIN pg_namespace n ON n.oid = e.extnamespace`

// renamePublic does to an empty database what the app did to the source: only a new name
// for the schema public takes pg_stat_statements, which belongs to the administrator, to
// another schema. If the server refuses it, movedExtensions finds the extension.
func renamePublic(ctx context.Context, connURL, database string, exts []postgres.DumpExtension) {
	for _, ext := range exts {
		if ext.Name != "pg_stat_statements" || ext.Schema == "public" {
			continue
		}
		// One argument is one transaction.
		cmd, err := postgres.PsqlStatement(connURL, database, "-c", `ALTER SCHEMA public RENAME TO "`+strings.ReplaceAll(ext.Schema, `"`, `""`)+`"; CREATE SCHEMA public`)
		if err == nil {
			runPG(ctx, cmd, nil, io.Discard)
		}
	}
}

type movedExtension struct{ name, where string }

// movedExtensions says which of exts the database has in another schema than the dump:
// what names one with its schema then does not work.
func movedExtensions(ctx context.Context, connURL, database string, exts []postgres.DumpExtension) ([]movedExtension, error) {
	if len(exts) == 0 {
		return nil, nil
	}
	rows, err := queryRows(ctx, connURL, database, extensionSchemasSQL)
	if err != nil {
		return nil, err
	}
	var moved []movedExtension
	for i := 0; i+1 < len(rows); i += 2 {
		for _, ext := range exts {
			if ext.Name == rows[i] && ext.Schema != rows[i+1] {
				moved = append(moved, movedExtension{ext.Name, fmt.Sprintf("the extension %s is in the schema %s here, and the dump has it in %s", ext.Name, rows[i+1], ext.Schema)})
			}
		}
	}
	return moved, nil
}

// dumpExtensions reads the extensions of a dump with the table of contents toc.
func dumpExtensions(ctx context.Context, dir, archive, toc string) ([]postgres.DumpExtension, error) {
	list := postgres.ExtensionsTOCList(toc)
	if list == "" {
		return nil, nil
	}
	script, err := dumpScript(ctx, dir, "extensions", list, func(list, out string) postgres.PGCommand {
		return postgres.PgRestoreExtensionsCommand(archive, list, out)
	})
	return postgres.DumpExtensions(toc, script), err
}

// dumpScript returns the SQL that cmd writes for the entries in list. name is for
// its files in dir.
func dumpScript(ctx context.Context, dir, name, list string, cmd func(list, out string) postgres.PGCommand) (string, error) {
	listPath, sqlPath := filepath.Join(dir, name+".list"), filepath.Join(dir, name+".sql")
	if err := os.WriteFile(listPath, []byte(list), 0600); err != nil {
		return "", err
	}
	if err := runPG(ctx, cmd(listPath, sqlPath), nil, io.Discard); err != nil {
		return "", err
	}
	script, err := os.ReadFile(sqlPath)
	return string(script), err
}

// Tests shorten these.
var (
	connectRetryWait    = 250 * time.Millisecond
	connectRetryTimeout = time.Minute
)

// whenConnected runs fn again while the server refuses its connection: the
// login has 20 of them, and the app that waited for the restore wants them all.
func whenConnected(ctx context.Context, deadline time.Time, fn func() error) error {
	return connectAgain(ctx, deadline, pgConnectionFailed, fn)
}

// connectAgain runs fn again while it returns an error for which refused is true.
func connectAgain(ctx context.Context, deadline time.Time, refused func(error) bool, fn func() error) error {
	for {
		err := fn()
		if err == nil || !refused(err) || time.Now().After(deadline) {
			return err
		}
		select {
		case <-ctx.Done():
			return err
		case <-time.After(connectRetryWait):
		}
	}
}

// archiveFile returns the path of the dump r: an upload is a file already,
// any other one is copied into dir.
func archiveFile(dir string, r io.Reader) (string, error) {
	if up, ok := r.(*pluginui.DumpUpload); ok {
		return up.Name(), nil
	}
	path := filepath.Join(dir, "dump")
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return "", err
	}
	if r != nil {
		if _, err := io.Copy(f, r); err != nil {
			f.Close()
			return "", err
		}
	}
	return path, f.Close()
}

// restorePrivileges runs the dump's GRANTs one by one after the data is in
// place. It returns the roles in them that do not exist here, apart from the logins of
// followers: a follower has its own here.
func restorePrivileges(ctx context.Context, connURL, database, dir, archive, toc, owner string) (missing []string, err error) {
	list := postgres.PrivilegesTOCList(toc)
	if list == "" {
		return nil, nil
	}
	u, err := url.Parse(connURL)
	if err != nil || u.User == nil {
		return nil, fmt.Errorf("missing postgres URL")
	}
	script, err := dumpScript(ctx, dir, "privileges", list, func(list, out string) postgres.PGCommand {
		return postgres.PgRestorePrivilegesCommand(archive, list, out)
	})
	if err != nil {
		return nil, err
	}
	batches, skipped := postgres.PrivilegeStatements(script)
	var errs []error
	if skipped > 0 {
		errs = append(errs, fmt.Errorf("%d statements in the dump are not privileges", skipped))
	}
	for _, stmts := range batches {
		if owner != "" {
			for i := range stmts {
				stmts[i] = postgres.RenameRole(stmts[i], owner, u.User.Username())
			}
		}
		cmd, err := postgres.PsqlStatements(connURL, database, stmts)
		if err != nil {
			return nil, err
		}
		stderr, err := runPGStatements(ctx, cmd)
		if err != nil {
			return nil, errors.Join(append(errs, err)...)
		}
		errs = append(errs, postgres.PrivilegeErrors(stderr))
		for _, role := range postgres.MissingRoles(stderr) {
			if !followerLoginRE.MatchString(role) && !slices.Contains(missing, role) {
				missing = append(missing, role)
			}
		}
	}
	return missing, errors.Join(errs...)
}

var followerLoginRE = regexp.MustCompile(`^ro_[0-9a-f]{16}$`)

const followerReadersSQL = `SELECT rolname FROM pg_roles WHERE rolname ~ '^ro_[0-9a-f]{16}$'`

// grantFollowerReaders gives the followers' logins their access to database
// again: a follower made after the dump is not in its GRANTs, and a database
// that the restore created has no access for anyone.
func grantFollowerReaders(ctx context.Context, connURL, database string) error {
	u, err := url.Parse(connURL)
	if err != nil || u.User == nil {
		return fmt.Errorf("missing postgres URL")
	}
	query, err := postgres.PsqlStatement(connURL, database, "-t", "-A", "-c", followerReadersSQL)
	if err != nil {
		return err
	}
	var out bytes.Buffer
	if err := runPG(ctx, query, nil, &out); err != nil {
		return err
	}
	var errs []error
	for _, name := range strings.Fields(out.String()) {
		connect, err := postgres.GrantReaderDatabaseSQL(name, database)
		if err != nil {
			return err
		}
		read, err := postgres.FollowerReaderGrantSQL(name, u.User.Username())
		if err != nil {
			return err
		}
		cmd, err := postgres.PsqlStatement(connURL, database, "-c", connect, "-c", read, "-c", postgres.FollowerReaderOwnersSQL())
		if err != nil {
			return err
		}
		errs = append(errs, runPG(ctx, cmd, nil, io.Discard))
	}
	return errors.Join(errs...)
}

func connDatabase(connURL string) (string, error) {
	u, err := url.Parse(strings.TrimSpace(connURL))
	if err != nil || u.Host == "" {
		return "", fmt.Errorf("missing postgres URL")
	}
	db := strings.Trim(u.Path, "/")
	if db == "" {
		return "", fmt.Errorf("missing postgres database")
	}
	return db, nil
}

// runPG runs one psql, pg_dump, or pg_restore command. Tests replace it.
var runPG = func(ctx context.Context, cmd postgres.PGCommand, stdin io.Reader, stdout io.Writer) error {
	_, err := execPG(ctx, cmd, stdin, stdout)
	return err
}

// runPGStatements runs a psql command that goes on after errors, and returns
// what psql printed about them. Tests replace it.
var runPGStatements = func(ctx context.Context, cmd postgres.PGCommand) (string, error) {
	return execPG(ctx, cmd, nil, io.Discard)
}

// waitDelay is how long the output of a command may take after its end. Tests
// shorten it.
var waitDelay = 5 * time.Second

// execPG runs cmd and returns its stderr without the password.
func execPG(ctx context.Context, cmd postgres.PGCommand, stdin io.Reader, stdout io.Writer) (string, error) {
	if len(cmd.Args) == 0 {
		return "", fmt.Errorf("missing postgres command")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	c := exec.CommandContext(ctx, cmd.Args[0], cmd.Args[1:]...)
	c.Env = pgToolEnv(os.Environ())
	if cmd.Password != "" {
		c.Env = append(c.Env, "PGPASSWORD="+cmd.Password)
	}
	if os.Getenv("PGCONNECT_TIMEOUT") == "" {
		c.Env = append(c.Env, "PGCONNECT_TIMEOUT=10")
	}
	options := cmd.Options
	if end, ok := ctx.Deadline(); ok {
		// Killing psql does not stop its statement on the server.
		options += fmt.Sprintf(" -c statement_timeout=%d", max(time.Until(end).Milliseconds(), 1))
	}
	if options != "" {
		c.Env = append(c.Env, "PGOPTIONS="+strings.TrimSpace(os.Getenv("PGOPTIONS")+" "+strings.TrimSpace(options)))
	}
	// The reader of a dump can be slower than that. It ends the copy itself: a job
	// whose client is gone is stopped, and a request or an upload closes its end.
	if cmd.Args[0] != "pg_dump" {
		c.WaitDelay = waitDelay
	}
	c.Stdin = stdin
	c.Stdout = stdout
	var stderr bytes.Buffer
	c.Stderr = &stderr
	err := c.Run()
	msg := tenantbackup.RedactSecret(strings.TrimSpace(stderr.String()), cmd.Password)
	if err != nil {
		return msg, fmt.Errorf("%s: %s: %s", cmd.Args[0], err, msg)
	}
	return msg, nil
}

// pgToolEnv is what the postgres tools need from the API's environment, which
// also has the cluster's keys.
func pgToolEnv(env []string) []string {
	var out []string
	for _, e := range env {
		key, _, _ := strings.Cut(e, "=")
		switch {
		case key == "PGPASSWORD":
		case strings.HasPrefix(key, "PG"), strings.HasPrefix(key, "LC_"),
			key == "PATH", key == "HOME", key == "LANG", key == "TMPDIR", key == "TZ", key == "LD_LIBRARY_PATH":
			out = append(out, e)
		}
	}
	return out
}
