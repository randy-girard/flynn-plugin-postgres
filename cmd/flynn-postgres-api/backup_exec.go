package main

import (
	"bytes"
	"context"
	"fmt"
	"github.com/randy-girard/flynn/pkg/pluginui"
	"github.com/randy-girard/flynn/pkg/tenantbackup"
	"io"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"

	"github.com/randy-girard/flynn-plugin-postgres"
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
	db, err := connDatabase(connURL)
	if err != nil {
		return err
	}
	stmts, err := postgres.CreateDatabaseSQL(database)
	if err != nil {
		return err
	}
	create, err := postgres.PsqlStatement(connURL, db, "-c", stmts[0])
	if err != nil {
		return err
	}
	if err := runPG(ctx, create, nil, io.Discard); err != nil && !strings.Contains(strings.ToLower(err.Error()), "already exists") {
		return err
	}
	// Close the database to PUBLIC whether this call or an earlier one made it.
	var isolate []string
	for _, sql := range stmts[1:] {
		isolate = append(isolate, "-c", sql)
	}
	revoke, err := postgres.PsqlStatement(connURL, db, isolate...)
	if err != nil {
		return err
	}
	if err := runPG(ctx, revoke, nil, io.Discard); err != nil {
		return err
	}
	return restoreArchive(ctx, connURL, database, r)
}

// restoreArchive runs pg_restore (PgRestoreCommand) into database without the
// dump's EXTENSION entries, which the instance login cannot drop or comment
// on. The dump is read twice (TOC, then data), so it has to be a file.
// Skipped extensions are created IF NOT EXISTS first; one the login may not
// create is left to fail the restore if anything needs it.
func restoreArchive(ctx context.Context, connURL, database string, r io.Reader) error {
	restore, err := postgres.PgRestoreCommand(connURL, database)
	if err != nil {
		return err
	}
	dir, err := os.MkdirTemp("", "flynn-postgres-restore-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	archive, err := archiveFile(dir, r)
	if err != nil {
		return err
	}
	var toc bytes.Buffer
	if err := runPG(ctx, postgres.PgRestoreListCommand(archive), nil, &toc); err != nil {
		return err
	}
	list, exts := postgres.RestoreTOCList(toc.String())
	listPath := filepath.Join(dir, "list")
	if err := os.WriteFile(listPath, []byte(list), 0600); err != nil {
		return err
	}
	for _, name := range exts {
		sql, err := postgres.CreateExtensionSQL(name)
		if err != nil {
			continue
		}
		create, err := postgres.PsqlStatement(connURL, database, "-c", sql)
		if err != nil {
			return err
		}
		_ = runPG(ctx, create, nil, io.Discard)
	}
	in, err := os.Open(archive)
	if err != nil {
		return err
	}
	defer in.Close()
	restore.Args = append(restore.Args, "-L", listPath)
	if err := runPG(ctx, restore, in, io.Discard); err != nil {
		return err
	}
	if err := restorePrivileges(ctx, connURL, database, dir, archive, toc.String()); err != nil {
		return fmt.Errorf("the data is restored, but not every privilege: %w", err)
	}
	return nil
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
// place. Roles created after the dump, such as a new follower's login, have
// their access from the default privileges in the database.
func restorePrivileges(ctx context.Context, connURL, database, dir, archive, toc string) error {
	list := postgres.PrivilegesTOCList(toc)
	if list == "" {
		return nil
	}
	listPath, sqlPath := filepath.Join(dir, "privileges.list"), filepath.Join(dir, "privileges.sql")
	if err := os.WriteFile(listPath, []byte(list), 0600); err != nil {
		return err
	}
	if err := runPG(ctx, postgres.PgRestorePrivilegesCommand(archive, listPath, sqlPath), nil, io.Discard); err != nil {
		return err
	}
	script, err := postgres.PsqlScript(connURL, database, sqlPath)
	if err != nil {
		return err
	}
	stderr, err := runPGScript(ctx, script)
	if err != nil {
		return err
	}
	return postgres.PrivilegeErrors(stderr)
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

// runPGScript runs a psql script that goes on after errors, and returns what
// psql printed about them. Tests replace it.
var runPGScript = func(ctx context.Context, cmd postgres.PGCommand) (string, error) {
	return execPG(ctx, cmd, nil, io.Discard)
}

// execPG runs cmd and returns its stderr without the password.
func execPG(ctx context.Context, cmd postgres.PGCommand, stdin io.Reader, stdout io.Writer) (string, error) {
	if len(cmd.Args) == 0 {
		return "", fmt.Errorf("missing postgres command")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	c := exec.CommandContext(ctx, cmd.Args[0], cmd.Args[1:]...)
	c.Env = withoutEnvKey(os.Environ(), "PGPASSWORD")
	if cmd.Password != "" {
		c.Env = append(c.Env, "PGPASSWORD="+cmd.Password)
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

func withoutEnvKey(env []string, key string) []string {
	prefix := key + "="
	out := make([]string, 0, len(env))
	for _, e := range env {
		if strings.HasPrefix(e, prefix) {
			continue
		}
		out = append(out, e)
	}
	return out
}
