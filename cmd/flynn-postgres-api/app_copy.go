package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/randy-girard/flynn-plugin-postgres"
	"github.com/randy-girard/flynn/pkg/tenantbackup"
)

// flynn apps:export and apps:import run the actions export and import in a job
// of the app, with the login that the app has for the resource (EDGE-82). They
// call no route of this API, so the server decides what the app may read and
// write: a follower's login only reads, and a database that the login cannot
// open fails the export.

// databaseContentSQL names one thing that is in a database and that no extension
// put there. A new database has the schema public and extensions.
const databaseContentSQL = `SELECT name FROM (
SELECT 'pg_class'::regclass AS class, c.oid, n.nspname || '.' || c.relname AS name, n.nspname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
UNION ALL SELECT 'pg_proc'::regclass, p.oid, n.nspname || '.' || p.proname, n.nspname FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace
UNION ALL SELECT 'pg_type'::regclass, t.oid, n.nspname || '.' || t.typname, n.nspname FROM pg_type t JOIN pg_namespace n ON n.oid = t.typnamespace WHERE t.typtype IN ('d', 'e', 'r')
UNION ALL SELECT 'pg_namespace'::regclass, n.oid, 'schema ' || n.nspname, n.nspname FROM pg_namespace n WHERE n.nspname <> 'public'
) o
WHERE nspname <> 'information_schema' AND nspname !~ '^pg_'
AND NOT EXISTS (SELECT 1 FROM pg_depend d WHERE d.classid = o.class AND d.objid = o.oid AND d.deptype = 'e')
ORDER BY name LIMIT 1`

// importWait is how long a new instance may take to start. Tests shorten it.
var importWait = 10 * time.Minute

// runAppCopy writes the resource of connURL to out, or loads it from in.
func runAppCopy(ctx context.Context, verb, connURL string, in io.Reader, out io.Writer) error {
	main, err := connDatabase(connURL)
	if err != nil {
		return fmt.Errorf("DATABASE_URL: %w", err)
	}
	s := tenantbackup.Stream{
		Dump:    appDump{},
		Policy:  postgres.BackupPolicy,
		ConnURL: connURL,
		Main:    main,
		Ready:   func(ctx context.Context) error { return waitForInstance(ctx, connURL, main) },
		Empty:   func(ctx context.Context, database string) error { return databaseIsEmpty(ctx, connURL, database) },
	}
	if verb == "import" {
		return s.Import(ctx, in)
	}
	return s.Export(ctx, out)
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
	names, err := execDump{}.ListDatabases(ctx, connURL)
	if err != nil {
		return err
	}
	if !slices.Contains(names, database) {
		return nil
	}
	cmd, err := postgres.PsqlStatement(connURL, database, "-t", "-A", "-c", databaseContentSQL)
	if err != nil {
		return err
	}
	var found bytes.Buffer
	if err := runPG(ctx, cmd, nil, &found); err != nil {
		return err
	}
	if name := strings.TrimSpace(found.String()); name != "" {
		return errors.New("it has " + name)
	}
	return nil
}

// appDump is execDump in a job of the app, for a database that is empty. Such a
// job reaches the postgres port of the instance and not its free disk space, and
// there is nothing that a transaction would keep.
type appDump struct{ execDump }

func (appDump) RestoreDatabase(ctx context.Context, connURL, database string, r io.Reader) error {
	if _, err := ensureDatabase(ctx, connURL, database); err != nil {
		return err
	}
	return restoreArchive(ctx, connURL, database, r, loadData)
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
