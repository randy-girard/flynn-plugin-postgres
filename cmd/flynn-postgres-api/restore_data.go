package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"syscall"
	"time"

	"github.com/inconshreveable/log15"
	"github.com/randy-girard/flynn-plugin-postgres"
)

var restoreLog = log15.New("app", "postgres-api", "component", "restore")

// Tests shorten these.
var (
	restoreSpacePoll     = 250 * time.Millisecond
	restoreDeadlockTries = 5
	restoreDeadlockWait  = time.Second
	restoreSpaceWait     = time.Second
)

const restoreSpaceTries = 5

// restoreData replaces the contents of database with the dump, in one
// transaction (DATA-11). That takes room for a second copy of the database, and
// a lock on every table, so an instance that cannot report its free space or
// lock that many tables gets the restore step by step, as before DATA-11.
func restoreData(ctx context.Context, connURL, database, archive, list string) error {
	atomic, err := postgres.PgRestoreCommand(connURL, database)
	if err != nil {
		return err
	}
	stepwise, err := postgres.PgRestoreStepwiseCommand(connURL, database)
	if err != nil {
		return err
	}
	run := func(cmd postgres.PGCommand) error {
		cmd.Args = append(cmd.Args, "-L", list)
		return restoreWithinSpace(ctx, connURL, cmd, archive)
	}
	why := "the instance does not report its free disk space; flynn pg:maintenance updates it"
	reports, err := reportsDiskSpace(ctx, connURL)
	if err != nil {
		return fmt.Errorf("cannot read the free disk space of the instance, which a restore needs; try again: %w", err)
	}
	if reports {
		err := run(atomic)
		// Apps that use the tables can lock them in another order. The failed
		// restore changed nothing, so it can start again.
		for n := 1; err != nil && n < restoreDeadlockTries && strings.Contains(err.Error(), "deadlock detected"); n++ {
			time.Sleep(time.Duration(n) * restoreDeadlockWait)
			err = run(atomic)
		}
		if err == nil || !strings.Contains(err.Error(), "max_locks_per_transaction") {
			return err
		}
		why = "the database has more tables than the instance can lock in one transaction"
	}
	restoreLog.Warn("restoring without a transaction: an error leaves the database half restored", "database", database, "reason", why)
	if err := runPG(ctx, postgres.PgRestoreCheckCommand(archive), nil, io.Discard); err != nil {
		return err
	}
	return run(stepwise)
}

// reportsDiskSpace is false for an instance on an image from before DATA-11,
// which has no route for it, or no server on that port. Any other failure can
// be a lost answer of an instance that does report it.
func reportsDiskSpace(ctx context.Context, connURL string) (bool, error) {
	refused := true
	for n := 1; ; n++ {
		_, err := instanceDiskSpace(ctx, connURL)
		if err == nil {
			return true, nil
		}
		if errors.Is(err, errNoDiskSpaceRoute) {
			return false, nil
		}
		refused = refused && errors.Is(err, syscall.ECONNREFUSED)
		if n == restoreSpaceTries {
			if refused {
				return false, nil
			}
			return false, err
		}
		select {
		case <-ctx.Done():
			return false, ctx.Err()
		case <-time.After(restoreSpaceWait):
		}
	}
}

// restoreWithinSpace runs one pg_restore and stops it before the data volume is
// full. A full volume stops postgres for good.
func restoreWithinSpace(ctx context.Context, connURL string, cmd postgres.PGCommand, archive string) error {
	in, err := os.Open(archive)
	if err != nil {
		return err
	}
	defer in.Close()
	if d, err := instanceDiskSpace(ctx, connURL); err == nil && d.Low() {
		return &restoreSpaceError{disk: d}
	}
	id := make([]byte, 8)
	_, _ = rand.Read(id)
	session := "flynn-restore-" + hex.EncodeToString(id)
	cmd, err = cmd.WithRestoreSession(session)
	if err != nil {
		return err
	}
	ctx, stop := context.WithCancelCause(ctx)
	watched := make(chan struct{})
	defer func() {
		stop(nil)
		<-watched
	}()
	go func() {
		defer close(watched)
		tick := time.NewTicker(restoreSpacePoll)
		defer tick.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
			}
			if d, err := instanceDiskSpace(ctx, connURL); err == nil && d.Low() {
				stop(&restoreSpaceError{disk: d})
				return
			}
		}
	}()
	err = runPG(ctx, cmd, in, io.Discard)
	var full *restoreSpaceError
	if err != nil && errors.As(context.Cause(ctx), &full) {
		// The server ends the session itself soon after the client is gone, also
		// when there is no connection left for this.
		endRestoreSession(connURL, session)
		err = full
	}
	if err == nil || cmd.Atomic() || strings.HasPrefix(err.Error(), "pg_restore: exit status 1: pg_restore: error: connection to server ") {
		return err
	}
	return &restoreChanged{"is only partly restored", err}
}

// restoreChanged is an error after which the database is not as it was.
type restoreChanged struct {
	state string
	err   error
}

func (e *restoreChanged) Error() string { return e.state + ": " + e.err.Error() }
func (e *restoreChanged) Unwrap() error { return e.err }

// restoreFailed says for which database a restore failed, and what is in it now.
func restoreFailed(database string, created bool, err error) error {
	var changed *restoreChanged
	switch {
	case err == nil:
		return nil
	case errors.As(err, &changed):
		return fmt.Errorf("database %s %w", database, err)
	case created:
		return fmt.Errorf("database %s did not exist before the restore and is empty now: %w", database, err)
	}
	return fmt.Errorf("database %s is as it was before the restore: %w", database, err)
}

type restoreSpaceError struct{ disk postgres.DiskSpace }

func (e *restoreSpaceError) Error() string {
	return fmt.Sprintf("not enough disk space: a restore needs room for the old and the new data at once and leaves %d MiB free, but the volume has %d of %d MiB left. Drop the tables that the dump replaces, or restore into a larger instance",
		e.disk.Reserve()>>20, e.disk.Free>>20, e.disk.Total>>20)
}

// endRestoreSession ends the restore's session on the server. Tests replace it.
var endRestoreSession = func(connURL, name string) {
	if _, err := runSQL(connURL, fmt.Sprintf("SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE application_name = '%s'", name)); err != nil {
		restoreLog.Error("end the session of a stopped restore", "err", err)
	}
}

var diskSpaceClient = &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{}}

// instanceDiskSpace asks the instance behind connURL for the space on its data
// volume. Instances on an image from before DATA-11 do not have the route.
// Tests replace it.
var instanceDiskSpace = func(ctx context.Context, connURL string) (postgres.DiskSpace, error) {
	u, err := url.Parse(strings.TrimSpace(connURL))
	if err != nil || u.Hostname() == "" {
		return postgres.DiskSpace{}, fmt.Errorf("missing postgres URL")
	}
	return getDiskSpace(ctx, "http://"+net.JoinHostPort(u.Hostname(), postgres.DefaultMetricsPort)+postgres.DiskSpacePath)
}

var errNoDiskSpaceRoute = errors.New("the instance does not report its free disk space")

func getDiskSpace(ctx context.Context, url string) (postgres.DiskSpace, error) {
	var d postgres.DiskSpace
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return d, err
	}
	res, err := diskSpaceClient.Do(req)
	if err != nil {
		return d, err
	}
	defer res.Body.Close()
	if res.StatusCode == http.StatusNotFound {
		return d, errNoDiskSpaceRoute
	}
	if res.StatusCode != http.StatusOK {
		return d, fmt.Errorf("%s: %s", url, res.Status)
	}
	if err := json.NewDecoder(io.LimitReader(res.Body, 4096)).Decode(&d); err != nil {
		return d, err
	}
	if d.Total == 0 {
		return d, fmt.Errorf("%s: no volume size", url)
	}
	return d, nil
}
