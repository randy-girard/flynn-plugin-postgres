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
)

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
	if _, err := instanceDiskSpace(ctx, connURL); err == nil {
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

// restoreWithinSpace runs one pg_restore and stops it before the data volume is
// full. A full volume stops postgres for good.
func restoreWithinSpace(ctx context.Context, connURL string, cmd postgres.PGCommand, archive string) error {
	in, err := os.Open(archive)
	if err != nil {
		return err
	}
	defer in.Close()
	if d, err := instanceDiskSpace(ctx, connURL); err == nil && d.Low() {
		return errRestoreSpace(d, "Nothing was changed")
	}
	id := make([]byte, 8)
	_, _ = rand.Read(id)
	session := "flynn-restore-" + hex.EncodeToString(id)
	cmd, err = cmd.WithApplicationName(session)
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
				outcome := "The database is as it was"
				if !cmd.Atomic() {
					outcome = "The database is only partly restored"
				}
				stop(errRestoreSpace(d, outcome))
				return
			}
		}
	}()
	err = runPG(ctx, cmd, in, io.Discard)
	var full *restoreSpaceError
	if err != nil && errors.As(context.Cause(ctx), &full) {
		// The server goes on with its current statement after the client is gone.
		endRestoreSession(connURL, session)
		return full
	}
	return err
}

type restoreSpaceError struct {
	disk    postgres.DiskSpace
	outcome string
}

func errRestoreSpace(d postgres.DiskSpace, outcome string) error {
	return &restoreSpaceError{d, outcome}
}

func (e *restoreSpaceError) Error() string {
	return fmt.Sprintf("not enough disk space: a restore needs room for the old and the new data at once and leaves %d MiB free, but the volume has %d of %d MiB left. %s. Drop the tables that the dump replaces, or restore into a larger instance",
		e.disk.Reserve()>>20, e.disk.Free>>20, e.disk.Total>>20, e.outcome)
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
