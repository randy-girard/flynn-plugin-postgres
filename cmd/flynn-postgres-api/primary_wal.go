package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/url"
	"regexp"
	"strconv"
	"strings"

	"github.com/randy-girard/flynn-plugin-postgres"
)

// The plugin asks a primary which data it has, and how far it is, as its followers do: by a
// connection for replication. That one does not count for the login of the app, and it is in no
// database. So the primary answers while the app uses all its connections, and while a VACUUM FULL
// that waits for a follower (DATA-151) stops every new connection to its database. A connection for
// SQL would stay there until that ends, as one more of the app.

// walIdentity is what a server says to a follower.
type walIdentity struct {
	system   string
	recovery bool
	// timeline is the one that it writes, or replays.
	timeline uint32
	// flushed is how far the WAL on its disk is. A follower gets no more than that.
	flushed int64
}

// errNoReplication is the answer when the server gives no such connection: all of them
// (max_wal_senders) are in use, or the login may not have one. SQL can still work.
var errNoReplication = errors.New("it has no connection for replication")

var noReplication = regexp.MustCompile(`FATAL: +(number of requested standby connections|permission denied to start WAL sender|must be superuser or replication role|no pg_hba\.conf entry for replication)`)

// askIdentity is the answer of the server at connURL to IDENTIFY_SYSTEM, and whether it is in
// recovery. Tests replace it.
var askIdentity = func(connURL string) (string, error) {
	u, err := url.Parse(strings.TrimSpace(connURL))
	if err != nil {
		return "", err
	}
	q := u.Query()
	q.Set("replication", "true")
	u.RawQuery = q.Encode()
	out, err := psqlAnswer(u.String(), "-c", "IDENTIFY_SYSTEM", "-c", "SHOW in_hot_standby")
	if err != nil && noReplication.MatchString(err.Error()) {
		err = fmt.Errorf("%w: %w", errNoReplication, err)
	}
	return out, err
}

func readIdentity(connURL string) (id walIdentity, err error) {
	out, err := askIdentity(connURL)
	if err != nil {
		return id, err
	}
	// 7724416988197789910|1|0/19AC858| and on or off
	lines := strings.Fields(out)
	if len(lines) != 2 {
		return id, fmt.Errorf("unreadable answer %q", out)
	}
	part := strings.Split(lines[0], "|")
	if len(part) < 3 || part[0] == "" {
		return id, fmt.Errorf("unreadable answer %q", out)
	}
	high, low, _ := strings.Cut(part[2], "/")
	h, errHigh := strconv.ParseUint(high, 16, 31)
	l, errLow := strconv.ParseUint(low, 16, 32)
	if err := errors.Join(errHigh, errLow); err != nil {
		return id, fmt.Errorf("unreadable answer %q: %w", out, err)
	}
	// A server that does not say its timeline is still read: only DATA-144 asks for it.
	timeline, _ := strconv.ParseUint(part[1], 10, 32)
	return walIdentity{system: part[0], recovery: lines[1] == "on", timeline: uint32(timeline), flushed: int64(h<<32 | l)}, nil
}

// askHistory is what the server at connURL answers to TIMELINE_HISTORY for a timeline: where it
// left each one before that (postgres.TimelineHas). The first timeline has no history. Tests
// replace it.
var askHistory = func(connURL string, timeline uint32) (string, error) {
	u, err := url.Parse(strings.TrimSpace(connURL))
	if err != nil {
		return "", err
	}
	q := u.Query()
	q.Set("replication", "true")
	u.RawQuery = q.Encode()
	return psqlAnswer(u.String(), "-c", fmt.Sprintf("TIMELINE_HISTORY %d", timeline))
}

// primaryWAL is the WAL position of the primary at connURL.
func primaryWAL(connURL string) (string, error) {
	id, err := readIdentity(connURL)
	switch {
	case errors.Is(err, errNoReplication):
		out, err := runSQL(connURL, sqlWalBytes)
		return firstSQLLine(out), err
	case err != nil:
		return "", err
	case id.recovery:
		return "", errors.New("it is in recovery")
	}
	return strconv.FormatInt(id.flushed, 10), nil
}

// readPrimaryData is readData, and an error for a server that takes no writes. It says only what a
// primary is compared by: the identifier, and how far it has written.
func readPrimaryData(primary *postgres.Instance) (serverData, error) {
	id, err := readIdentity(primary.MaintenanceURL())
	d := serverData{system: id.system, recovery: id.recovery, written: id.flushed}
	if errors.Is(err, errNoReplication) {
		d, err = readData(primary)
	}
	if err == nil && d.recovery {
		err = errors.New("it is in recovery")
	}
	return d, err
}

// psqlAnswer is what psql prints for args.
func psqlAnswer(connURL string, args ...string) (string, error) {
	cmd, err := postgres.PsqlURLStatement(connURL, append([]string{"-t", "-A"}, args...)...)
	if err != nil {
		return "", err
	}
	var out bytes.Buffer
	ctx, cancel := context.WithTimeout(context.Background(), sqlTimeout)
	defer cancel()
	if err := runPG(ctx, cmd, nil, &out); err != nil {
		if ctx.Err() != nil {
			return "", fmt.Errorf("no answer within %s: %w (%w)", sqlTimeout, err, ctx.Err())
		}
		return "", err
	}
	return out.String(), nil
}
