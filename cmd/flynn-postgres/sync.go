package main

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/randy-girard/flynn-plugin-postgres"
)

// With synchronous replication (DATA-151) a commit is confirmed when one follower has it on its
// disk: the one that the API names, which is the one that a failover promotes. Without that
// follower writes wait. The API gives the order in the record of the instance (postgres.SyncOrder).
//
// The setting is a file in the data directory, so it is there before the first commit after a
// start. A new follower gets it with the copy of its primary. start.sh makes the configuration
// that includes it, and only this program starts postgres with that one: an image from before the
// option cannot turn it off, so there it has no effect.
const (
	syncFile = "flynn_sync.conf"
	// configFile includes postgresql.conf and syncFile.
	configFile = "flynn.conf"
	// syncTemp is how the name of a new syncFile begins until it takes the place of the old one. A
	// base backup leaves out what begins with pgsql_tmp. It would fail with one that a killed job
	// left: postgres cannot read it.
	syncTemp = "pgsql_tmp." + syncFile + "."
)

const (
	// sqlSyncProbe is a commit that changes nothing. It waits like any other one.
	sqlSyncProbe = `SET synchronous_commit = on; SELECT pg_logical_emit_message(true, 'flynn', 'does a commit wait')`
	sqlSyncWaits = `SELECT count(*) FROM pg_stat_activity WHERE wait_event = 'SyncRep'`
	sqlSyncEnd   = `SELECT pg_cancel_backend(pid) FROM pg_stat_activity WHERE wait_event = 'SyncRep' AND query LIKE '%''does a commit wait''%'`
	// sqlSyncStandbys has the name last: a client can choose it. A standby is async when its
	// walsender has read the setting and it is not named there. The position of the server is read
	// after that.
	sqlSyncStandbys = `SELECT state, sync_state, coalesce(pg_wal_lsn_diff(flush_lsn, '0/0'), 0)::bigint, pg_wal_lsn_diff(pg_current_wal_flush_lsn(), '0/0')::bigint, reply_time, application_name FROM pg_stat_replication`
)

var syncNamesLine = regexp.MustCompile(`(?m)^synchronous_standby_names = '"([^"']+)"'$`)

// syncNames is the standby that the setting in the data directory dir names, "" when commits do not wait.
func syncNames(dir string) string {
	raw, _ := os.ReadFile(filepath.Join(dir, syncFile))
	if m := syncNamesLine.FindSubmatch(raw); m != nil {
		return string(m[1])
	}
	return ""
}

// setSyncNames writes the setting. To take it away needs no space on the volume.
func setSyncNames(dir, name string) error {
	path := filepath.Join(dir, syncFile)
	if name == "" {
		if err := os.Remove(path); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return err
		}
		return nil
	}
	f, err := os.CreateTemp(dir, syncTemp)
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	_, err = fmt.Fprintf(f, "# The plugin writes this file (pg:sync).\nsynchronous_standby_names = '\"%s\"'\n", name)
	// postgres reads it, and so does pg_basebackup.
	if err := errors.Join(err, f.Chmod(0o644), f.Sync(), f.Close()); err != nil {
		return err
	}
	return os.Rename(f.Name(), path)
}

// removeSyncTemps removes what a killed job left in the data directory dir.
func removeSyncTemps(dir string) {
	left, _ := filepath.Glob(filepath.Join(dir, syncTemp+"*"))
	for _, path := range left {
		if err := os.Remove(path); err != nil {
			fmt.Fprintln(os.Stderr, "remove a file of a job that was killed:", err)
		}
	}
}

// syncer carries out the order of the API while postgres runs.
type syncer struct {
	i   *instance
	dir string
	// sql is a query of the superuser.
	sql func(context.Context, string) (string, error)
	// silent is how long a follower can give no reply and still count as there. It gives one at
	// least every 10 seconds (wal_receiver_status_interval).
	silent time.Duration
	// pause is that between two looks at postgres. prove and confirms are how long a step waits
	// for its processes, and for the follower.
	pause, prove, confirms time.Duration
	// index is that of the last answer of discoverd. An older one does not count.
	index uint64
	// proved is the name that was set after commits were seen to wait.
	proved string
	// reply is the last one of the follower, and heard when it was seen first.
	reply string
	heard time.Time
}

func newSyncer(i *instance) *syncer {
	return &syncer{i: i, dir: dataDir, sql: serverPsql, silent: 15 * time.Second, pause: 50 * time.Millisecond, prove: 5 * time.Second, confirms: 3 * time.Second}
}

func (s *syncer) run() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		<-s.i.exited
		cancel()
	}()
	for ctx.Err() == nil {
		s.step(ctx)
		select {
		case <-ctx.Done():
		case <-time.After(contactEvery):
		}
	}
}

// step brings the setting nearer to the order. What it does not reach the next one does.
func (s *syncer) step(ctx context.Context) {
	rec, index, err := s.i.records.Get(s.i.service)
	if err != nil || index < s.index || rec.Release != s.i.release {
		return
	}
	s.index = index
	state, names := s.i.syncState, syncNames(s.dir)
	order := postgres.SyncOrder{On: names != "", Standby: state.Standby, Of: state.Of}
	if rec.Sync != nil {
		order = *rec.Sync
	}
	switch {
	case !order.On:
		err = s.turnOff(names)
	case s.i.role == "follower":
		if !s.i.before.Named && s.i.primaryCountsNames() {
			s.i.again("its primary has to know its name for synchronous replication")
			return
		}
		if names != postgres.NoStandby {
			err = setSyncNames(s.dir, postgres.NoStandby)
		}
		if err == nil {
			err = s.say(postgres.SyncState{On: true})
		}
	case order.Standby == "":
		if err = s.withdraw(); err == nil {
			err = s.set(names, postgres.NoStandby)
		}
		if err == nil {
			err = s.say(s.waits(true, time.Now()))
		}
	case state.Standby == order.Standby && state.Of == order.Of && names == postgres.StandbyName(order.Standby):
		err = s.look(ctx, names)
	default:
		err = s.follow(ctx, order, names)
	}
	if err != nil && ctx.Err() == nil {
		fmt.Fprintln(os.Stderr, "synchronous replication: the next check tries again:", err)
	}
	if rec.SyncState == nil || !rec.SyncState.Equal(state) && s.i.syncState.Equal(state) {
		_ = s.write(s.i.syncState) // An older API has removed it.
	}
}

// say writes state in the record.
func (s *syncer) say(state postgres.SyncState) error {
	before := s.i.syncState
	if state.Equal(before) {
		return nil
	}
	if err := s.write(state); err != nil {
		return err
	}
	switch {
	case !state.On && before.On:
		fmt.Println("synchronous replication is off")
	case state.Waits != nil && before.Waits == nil:
		fmt.Println("synchronous replication: writes wait, because the follower that has to confirm them is not there")
	case state.Standby != "" && (before.Standby == "" || before.Waits != nil):
		fmt.Printf("synchronous replication: %s confirms each write\n", state.Standby)
	}
	return nil
}

func (s *syncer) write(state postgres.SyncState) error {
	_, err := postgres.UpdateInstanceRecord(s.i.records, s.i.service, 0, func(rec *postgres.InstanceRecord) error {
		if rec.Release != s.i.release {
			return errOtherRelease
		}
		rec.SyncState = &state
		return nil
	})
	if err == nil {
		s.i.syncState = state
	}
	return err
}

// withdraw takes the name of the follower out of the record. It comes before each change after
// which that one can lack a commit.
func (s *syncer) withdraw() error {
	state := s.i.syncState
	state.Standby, state.Of = "", ""
	return s.say(state)
}

// waits is the state while writes wait, since then or longer. on: the option is in force from now
// on.
func (s *syncer) waits(on bool, since time.Time) postgres.SyncState {
	state := s.i.syncState
	state.On = state.On || on
	if state.Waits == nil {
		since = since.UTC().Truncate(time.Second)
		state.Waits = &since
	}
	return state
}

// set changes the setting from names, and makes postgres read it.
func (s *syncer) set(names, name string) error {
	if names == name {
		return nil
	}
	if err := setSyncNames(s.dir, name); err != nil {
		return err
	}
	return s.i.signal(syscall.SIGHUP)
}

func (s *syncer) turnOff(names string) error {
	if err := s.withdraw(); err != nil {
		return err
	}
	if s.i.role == "follower" {
		if err := setSyncNames(s.dir, ""); err != nil {
			return err
		}
	} else if err := s.set(names, ""); err != nil {
		return err
	}
	return s.say(postgres.SyncState{})
}

// look notes whether the follower is there.
func (s *syncer) look(ctx context.Context, name string) error {
	at, err := s.standby(ctx, name)
	if err != nil {
		return err
	}
	if !at.alone {
		return s.say(s.waits(false, time.Now()))
	}
	if now := time.Now(); at.reply != s.reply || s.heard.IsZero() {
		s.reply, s.heard = at.reply, now
	} else if now.Sub(s.heard) > s.silent {
		return s.say(s.waits(false, s.heard))
	}
	state := s.i.syncState
	state.Waits = nil
	return s.say(state)
}

// follow makes the follower of order the one that confirms the commits, and says so when it has
// all of them. postgres does not tell when all its processes have read a new setting. So first
// no standby can confirm a commit, until one is seen to wait: from then on none is confirmed
// without the setting. The follower has to have all that came before.
func (s *syncer) follow(ctx context.Context, order postgres.SyncOrder, names string) error {
	if err := s.withdraw(); err != nil {
		return err
	}
	name := postgres.StandbyName(order.Standby)
	if s.proved != name || names != name {
		s.proved = ""
		if err := s.set(names, postgres.NoStandby); err != nil {
			return err
		}
		end, err := s.commitsWait(ctx)
		defer end()
		if err != nil {
			return err
		}
		if err := s.set(postgres.NoStandby, name); err != nil {
			return err
		}
		s.proved = name
	}
	before := int64(-1)
	for deadline := time.Now().Add(s.confirms); ; {
		at, err := s.standby(ctx, name)
		if err != nil {
			return err
		}
		if at.alone && before < 0 {
			before = at.server
		}
		if at.alone && at.flushed >= before {
			return s.say(postgres.SyncState{On: true, Standby: order.Standby, Of: order.Of})
		}
		if !sleep(ctx, s.pause) || time.Now().After(deadline) {
			return s.say(s.waits(false, time.Now()))
		}
	}
}

// commitsWait returns when a commit waits that only this server has. end ends the one that it
// makes for that, if it still waits then.
func (s *syncer) commitsWait(ctx context.Context) (end func(), err error) {
	ctx, cancel := context.WithTimeout(ctx, s.prove)
	done := make(chan struct{})
	close(done)
	end = func() {
		select {
		case <-done:
		default:
			last, stop := context.WithTimeout(context.Background(), s.prove)
			_, _ = s.sql(last, sqlSyncEnd)
			stop()
		}
		cancel()
		<-done
	}
	for {
		select {
		case <-done: // One that ended came before the setting.
			next := make(chan struct{})
			done = next
			go func() {
				defer close(next)
				_, _ = s.sql(ctx, sqlSyncProbe)
			}()
		default:
		}
		out, err := s.sql(ctx, sqlSyncWaits)
		if err != nil {
			return end, err
		}
		if strings.TrimSpace(out) != "0" {
			return end, nil
		}
		if !sleep(ctx, s.pause) {
			return end, errors.New("no commit waits after the change of the setting")
		}
	}
}

// standbyLook is what postgres says of the standby that has to confirm the commits.
type standbyLook struct {
	// alone: it is connected, and no other standby confirms one, also none with the same name: the
	// job of a follower that was replaced can still be connected.
	alone bool
	// flushed is what it has on its disk, and server what the server has.
	flushed, server int64
	// reply is the time in its last reply, of its own clock.
	reply string
}

func (s *syncer) standby(ctx context.Context, name string) (at standbyLook, err error) {
	out, err := s.sql(ctx, sqlSyncStandbys)
	if err != nil {
		return at, err
	}
	seen := false
	for _, line := range strings.Split(out, "\n") {
		part := strings.SplitN(line, "|", 6)
		if len(part) != 6 || part[1] == "async" {
			continue
		}
		if part[5] != name || seen {
			return standbyLook{}, nil
		}
		seen = true
		if part[0] == "streaming" && part[1] == "sync" {
			at.alone = true
			at.flushed, _ = strconv.ParseInt(part[2], 10, 64)
			at.server, _ = strconv.ParseInt(part[3], 10, 64)
			at.reply = part[4]
		}
	}
	return at, nil
}

// sleep is false when ctx has ended.
func sleep(ctx context.Context, d time.Duration) bool {
	select {
	case <-ctx.Done():
		return false
	case <-time.After(d):
		return true
	}
}
