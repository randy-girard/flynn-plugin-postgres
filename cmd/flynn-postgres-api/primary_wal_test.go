package main

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/inconshreveable/log15"

	"github.com/randy-girard/flynn-plugin-postgres"
	"github.com/randy-girard/flynn/pkg/pluginkit"
)

func TestWhatAPrimaryAnswers(t *testing.T) {
	ask, run := askIdentity, runSQL
	t.Cleanup(func() { askIdentity, runSQL = ask, run })
	for name, tc := range map[string]struct {
		out  string
		err  error
		sql  bool // it is asked with SQL then
		want string
		says string
	}{
		"a primary":              {out: "7724416988197789910|1|0/19AC858|\noff\n", want: "26921048"},
		"after 4 GB":             {out: "7724416988197789910|3|2/19AC858|\noff\n", want: "8616855640"},
		"a follower":             {out: "7724416988197789910|1|0/3000000|\non\n", says: "in recovery"},
		"nothing":                {says: "unreadable"},
		"no position":            {out: "7724416988197789910|1||\noff\n", says: "unreadable"},
		"no identifier":          {out: "|1|0/3000000|\noff\n", says: "unreadable"},
		"half an answer":         {out: "7724416988197789910|1|0/19AC858|\n", says: "unreadable"},
		"it does not run":        {err: errors.New("connection refused"), says: "connection refused"},
		"it has no replication":  {err: fmt.Errorf("%w: FATAL", errNoReplication), sql: true, want: "42"},
		"it starts":              {err: errors.New("FATAL:  the database system is starting up"), says: pluginkit.ErrStarting.Error()},
		"it takes no connection": {err: errors.New("FATAL:  sorry, too many clients already"), says: pluginkit.ErrNoPosition.Error()},
	} {
		asked := false
		askIdentity = func(string) (string, error) { return tc.out, tc.err }
		runSQL = func(_, query string) (string, error) {
			asked = true
			if query == sqlDataOf {
				return "7724416988197789910|0|0|42|9", nil
			}
			return "42\n", nil
		}
		got, err := readPosition("postgres://x")
		if got != tc.want || (err == nil) != (tc.says == "") || err != nil && !strings.Contains(err.Error(), tc.says) || asked != tc.sql {
			t.Errorf("%s: position %q, %v, SQL %v", name, got, err, asked)
		}
		d, err := readPrimaryData(&postgres.Instance{})
		if (err == nil) != (tc.says == "") || err == nil && (d.system != "7724416988197789910" || fmt.Sprint(d.written) != tc.want) {
			t.Errorf("%s: data %+v, %v", name, d, err)
		}
	}
	for text, want := range map[string]bool{
		`psql: exit status 2: FATAL:  number of requested standby connections exceeds max_wal_senders (currently 10)`: true,
		`FATAL:  permission denied to start WAL sender`:                                                               true,
		`FATAL:  must be superuser or replication role to start walsender`:                                            true,
		`FATAL:  no pg_hba.conf entry for replication connection from host "10.0.0.1"`:                                true,
		`FATAL:  no pg_hba.conf entry for host "10.0.0.1", user "app_a", database "db_a"`:                             false,
		`FATAL:  too many connections for role "app_a"`:                                                               false,
		`connection to server failed: Connection refused`:                                                             false,
	} {
		if noReplication.MatchString(text) != want {
			t.Errorf("%q: %v", text, !want)
		}
	}
}

// A follower without all of the WAL can be one that commits wait for.
func TestAFollowerHasReceivedAll(t *testing.T) {
	ask, run := askIdentity, runSQL
	t.Cleanup(func() { askIdentity, runSQL = ask, run })
	const answer = "7724416988197789910|1|%s|\n%s\n"
	down := errors.New("connection refused")
	for name, tc := range map[string]struct {
		primary, follower string
		recovery          string
		primaryErr, err   error
		sql               string
		want              bool
	}{
		"it has all":                       {primary: "0/3000000", follower: "0/3000000", recovery: "on", want: true},
		"it has more by now":               {primary: "0/3000000", follower: "0/3000100", recovery: "on", want: true},
		"it is behind":                     {primary: "0/3000000", follower: "0/2FFFFFF", recovery: "on"},
		"it is no follower any more":       {primary: "0/3000000", follower: "0/3000000", recovery: "off"},
		"it is down":                       {primary: "0/3000000", err: down},
		"the primary is down":              {primaryErr: down, follower: "0/3000000", recovery: "on"},
		"asked with SQL, it is connected":  {primary: "0/3000000", err: errNoReplication, sql: "1|71|0|50331648", want: true},
		"asked with SQL, it has no sender": {primary: "0/3000000", err: errNoReplication, sql: "1|0|0|50331648"},
	} {
		askIdentity = func(url string) (string, error) {
			if strings.Contains(url, "primary") {
				return fmt.Sprintf(answer, tc.primary, "off"), tc.primaryErr
			}
			return fmt.Sprintf(answer, tc.follower, tc.recovery), tc.err
		}
		runSQL = func(_, query string) (string, error) {
			if tc.sql == "" {
				t.Errorf("%s: asked with SQL: %s", name, query)
			}
			return tc.sql, nil
		}
		at := func(host string) *postgres.Instance {
			return &postgres.Instance{App: host, ServiceHost: host, AppUser: "app_a", AppPassword: "secret", Databases: []postgres.Database{{Name: "db_a"}}}
		}
		if got := (&handler{}).hasReceived(at("follower"), at("primary")); got != tc.want {
			t.Errorf("%s: %v", name, got)
		}
	}
}

// The primary writes on, so a follower that streams never has all of it.
func TestAFollowerHasReceivedAnEarlierPosition(t *testing.T) {
	ask := askIdentity
	t.Cleanup(func() { askIdentity = ask })
	var said []string
	h := &handler{log: log15.New()}
	h.log.SetHandler(log15.FuncHandler(func(r *log15.Record) error {
		said = append(said, fmt.Sprint(r.Ctx[len(r.Ctx)-1]))
		return nil
	}))
	at := func(app string) *postgres.Instance {
		return &postgres.Instance{App: app, ServiceHost: app, AppUser: "app_a", AppPassword: "secret", Databases: []postgres.Database{{Name: "db_a"}}}
	}
	for i, step := range []struct {
		leader            string
		primary, follower int
		want              bool
		says              string
	}{
		{leader: "one", primary: 100, follower: 90, says: "has not received"},
		{leader: "one", primary: 200, follower: 99}, // It says that once.
		{leader: "one", primary: 300, follower: 100, want: true},
		{leader: "one", primary: 400, follower: 350, says: "has not received"}, // The next time begins anew.
		{leader: "one", primary: 400, says: "does not answer"},
		{leader: "one", primary: 500, follower: 399, says: "has not received"},
		{leader: "two", primary: 600, follower: 450}, // another primary
		{leader: "two", primary: 700, follower: 600, want: true},
		{leader: "two", primary: 900, follower: 800, says: "has not received"},
		{leader: "two", primary: 50, follower: 40}, // It has another volume now.
		{leader: "two", primary: 60, follower: 50, want: true},
		{leader: "two", follower: 50, says: "primary does not say"},
	} {
		askIdentity = func(url string) (string, error) {
			wal, recovery := step.follower, "on"
			if !strings.Contains(url, "follower") {
				wal, recovery = step.primary, "off"
			}
			if wal == 0 {
				return "", errors.New("connection refused")
			}
			return fmt.Sprintf("7724416988197789910|1|0/%X|\n%s\n", wal, recovery), nil
		}
		said = nil
		if got := h.hasReceived(at("follower"), at(step.leader)); got != step.want {
			t.Errorf("step %d: %v", i, got)
		}
		if got := strings.Join(said, ", "); (got == "") != (step.says == "") || !strings.Contains(got, step.says) {
			t.Errorf("step %d says %q, want %q", i, got, step.says)
		}
	}
}
