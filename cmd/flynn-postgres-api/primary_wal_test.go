package main

import (
	"errors"
	"fmt"
	"strings"
	"testing"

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
