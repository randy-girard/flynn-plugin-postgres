package main

import (
	"errors"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/randy-girard/flynn-plugin-postgres"
	controller "github.com/randy-girard/flynn/controller/client"
	ct "github.com/randy-girard/flynn/controller/types"
	"github.com/randy-girard/flynn/pkg/tenantbackup"
)

const backupPG, backupPGB, backupPGC = "postgresql-mine-11111", "postgresql-next-22222", "postgresql-third-33333"

func backupReleaseEnv(app, role string, extra map[string]string) map[string]string {
	env := map[string]string{
		"FLYNN_POSTGRES": app, "FLYNN_POSTGRES_ROLE": role,
		"POSTGRES_USER": "app_shop", "POSTGRES_DB": "db_shop", "POSTGRES_PASSWORD": "pw-" + app,
	}
	maps.Copy(env, extra)
	return env
}

// NEW-114: after an auto-failover to a platform replica the resource still
// names the old primary, whose role is deposed, and the replica that serves
// its name has no resource. The daily backup stopped without a word.
func TestBackupReadsTheInstanceServingTheResource(t *testing.T) {
	follows := func(leader string) map[string]string { return map[string]string{"FLYNN_POSTGRES_LEADER": leader} }
	alias := map[string]string{postgres.EnvServiceAlias: backupPG}
	for _, tc := range []struct {
		name     string
		role     string // on the resource
		releases map[string]map[string]string
		want     string // instance app, "" when refused
	}{
		{"primary", "primary", map[string]map[string]string{
			backupPG: backupReleaseEnv(backupPG, "primary", nil),
		}, backupPG},
		{"standalone", "", map[string]map[string]string{
			backupPG: backupReleaseEnv(backupPG, "standalone", nil),
		}, backupPG},
		{"follower", "follower", map[string]map[string]string{
			backupPG:  backupReleaseEnv(backupPG, "follower", follows(backupPGB)),
			backupPGB: backupReleaseEnv(backupPGB, "primary", nil),
		}, ""},
		{"failed over to a platform replica", "deposed", map[string]map[string]string{
			backupPG:  backupReleaseEnv(backupPG, "deposed", follows(backupPGB)),
			backupPGB: backupReleaseEnv(backupPGB, "primary", alias),
		}, backupPGB},
		{"the resource still says primary", "primary", map[string]map[string]string{
			backupPG:  backupReleaseEnv(backupPG, "deposed", follows(backupPGB)),
			backupPGB: backupReleaseEnv(backupPGB, "primary", alias),
		}, backupPGB},
		{"failed over twice", "deposed", map[string]map[string]string{
			backupPG:  backupReleaseEnv(backupPG, "deposed", follows(backupPGB)),
			backupPGB: backupReleaseEnv(backupPGB, "deposed", follows(backupPGC)),
			backupPGC: backupReleaseEnv(backupPGC, "primary", alias),
		}, backupPGC},
		{"retired by a switchover", "deposed", map[string]map[string]string{
			backupPG:  backupReleaseEnv(backupPG, "deposed", follows(backupPGB)),
			backupPGB: backupReleaseEnv(backupPGB, "primary", nil),
		}, ""},
		{"leader loop", "deposed", map[string]map[string]string{
			backupPG:  backupReleaseEnv(backupPG, "deposed", follows(backupPGB)),
			backupPGB: backupReleaseEnv(backupPGB, "deposed", follows(backupPG)),
		}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, res := backupTargetHandler(tc.releases)
			res.Env["FLYNN_POSTGRES_ROLE"] = tc.role
			host, ok := h.backupScheduler().Host(res)
			target, err := h.backupTarget(res)
			if tc.want == "" {
				if ok || !errors.Is(err, tenantbackup.ErrFollower) {
					t.Fatalf("source %v on %q, target %+v, %v", ok, host, target, err)
				}
				return
			}
			if !ok || host != "host-"+tc.want {
				t.Errorf("the schedule has it on %q, %v", host, ok)
			}
			if err != nil || target.App != tc.want || target.HostID != "host-"+tc.want || !tenantbackup.PrimaryRole(target.Role) {
				t.Fatalf("target %+v, %v", target, err)
			}
			if target.ResourceID != "res-1" || target.OwnerAccount != "user:shop" {
				t.Errorf("the backups move to %s of %s", target.ResourceID, target.OwnerAccount)
			}
			if !strings.Contains(target.ConnURL, ":pw-"+tc.want+"@leader."+tc.want+".discoverd:") {
				t.Errorf("it does not read %s with its own login", tc.want)
			}
		})
	}
}

// An instance whose release cannot be read is still due: its attempt says
// why it fails, and the schedule waits longer after each one. A refused
// follower is no failed attempt.
func TestBackupRecordsWhyItCannotStart(t *testing.T) {
	recorded := make(chan string, 10)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/begin") {
			_, _ = io.WriteString(w, "{}")
			return
		}
		raw, _ := io.ReadAll(r.Body)
		recorded <- r.URL.Path + " " + string(raw)
	}))
	defer srv.Close()
	t.Setenv("CONTROLLER_URL", srv.URL)
	h, res := backupTargetHandler(nil)
	if _, ok := h.backupScheduler().Host(res); !ok {
		t.Error("the schedule passes it over")
	}
	if _, err := h.currentBackups().Create("res-1"); err == nil || !strings.Contains(err.Error(), backupPG) {
		t.Errorf("create: %v", err)
	}
	select {
	case got := <-recorded:
		if !strings.Contains(got, "/tenant-backups/res-1/fail ") || !strings.Contains(got, backupPG) {
			t.Errorf("recorded %s", got)
		}
	default:
		t.Error("the failure is not recorded")
	}
	h, _ = backupTargetHandler(map[string]map[string]string{backupPG: backupReleaseEnv(backupPG, "follower", nil)})
	if _, err := h.currentBackups().Create("res-1"); !errors.Is(err, tenantbackup.ErrFollower) {
		t.Errorf("create of a follower: %v", err)
	}
	if len(recorded) != 0 {
		t.Errorf("a refusal was recorded: %s", <-recorded)
	}
}

func backupTargetHandler(releases map[string]map[string]string) (*handler, *ct.Resource) {
	h := newHandler(postgres.NewStore())
	res := &ct.Resource{ID: "res-1", ExternalID: "inst-1", OwnerAccount: "user:shop", Env: map[string]string{"FLYNN_POSTGRES": backupPG}}
	h.backupResources = func() ([]*ct.Resource, error) { return []*ct.Resource{res}, nil }
	h.client = backupJobs{releases: releases}
	return h, res
}

type backupJobs struct {
	controller.Client
	releases map[string]map[string]string
	broken   string // the app whose release cannot be read
}

func (c backupJobs) GetAppRelease(app string) (*ct.Release, error) {
	if app == c.broken {
		return nil, errors.New("status 503")
	}
	env, ok := c.releases[app]
	if !ok {
		return nil, controller.ErrNotFound
	}
	return &ct.Release{Env: env}, nil
}

func (c backupJobs) JobList(app string) ([]*ct.Job, error) {
	return []*ct.Job{{HostID: "host-" + app, Type: postgres.ProcessName, State: ct.JobStateUp}}, nil
}

// NEW-129: a promote leaves two resources on one instance. A backup of the one
// while the other is restored would keep half-restored data.
func TestRestoreLocksTheOtherResourceOfTheInstance(t *testing.T) {
	h, _ := backupTargetHandler(map[string]map[string]string{
		backupPG:  backupReleaseEnv(backupPG, "primary", nil),
		backupPGB: backupReleaseEnv(backupPGB, "primary", nil),
	})
	var list []*ct.Resource
	for id, app := range map[string]string{"res-1": backupPG, "res-2": backupPG, "res-3": backupPGB, "res-4": backupPGC} {
		list = append(list, &ct.Resource{ID: id, ExternalID: "ext-" + id, OwnerAccount: "user:shop", Env: map[string]string{"FLYNN_POSTGRES": app}})
	}
	h.backupResources = func() ([]*ct.Resource, error) { return list, nil }
	var locked []string
	ctl := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if id, ok := strings.CutSuffix(strings.TrimPrefix(r.URL.Path, "/tenant-backups/"), "/restore/begin"); ok {
			locked = append(locked, id)
		}
		_, _ = io.WriteString(w, "null")
	}))
	defer ctl.Close()
	t.Setenv("CONTROLLER_URL", ctl.URL)
	t.Setenv("CONTROLLER_KEY", "k")
	if err := (liveBackups{h}).Restore("res-2", "20261225T020000Z"); !errors.Is(err, tenantbackup.ErrNotListed) {
		t.Fatal(err)
	}
	if got := strings.Join(locked, " "); got != "res-1 res-2" {
		t.Errorf("the restore locked %q", got)
	}

	// It may be on the same instance, and its backup may start during the restore.
	locked = nil
	h.client = backupJobs{releases: h.client.(backupJobs).releases, broken: backupPGC}
	if err := (liveBackups{h}).Restore("res-2", "20261225T020000Z"); err == nil || !strings.Contains(err.Error(), "res-4") || len(locked) != 0 {
		t.Errorf("restore while a resource cannot be read: %v, locked %v", err, locked)
	}
}
