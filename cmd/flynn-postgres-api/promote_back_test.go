package main

import (
	"errors"
	"net/url"
	"slices"
	"strings"
	"testing"

	postgres "github.com/randy-girard/flynn-plugin-postgres"
)

// byName sends each question of the API to the server that discoverd gives for the name in
// the URL: of all that registered there, the one that did it first. A primary also
// registers under the name that it took over. asked has each name and who answered.
func (r *procRig) byName() (asked func() []string) {
	var order, all []string // the servers that run, the oldest first
	next := runSQL
	runSQL = func(connURL, query string) (string, error) {
		u, err := url.Parse(connURL)
		if err != nil || u.Query().Get("hostaddr") != "" {
			return next(connURL, query)
		}
		name := strings.TrimSuffix(strings.TrimPrefix(u.Hostname(), "leader."), ".discoverd")
		services := map[string][]string{}
		r.ctl.mu.Lock()
		for app, scale := range r.ctl.scale {
			for id, n := range scale {
				if rel := r.ctl.releases[id]; n > 0 && postgres.IsolatedInstanceApp(app) && r.nodes[app] != nil {
					services[app] = postgres.LeaderServices(rel.Env["FLYNN_POSTGRES_ROLE"], rel.Processes[postgres.ProcessName].Service, rel.Env[postgres.EnvServiceAlias])
				}
			}
		}
		r.ctl.mu.Unlock()
		order = slices.DeleteFunc(order, func(app string) bool { return services[app] == nil })
		for app := range services {
			if !slices.Contains(order, app) {
				order = append(order, app)
			}
		}
		i := slices.IndexFunc(order, func(app string) bool { return slices.Contains(services[app], name) })
		if i < 0 {
			return "", errors.New("no such host")
		}
		if line := name + " -> " + order[i]; !slices.Contains(all, line) {
			all = append(all, line)
		}
		u.Host = "leader." + order[i] + ".discoverd:5432"
		return next(u.String(), query)
	}
	return func() []string { return all }
}

// others are the names of asked under which another server answered.
func others(asked []string) (out []string) {
	for _, line := range asked {
		if name, app, _ := strings.Cut(line, " -> "); name != app {
			out = append(out, line)
		}
	}
	return out
}

// A primary that was replaced never follows the new one. It is retired, stays stopped, and
// a new replica takes its place. A promote back to it is refused (NEW-218).
func TestNoPromoteBackToARetiredPrimary(t *testing.T) {
	for _, body := range []string{"{}", `{"force":true}`} {
		r := newProcRig(t, "", true)
		asked := r.byName()
		if code, body := r.promote(); code != 200 {
			t.Fatal(code, body)
		}
		apps := []string{r.leader.App, r.fol.App}
		was := []map[string]string{r.ctl.currentRelease(t, apps[0]).Env, r.ctl.currentRelease(t, apps[1]).Env}
		if was[1][postgres.EnvServiceAlias] != r.leader.App {
			t.Fatalf("the new primary does not serve the name of the old one: %v", was[1])
		}
		rec := r.post("/databases/"+r.leader.App+"/promote", body)
		if rec.Code < 400 || rec.Code >= 500 {
			t.Errorf("%s: %d %s", body, rec.Code, rec.Body)
		}
		for i, app := range apps {
			now := r.ctl.currentRelease(t, app).Env
			if now["FLYNN_POSTGRES_ROLE"] != was[i]["FLYNN_POSTGRES_ROLE"] || now[postgres.EnvServiceAlias] != was[i][postgres.EnvServiceAlias] {
				t.Errorf("%s: %s is %v, was %v", body, app, now, was[i])
			}
			if runs := r.ctl.runningRelease(app) != ""; runs != (i == 1) {
				t.Errorf("%s: %s runs: %v", body, app, runs)
			}
		}
		if got := others(asked()); len(got) > 0 {
			t.Error(got)
		}
		// The name of the retired one leads to the new one, so its answer would say nothing
		// about the server that was meant.
		if _, err := runSQL(r.leader.MaintenanceURL(), sqlWalBytes); err != nil || len(others(asked())) != 1 {
			t.Errorf("%v %v", err, asked())
		}
	}
}

// The second promote: the primary that is replaced took over the name of the first one, and
// the new one gets it. Each server is asked by its own name, under which no other registers.
func TestASecondPromoteAsksTheRightServers(t *testing.T) {
	for _, auto := range []bool{true, false} {
		r := newProcRig(t, "", true)
		if code, body := r.promote(); code != 200 {
			t.Fatal(code, body)
		}
		second, first := r.fol, r.leader.App
		next := r.addFollower(mustGet(t, r.store, second.App), auto)
		r.node(next.App).replay = r.node(second.App).wal
		asked := r.byName()
		r.fol = next
		if code, body := r.promote(); code != 200 {
			t.Fatalf("auto-failover %v: %d %s", auto, code, body)
		}
		if got := others(asked()); len(got) > 0 || !slices.Contains(asked(), next.App+" -> "+next.App) {
			t.Errorf("auto-failover %v: %v", auto, asked())
		}
		alias := map[bool]string{true: first}[auto]
		if env := r.ctl.currentRelease(t, next.App).Env; env["FLYNN_POSTGRES_ROLE"] != "primary" || env[postgres.EnvServiceAlias] != alias {
			t.Errorf("auto-failover %v: the new primary: %v", auto, env)
		}
		for _, app := range []string{first, second.App} {
			if env := r.ctl.currentRelease(t, app).Env; env["FLYNN_POSTGRES_ROLE"] != "deposed" || r.ctl.runningRelease(app) != "" {
				t.Errorf("auto-failover %v: %s is %v and runs on %q", auto, app, env, r.ctl.runningRelease(app))
			}
		}
	}
}
