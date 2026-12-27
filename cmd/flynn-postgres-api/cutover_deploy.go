package main

import (
	"fmt"
	"maps"
	"strings"
	"time"

	"github.com/randy-girard/flynn-plugin-postgres"
	ct "github.com/randy-girard/flynn/controller/types"
)

type tenantDeployClient interface {
	GetApp(string) (*ct.App, error)
	GetAppRelease(string) (*ct.Release, error)
	CreateRelease(string, *ct.Release) error
	DeployAppRelease(string, string, <-chan struct{}) error
}

type tenantHeadReleaseClient interface {
	DeploymentList(string) ([]*ct.Deployment, error)
	GetRelease(string) (*ct.Release, error)
}

// deployTenantPostgresEnv forks the attached app's release with URLs pointing
// at the promoted primary, CreateDeployment, and waits until that deploy
// finishes. Isolated datastore apps are skipped. The old primary stays up
// until this returns, then DropPrevious can delete it. The result is the URLs
// and hosts that changed in the release of the app.
func deployTenantPostgresEnv(c tenantDeployClient, appRef string, previous, promoted *postgres.Instance) (map[string]string, error) {
	if c == nil || promoted == nil || strings.TrimSpace(appRef) == "" {
		return nil, nil
	}
	app, err := c.GetApp(appRef)
	if err != nil || app == nil {
		return nil, err
	}
	if skipTenantPostgresDeploy(app, previous, promoted) {
		return nil, nil
	}
	rel, err := tenantHeadRelease(c, app.ID)
	if err != nil || rel == nil {
		return nil, err
	}
	next := *rel
	next.ID = ""
	next.Env = cloneEnv(rel.Env)
	next.Processes = cloneProcesses(rel.Processes)
	rewriteReleasePostgresURLs(&next, previous, promoted)
	if envEqual(rel.Env, next.Env) && processesEnvEqual(rel.Processes, next.Processes) {
		if err := moveStillDeploys(c, app, rel, previous, promoted); err != nil {
			return nil, err
		}
		return movedBefore(c, app, postgresCutoverNote(previous, promoted)), nil
	}
	stampSystemDeployMeta(&next, postgresCutoverNote(previous, promoted))
	if err := c.CreateRelease(app.ID, &next); err != nil {
		return nil, err
	}
	stop := make(chan struct{})
	timer := time.AfterFunc(instanceReadyTimeout, func() { close(stop) })
	defer timer.Stop()
	if err := c.DeployAppRelease(app.ID, next.ID, stop); err != nil {
		return nil, fmt.Errorf("deploy %s onto %s: %w", app.Name, promoted.App, err)
	}
	return changedInRelease(rel, &next), nil
}

func changedInRelease(before, after *ct.Release) map[string]string {
	changed := map[string]string{}
	for name, p := range after.Processes {
		maps.Copy(changed, changedURLEnv(before.Processes[name].Env, p.Env))
	}
	maps.Copy(changed, changedURLEnv(before.Env, after.Env))
	return changed
}

// movedBefore is what the deployment of the release that runs changed, when an earlier try of
// the same move (note) made that release and gave up before the deployment ended. It is only
// for the report, so what cannot be read is left out.
func movedBefore(c tenantDeployClient, app *ct.App, note string) map[string]string {
	h, ok := c.(tenantHeadReleaseClient)
	live, err := c.GetAppRelease(app.ID)
	if !ok || err != nil || live == nil || live.Meta[metaSystemDeployNote] != note {
		return nil
	}
	list, err := h.DeploymentList(app.ID)
	if err != nil {
		return nil
	}
	for _, d := range list {
		if d == nil || d.NewReleaseID != live.ID || d.OldReleaseID == live.ID {
			continue
		}
		if old, err := h.GetRelease(d.OldReleaseID); err == nil && old != nil {
			return changedInRelease(old, live)
		}
	}
	return nil
}

// moveStillDeploys is an error when head, which moves app to promoted, is the
// release of an unfinished deployment and the release that runs now does not:
// the deployment can still fail, and then the app stays where it is.
func moveStillDeploys(c tenantDeployClient, app *ct.App, head *ct.Release, previous, promoted *postgres.Instance) error {
	live, err := c.GetAppRelease(app.ID)
	if err != nil || live == nil || live.ID == head.ID {
		return err
	}
	moved := *live
	moved.Env = cloneEnv(live.Env)
	moved.Processes = cloneProcesses(live.Processes)
	rewriteReleasePostgresURLs(&moved, previous, promoted)
	if envEqual(live.Env, moved.Env) && processesEnvEqual(live.Processes, moved.Processes) {
		return nil
	}
	return fmt.Errorf("the deployment that moves %s to %s is still running", app.Name, promoted.App)
}

const (
	metaSystemDeploy     = "flynn-system-deploy"
	metaSystemDeployNote = "flynn-system-deploy.note"
)

func stampSystemDeployMeta(rel *ct.Release, note string) {
	if rel == nil {
		return
	}
	rel.Meta = cloneEnv(rel.Meta)
	rel.Meta[metaSystemDeploy] = "true"
	if n := strings.TrimSpace(note); n != "" {
		rel.Meta[metaSystemDeployNote] = n
	}
}

func postgresCutoverNote(previous, promoted *postgres.Instance) string {
	to, from := "", ""
	if promoted != nil {
		to = strings.TrimSpace(promoted.App)
	}
	if previous != nil {
		from = strings.TrimSpace(previous.App)
	}
	switch {
	case to != "" && from != "":
		return fmt.Sprintf("System deployment: Flynn moved Postgres from %s to %s and updated connection URLs. This is not a git push.", from, to)
	case to != "":
		return fmt.Sprintf("System deployment: Flynn moved Postgres to %s and updated connection URLs. This is not a git push.", to)
	default:
		return "System deployment: Flynn updated this app's Postgres connection URLs after a primary cutover. This is not a git push."
	}
}

func skipTenantPostgresDeploy(app *ct.App, previous, promoted *postgres.Instance) bool {
	if app == nil {
		return true
	}
	name := strings.TrimSpace(app.Name)
	if postgres.IsolatedInstanceApp(name) {
		return true
	}
	if app.Meta["flynn-datastore"] == "true" {
		return true
	}
	if promoted != nil && (name == promoted.App || app.ID == promoted.App) {
		return true
	}
	if previous != nil && (name == previous.App || app.ID == previous.App) {
		return true
	}
	return false
}

func tenantHeadRelease(c tenantDeployClient, appID string) (*ct.Release, error) {
	if h, ok := c.(tenantHeadReleaseClient); ok {
		if list, err := h.DeploymentList(appID); err == nil {
			live, _ := c.GetAppRelease(appID)
			liveID := ""
			if live != nil {
				liveID = live.ID
			}
			if id := headReleaseID(liveID, list); id != "" && id != liveID {
				if rel, err := h.GetRelease(id); err == nil && rel != nil {
					return rel, nil
				}
			}
		}
	}
	return c.GetAppRelease(appID)
}

func headReleaseID(liveID string, deps []*ct.Deployment) string {
	for _, d := range deps {
		if d == nil || d.FinishedAt != nil {
			continue
		}
		if id := strings.TrimSpace(d.NewReleaseID); id != "" {
			return id
		}
	}
	return strings.TrimSpace(liveID)
}

// rewriteReleasePostgresURLs changes only what Flynn put into the tenant's
// release. applyPostgresResourceEnv and stripTenantPostgresCredentials are for
// the controller resource row: here they would delete the tenant's own PG*
// and POSTGRES_* variables.
func rewriteReleasePostgresURLs(rel *ct.Release, previous, promoted *postgres.Instance) {
	if rel == nil {
		return
	}
	if rel.Env == nil {
		rel.Env = map[string]string{}
	}
	if postgres.RewriteTenantEnv(rel.Env, previous, promoted) {
		setPostgresRoleEnv(promoted, rel.Env, nil)
		delete(rel.Env, postgres.EnvReaderUser)
		delete(rel.Env, postgres.EnvReaderPassword)
	}
	for name, p := range rel.Processes {
		if p.Env == nil {
			continue
		}
		postgres.RewriteTenantEnv(p.Env, previous, promoted)
		rel.Processes[name] = p
	}
}

func cloneEnv(env map[string]string) map[string]string {
	if env == nil {
		return map[string]string{}
	}
	out := make(map[string]string, len(env))
	for k, v := range env {
		out[k] = v
	}
	return out
}

func cloneProcesses(in map[string]ct.ProcessType) map[string]ct.ProcessType {
	if in == nil {
		return nil
	}
	out := make(map[string]ct.ProcessType, len(in))
	for k, v := range in {
		p := v
		if v.Env != nil {
			p.Env = cloneEnv(v.Env)
		}
		out[k] = p
	}
	return out
}

func processesEnvEqual(a, b map[string]ct.ProcessType) bool {
	if len(a) != len(b) {
		return false
	}
	for k, pa := range a {
		pb, ok := b[k]
		if !ok || !envEqual(pa.Env, pb.Env) {
			return false
		}
	}
	return true
}
