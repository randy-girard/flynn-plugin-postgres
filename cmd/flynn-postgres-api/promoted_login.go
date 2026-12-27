package main

import (
	"errors"
	"fmt"
	"net/url"
	"strings"

	"github.com/randy-girard/flynn-plugin-postgres"
	ct "github.com/randy-girard/flynn/controller/types"
)

// What a follower's login becomes when it stops following (DATA-53).
//
// Its own ro_ role never gets a write privilege: apps hold that login to read,
// and a promote, an unfollow or a failover is no request to let them write.
// The instance's app role owns the data and can write. The resource row hands
// out that login from now on, so attaching the resource again gives a writable
// URL, and an app that keeps the old URL keeps reading.

// syncResourceEnv makes the controller rows of inst say what it is now: its
// role and, once it no longer follows, its writable login. It reads the rows
// from the controller, so it also works on a process that did not provision
// inst. Running it again changes nothing.
func (h *handler) syncResourceEnv(inst *postgres.Instance) error {
	if h == nil || h.client == nil || inst == nil || strings.TrimSpace(inst.App) == "" {
		return nil
	}
	list, err := h.allResources()
	if err != nil {
		return fmt.Errorf("list resources: %w", err)
	}
	var errs []error
	for _, r := range list {
		if r == nil || r.Env == nil || strings.TrimSpace(r.Env["FLYNN_POSTGRES"]) != inst.App {
			continue
		}
		before := cloneEnv(r.Env)
		if inst.Role != postgres.RoleDeposed {
			postgres.HandOutWritableLogin(r.Env, inst)
		}
		applyPostgresResourceEnv(inst, r.Env, nil)
		stripTenantPostgresCredentials(r.Env)
		if envEqual(before, r.Env) {
			continue
		}
		if err := h.client.PutResource(r); err != nil {
			errs = append(errs, fmt.Errorf("put resource %s: %w", r.ID, err))
		}
	}
	return errors.Join(errs...)
}

// nameServingPrimary gives the resources of the name that the promoted instance
// took over to it: the CLI, the dashboard and a backup find an instance by its
// resource, and the one that this resource had is stopped (NEW-175). Such a
// resource names the first primary, or the one that served the name before this
// promote. Its URLs keep the name, and its apps stay. The resource that an earlier
// primary has of its own stays with it.
func (h *handler) nameServingPrimary(res *postgres.PromoteResult) error {
	to := res.Promoted
	served := to.StableService()
	if served == to.App || !h.live() {
		return nil
	}
	list, err := h.allResources()
	if err != nil {
		return fmt.Errorf("list resources: %w", err)
	}
	var errs []error
	for _, r := range list {
		if r == nil {
			continue
		}
		name := strings.TrimSpace(r.Env["FLYNN_POSTGRES"])
		if name != served && (name != res.PreviousLeader.App || !usesHost(r.Env, to.StableServiceHost())) {
			continue
		}
		r.Env["FLYNN_POSTGRES"] = to.App
		setPostgresRoleEnv(to, r.Env, nil)
		if err := h.client.PutResource(r); err != nil {
			errs = append(errs, fmt.Errorf("put resource %s: %w", r.ID, err))
		}
	}
	return errors.Join(errs...)
}

func usesHost(env map[string]string, host string) bool {
	for _, v := range env {
		if strings.Contains(v, host) {
			return true
		}
	}
	return false
}

// finishCopyLogin gives an unfollowed copy its own writable login and hands
// that out. Every step can be repeated: pg:unfollow again finishes what a
// failure or a restart of this process left.
func (h *handler) finishCopyLogin(inst *postgres.Instance) (*postgres.Instance, error) {
	if !h.live() || inst == nil {
		return inst, nil
	}
	own, err := h.giveCopyOwnLogin(inst)
	if err == nil {
		err = h.syncResourceEnv(own)
	}
	if err != nil {
		return nil, fmt.Errorf("%s is a standalone copy now, but its resource does not hand out a writable login yet: %w; run pg:unfollow %s again to finish", inst.App, err, inst.App)
	}
	return own, nil
}

// giveCopyOwnLogin changes the password of the copy's app role. Replication
// copied that role with the password it has on the former leader, which still
// runs: the login of the copy must not open the leader.
//
// The new password is in the instance's release (EnvNextPassword) before the
// server has it, so any API process can finish a change that stopped halfway.
// unfollowFollower puts it there with the release of the restart. A follower
// from before NEW-06 has no login of its own: its apps log in as the app role
// already, and its password stays.
func (h *handler) giveCopyOwnLogin(inst *postgres.Instance) (*postgres.Instance, error) {
	rel, err := h.client.GetAppRelease(inst.App)
	if err != nil {
		return nil, fmt.Errorf("read the release of %s: %w", inst.App, err)
	}
	own := withReleasePassword(inst, rel)
	next := strings.TrimSpace(rel.Env[postgres.EnvNextPassword])
	if next == "" {
		old, err := h.unfollowedByOldPlugin(own, rel)
		if err != nil {
			return nil, err
		}
		if !old {
			return own, h.store.SetAppPassword(inst.ID, own.AppPassword)
		}
		next = postgres.NewAppPassword()
		if err := setInstanceReleaseEnv(h.client, inst.App, map[string]string{postgres.EnvNextPassword: next}); err != nil {
			return nil, err
		}
	}
	sql, err := postgres.AppPasswordSQL(own.AppUser, next)
	if err != nil {
		return nil, err
	}
	_, sqlErr := runSQL(own.MaintenanceURL(), sql)
	own.AppPassword = next
	if sqlErr != nil {
		// An earlier try may have changed it and stopped before the release.
		if _, err := runSQL(own.MaintenanceURL(), "SELECT 1"); err != nil {
			return nil, fmt.Errorf("change the password of %s on %s: %w", own.AppUser, own.App, sqlErr)
		}
	}
	if err := setInstanceReleaseEnv(h.client, inst.App, map[string]string{
		"POSTGRES_PASSWORD":      next,
		postgres.EnvNextPassword: "",
	}); err != nil {
		return nil, err
	}
	return own, h.store.SetAppPassword(inst.ID, next)
}

// unfollowedByOldPlugin is a copy whose row still hands out its read-only
// login because the plugin that unfollowed it left it there. It is false for a
// promoted primary, whose app role is also the login of the apps that moved to
// it from the retired one.
func (h *handler) unfollowedByOldPlugin(inst *postgres.Instance, rel *ct.Release) (bool, error) {
	if strings.TrimSpace(inst.ReaderUser) == "" || strings.TrimSpace(rel.Env[postgres.EnvServiceAlias]) != "" {
		return false, nil
	}
	if _, retired, err := h.retiredFor(inst); err != nil || retired != nil {
		return false, err
	}
	list, err := h.allResources()
	if err != nil {
		return false, fmt.Errorf("list resources: %w", err)
	}
	readOnly := false
	for _, r := range list {
		if r == nil {
			continue
		}
		if l := strings.TrimSpace(r.Env["FLYNN_POSTGRES_LEADER"]); l != "" && (l == inst.App || l == inst.ID) && r.Env["FLYNN_POSTGRES_ROLE"] == "deposed" {
			return false, nil
		}
		for k, v := range r.Env {
			u, err := url.Parse(v)
			if err != nil || !strings.HasSuffix(k, "_URL") || u.User == nil || u.Hostname() != hostOnly(inst.ServiceHost) {
				continue
			}
			switch u.User.Username() {
			case inst.AppUser:
				return false, nil
			case inst.ReaderUser:
				readOnly = true
			}
		}
	}
	return readOnly, nil
}

// withReleasePassword is a copy of inst that logs in with the password in its
// release: the other API process may have changed it.
func withReleasePassword(inst *postgres.Instance, rel *ct.Release) *postgres.Instance {
	cur := *inst
	if rel != nil {
		if p := strings.TrimSpace(rel.Env["POSTGRES_PASSWORD"]); p != "" {
			cur.AppPassword = p
		}
	}
	return &cur
}

// writableNow is whether inst's release says primary and its server is out of
// recovery. The server may already have the password that the release only
// announces.
func writableNow(inst *postgres.Instance, rel *ct.Release) bool {
	if rel == nil || !strings.EqualFold(strings.TrimSpace(rel.Env["FLYNN_POSTGRES_ROLE"]), "primary") {
		return false
	}
	cur := withReleasePassword(inst, rel)
	recovering, _, ok := readReplicaRecovery(cur.MaintenanceURL())
	if next := strings.TrimSpace(rel.Env[postgres.EnvNextPassword]); !ok && next != "" {
		cur.AppPassword = next
		recovering, _, ok = readReplicaRecovery(cur.MaintenanceURL())
	}
	return ok && !recovering
}
