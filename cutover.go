package postgres

import (
	"net/url"
	"strings"
)

// RewriteAttachmentEnv points tenant *_URL values at the promoted primary
// and records FLYNN_POSTGRES as that app. Controller PutResource uses this
// after a follower swap; tenant jobs pick the new URL on their next deploy.
// Only URLs on the previous instance's host (its own or the stable name it
// answered for) change.
func RewriteAttachmentEnv(env map[string]string, previous, promoted *Instance) {
	if env == nil || promoted == nil {
		return
	}
	newHost := instanceServiceHost(promoted)
	if promoted.App != "" {
		env["FLYNN_POSTGRES"] = promoted.App
	}
	if newHost == "" {
		return
	}
	var oldHosts []string
	for _, h := range []string{instanceServiceHost(previous), previous.StableServiceHost()} {
		if h != "" && h != newHost {
			oldHosts = append(oldHosts, h)
		}
	}
	for k, v := range env {
		if k == "DATABASE_URL" || strings.HasSuffix(k, "_URL") || k == EnvFormerReader {
			for _, old := range oldHosts {
				v = strings.ReplaceAll(v, old+":", newHost+":")
				v = strings.ReplaceAll(v, old+"/", newHost+"/")
				if strings.HasSuffix(v, old) {
					v = strings.TrimSuffix(v, old) + newHost
				}
			}
			env[k] = v
		}
	}
}

// RewriteTenantEnv moves the env of an attached app's release from previous
// to promoted. The release belongs to the tenant, unlike the controller
// resource row: only values that name previous change, and nothing the
// tenant set is deleted or added (DATA-09). It reports whether the release's
// FLYNN_POSTGRES names one of the two, so the FLYNN_POSTGRES_* markers next
// to it describe promoted.
func RewriteTenantEnv(env map[string]string, previous, promoted *Instance) bool {
	if env == nil || promoted == nil {
		return false
	}
	name, had := env["FLYNN_POSTGRES"]
	RewriteAttachmentEnv(env, previous, promoted)
	RewriteReaderLogin(env, promoted)
	// After an automatic failover the env still has the name behind the alias.
	ours := had && name != "" && (name == promoted.App || previous != nil && (name == previous.App || name == previous.StableService()))
	if !ours {
		delete(env, "FLYNN_POSTGRES")
		if had {
			env["FLYNN_POSTGRES"] = name
		}
	}
	// Apps attached by an older plugin still have the split host variables.
	if to := instanceServiceHost(promoted); to != "" && previous != nil {
		for _, k := range []string{"PGHOST", "POSTGRES_HOST"} {
			if h := env[k]; h != "" && (h == instanceServiceHost(previous) || h == previous.StableServiceHost()) {
				env[k] = to
			}
		}
	}
	return ours
}

// RewriteReaderLogin replaces inst's own read-only follower login in *_URL
// values with its instance login once it no longer follows (a switchover
// made it the primary): apps attached to it can write. Other URLs, and URLs
// on other hosts, are left alone.
func RewriteReaderLogin(env map[string]string, inst *Instance) {
	if env == nil || inst == nil || inst.Role == RoleFollower {
		return
	}
	reader := strings.TrimSpace(inst.ReaderUser)
	if reader == "" || strings.TrimSpace(inst.AppUser) == "" {
		return
	}
	host := hostOf(instanceServiceHost(inst))
	for k, v := range env {
		if k != "DATABASE_URL" && !strings.HasSuffix(k, "_URL") {
			continue
		}
		u, err := url.Parse(v)
		if err != nil || u.User == nil || u.User.Username() != reader || hostOf(u.Host) != host {
			continue
		}
		u.User = url.UserPassword(inst.AppUser, inst.AppPassword)
		env[k] = u.String()
	}
}

// EnvFormerReader is, in the resource row of an instance that stopped
// following, the read-only URL the row had before. Apps keep that URL, and a
// detach finds an app's variable by the values in the row. The name has no
// _URL ending: addons:attach must not hand it out.
const EnvFormerReader = "FLYNN_POSTGRES_READER"

// HandOutWritableLogin is RewriteReaderLogin for inst's resource row.
func HandOutWritableLogin(row map[string]string, inst *Instance) {
	before := cloneEnv(row)
	RewriteReaderLogin(row, inst)
	for k, v := range before {
		if row[k] != v {
			row[EnvFormerReader] = v
		}
	}
}

func instanceServiceHost(inst *Instance) string {
	if inst == nil {
		return ""
	}
	if host := strings.TrimSpace(inst.ServiceHost); host != "" {
		return host
	}
	if inst.App != "" {
		return "leader." + inst.App + ".discoverd"
	}
	return ""
}
