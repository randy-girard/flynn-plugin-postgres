package main

import (
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"

	"github.com/randy-girard/flynn-plugin-postgres"
	ct "github.com/randy-girard/flynn/controller/types"
)

func (h *handler) controllerAttachmentViews(refs ...string) []postgres.AttachmentInfo {
	r := h.findControllerResource(refs...)
	if r == nil {
		return nil
	}
	return attachmentInfosForResource(r, h.resolveAppName, h.resolveReleaseEnv)
}

func (h *handler) findControllerResource(refs ...string) *ct.Resource {
	if h == nil {
		return nil
	}
	var list []*ct.Resource
	var err error
	if h.listAllResources != nil {
		list, err = h.listAllResources()
	} else if h.client != nil {
		list, err = h.client.ResourceListAll()
	}
	if err != nil || len(list) == 0 {
		return nil
	}
	for _, r := range list {
		for _, ref := range refs {
			if resourceMatchesInstance(r, ref) {
				return r
			}
		}
	}
	return nil
}

func resourceMatchesInstance(r *ct.Resource, ref string) bool {
	ref = strings.TrimSpace(ref)
	if r == nil || ref == "" {
		return false
	}
	if strings.EqualFold(r.ID, ref) || strings.EqualFold(strings.TrimSpace(r.ExternalID), ref) {
		return true
	}
	if r.Env == nil {
		return false
	}
	if strings.EqualFold(strings.TrimSpace(r.Env["FLYNN_POSTGRES"]), ref) {
		return true
	}
	return strings.EqualFold(strings.TrimSpace(r.Env[postgres.ResourceIDEnv]), ref)
}

func resourceAppIDs(r *ct.Resource) []string {
	if r == nil {
		return nil
	}
	seen := map[string]bool{}
	var out []string
	add := func(id string) {
		id = strings.TrimSpace(id)
		if id == "" || seen[id] {
			return
		}
		seen[id] = true
		out = append(out, id)
	}
	for _, id := range r.Apps {
		add(id)
	}
	add(r.OwnerApp)
	return out
}

func attachmentInfosForResource(r *ct.Resource, nameOf func(string) string, envOf func(string) map[string]string) []postgres.AttachmentInfo {
	if r == nil {
		return nil
	}
	if nameOf == nil {
		nameOf = func(id string) string { return id }
	}
	if envOf == nil {
		envOf = func(string) map[string]string { return nil }
	}
	ids := resourceAppIDs(r)
	out := make([]postgres.AttachmentInfo, 0, len(ids))
	for _, id := range ids {
		name := strings.TrimSpace(nameOf(id))
		if name == "" {
			name = id
		}
		keys := postgres.AttachmentURLKeys(envOf(id), r.Env)
		out = append(out, postgres.AttachmentInfo{
			App:   name,
			ID:    id,
			As:    postgres.AttachmentName(keys),
			Keys:  keys,
			Owner: r.OwnedByApp(&ct.App{ID: id, Name: name}),
		})
	}
	return out
}

func (h *handler) resolveAppName(id string) string {
	id = strings.TrimSpace(id)
	if id == "" {
		return ""
	}
	if h != nil && h.appDisplayName != nil {
		if name := strings.TrimSpace(h.appDisplayName(id)); name != "" {
			return name
		}
	}
	if h == nil || h.client == nil {
		return id
	}
	app, err := h.client.GetApp(id)
	if err != nil || app == nil || strings.TrimSpace(app.Name) == "" {
		return id
	}
	return app.Name
}

func (h *handler) resolveReleaseEnv(id string) map[string]string {
	id = strings.TrimSpace(id)
	if id == "" {
		return nil
	}
	if h != nil && h.appReleaseEnv != nil {
		return h.appReleaseEnv(id)
	}
	if h == nil || h.client == nil {
		return nil
	}
	rel, err := h.client.GetAppRelease(id)
	if err != nil || rel == nil {
		return nil
	}
	return rel.Env
}

func (h *handler) cutoverResourceEnv(previous, promoted *postgres.Instance) {
	_ = h.cutoverAttachedApps(previous, promoted)
}

// cutoverAttachedApps is cutoverAttachedAppsReport without the report. also are more
// names under which a resource can have the apps.
func (h *handler) cutoverAttachedApps(previous, promoted *postgres.Instance, also ...string) error {
	_, err := h.moveAttachedApps(nil, previous, promoted, also...)
	return err
}

func (h *handler) allResources() ([]*ct.Resource, error) {
	if h.listAllResources != nil {
		return h.listAllResources()
	}
	if h.client != nil {
		return h.client.ResourceListAll()
	}
	return nil, nil
}

// cutoverAttachedAppsReport rewrites the controller resource rows of
// previous and promoted to promoted, deploys each attached app with the new
// env and waits for it, and returns what it changed (one per app, with the
// changed URLs and hosts of its release). An app that does not move is in the
// error, and the others move; running it again finishes the rest (rows already
// moved and apps already deployed are no-ops).
func (h *handler) cutoverAttachedAppsReport(previous, promoted *postgres.Instance) ([]postgres.Attachment, error) {
	return h.moveAttachedApps(nil, previous, promoted)
}

// moveAttachedApps is cutoverAttachedAppsReport in a task of the watch: it also
// stops when the lease is lost.
func (h *handler) moveAttachedApps(t *workTask, previous, promoted *postgres.Instance, also ...string) ([]postgres.Attachment, error) {
	if h == nil || promoted == nil || strings.TrimSpace(promoted.App) == "" {
		return nil, nil
	}
	if previous != nil && promoted.Role == postgres.RoleFollower && h.store != nil {
		// A follower takes over the apps of the follower it replaces, never
		// a name its primary serves. previous can be the old primary that
		// rejoined after a failover: the apps on its name are the primary's.
		own := *previous
		own.ServiceAlias = ""
		previous = &own
		if cur := h.store.Known(promoted.App); cur != nil && cur.LeaderID != "" {
			// A failover can have changed its primary since the caller read it.
			promoted = cur
		}
		primary, err := h.refreshInstance(promoted.LeaderID)
		if err != nil {
			return nil, fmt.Errorf("primary %s of %s: %w", promoted.LeaderID, promoted.App, err)
		}
		if isReplica(primary) {
			return nil, fmt.Errorf("%s is no longer a primary, so %s cannot replace its follower", primary.App, promoted.App)
		}
		if served := primary.StableService(); served == previous.App || served == promoted.App {
			return nil, nil
		}
	}
	list, err := h.allResources()
	if err != nil {
		return nil, err
	}
	refs := append([]string{promoted.App, promoted.ID}, also...)
	if previous != nil {
		// StableService is the name previous took over in a failover. That
		// resource's apps are on previous too (NEW-113).
		refs = append(refs, previous.App, previous.ID, previous.StableService())
	}
	matched := 0
	// All rows come before the first deploy: a job may look up the names that the rows of its
	// app have when it starts, and never another one (DATA-164). An app with a row that was not
	// written waits for the next try.
	var apps []string
	failed := map[string]bool{}
	var out []postgres.Attachment
	var errs []error // one app that does not move leaves the others to move
	for _, r := range list {
		if r == nil || r.Env == nil {
			continue
		}
		match := false
		for _, ref := range refs {
			if resourceMatchesInstance(r, ref) {
				match = true
				break
			}
		}
		if !match {
			continue
		}
		matched++
		before := cloneEnv(r.Env)
		postgres.RewriteAttachmentEnv(r.Env, previous, promoted)
		postgres.RewriteReaderLogin(r.Env, promoted)
		var leader *postgres.Instance
		if promoted.Role == postgres.RoleFollower && h.store != nil && promoted.LeaderID != "" {
			leader, _ = h.store.Get(promoted.LeaderID)
		}
		applyPostgresResourceEnv(promoted, r.Env, leader)
		stripTenantPostgresCredentials(r.Env)
		if err := t.mayChange(); err != nil {
			return out, errors.Join(append(errs, err)...)
		}
		if h.client != nil && !envEqual(before, r.Env) {
			if err := h.client.PutResource(r); err != nil {
				errs = append(errs, fmt.Errorf("put resource %s: %w", r.ID, err))
				for _, appID := range resourceAppIDs(r) {
					failed[appID] = true
				}
				continue
			}
		}
		for _, appID := range resourceAppIDs(r) {
			if !slices.Contains(apps, appID) {
				apps = append(apps, appID)
			}
		}
	}
	deployed := 0
	for _, appID := range apps {
		if failed[appID] {
			continue
		}
		if err := t.mayChange(); err != nil {
			return out, errors.Join(append(errs, err)...)
		}
		deployed++
		changed, err := deployTenantPostgresEnv(h.client, appID, previous, promoted)
		if err != nil {
			errs = append(errs, fmt.Errorf("move app %s to %s: %w", h.resolveAppName(appID), promoted.App, err))
		}
		if len(changed) > 0 {
			out = append(out, rewrittenAttachment(h.resolveAppName(appID), changed))
		}
	}
	if h.log != nil {
		prev := ""
		if previous != nil {
			prev = previous.App
		}
		h.log.Info("cutover attached apps", "previous", prev, "promoted", promoted.App, "matched", matched, "deployed", deployed, "failed", len(errs))
	}
	return out, errors.Join(errs...)
}

// changedURLEnv is the *_URL and *HOST keys of after whose value differs from before.
func changedURLEnv(before, after map[string]string) map[string]string {
	out := map[string]string{}
	for k, v := range after {
		if (k == "PGHOST" || strings.HasSuffix(k, "_URL") || strings.HasSuffix(k, "_HOST")) && before[k] != v {
			out[k] = v
		}
	}
	return out
}

func rewrittenAttachment(app string, env map[string]string) postgres.Attachment {
	keys := make([]string, 0, len(env))
	for k := range env {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	a := postgres.Attachment{App: app, Env: env}
	if len(keys) > 0 {
		a.URL = env[keys[0]]
		if v, ok := env["DATABASE_URL"]; ok {
			a.URL = v
		}
		a.As = strings.TrimSuffix(postgres.AttachmentName(keys), "_URL")
	}
	return a
}

func (h *handler) hydrateInstanceAttachments(inst *postgres.Instance, r *ct.Resource) {
	if inst == nil || r == nil {
		return
	}
	views := attachmentInfosForResource(r, h.resolveAppName, h.resolveReleaseEnv)
	if len(views) == 0 {
		return
	}
	atts := make([]postgres.Attachment, 0, len(views))
	for _, v := range views {
		env := map[string]string{}
		src := h.resolveReleaseEnv(v.ID)
		for _, k := range v.Keys {
			if src != nil && src[k] != "" {
				env[k] = src[k]
			}
		}
		as := strings.TrimSuffix(v.As, "_URL")
		atts = append(atts, postgres.Attachment{
			App: v.App,
			As:  as,
			Env: env,
		})
	}
	inst.Attachments = atts
}
