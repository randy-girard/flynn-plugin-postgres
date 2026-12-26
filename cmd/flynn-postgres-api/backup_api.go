package main

import (
	"context"
	"errors"
	"fmt"
	"github.com/randy-girard/flynn/pkg/tenantbackup"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/inconshreveable/log15"
	"github.com/julienschmidt/httprouter"
	"github.com/randy-girard/flynn-plugin-postgres"
	"github.com/randy-girard/flynn-plugin-postgres/internal/dashui"
	ct "github.com/randy-girard/flynn/controller/types"
)

type backupView struct {
	Destination tenantbackup.Destination `json:"destination"`
	Miss        bool                     `json:"miss"`
	Status      tenantbackup.Status      `json:"status"`
	Backups     []tenantbackup.Dump      `json:"backups"`
}

type backupAPI interface {
	View(ref string) (backupView, error)
	Create(ref string) (tenantbackup.Result, error)
	Restore(ref, timestamp string) error
}

func (h *handler) currentBackups() backupAPI {
	if h == nil {
		return nil
	}
	if h.backupAPI != nil {
		return h.backupAPI
	}
	if h.client == nil {
		return nil
	}
	return liveBackups{h}
}

func (h *handler) listBackups(w http.ResponseWriter, _ *http.Request, p httprouter.Params) {
	h.writeBackupView(w, p.ByName("id"))
}

func (h *handler) createBackup(w http.ResponseWriter, _ *http.Request, p httprouter.Params) {
	h.writeBackupCreate(w, p.ByName("id"))
}

func (h *handler) restoreBackup(w http.ResponseWriter, r *http.Request, p httprouter.Params) {
	if stamp, ok := restoreStamp(w, r); ok {
		h.writeBackupRestore(w, p.ByName("id"), stamp)
	}
}

// restoreStamp is the backup a restore names, "" for the newest. A body that
// cannot be read names none, so it is refused.
func restoreStamp(w http.ResponseWriter, r *http.Request) (string, bool) {
	var body struct {
		Timestamp string `json:"timestamp"`
	}
	if err := decode(r, &body); err != nil {
		dashui.WriteJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid json"})
		return "", false
	}
	return strings.TrimSpace(body.Timestamp), true
}

func (h *handler) dashBackupList(w http.ResponseWriter, _ *http.Request, sess *dashui.Session) {
	ref, err := h.backupRef(sess)
	if err != nil {
		writeBackupError(w, err)
		return
	}
	h.writeBackupView(w, ref)
}

func (h *handler) dashBackupCreate(w http.ResponseWriter, _ *http.Request, sess *dashui.Session) {
	ref, err := h.backupRef(sess)
	if err != nil {
		writeBackupError(w, err)
		return
	}
	h.writeBackupCreate(w, ref)
}

func (h *handler) dashBackupRestore(w http.ResponseWriter, r *http.Request, sess *dashui.Session) {
	ref, err := h.backupRef(sess)
	if err != nil {
		writeBackupError(w, err)
		return
	}
	stamp, ok := restoreStamp(w, r)
	if !ok {
		return
	}
	if stamp == "" {
		dashui.WriteJSON(w, http.StatusBadRequest, map[string]string{"error": "choose a backup to restore"})
		return
	}
	h.writeBackupRestore(w, ref, stamp)
}

func (h *handler) backupRef(sess *dashui.Session) (string, error) {
	inst, err := h.dumpTarget(sess)
	if err != nil {
		return "", err
	}
	if inst.App != "" {
		return inst.App, nil
	}
	return inst.ID, nil
}

func (h *handler) writeBackupView(w http.ResponseWriter, ref string) {
	api := h.currentBackups()
	if api == nil {
		dashui.WriteJSON(w, 200, backupView{
			Destination: tenantbackup.Destination{Backend: "postgres", Allowed: false},
			Miss:        true,
		})
		return
	}
	view, err := api.View(ref)
	if err != nil {
		writeBackupError(w, err)
		return
	}
	if view.Backups == nil {
		view.Backups = []tenantbackup.Dump{}
	}
	dashui.WriteJSON(w, 200, view)
}

func (h *handler) writeBackupCreate(w http.ResponseWriter, ref string) {
	api := h.currentBackups()
	if api == nil {
		writeBackupError(w, fmt.Errorf("backup is not configured"))
		return
	}
	got, err := api.Create(ref)
	if err != nil {
		writeBackupError(w, err)
		return
	}
	out := map[string]any{"timestamp": got.Timestamp, "databases": got.Databases}
	if len(got.Skipped) > 0 {
		out["skipped"] = got.Skipped
	}
	dashui.WriteJSON(w, 200, out)
}

func (h *handler) writeBackupRestore(w http.ResponseWriter, ref, timestamp string) {
	api := h.currentBackups()
	if api == nil {
		writeBackupError(w, fmt.Errorf("backup is not configured"))
		return
	}
	if err := api.Restore(ref, timestamp); err != nil {
		writeBackupError(w, err)
		return
	}
	dashui.WriteJSON(w, 200, map[string]string{"status": "ok"})
}

func writeBackupError(w http.ResponseWriter, err error) {
	code := http.StatusBadRequest
	switch {
	case errors.Is(err, tenantbackup.ErrBusy):
		code = http.StatusConflict
	case errors.Is(err, postgres.ErrNotFound), errors.Is(err, tenantbackup.ErrNotListed):
		code = http.StatusNotFound
	}
	dashui.WriteJSON(w, code, map[string]string{"error": err.Error()})
}

func rejectFileBackup(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusBadRequest)
	_, _ = w.Write([]byte(`{"error":"tenant dumps are stored in the blobstore; use the backup list, not a file"}`))
}

type liveBackups struct{ h *handler }

func (l liveBackups) View(ref string) (backupView, error) {
	target, err := l.h.resolveBackupTarget(ref)
	if err != nil {
		return backupView{}, err
	}
	dest, err := l.h.backupDestination()
	if err != nil {
		return backupView{}, err
	}
	status := tenantbackup.NewHTTPStatus()
	st, err := status.Get(target.ResourceID)
	if errors.Is(err, tenantbackup.ErrStatusMissing) {
		st = tenantbackup.Status{ResourceID: target.ResourceID}
		err = nil
	}
	if err != nil {
		return backupView{}, err
	}
	dumps, err := status.ListDumps(target.ResourceID)
	if err != nil {
		return backupView{}, err
	}
	return backupView{
		Destination: dest,
		Miss:        tenantbackup.Miss(st.LastSuccessAt, time.Now().UTC()),
		Status:      st,
		Backups:     dumps,
	}, nil
}

func (l liveBackups) Create(ref string) (tenantbackup.Result, error) {
	target, err := l.h.resolveBackupTarget(ref)
	if err != nil {
		return tenantbackup.Result{}, err
	}
	dest, err := l.h.backupDestination()
	if err != nil {
		return tenantbackup.Result{}, err
	}
	return tenantbackup.RunBackup(context.Background(), tenantbackup.Input{
		Policy:      postgres.BackupPolicy,
		Target:      target,
		Now:         time.Now().UTC(),
		Destination: dest,
		Blobs:       tenantbackup.NewHTTPBlobs(),
		Status:      tenantbackup.NewHTTPStatus(),
		Dump:        execDump{},
	})
}

func (l liveBackups) Restore(ref, timestamp string) error {
	target, err := l.h.resolveBackupTarget(ref)
	if err != nil {
		return err
	}
	status := tenantbackup.NewHTTPStatus()
	if strings.TrimSpace(timestamp) == "" {
		dumps, err := status.ListDumps(target.ResourceID)
		if err != nil {
			return err
		}
		if len(dumps) == 0 {
			return tenantbackup.ErrNotListed
		}
		timestamp = dumps[0].Timestamp
	}
	return tenantbackup.RunRestore(context.Background(), tenantbackup.Input{
		Policy: postgres.BackupPolicy,
		Target: target,
		Blobs:  tenantbackup.NewHTTPBlobs(),
		Status: status,
		Dump:   execDump{},
	}, timestamp)
}

func (h *handler) backupDestination() (tenantbackup.Destination, error) {
	if h.appReleaseEnv != nil {
		if env := h.appReleaseEnv("blobstore"); env != nil {
			return tenantbackup.DestinationFromEnv(env), nil
		}
	}
	if h.client == nil {
		return tenantbackup.Destination{}, fmt.Errorf("backup is not configured")
	}
	rel, err := h.client.GetAppRelease("blobstore")
	if err != nil || rel == nil {
		if err == nil {
			err = fmt.Errorf("blobstore release is empty")
		}
		return tenantbackup.Destination{Backend: "postgres", Allowed: false}, err
	}
	return tenantbackup.DestinationFromEnv(rel.Env), nil
}

func (h *handler) resolveBackupTarget(ref string) (tenantbackup.Target, error) {
	ref = strings.TrimSpace(ref)
	if ref == "" {
		return tenantbackup.Target{}, postgres.ErrNotFound
	}
	list, err := h.postgresResources()
	if err != nil {
		return tenantbackup.Target{}, err
	}
	res := matchPostgresResource(list, ref)
	if res == nil {
		return tenantbackup.Target{}, postgres.ErrNotFound
	}
	app := ""
	role := ""
	if res.Env != nil {
		app = strings.TrimSpace(res.Env["FLYNN_POSTGRES"])
		role = strings.TrimSpace(res.Env["FLYNN_POSTGRES_ROLE"])
		if role == "" {
			role = strings.TrimSpace(res.Env["POSTGRES_ROLE"])
		}
	}
	var env map[string]string
	if app != "" {
		env = h.releaseEnv(app)
		if relRole := strings.TrimSpace(env["FLYNN_POSTGRES_ROLE"]); relRole != "" {
			role = relRole
		} else if relRole = strings.TrimSpace(env["POSTGRES_ROLE"]); relRole != "" {
			role = relRole
		}
	}
	return tenantbackup.Target{
		ResourceID:   res.ID,
		OwnerAccount: res.OwnerAccount,
		App:          app,
		Role:         role,
		HostID:       h.hostFor(res, app),
		ConnURL:      backupConnURL(env),
	}, nil
}

func (h *handler) postgresResources() ([]*ct.Resource, error) {
	if h.backupResources != nil {
		return h.backupResources()
	}
	if h.client == nil {
		return nil, fmt.Errorf("backup is not configured")
	}
	return h.client.ResourceList("postgres")
}

func (h *handler) releaseEnv(app string) map[string]string {
	if h.appReleaseEnv != nil {
		if env := h.appReleaseEnv(app); env != nil {
			return env
		}
	}
	if h.client == nil || app == "" {
		return nil
	}
	rel, err := h.client.GetAppRelease(app)
	if err != nil || rel == nil {
		return nil
	}
	return rel.Env
}

func (h *handler) hostFor(res *ct.Resource, app string) string {
	if h.backupHost != nil {
		return h.backupHost(res)
	}
	if h.client == nil || app == "" {
		return ""
	}
	jobs, err := h.client.JobList(app)
	if err != nil {
		return ""
	}
	return backupHostID(jobs)
}

func matchPostgresResource(list []*ct.Resource, ref string) *ct.Resource {
	var named *ct.Resource
	for _, res := range list {
		if res == nil {
			continue
		}
		if res.ID == ref || res.ExternalID == ref {
			return res
		}
		if res.Env == nil {
			continue
		}
		if res.Env["FLYNN_POSTGRES"] == ref || res.Env[postgres.ResourceIDEnv] == ref {
			named = res
		}
	}
	return named
}

func backupConnURL(env map[string]string) string {
	if env == nil {
		return ""
	}
	user := strings.TrimSpace(env["POSTGRES_USER"])
	db := strings.TrimSpace(env["POSTGRES_DB"])
	app := strings.TrimSpace(env["FLYNN_POSTGRES"])
	if user == "" || db == "" || app == "" {
		return ""
	}
	u := url.URL{
		Scheme:   "postgres",
		User:     url.UserPassword(user, env["POSTGRES_PASSWORD"]),
		Host:     "leader." + app + ".discoverd:5432",
		Path:     "/" + db,
		RawQuery: "sslmode=require",
	}
	return postgres.VerifyFullURL(u.String(), env[postgres.EnvTLSCACert])
}

func backupHostID(jobs []*ct.Job) string {
	for _, job := range jobs {
		if job == nil || job.HostID == "" {
			continue
		}
		if job.Type != "" && job.Type != postgres.ProcessName {
			continue
		}
		switch job.State {
		case ct.JobStateUp, ct.JobStateStarting, ct.JobStatePending:
			return job.HostID
		}
	}
	return ""
}

// purgeTenantBackups deletes every catalogued object and catalog row of
// the resource being deprovisioned, before the controller drops it. A
// timestamp whose object delete fails keeps its row (DATA-30); the error is
// logged and does not block the delete.
func (h *handler) purgeTenantBackups(inst *postgres.Instance) {
	if h == nil || inst == nil {
		return
	}
	if h.log == nil {
		h.log = log15.New()
	}
	ref := firstNonEmpty(inst.App, inst.ID)
	if ref == "" || h.client == nil {
		return
	}
	target, err := h.resolveBackupTarget(ref)
	if err != nil {
		h.log.Error("resolve tenant backup before delete", "err", err, "ref", ref)
		return
	}
	if err := tenantbackup.DeleteAll(context.Background(), tenantbackup.Input{
		Policy: postgres.BackupPolicy,
		Target: target,
		Blobs:  tenantbackup.NewHTTPBlobs(),
		Status: tenantbackup.NewHTTPStatus(),
	}); err != nil {
		h.log.Error("delete tenant backups before delete", "err", err, "ref", ref)
	}
}

// backupScheduler is the shared daily schedule (flynn/pkg/tenantbackup).
// Followers and deposed primaries are not backup sources.
func (h *handler) backupScheduler() *tenantbackup.Scheduler {
	h.backupSchedOnce.Do(func() {
		h.backupSched = &tenantbackup.Scheduler{
			Service:   "postgres-backup",
			Resources: h.postgresResources,
			Statuses: func() (map[string]tenantbackup.Status, error) {
				if h.backupStatuses != nil {
					return h.backupStatuses()
				}
				return tenantbackup.NewHTTPStatus().StatusMap()
			},
			Host: func(res *ct.Resource) (string, bool) {
				if !resourceIsPrimary(res) {
					return "", false
				}
				return h.hostFor(res, res.Env["FLYNN_POSTGRES"]), true
			},
			Run: func(id string) (tenantbackup.Result, error) {
				api := h.currentBackups()
				if api == nil {
					return tenantbackup.Result{}, fmt.Errorf("backup is not configured")
				}
				return api.Create(id)
			},
			Discoverd: postgres.NewDiscoverdClient,
		}
		if h.log != nil {
			h.backupSched.Log = h.log
		}
	})
	return h.backupSched
}

func resourceIsPrimary(res *ct.Resource) bool {
	if res == nil {
		return false
	}
	role := res.Env["FLYNN_POSTGRES_ROLE"]
	if role == "" {
		role = res.Env["POSTGRES_ROLE"]
	}
	return tenantbackup.PrimaryRole(role)
}
