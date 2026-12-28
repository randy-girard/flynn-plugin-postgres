package main

import (
	"context"
	"errors"
	"fmt"
	"github.com/randy-girard/flynn/pkg/pluginui"
	"github.com/randy-girard/flynn/pkg/tenantbackup"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/julienschmidt/httprouter"
	"github.com/randy-girard/flynn-plugin-postgres"
	"github.com/randy-girard/flynn-plugin-postgres/internal/dashui"
	ct "github.com/randy-girard/flynn/controller/types"
)

type backupAPI interface {
	View(ref string) (tenantbackup.View, error)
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

func (h *handler) dashBackupCreate(w http.ResponseWriter, r *http.Request, sess *dashui.Session) {
	ref, err := h.backupRef(sess)
	if pluginui.FromPage(r) {
		page := tenantbackup.Page{Err: err}
		if err == nil {
			page.BackedUp(h.runBackup(ref))
		}
		h.writeBackupPage(w, sess, page)
		return
	}
	if err != nil {
		writeBackupError(w, err)
		return
	}
	h.writeBackupCreate(w, ref)
}

func (h *handler) dashBackupRestore(w http.ResponseWriter, r *http.Request, sess *dashui.Session) {
	ref, err := h.backupRef(sess)
	if pluginui.FromPage(r) {
		page := tenantbackup.Page{Err: err}
		if err == nil {
			page.Restore(r, func(stamp string) error { return h.runRestore(ref, stamp) })
		}
		h.writeBackupPage(w, sess, page)
		return
	}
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

func (h *handler) backupView(ref string) (tenantbackup.View, error) {
	api := h.currentBackups()
	if api == nil {
		return tenantbackup.View{Destination: tenantbackup.Destination{Backend: "postgres"}, Miss: true}, nil
	}
	return api.View(ref)
}

func (h *handler) writeBackupView(w http.ResponseWriter, ref string) {
	view, err := h.backupView(ref)
	if err != nil {
		writeBackupError(w, err)
		return
	}
	if view.Backups == nil {
		view.Backups = []tenantbackup.Dump{}
	}
	dashui.WriteJSON(w, 200, view)
}

var errNoBackups = errors.New("backup is not configured")

func (h *handler) runBackup(ref string) (tenantbackup.Result, error) {
	api := h.currentBackups()
	if api == nil {
		return tenantbackup.Result{}, errNoBackups
	}
	return api.Create(ref)
}

func (h *handler) runRestore(ref, timestamp string) error {
	api := h.currentBackups()
	if api == nil {
		return errNoBackups
	}
	return api.Restore(ref, timestamp)
}

func (h *handler) writeBackupCreate(w http.ResponseWriter, ref string) {
	got, err := h.runBackup(ref)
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
	if err := h.runRestore(ref, timestamp); err != nil {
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

func (l liveBackups) View(ref string) (tenantbackup.View, error) {
	res, err := l.h.backupResource(ref)
	if err != nil {
		return tenantbackup.View{}, err
	}
	dest, err := l.h.backupDestination()
	if err != nil {
		return tenantbackup.View{}, err
	}
	return tenantbackup.ReadView(tenantbackup.NewHTTPStatus(), res.ID, dest, time.Now())
}

// Create takes one backup. An error before the lock is taken (the instance's
// release, the blobstore release) is recorded as a failed attempt, so the
// schedule backs off and pg:backups shows it (DATA-30). A resource that is
// not a backup source is refused, not recorded.
func (l liveBackups) Create(ref string) (tenantbackup.Result, error) {
	res, err := l.h.backupResource(ref)
	if err != nil {
		return tenantbackup.Result{}, err
	}
	target, err := l.h.dumpFrom(res)
	if errors.Is(err, tenantbackup.ErrFollower) {
		return tenantbackup.Result{}, err
	}
	var dest tenantbackup.Destination
	if err == nil {
		dest, err = l.h.backupDestination()
	}
	now, status := time.Now().UTC(), tenantbackup.NewHTTPStatus()
	if err != nil {
		if ferr := status.Fail(res.ID, err.Error(), now); ferr != nil && l.h.log != nil {
			l.h.log.Error("record a failed tenant backup", "err", ferr, "resource", res.ID)
		}
		return tenantbackup.Result{}, err
	}
	return tenantbackup.RunBackup(context.Background(), tenantbackup.Input{
		Policy:      postgres.BackupPolicy,
		Target:      target,
		Now:         now,
		Destination: dest,
		Blobs:       tenantbackup.NewHTTPBlobs(),
		Status:      status,
		Dump:        execDump{},
	})
}

func (l liveBackups) Restore(ref, timestamp string) error {
	res, err := l.h.backupResource(ref)
	if err != nil {
		return err
	}
	target, err := l.h.backupTarget(res)
	if err != nil {
		return err
	}
	if err := l.h.refuseWaiting(target.App); err != nil {
		return err
	}
	if target.Siblings, err = l.h.siblings(target); err != nil {
		return err
	}
	status := tenantbackup.NewHTTPStatus()
	if strings.TrimSpace(timestamp) == "" {
		newest, err := tenantbackup.Newest(status, target.ResourceID)
		if err != nil {
			return err
		}
		timestamp = newest
	}
	return tenantbackup.RunRestore(context.Background(), tenantbackup.Input{
		Policy: postgres.BackupPolicy,
		Target: target,
		Blobs:  tenantbackup.NewHTTPBlobs(),
		Status: status,
		Dump:   execDump{},
	}, timestamp)
}

// siblings are the other resources that the instance of target serves, after a
// promote or a failover. A restore locks them too (NEW-129).
func (h *handler) siblings(target tenantbackup.Target) ([]string, error) {
	list, err := h.postgresResources()
	if err != nil {
		return nil, err
	}
	return tenantbackup.Siblings(list, target, func(res *ct.Resource) (string, error) {
		inst, err := h.backupInstance(res)
		if err != nil {
			return "", err
		}
		return inst.App, nil
	})
}

// lockFileRestore keeps the backups of the instance app away until unlock, while a file is
// restored into it. One would store the half-restored data as good (DATA-96).
func (h *handler) lockFileRestore(ctx context.Context, app string) (unlock func(), err error) {
	ids, err := h.siblings(tenantbackup.Target{App: app})
	if err != nil {
		return nil, err
	}
	return tenantbackup.LockRestore(ctx, tenantbackup.NewHTTPStatus(), ids...)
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

func (h *handler) backupResource(ref string) (*ct.Resource, error) {
	list, err := h.postgresResources()
	if err != nil {
		return nil, err
	}
	res := matchPostgresResource(list, strings.TrimSpace(ref))
	if res == nil {
		return nil, postgres.ErrNotFound
	}
	return res, nil
}

// backupTarget is the resource's catalog identity and the instance a backup
// of it reads and a restore writes: the primary that serves the resource's
// service name, as the controller's releases have it (the store is per API
// process). After an auto-failover that is the promoted replica.
func (h *handler) backupTarget(res *ct.Resource) (tenantbackup.Target, error) {
	inst, err := h.backupInstance(res)
	if err != nil {
		return tenantbackup.Target{}, err
	}
	return tenantbackup.Target{
		ResourceID:   res.ID,
		OwnerAccount: res.OwnerAccount,
		App:          inst.App,
		Role:         string(inst.Role),
		HostID:       h.hostFor(res, inst.App),
		ConnURL:      inst.connURL,
	}, nil
}

// dumpFrom is backupTarget for a dump. A follower with data that its primary lacks is dumped
// itself: for those it is the source, and nothing else saves them before a restart. A restore
// never writes to it.
func (h *handler) dumpFrom(res *ct.Resource) (tenantbackup.Target, error) {
	target, err := h.backupTarget(res)
	if !errors.Is(err, tenantbackup.ErrFollower) {
		return target, err
	}
	inst, rerr := h.releasedInstance(strings.TrimSpace(res.Env["FLYNN_POSTGRES"]))
	if rerr != nil {
		return target, err
	}
	noted, nerr := h.noted(inst.Instance)
	if nerr != nil {
		return target, fmt.Errorf("%w, and it is not known whether %s has data that its primary lacks: %w", err, inst.App, nerr)
	}
	if !noted {
		return target, err
	}
	return tenantbackup.Target{
		ResourceID:   res.ID,
		OwnerAccount: res.OwnerAccount,
		App:          inst.App,
		Role:         string(postgres.RolePrimary),
		HostID:       h.hostFor(res, inst.App),
		ConnURL:      inst.connURL,
	}, nil
}

// releasedPG is an instance on an app's current release and the URL of its
// own login there.
type releasedPG struct {
	*postgres.Instance
	connURL string
}

func (h *handler) backupInstance(res *ct.Resource) (releasedPG, error) {
	name := strings.TrimSpace(res.Env["FLYNN_POSTGRES"])
	if !postgres.IsolatedInstanceApp(name) {
		return releasedPG{}, tenantbackup.NoInstance("this postgres resource has no instance of its own to back up")
	}
	return tenantbackup.ServingInstance(name, h.releasedInstance, func(p releasedPG) tenantbackup.Served {
		return tenantbackup.Served{App: p.App, Name: p.StableService(), Role: string(p.Role), Leader: p.LeaderID}
	})
}

// releasedInstance is the instance on an app's current release. ref is an
// app name; a leader can also be recorded by its store id.
func (h *handler) releasedInstance(ref string) (releasedPG, error) {
	app := ref
	if !postgres.IsolatedInstanceApp(ref) {
		if inst, err := h.store.Get(ref); err == nil && inst != nil && inst.App != "" {
			app = inst.App
		}
	}
	env, err := h.releaseEnv(app)
	if err == nil {
		if inst := postgres.InstanceFromEnv("", app, cloneEnv(env)); inst != nil {
			inst.App = app
			if url := backupConnURL(app, env); url != "" {
				return releasedPG{inst, url}, nil
			}
		}
		err = tenantbackup.NoInstance("it has no postgres instance")
	}
	return releasedPG{}, fmt.Errorf("read the release of %s: %w", ref, err)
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

func (h *handler) releaseEnv(app string) (map[string]string, error) {
	if h.appReleaseEnv != nil {
		if env := h.appReleaseEnv(app); env != nil {
			return env, nil
		}
	}
	if h.client == nil {
		return nil, errors.New("backup is not configured")
	}
	rel, err := h.client.GetAppRelease(app)
	if err != nil {
		return nil, err
	}
	if rel == nil {
		return nil, errors.New("no release")
	}
	return rel.Env, nil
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

// matchPostgresResource is the resource with that id, or the oldest one of
// that instance name: a switchover points two resources at the promoted
// instance.
func matchPostgresResource(list []*ct.Resource, ref string) *ct.Resource {
	if ref == "" {
		return nil
	}
	var named *ct.Resource
	for _, res := range list {
		if res == nil {
			continue
		}
		if res.ID == ref || res.ExternalID == ref {
			return res
		}
		if (res.Env["FLYNN_POSTGRES"] == ref || res.Env[postgres.ResourceIDEnv] == ref) && (named == nil || olderResource(res, named)) {
			named = res
		}
	}
	return named
}

func olderResource(a, b *ct.Resource) bool {
	at, bt := tenantbackup.ResourceCreated(a), tenantbackup.ResourceCreated(b)
	if at.Equal(bt) {
		return a.ID < b.ID
	}
	return at.Before(bt)
}

func backupConnURL(app string, env map[string]string) string {
	user := strings.TrimSpace(env["POSTGRES_USER"])
	db := strings.TrimSpace(env["POSTGRES_DB"])
	if user == "" || db == "" {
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

// deleteResourceBackups deletes the blobstore objects and catalog rows of
// the resource being deprovisioned, before the controller drops it
// (DATA-30). id is the provider id the DELETE carries; app is the instance,
// for a delete by name. A failure is logged and does not block the delete,
// and neither does a slow blobstore: after a few seconds the rest is deleted
// in the background, and what stays the schedule deletes.
func (h *handler) deleteResourceBackups(id, app string) {
	list, err := h.postgresResources()
	if err == nil {
		err = tenantbackup.DeleteNamedResourceBackups(context.Background(), list, id, "FLYNN_POSTGRES", app, tenantbackup.Input{
			Policy: postgres.BackupPolicy,
			Blobs:  tenantbackup.NewHTTPBlobs(),
			Status: tenantbackup.NewHTTPStatus(),
		})
	}
	if err != nil && h.log != nil {
		h.log.Error("delete tenant backups of a deprovisioned resource", "err", err, "id", id, "app", app)
	}
}

// backupScheduler is the shared daily schedule (flynn/pkg/tenantbackup).
func (h *handler) backupScheduler() *tenantbackup.Scheduler {
	h.backupSchedOnce.Do(func() {
		h.backupSched = &tenantbackup.Scheduler{
			Service:   "postgres-backup",
			Provider:  "postgres",
			Resources: h.postgresResources,
			Statuses: func() (map[string]tenantbackup.Status, error) {
				if h.backupStatuses != nil {
					return h.backupStatuses()
				}
				return tenantbackup.NewHTTPStatus().StatusMap()
			},
			Host: h.backupSource,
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

// backupSource is the host a resource's dump runs on. ok is false for a
// resource that is not a backup source. An instance that cannot be read is
// still a source: its attempt records why it fails.
func (h *handler) backupSource(res *ct.Resource) (string, bool) {
	inst, err := h.backupInstance(res)
	if err != nil {
		return "", !errors.Is(err, tenantbackup.ErrFollower)
	}
	return h.hostFor(res, inst.App), true
}
