package main

import (
	"errors"
	"fmt"
	"path"
	"slices"
	"strings"
	"time"

	"github.com/randy-girard/flynn-plugin-postgres"
	ct "github.com/randy-girard/flynn/controller/types"
	"github.com/randy-girard/flynn/pkg/datastoreguard"
	"github.com/randy-girard/flynn/pkg/pluginkit"
)

// A promote or a failover leaves the old primary stopped, with its volume (DATA-144). The plugin
// removes it postgres.DeposedGrace later when all of this is true, and keeps it at every doubt:
//
//   - The switch recorded that the new primary had every write (deposedNow): the old one had
//     shut down and said which data it had, and the follower had the same and had replayed the
//     last thing that it wrote, and no more.
//   - Its server has not started since, and its app has had no job since.
//   - No upgrade put a copy aside for it that is still there: that one stays, and so does this.
//   - No instance, add-on or app names it. The name that the new primary serves in its place
//     does not count: the controller rules on that as it does when an add-on is destroyed.
//   - The primary that serves now runs and has those data in its own history (holds). What the
//     releases say about who replaced whom is not taken for that.
//
// fate decides, for the reaper and for pg:info, so that both say the same.

// deposedNow is EnvDeposed for the primary of sw, which is stopped. Its follower still is one.
func (h *handler) deposedNow(sw *dbSwitch) string {
	d := postgres.Deposed{At: h.now()}
	if !sw.complete || h.records == nil {
		return d.String()
	}
	// What the old primary had comes from its own job, which wrote it at the clean stop. A later
	// look compares with that record (fate). An older image names no data, and stays.
	rec, _, err := h.records.Get(sw.leader.App)
	if err != nil || !rec.Stopped || rec.WAL >= sw.proven || rec.System == "" || rec.Timeline == 0 {
		return d.String()
	}
	// A follower of this run of the primary has the same data, and has replayed its stop and
	// nothing after it. One with another database, or with other data of the same one after an
	// older volume came back, is further.
	id, err := readIdentity(sw.fol.MaintenanceURL())
	if err != nil || id.system != rec.System || id.timeline != rec.Timeline || !postgres.ReplayedToEnd(rec.WAL, sw.applied.replayed) {
		h.logSwitch("nothing shows that the follower has the data of the old primary, which stays until somebody removes it", "primary", sw.leader.App, "follower", sw.fol.App,
			"stopped_at", rec.WAL, "replayed", sw.applied.replayed, "err", err)
		return d.String()
	}
	d.System, d.Timeline, d.End = rec.System, rec.Timeline, sw.proven
	return d.String()
}

// deposedFate is what becomes of a primary that was replaced.
type deposedFate struct {
	app string
	// due is when its grace is over, and isDue whether it is.
	due   time.Time
	isDue bool
	// stays is why it does not go at all, as long as that is so. waits is why it does not go
	// now: a later pass can find another answer.
	stays, waits string
}

// goes is whether it is removed now.
func (o deposedFate) goes() bool { return o.stays == "" && o.waits == "" && o.isDue }

func (o deposedFate) String() string {
	const layout = "2006-01-02 15:04 MST"
	switch {
	case o.stays != "":
		return o.app + " stays: " + o.stays
	case o.waits != "" && o.isDue:
		return fmt.Sprintf("%s is due for removal since %s, and waits: %s", o.app, o.due.UTC().Format(layout), o.waits)
	}
	return fmt.Sprintf("%s is removed with its volume after %s", o.app, o.due.UTC().Format(layout))
}

// deposedView is what the controller has, read once for all old primaries.
type deposedView struct {
	apps      []*ct.App
	all       []liveInstance // also those that are being deleted
	resources []*ct.Resource
}

// viewDeposed reads it. For pg:info the releases come from the ones that this process has read
// before: a release never changes.
func (h *handler) viewDeposed(info bool) (*deposedView, error) {
	v := &deposedView{}
	var err error
	if info {
		v.all, err = instancesOf(h.releases.Reader(h.client))
	} else {
		v.all, err = h.everyInstance()
	}
	if err != nil {
		return nil, err
	}
	if v.apps, err = h.client.AppList(); err != nil {
		return nil, err
	}
	if v.resources, err = h.allResources(); err != nil {
		return nil, err
	}
	return v, nil
}

func (v *deposedView) find(name string) *liveInstance {
	i := slices.IndexFunc(v.all, func(l liveInstance) bool { return name != "" && (l.App == name || l.ID == name) })
	if i < 0 {
		return nil
	}
	return &v.all[i]
}

func (v *deposedView) app(name string) *ct.App {
	i := slices.IndexFunc(v.apps, func(a *ct.App) bool { return a != nil && a.Name == name })
	if i < 0 {
		return nil
	}
	return v.apps[i]
}

// serving is the primary that has the place of old now, through all that were replaced since.
func (v *deposedView) serving(old liveInstance) *liveInstance {
	cur := &old
	for range 10 {
		if cur = v.find(cur.LeaderID); cur == nil || cur.deleting {
			return nil
		}
		if cur.Role == postgres.RolePrimary {
			return cur
		}
		if cur.Role != postgres.RoleDeposed {
			return nil
		}
	}
	return nil
}

// markedController shows the app name as deleteInstanceApps marks it: so the controller sees it
// when it is asked to delete the app.
type markedController struct {
	datastoreguard.Controller
	name, primary string
}

// ResourceListAll adds what a promote took away: that the accounts of the primary, which has
// taken the place of name, are those of name too. The guard then counts their variables.
func (c markedController) ResourceListAll() ([]*ct.Resource, error) {
	list, err := c.Controller.ResourceListAll()
	if err != nil {
		return nil, err
	}
	apps, err := c.Controller.AppList()
	if err != nil {
		return nil, err
	}
	all := slices.Clone(list)
	for _, r := range list {
		if r == nil || !datastoreguard.References(r.Env, c.primary) {
			continue
		}
		owners := []string{r.OwnerAccount}
		for _, app := range apps {
			if app != nil && slices.Contains(r.Apps, app.ID) {
				owners = append(owners, app.OwnerAccount)
			}
		}
		for _, owner := range owners {
			all = append(all, &ct.Resource{OwnerAccount: owner, Env: map[string]string{"FLYNN_POSTGRES": c.name}})
		}
	}
	return all, nil
}

func (c markedController) AppList() ([]*ct.App, error) {
	apps, err := c.Controller.AppList()
	for i, app := range apps {
		if app != nil && app.Name == c.name {
			marked := *app
			marked.Meta = cloneEnv(app.Meta)
			marked.Meta[deletingMeta] = "now"
			apps[i] = &marked
		}
	}
	return apps, err
}

// fate is what becomes of the deposed primary old. A question without an answer keeps it.
func (h *handler) fate(v *deposedView, old liveInstance) deposedFate {
	o := deposedFate{app: old.App}
	primary := v.serving(old)
	by := old.LeaderID
	if next := v.find(old.LeaderID); next != nil {
		by = next.App
	}
	d, ok := postgres.ParseDeposed(old.Deposed)
	if !ok {
		o.stays = fmt.Sprintf("the plugin did not record whether %s had all its data when it took its place", by)
		return o
	}
	if !d.Complete() {
		o.stays = fmt.Sprintf("it can have writes that %s lacks, because nothing showed that %s had all of them when it took its place", by, by)
		return o
	}
	o.due = d.At.Add(postgres.DeposedGrace)
	if h.records == nil {
		o.stays = "the plugin is not connected to discoverd"
		return o
	}
	if o.stays = h.named(v, old, primary); o.stays != "" {
		return o
	}
	if o.stays = h.ranSince(old, d); o.stays != "" {
		return o
	}
	// Nothing here asks what such a copy has: it can be the last one of other data.
	aside, err := h.putAside(old.App)
	if err != nil {
		o.stays = fmt.Sprintf("the controller does not say what upgrades put aside for it: %v", err)
		return o
	}
	if len(aside) > 0 {
		o.stays = fmt.Sprintf("an upgrade put %s aside for it, which can have data that nobody else has. When you do not need that copy, a cluster admin removes it with flynn -a %s apps:destroy, and %s goes by itself after that", strings.Join(aside, " and "), aside[0], old.App)
		return o
	}
	who, err := datastoreguard.ReferencingApp(datastoreguard.NewControllerSource(markedController{h.client, old.App, primary.App}), old.App)
	if err != nil {
		o.stays = fmt.Sprintf("the controller does not say which apps name it: %v", err)
		return o
	}
	if who != "" {
		o.stays = fmt.Sprintf("the app %s names it in its env", who)
		return o
	}
	// The proof is asked for before the date too: pg:info then says what is to come.
	o.isDue = !h.now().Before(o.due)
	for _, name := range []string{old.App, primary.App} {
		if app := v.app(name); app == nil || app.Meta[pluginkit.MetaSwitch] != "" {
			o.waits = fmt.Sprintf("a promote, unfollow or upgrade of %s is not finished", name)
			return o
		}
	}
	if jobs, err := h.listAppJobs(primary.App); err != nil || upRelease(jobs) == "" {
		o.waits = fmt.Sprintf("%s does not run", primary.App)
		return o
	}
	if forGood, err := holds(primary.Instance, d); err != nil && forGood {
		o.stays = err.Error()
	} else if err != nil {
		o.waits = err.Error()
	}
	return o
}

// dueNow is whether the record of l alone lets it go now. The reaper asks nothing else before.
func (h *handler) dueNow(l liveInstance) bool {
	d, ok := postgres.ParseDeposed(l.Deposed)
	return ok && d.Complete() && !h.now().Before(d.At.Add(postgres.DeposedGrace))
}

// named is who names old, "" when nobody does. primary is the one that serves in its place.
func (h *handler) named(v *deposedView, old liveInstance, primary *liveInstance) string {
	for _, l := range v.all {
		if l.App != old.App && l.follows(old.Instance) {
			return fmt.Sprintf("%s names it as the instance that it follows, or that took its place", l.App)
		}
	}
	if primary == nil {
		return "the primary that took its place is not there"
	}
	any := false
	for _, r := range v.resources {
		if r == nil {
			continue
		}
		name := strings.TrimSpace(r.Env["FLYNN_POSTGRES"])
		any = any || name != ""
		own := []string{old.App, old.ID}
		if slices.Contains(own, name) {
			return fmt.Sprintf("the add-on %s names it, and it goes with that add-on", r.ID)
		}
		// Its add-on has its ID for good. Without the app of old only the name leads to the database.
		ext := strings.TrimSpace(r.ExternalID)
		ids := []string{strings.TrimSpace(r.Env[postgres.ResourceIDEnv]), ext, path.Base(ext)}
		if slices.ContainsFunc(ids, func(id string) bool { return id != "" && slices.Contains(own, id) }) && name != primary.App {
			return fmt.Sprintf("its add-on %s does not name %s, which serves in its place; pg:promote %s repairs that", r.ID, primary.App, primary.App)
		}
	}
	if !any {
		return "the controller lists no add-on of a database"
	}
	return ""
}

// ranSince is why old can have data from after d, "" when it has none: its app has a job, or got
// one after it was replaced, or its server started. When a row of a job was written last says
// nothing: an update of the cluster writes them all again.
func (h *handler) ranSince(old liveInstance, d postgres.Deposed) string {
	since, err := h.deposedSince(old)
	if err != nil {
		return fmt.Sprintf("the controller does not say since when it is replaced: %v", err)
	}
	ids, err := h.releasesInUse(old.App)
	if err != nil {
		return fmt.Sprintf("the controller does not list its jobs: %v", err)
	}
	if len(ids) > 0 {
		return "it has a job, or a release of it asks for one"
	}
	jobs, err := h.listAppJobs(old.App)
	if err != nil {
		return fmt.Sprintf("the controller does not list its jobs: %v", err)
	}
	// Both times are of the clock of the controller's database.
	for _, j := range jobs {
		if j == nil {
			continue
		}
		if pluginkit.JobCanRun(j) {
			return "it has a job, or a release of it asks for one"
		}
		if j.CreatedAt == nil || j.CreatedAt.After(since) {
			return fmt.Sprintf("it had the job %s after it was replaced", j.ID)
		}
	}
	// A server writes that it starts before it does, and its clean stop is the last thing in its WAL.
	rec, _, err := h.records.Get(old.App)
	if err != nil {
		return fmt.Sprintf("discoverd does not say whether its server started again: %v", err)
	}
	if !rec.Stopped || rec.WAL >= d.End || rec.System != d.System || rec.Timeline != d.Timeline {
		return "its server started again after it was replaced"
	}
	return ""
}

// deposedSince is when the controller got the first release of old that has its EnvDeposed. A
// later change of the release, by env:set or by a promote that is finished again, makes a new one.
func (h *handler) deposedSince(old liveInstance) (since time.Time, err error) {
	releases, err := h.client.AppReleaseList(old.App)
	if err != nil {
		return since, err
	}
	for _, rel := range releases {
		if rel == nil || rel.Env[postgres.EnvDeposed] != old.Deposed || rel.Env["FLYNN_POSTGRES_ROLE"] != string(postgres.RoleDeposed) {
			continue
		}
		if rel.CreatedAt == nil {
			return since, errors.New("a release has no time")
		}
		if since.IsZero() || rel.CreatedAt.Before(since) {
			since = *rel.CreatedAt
		}
	}
	if since.IsZero() {
		return since, errors.New("no release has the record")
	}
	return since, nil
}

// holds is nil when the server of primary is a primary that has all that d names: it has the same
// data, and it left the timeline of d at its end or later. It is asked as a follower asks, so
// tenants that use every connection do not keep the answer away. forGood is whether no later
// answer of this server can be another one.
func holds(primary *postgres.Instance, d postgres.Deposed) (forGood bool, err error) {
	id, err := readIdentity(primary.MaintenanceURL())
	switch {
	case err != nil:
		return false, fmt.Errorf("%s does not say which data it has: %w", primary.App, err)
	case id.recovery:
		return false, fmt.Errorf("%s is no primary: it is in recovery", primary.App)
	case id.system != d.System:
		return true, fmt.Errorf("%s has other data: an identifier that is not that of the old primary", primary.App)
	}
	// One on the same timeline has not been promoted, or on an image that begins none.
	history := ""
	if id.timeline > d.Timeline {
		if history, err = askHistory(primary.MaintenanceURL(), id.timeline); err != nil {
			return false, fmt.Errorf("%s does not say which data it has: %w", primary.App, err)
		}
	}
	if !postgres.TimelineHas(history, d.Timeline, d.End) {
		return true, fmt.Errorf("%s does not have all its data: its history does not say that it went on from the end of the old primary", primary.App)
	}
	return false, nil
}

// replacedPrimary is whether l is the old primary of a promote or a failover. What an upgrade
// puts aside names nobody, and the reaper of pluginkit removes it.
func replacedPrimary(l liveInstance) bool {
	return l.Role == postgres.RoleDeposed && !l.deleting && l.LeaderID != ""
}

// oldPrimaries is what pg:info says about the primaries that were replaced on the way to inst,
// the last one first, or about inst when it is one of them.
func (h *handler) oldPrimaries(inst *postgres.Instance) ([]string, error) {
	if h.client == nil || !h.live() || inst.Role != postgres.RolePrimary && inst.Role != postgres.RoleDeposed {
		return nil, nil
	}
	v, err := h.viewDeposed(true)
	if err != nil {
		return nil, fmt.Errorf("%w: look for the primaries before %s: %w", errControllerUnavailable, inst.App, err)
	}
	var lines []string
	for _, l := range v.all {
		if !replacedPrimary(l) {
			continue
		}
		if primary := v.serving(l); l.App == inst.App || primary != nil && primary.App == inst.App {
			lines = append(lines, h.fate(v, l).String())
		}
	}
	slices.Sort(lines)
	return lines, nil
}

// reapDeposed removes the old primaries whose grace is over, one in a pass. Before that it
// asks nothing about them.
func (h *handler) reapDeposed(t *workTask) (deleted []string, err error) {
	if h.client == nil || !h.live() {
		return nil, nil
	}
	all, err := h.everyInstance()
	if err != nil {
		return nil, err
	}
	if !slices.ContainsFunc(all, func(l liveInstance) bool { return replacedPrimary(l) && h.dueNow(l) }) {
		return nil, nil
	}
	v, err := h.viewDeposed(false)
	if err != nil {
		return nil, err
	}
	for _, l := range v.all {
		if !replacedPrimary(l) || !h.dueNow(l) || !h.fate(v, l).goes() {
			continue
		}
		removed, err := h.removeDeposed(t, l)
		if err != nil {
			return nil, fmt.Errorf("remove the old primary %s: %w", l.App, err)
		}
		if removed {
			return []string{l.App}, nil
		}
	}
	return nil, nil
}

// removeDeposed decides once more under the lock of old, on what the controller has then, and
// deletes old, and nothing else. The other API process, a promote and a destroy take the same
// lock.
func (h *handler) removeDeposed(t *workTask, old liveInstance) (removed bool, err error) {
	check, release, err := h.claimRemoval(old.Instance)
	if err != nil {
		return false, err
	}
	defer release()
	v, err := h.viewDeposed(false)
	if err != nil {
		return false, err
	}
	now := v.find(old.App)
	if now == nil || now.deleting || now.Role != postgres.RoleDeposed || now.Deposed != old.Deposed {
		return false, nil // Somebody else was faster, or it serves again.
	}
	if !h.fate(v, *now).goes() {
		return false, nil
	}
	if err := errors.Join(check(), t.mayChange()); err != nil {
		return false, err
	}
	// A job can have started since the look at them, from an older release in which old is the
	// primary. The mark is what the others see, so the last look comes after it.
	d, _ := postgres.ParseDeposed(now.Deposed)
	mark, err := h.markOwn(old.App)
	if err != nil || mark == "" {
		return false, err
	}
	if why := h.ranSince(*now, d); why != "" {
		if h.log != nil {
			h.log.Warn("an old primary is not removed: "+why, "app", old.App)
		}
		return false, h.unmark(old.App, mark)
	}
	if h.log != nil {
		h.log.Info("remove an old primary with its volume: its grace is over, and the primary has all its data", "app", old.App, "replaced", old.Deposed)
	}
	if err := h.deleteInstanceApps(old.App); err != nil {
		return false, err
	}
	h.forgetInstance(old.Instance)
	return true, nil
}

// markOwn marks app as deleteInstanceApps does, and returns the mark. "": it has a mark
// already, which stays.
func (h *handler) markOwn(name string) (string, error) {
	app, err := h.client.GetApp(name)
	if err != nil || instanceDeleting(app) {
		return "", err
	}
	next := *app
	next.Meta = cloneEnv(app.Meta)
	next.Meta[deletingMeta] = h.now().UTC().Format(time.RFC3339)
	return next.Meta[deletingMeta], h.client.UpdateAppMeta(&next)
}

// unmark takes mark away, and no other: one that somebody set by hand since has another value.
func (h *handler) unmark(name, mark string) error {
	app, err := h.client.GetApp(name)
	if err != nil || app.Meta[deletingMeta] != mark {
		return err
	}
	next := *app
	next.Meta = cloneEnv(app.Meta)
	delete(next.Meta, deletingMeta)
	return h.client.UpdateAppMeta(&next)
}
