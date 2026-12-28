package main

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/randy-girard/flynn-plugin-postgres"
	ct "github.com/randy-girard/flynn/controller/types"
	"github.com/randy-girard/flynn/pkg/pluginkit"
)

// cutOffMargin is how much longer than CutOffAfter a failover waits: 2 seconds in which
// discoverd on a host that is cut off does not know that yet, and 9 for the stop of postgres.
var cutOffMargin = 12 * time.Second

var (
	errNothingToWaitFor = errors.New("nothing to wait for")
	errNotRead          = errors.New("the primary does not know its follower")
)

// waitCutOff holds the follower of sw back while the lost primary can still take writes
// (DATA-138). When the controller has given up its host, nobody knows whether it runs. It is
// told to stop, in its record, and one that cannot read that stops itself.
//
// It waits only for a failover and a forced promote. The others need the record of a clean stop.
// Only a forced one goes on when the primary can still run then, and sw.canRun says why.
func (h *handler) waitCutOff(sw *dbSwitch) error {
	if h.records == nil || sw.leader == nil || sw.kind != switchFailover && !sw.force {
		return nil
	}
	name := sw.leader.App
	jobs, err := h.listAppJobs(name)
	if err != nil {
		return fmt.Errorf("list the jobs of primary %s: %w", name, err)
	}
	if last := pluginkit.LastJob(jobs); last != nil && ended(last) {
		return nil
	}
	unread := ""
	rec, err := postgres.UpdateInstanceRecord(h.records, name, recordTimeout, func(rec *postgres.InstanceRecord) error {
		if rec.CutOffAfter == 0 || rec.Stopped {
			return errNothingToWaitFor
		}
		if unread = notRead(*rec, sw.fol.App); unread != "" && !sw.force {
			return errNotRead
		}
		rec.Yield = rec.Release
		return nil
	})
	if errors.Is(err, errNothingToWaitFor) {
		return nil
	}
	if errors.Is(err, errNotRead) {
		return fmt.Errorf("primary %s can still run: %s", name, unread)
	}
	if err != nil {
		return fmt.Errorf("tell primary %s to stop: %w", name, err)
	}
	wait := time.Duration(rec.CutOffAfter)*time.Second + cutOffMargin
	h.logSwitch("nobody can stop the primary; its follower waits until it has stopped itself", "primary", name, "follower", sw.fol.App, "at_most", wait)
	// A follower that hears the primary is a contact for it, so it does not stop. One that does
	// not answer can hear it, so the wait begins with the first of its answers without a gap.
	var silent time.Time
	giveUp := time.Now().Add(wait + 2*manualPoll)
	if !sw.force {
		giveUp = giveUp.Add(wait)
	}
	for ; ; time.Sleep(manualPoll) {
		if rec, _, err := h.records.Get(name); err == nil && rec.Stopped {
			if sw.kind == switchFailover {
				// It reached discoverd until now, so it can have more than the watch saw.
				sw.target, sw.haveTarget, sw.readAt = max(sw.target, rec.WAL+1), true, time.Time{}
			}
			return nil
		}
		out, err := runSQL(sw.fol.MaintenanceURL(), sqlReceivers)
		switch {
		case err != nil:
			silent = time.Time{}
		case strings.TrimSpace(out) != "0":
			return fmt.Errorf("primary %s still runs, and %s receives from it again", name, sw.fol.App)
		case silent.IsZero():
			silent = time.Now()
		}
		if !silent.IsZero() && time.Since(silent) >= wait {
			sw.canRun = unread
			return nil
		}
		if time.Now().After(giveUp) {
			why := sw.fol.App + " does not answer, so it can still receive from it"
			if !sw.force {
				return fmt.Errorf("primary %s can still run: %s", name, why)
			}
			sw.canRun = why
			return nil
		}
	}
}

// notRead is why the primary of rec goes on when it hears nothing from fol, "" when it stops.
func notRead(rec postgres.InstanceRecord, fol string) string {
	if slices.Contains(rec.Knows, fol) {
		return ""
	}
	return "it has not read yet that " + fol + " follows it"
}

// lostNotRead is notRead for a primary with these jobs that waitCutOff would wait for.
func (h *handler) lostNotRead(leader, fol string, jobs []*ct.Job) string {
	if h.records == nil {
		return ""
	}
	if last := pluginkit.LastJob(jobs); last != nil && ended(last) {
		return ""
	}
	rec, _, err := h.records.Get(leader)
	if err != nil || rec.CutOffAfter == 0 || rec.Stopped {
		return "" // waitCutOff reads it again.
	}
	return notRead(rec, fol)
}

func ended(j *ct.Job) bool { return j.ExitStatus != nil || j.HostError != nil }

// tendCutOff keeps two things in the records of the primaries right, on every tick of the lease
// holder: which followers can be promoted in their place, and that one whose promote was undone
// may run again.
func (h *handler) tendCutOff(apps []*ct.App) {
	if h.records == nil || h.client == nil {
		return
	}
	following := map[string][]string{}
	for _, fol := range h.store.All() {
		if fol == nil || fol.Role != postgres.RoleFollower {
			continue
		}
		leader := fol.LeaderID
		if known := h.store.Known(leader); known != nil {
			leader = known.App
		}
		following[leader] = append(following[leader], fol.App)
	}
	for _, app := range apps {
		if !pluginkit.IsInstance(app, postgres.IsolatedInstanceApp) || instanceDeleting(app) {
			continue
		}
		rec, index, err := h.records.Get(app.Name)
		if err != nil {
			return
		}
		if rec.CutOffAfter == 0 {
			continue
		}
		followers := followersAfter(rec.Followers, following[app.Name], apps, func(name string) bool { return h.store.Known(name) != nil })
		again := rec.Yield != "" && h.mayRunAgain(app.ID, rec.Yield, h.switchOn)
		if slices.Equal(followers, rec.Followers) && !again {
			continue
		}
		if rec.Followers = followers; again {
			rec.Yield = ""
		}
		// index is from before the look at the switch, so a later mark stays.
		if err := h.records.Put(app.Name, rec, index); err != nil {
			h.logFailover("the followers of a primary are not in its record yet; the next check tries again", "primary", app.Name, "err", err)
		}
	}
}

// followersAfter is what the record of a primary says after before, when now are the followers
// that this process knows. One whose app is there but that it does not know stays: without it
// the primary could go on when it is cut off.
func followersAfter(before, now []string, apps []*ct.App, known func(app string) bool) []string {
	out := slices.Clone(now)
	for _, name := range before {
		if !known(name) && slices.ContainsFunc(apps, func(a *ct.App) bool { return a.Name == name }) {
			out = append(out, name)
		}
	}
	slices.Sort(out)
	return slices.Compact(out)
}

// mayRunAgain tells whether the app that had to stop on release is the primary again, or still.
func (h *handler) mayRunAgain(app, release string, switchOn func(app string) (*pluginkit.Switch, error)) bool {
	if s, err := switchOn(app); err != nil || s != nil {
		return false
	}
	rel, err := h.client.GetAppRelease(app)
	return err == nil && rel != nil && rel.ID == release && (releaseIsPrimary(rel) || rel.Env["FLYNN_POSTGRES_ROLE"] == "")
}

// cutOffState is the line of pg:info about a primary with these followers, "" for others.
func (h *handler) cutOffState(inst *postgres.Instance, followers []string) string {
	if h.records == nil || inst.Role != postgres.RolePrimary || len(followers) == 0 {
		return ""
	}
	rec, _, err := h.records.Get(inst.App)
	switch {
	case err != nil:
		return ""
	case rec.CutOffAfter == 0:
		return "goes on, until pg:maintenance"
	case rec.Yield != "" && rec.Yield == rec.Release:
		return "stopped, because a follower takes its place"
	}
	var unread string
	for _, id := range followers {
		fol := h.store.Known(id)
		if fol != nil && unread == "" {
			unread = notRead(rec, fol.App)
		}
	}
	if unread != "" && len(rec.Knows) == 0 {
		return "goes on: " + unread + ", so no failover is made when its host is lost"
	}
	said := fmt.Sprintf("stops after %d seconds without discoverd and its followers", rec.CutOffAfter)
	if rec.CutOffAt != nil {
		said += "; it did so on " + rec.CutOffAt.UTC().Format("2006-01-02 15:04 MST") + ", and came back"
	}
	if unread != "" {
		said += "; " + unread + ", so that one does not take its place when its host is lost"
	}
	return said
}
