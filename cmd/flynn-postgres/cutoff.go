package main

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/randy-girard/flynn-plugin-postgres"
	discoverd "github.com/randy-girard/flynn/discoverd/client"
)

// A primary whose host is cut off can run on while its follower is promoted, and what it
// accepts then is thrown away later (DATA-138). So a primary with a follower stops itself when
// it hears neither from discoverd nor from its followers for cutOffAfter. The API waits longer
// than that before it promotes a follower of a primary that nobody can stop (waitCutOff).
//
// It stops postgres: that ends the open sessions, so no commit is acknowledged any more. A
// session can undo a read-only default, and one that was ended connects again.
const (
	cutOffAfter = 20 * time.Second
	// contactEvery is the pause between two questions to discoverd.
	contactEvery = 2 * time.Second
	// cutOffCheck is how long a primary that slept can run before it looks at the clock.
	cutOffCheck = 50 * time.Millisecond
)

// standDownPoll is how often a stopped primary asks whether it may start again.
var standDownPoll = 2 * time.Second

const whyYields = "another instance takes its place"

// guard tells when the primary of this job has to stop.
type guard struct {
	release string
	// after and every are cutOffAfter and contactEvery.
	after, every time.Duration
	// now is a clock that goes on while the host sleeps.
	now func() time.Duration
	// discoverd returns the record of this instance when discoverd has a leader.
	discoverd func() (postgres.InstanceRecord, error)
	// replies returns the last reply of each follower that is connected.
	replies func(context.Context) (map[string]standby, error)
	// record reads what a follower says about itself.
	record func(app string) (postgres.InstanceRecord, error)
	// confirm writes that this primary stops itself for these followers.
	confirm func(followers []string) error

	mu sync.Mutex
	// heard is when the last question was asked that somebody has answered.
	heard time.Duration
	// followers are the apps that can be promoted in the place of this primary. named are those
	// that say that they connect with their name.
	followers []string
	named     map[string]bool
	why       string

	// These belong to askFollowers. seen are the replies at the time seenAt, and fresh is when
	// each standby was known to be there.
	seen   map[string]standby
	seenAt time.Duration
	fresh  map[string]time.Duration
}

// standby is a connected standby: its application_name, and the time of its last reply.
type standby struct{ name, last string }

// noName is the application_name that postgres gives a standby without one: a follower on an
// older image, one that started when its primary did not count names, and a foreign standby.
// pg_basebackup and pg_receivewal have others.
const noName = "walreceiver"

// newGuard is the guard of a primary that wrote rec at the time at.
func newGuard(release string, now func() time.Duration, at time.Duration, rec postgres.InstanceRecord) *guard {
	return &guard{release: release, after: cutOffAfter, every: contactEvery, now: now, heard: at, followers: rec.Followers, named: map[string]bool{}}
}

// mustStop is why postgres has to stop, "" when it may go on. It never changes back: a
// follower can have been promoted by then, which only a new start finds out for sure.
func (g *guard) mustStop() string {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.stopReason()
}

func (g *guard) stopReason() string {
	if g.why == "" && len(g.followers) > 0 && g.now()-g.heard > g.after {
		g.why = fmt.Sprintf("cut off: no answer from discoverd and from its followers for %s, so one of them can be promoted", g.after)
	}
	return g.why
}

// contact notes an answer to a question from the time at.
func (g *guard) contact(at time.Duration, followers []string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	// The host can have slept since the last check.
	if g.stopReason() == "" {
		g.heard, g.followers = max(g.heard, at), followers
	}
}

func (g *guard) askDiscoverd() {
	at := g.now()
	rec, err := g.discoverd()
	if err != nil {
		return
	}
	if rec.Yield != "" && rec.Yield == g.release {
		g.mu.Lock()
		g.why = whyYields
		g.mu.Unlock()
		return
	}
	// The API can promote each one in Knows, and each one in Followers as soon as confirm has
	// written it. So the guard counts one before that, and until its name is gone. The next
	// question tries again when confirm fails.
	all := slices.Concat(rec.Followers, rec.Knows)
	slices.Sort(all)
	g.contact(at, slices.Compact(all))
	if !slices.Equal(rec.Followers, rec.Knows) {
		_ = g.confirm(rec.Followers)
	}
}

// askNames reads whether each follower gives its name. One whose record cannot be read stays as
// it was.
func (g *guard) askNames() {
	g.mu.Lock()
	followers := g.followers
	g.mu.Unlock()
	for _, app := range followers {
		if rec, err := g.record(app); err == nil {
			g.mu.Lock()
			g.named[app] = rec.Named
			g.mu.Unlock()
		}
	}
}

// askFollowers looks for new replies of the followers while discoverd does not answer. The
// times in the replies are those of the followers' clocks, so only a change counts, and it
// counts for the look before.
func (g *guard) askFollowers(ctx context.Context) {
	at := g.now()
	g.mu.Lock()
	followers, silent := g.followers, at-g.heard
	g.mu.Unlock()
	if len(followers) == 0 || g.seen == nil && silent < g.every {
		return
	}
	replies, err := g.replies(ctx)
	if err != nil {
		g.seen = nil
		return
	}
	if g.seen == nil {
		g.fresh = map[string]time.Duration{}
	} else {
		for id, now := range replies {
			if g.seen[id].last != now.last {
				g.fresh[id] = g.seenAt
			}
		}
	}
	g.seen, g.seenAt = replies, at
	if heard, ok := g.allHeard(followers); ok {
		g.contact(heard, followers)
	}
}

// allHeard is since when no follower was heard any more. Each one can be the one that is
// promoted, so false when one is not there. A standby counts for the follower that has its name.
// One without a name can be anybody's (DATA-153). It counts for a follower only if that does not
// say that it gives its name, and only for one: else an update of the images would stop primaries
// that are well.
func (g *guard) allHeard(followers []string) (heard time.Duration, ok bool) {
	byName := map[string]time.Duration{}
	var others []time.Duration
	for id, at := range g.fresh {
		if name := g.seen[id].name; name == noName {
			others = append(others, at)
		} else { // One that is gone has no name here, and no follower has that.
			byName[name] = max(byName[name], at)
		}
	}
	slices.Sort(others)
	g.mu.Lock()
	defer g.mu.Unlock()
	heard = g.seenAt
	for _, app := range followers {
		at, there := byName[postgres.StandbyName(app)]
		if last := len(others) - 1; !there && !g.named[app] && last >= 0 {
			at, there, others = others[last], true, others[:last]
		}
		if !there {
			return 0, false
		}
		heard = min(heard, at)
	}
	return heard, true
}

// watch returns why postgres has to stop, or "" when it has ended.
func (g *guard) watch(exited <-chan struct{}) string {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	loop := func(ask func()) {
		for ctx.Err() == nil {
			ask()
			select {
			case <-ctx.Done():
			case <-time.After(g.every):
			}
		}
	}
	// Each can hang while another one answers.
	go loop(g.askDiscoverd)
	go loop(g.askNames)
	go loop(func() {
		ctx, cancel := context.WithTimeout(ctx, 2*g.every)
		defer cancel()
		g.askFollowers(ctx)
	})
	check := time.NewTicker(cutOffCheck)
	defer check.Stop()
	for {
		select {
		case <-exited:
			return ""
		case <-check.C:
			if why := g.mustStop(); why != "" {
				return why
			}
		}
	}
}

// discoverdContact reads the record of service from a discoverd that has a leader. Without
// one discoverd answers too, with what it knew before.
func discoverdContact(disc *discoverd.Client, records postgres.InstanceRecords, service string) func() (postgres.InstanceRecord, error) {
	return func() (postgres.InstanceRecord, error) {
		if _, err := disc.RaftLeader(); err != nil {
			return postgres.InstanceRecord{}, err
		}
		rec, _, err := records.Get(service)
		return rec, err
	}
}

// sqlReplies is the last reply of each standby. The name comes last: a client can choose it.
const sqlReplies = `SELECT pid || '/' || backend_start, reply_time, application_name FROM pg_stat_replication WHERE reply_time IS NOT NULL`

func followerReplies(ctx context.Context) (map[string]standby, error) {
	out, err := instancePsql(ctx, sqlReplies)
	if err != nil {
		return nil, err
	}
	replies := map[string]standby{}
	for _, line := range strings.Split(out, "\n") {
		if part := strings.SplitN(line, "|", 3); len(part) == 3 {
			replies[part[0]] = standby{name: part[2], last: part[1]}
		}
	}
	return replies, nil
}
