package main

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/randy-girard/flynn-plugin-postgres"
	ct "github.com/randy-girard/flynn/controller/types"
	"github.com/randy-girard/flynn/pkg/pluginkit"
)

// While commits wait for a follower (DATA-151) the statements of the tenants keep their locks: an
// ALTER TABLE keeps its table, and a VACUUM FULL of the system tables stops every new connection
// to its database. Each write that waits keeps its connection too. The login of a new follower needs
// those locks and a connection of the app's login, and that follower is what ends the wait. So it
// starts without the login, and the watch makes that later.

// loginLaterMeta is on the app of a follower whose login is not complete.
const loginLaterMeta = "flynn-postgres-login-later"

var (
	// loginLockWait is how long a grant waits for a lock.
	loginLockWait = 5 * time.Second
	// loginReplayWait is how long the watch waits until a follower has replayed its login.
	loginReplayWait = 5 * time.Second
	// errLoginLater is the answer when a client of the app holds up the login of a follower. Its data
	// need nothing of that.
	errLoginLater = errors.New("another client has the locks or the connections that the login needs")
)

// lockedOut tells whether a statement ended because of a lock. One that stops the connections to a
// database gives no answer at all.
func lockedOut(err error) bool {
	return err != nil && (errors.Is(err, context.DeadlineExceeded) || strings.Contains(err.Error(), "due to lock timeout"))
}

// withLockLimit is sql that ends with an error when it waits longer for a lock.
func withLockLimit(sql string) string {
	return fmt.Sprintf("SET lock_timeout = %d;\n%s", loginLockWait.Milliseconds(), sql)
}

// loginEvery is the time between two tries. Each one can hold up other statements for as long as
// it waits itself.
const loginEvery = 15 * time.Second

// tendLogins completes the logins that errLoginLater has left.
func (h *handler) tendLogins(apps []*ct.App) {
	if h.due(&h.lastLogins, loginEvery) {
		h.finishLogins(apps)
	}
}

func (h *handler) finishLogins(apps []*ct.App) {
	for _, app := range apps {
		if !pluginkit.IsInstance(app, postgres.IsolatedInstanceApp) || app.Meta[loginLaterMeta] == "" || instanceDeleting(app) {
			continue
		}
		fol := h.knownInstance(app.Name)
		if fol == nil {
			continue
		}
		leader := h.leaderOf(fol)
		if fol.Role == postgres.RolePrimary { // It was promoted, and the apps that read still have the login.
			leader = fol
		}
		if leader == nil {
			continue
		}
		if leader != fol && !h.hasReceived(fol, leader) {
			continue // Nobody can use the login before, and a try can stay as a connection of the app.
		}
		err := createFollowerReaderOnce(leader, fol)
		if err == nil && leader != fol && !hasReplayed(fol, leader) {
			// When the primary is lost now, this is all that tells what the follower lacks.
			err = errors.New("the follower has not got it yet")
		}
		if err != nil {
			h.logFailover("the login of a follower is not complete yet; the plugin tries again", "instance", fol.App, "primary", leader.App, "err", err)
			continue
		}
		if err := h.noteLogin(fol.App, ""); err != nil {
			h.logFailover("the login of a follower is complete, but not noted; the plugin makes it again", "instance", fol.App, "err", err)
			continue
		}
		h.logFailover("the login of a follower is complete", "instance", fol.App, "primary", leader.App)
	}
}

// loginLook is how far the primary of a follower was at an earlier look of hasReceived, and why the
// follower had to wait then.
type loginLook struct {
	primary string
	wal     int64
	why     string
}

// hasReceived tells whether fol runs and has on its disk what leader had written at an earlier look.
// While it has not, commits can wait for it. A primary that writes on is always a little ahead, so
// its position of the first look counts until fol has that.
func (h *handler) hasReceived(fol, leader *postgres.Instance) bool {
	was, _ := h.loginLooks.Load(fol.App)
	look, _ := was.(loginLook)
	said := look.why
	if look.why = h.lacksWAL(fol, leader, &look); look.why == "" {
		h.loginLooks.Delete(fol.App)
		return true
	}
	h.loginLooks.Store(fol.App, look)
	if look.why != said {
		h.logFailover("the login of a follower is not made yet; the plugin tries again", "instance", fol.App, "primary", leader.App, "why", look.why)
	}
	return false
}

// lacksWAL is why fol does not have the position of look, which is a new one for another primary. A
// look by SQL can fail or stay: a copy that was made while a VACUUM FULL of the system tables waited
// takes no connection to that database at first.
func (h *handler) lacksWAL(fol, leader *postgres.Instance, look *loginLook) string {
	now, ok := readPrimaryWAL(leader.MaintenanceURL())
	if !ok {
		return "its primary does not say its position"
	}
	if look.primary != leader.App || look.wal > now {
		look.primary, look.wal = leader.App, now
	}
	id, err := readIdentity(fol.MaintenanceURL())
	switch {
	case errors.Is(err, errNoReplication):
		if h.followerStreaming(fol) {
			return ""
		}
		return "it is not connected to its primary"
	case err != nil:
		return "it does not answer"
	case !id.recovery:
		return "it is not a follower"
	case id.flushed < look.wal:
		return "it has not received yet what its primary has written"
	}
	return ""
}

// hasReplayed waits until fol has replayed what leader has written up to now.
func hasReplayed(fol, leader *postgres.Instance) bool {
	want, ok := readPrimaryWAL(leader.MaintenanceURL())
	for deadline := time.Now().Add(loginReplayWait); ok; time.Sleep(manualPoll) {
		if recovering, replayed, answers := readReplicaRecovery(fol.MaintenanceURL()); answers && recovering && replayed >= want {
			return true
		}
		ok = time.Now().Before(deadline)
	}
	return false
}

// noteLogin writes loginLaterMeta.
func (h *handler) noteLogin(app, later string) error {
	_, release, err := h.claim(app)
	if err != nil {
		return err
	}
	defer release()
	return h.setAppMeta(app, loginLaterMeta, later)
}
