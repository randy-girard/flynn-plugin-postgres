package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/inconshreveable/log15"
	"github.com/randy-girard/flynn-plugin-postgres"
	ct "github.com/randy-girard/flynn/controller/types"
	"github.com/randy-girard/flynn/pkg/pluginkit"
)

// crashing is an outage whose primary starts and ends again and again (NEW-150). Between
// two runs its job waits for the next start.
type crashing struct {
	*outage
	two  *handler // the other API process
	down *failoverDowntime
	said []string
	runs int
	on   string // the release of the jobs, "" for that of the app
}

func newCrashing(t *testing.T) *crashing {
	c := &crashing{outage: newOutage(t), down: newFailoverDowntime()}
	c.two = c.restart()
	for _, h := range []*handler{c.h, c.two} {
		list := h.jobs
		h.jobs = func(app string) ([]*ct.Job, error) {
			jobs, err := list(app)
			if app != c.leader.App {
				return jobs, err
			}
			now, listed := c.now, []*ct.Job{}
			if last := jobs[len(jobs)-1]; last.State == ct.JobStatePending && c.ctl.runningRelease(app) == "" {
				last.State, last.UpdatedAt = ct.JobStateDown, &now // It was scaled to 0.
			}
			for _, j := range jobs {
				job := *j
				listed = append(listed, &job)
			}
			return listed, err
		}
	}
	c.h.log = log15.New()
	c.h.log.SetHandler(log15.FuncHandler(func(r *log15.Record) error {
		line := r.Msg
		for _, v := range r.Ctx {
			line += fmt.Sprint(" ", v)
		}
		c.said = append(c.said, line)
		return nil
	}))
	c.both(30 * time.Second)
	return c
}

// both runs both processes for d.
func (c *crashing) both(d time.Duration) {
	for end := c.now.Add(d); c.now.Before(end); c.now = c.now.Add(autoFailoverTick) {
		c.two.failoverTick(newFailoverDowntime(), false)
		c.h.failoverTick(c.down, true)
	}
}

// crash ends the run of the primary. The next one waits after n restarts in a row.
func (c *crashing) crash(n int32) {
	c.node(c.leader.App).up = false
	c.primary.end(c.now)
	c.runs++
	on := c.on
	if on == "" {
		on = c.ctl.currentRelease(c.t, c.leader.App).ID
	}
	c.primary.jobs = append(c.primary.jobs, &ct.Job{
		UUID: "job-" + string(rune('a'+c.runs)), State: ct.JobStatePending, Restarts: &n,
		ReleaseID: on,
	})
}

// begin starts the run that waited. It answers when up is set.
func (c *crashing) begin(up bool) {
	c.primary.jobs[len(c.primary.jobs)-1].State = ct.JobStateUp
	c.node(c.leader.App).up = up
}

// loop is some short runs that never answer.
func (c *crashing) loop() {
	for n := int32(1); n < 4; n++ {
		c.crash(n)
		c.begin(false)
		c.both(10 * time.Second)
	}
	c.crash(4)
}

func (c *crashing) changed() []string { return append(c.opsWith("scale "), c.opsWith("release ")...) }

func TestFailoverFromACrashLoop(t *testing.T) {
	c := newCrashing(t)
	c.loop()
	c.both(80 * time.Second)
	if c.promoted() || len(c.changed()) > 0 {
		t.Fatalf("promoted before two minutes; ops %v", c.ops)
	}
	c.both(30 * time.Second)
	if !c.promoted() {
		t.Fatalf("not promoted; ops %v; log %v", c.ops, c.said)
	}
	if role := c.ctl.currentRelease(t, c.leader.App).Env["FLYNN_POSTGRES_ROLE"]; role != "deposed" || c.ctl.runningRelease(c.leader.App) != "" {
		t.Errorf("the old primary is %q and runs on %q", role, c.ctl.runningRelease(c.leader.App))
	}
	if stop, start := c.index("scale "+c.leader.App), c.index("release "+c.fol.App+" role=primary"); stop < 0 || start < stop {
		t.Errorf("the follower started before the old primary was stopped: %v", c.ops)
	}
	app, _ := c.ctl.GetApp(c.fol.App)
	if app.Meta[pluginkit.MetaCrashFailover] == "" {
		t.Errorf("the meta of the new primary: %v", app.Meta)
	}
}

func TestNoFailoverFromACrashLoop(t *testing.T) {
	last := func(c *crashing) *ct.Job { return c.primary.jobs[len(c.primary.jobs)-1] }
	hold := func(app func(*crashing) string) func(*crashing) {
		return func(c *crashing) {
			if _, err := c.two.locks.Acquire(app(c)); err != nil {
				c.t.Fatal(err)
			}
		}
	}
	for name, tc := range map[string]struct {
		change func(c *crashing)
		says   string
	}{
		"its job runs":                 {change: func(c *crashing) { c.begin(false) }},
		"it starts, and says so":       {change: func(c *crashing) { c.begin(true); c.node(c.leader.App).recovers = true }},
		"only two restarts in a row":   {change: func(c *crashing) { *last(c).Restarts = 2 }},
		"an older controller":          {change: func(c *crashing) { last(c).Restarts = nil }},
		"the follower is behind":       {change: func(c *crashing) { c.node(c.fol.App).replay-- }, says: "behind"},
		"the follower does not answer": {change: func(c *crashing) { c.node(c.fol.App).unreadable = true }, says: "not answering"},
		"a deploy of the primary runs": {change: func(c *crashing) {
			c.ctl.releases["next"] = &ct.Release{ID: "next"}
			c.ctl.scale[c.ctl.key(c.leader.App)]["next"] = 1
		}},
		"it got its place like that": {change: func(c *crashing) {
			if err := pluginkit.MarkCrashFailover(c.ctl, c.leader.App, c.now.Add(-10*time.Minute)); err != nil {
				c.t.Fatal(err)
			}
		}, says: pluginkit.ErrCrashedAgain.Error()},
		"a switch of it is not finished": {change: func(c *crashing) {
			c.ctl.apps[c.ctl.key(c.leader.App)].Meta[pluginkit.MetaSwitch] = "a switch"
		}},
		"the other process changes it":       {change: hold(func(c *crashing) string { return c.leader.App }), says: "already running"},
		"the other process changes the copy": {change: hold(func(c *crashing) string { return c.fol.App }), says: "already running"},
		"it was full in a later run": {change: func(c *crashing) {
			c.begin(true)
			c.node(c.leader.App).full = true
			c.both(5 * time.Second)
			c.crash(5)
		}, says: "--force"},
	} {
		t.Run(name, func(t *testing.T) {
			c := newCrashing(t)
			c.loop()
			c.both(30 * time.Second)
			tc.change(c)
			c.clearOps()
			c.both(5 * time.Minute)
			if c.promoted() || len(c.changed()) > 0 {
				t.Fatalf("ops %v; log %v", c.ops, c.said)
			}
			if tc.says != "" && !strings.Contains(strings.Join(c.said, "\n"), tc.says) {
				t.Errorf("the log does not say %q: %v", tc.says, c.said)
			}
			if said := strings.Join(c.said, "\n"); strings.Contains(said, "promote failed") && tc.says != "already running" {
				t.Errorf("it tried: %s", said)
			}
			if n := len(c.said); n > 3 {
				t.Errorf("%d lines in the log: %v", n, c.said)
			}
		})
	}
}

// A promote, a new login and more change the release of the app without a restart, so the
// job runs on an older one until the next deploy. A deploy looks the same for a while: it
// sets the release of the app at its end.
func TestACrashLoopOnAnOlderRelease(t *testing.T) {
	for status, want := range map[string]bool{"": true, "complete": true, "failed": true, "running": false, "pending": false, "error": false} {
		c := newCrashing(t)
		if status == "error" {
			c.ctl.deploymentsErr = errors.New("the controller does not answer")
		} else if status != "" {
			c.ctl.deployments = []*ct.Deployment{{Status: "complete"}, {Status: status}}
		}
		was := c.ctl.currentRelease(t, c.leader.App)
		next := *was
		next.ID, next.Env = "", cloneEnv(was.Env)
		next.Env["X"] = "stamped"
		if err := c.ctl.CreateRelease(c.leader.App, &next); err != nil {
			t.Fatal(err)
		}
		if err := c.ctl.SetAppRelease(c.leader.App, next.ID); err != nil {
			t.Fatal(err)
		}
		c.on = was.ID
		c.loop()
		c.both(3 * time.Minute)
		if c.promoted() != want {
			t.Errorf("deployment %q: promoted %v; ops %v; log %v", status, c.promoted(), c.ops, c.said)
		}
		if why := "somebody deploys it"; !want && status != "error" && strings.Count(strings.Join(c.said, "\n"), why) != 1 {
			t.Errorf("deployment %q: the log does not say once that %s: %v", status, why, strings.Join(c.said, "\n"))
		}
	}
}

// A run gives a position. The follower has to have that one, and the two minutes count
// from there.
func TestARunInACrashLoopThatAnswers(t *testing.T) {
	for behind, want := range map[int64]bool{0: true, 1: false} {
		c := newCrashing(t)
		c.loop()
		c.both(time.Minute)
		c.begin(true)
		c.node(c.leader.App).wal += 700
		c.node(c.fol.App).replay = c.node(c.leader.App).wal - behind
		c.both(5 * time.Second)
		c.crash(5)
		c.both(110 * time.Second)
		if c.promoted() {
			t.Fatal("promoted before two minutes")
		}
		c.both(30 * time.Second)
		if c.promoted() != want {
			t.Errorf("%d behind: promoted %v; log %v", behind, c.promoted(), c.said)
		}
	}
}

// A later run of the loop is so busy that it answers no question of the plugin, and it takes
// writes for four minutes. The position of the run before it says nothing about these.
func TestALongRunInACrashLoopThatAnswersNothing(t *testing.T) {
	for hung, want := range map[bool]bool{true: false, false: true} {
		c := newCrashing(t)
		c.loop()
		c.begin(hung)
		c.node(c.leader.App).hung = hung // else it does not listen yet
		c.node(c.leader.App).wal += 5000
		c.both(4 * time.Minute)
		c.crash(5)
		c.both(3 * time.Minute)
		if c.promoted() != want {
			t.Errorf("hung %v: promoted %v; log %v", hung, c.promoted(), c.said)
		}
	}
}

// A primary that hangs is lost with its host. What it wrote since its last position is
// only there.
func TestTheHostOfAHungPrimaryIsLost(t *testing.T) {
	for d, want := range map[time.Duration]bool{20 * time.Second: true, 50 * time.Second: false} {
		o := newOutage(t)
		down := newFailoverDowntime()
		tick := func(d time.Duration) {
			for end := o.now.Add(d); o.now.Before(end); o.now = o.now.Add(autoFailoverTick) {
				o.h.failoverTick(down, true)
			}
		}
		tick(time.Minute)
		o.node(o.leader.App).hung = true
		tick(d)
		o.node(o.fol.App).severed = true
		o.node(o.leader.App).up = false
		tick(20 * time.Second)
		o.giveUp()
		tick(5 * time.Minute)
		if o.promoted() != want {
			t.Errorf("it hung for %s: promoted %v; %v", d, o.promoted(), o.ops)
		}
	}
}

// It shut down cleanly, and has not come to start postgres since. The position before that
// is from no run of the loop, but the record of the stop says exactly how far it was.
func TestACrashLoopAfterACleanStop(t *testing.T) {
	for behind, want := range map[int64]bool{0: true, 1: false} {
		c := newCrashing(t)
		end := c.node(c.leader.App).wal
		c.node(c.fol.App).replay = end + 1 - behind
		rel := c.ctl.currentRelease(t, c.leader.App)
		c.change(rel.Processes[postgres.ProcessName].Service, func(rec *postgres.InstanceRecord) { rec.Stopped, rec.WAL = true, end })
		c.crash(0)
		c.begin(false)
		c.loop()
		c.primary.jobs[len(c.primary.jobs)-1].Restarts = new(int32)
		*c.primary.jobs[len(c.primary.jobs)-1].Restarts = 3
		c.both(80 * time.Second)
		if c.promoted() || len(c.changed()) > 0 {
			t.Fatalf("promoted before two minutes; ops %v", c.ops)
		}
		c.both(30 * time.Second)
		if c.promoted() != want {
			t.Errorf("%d behind: promoted %v; log %v", behind, c.promoted(), c.said)
		}
	}
}

// The next run begins after the watch decided, right before the failover stops the primary.
func TestARunThatBeginsDuringTheFailover(t *testing.T) {
	for name, begin := range map[string]func(c *crashing){
		"the controller lists it": func(c *crashing) { c.begin(false) },
		"it answers":              func(c *crashing) { c.node(c.leader.App).up, c.node(c.fol.App).severed = true, true },
		"it follows another primary now": func(c *crashing) {
			env := c.ctl.releases[c.ctl.current[c.leader.App]].Env
			env["FLYNN_POSTGRES_ROLE"], env["FLYNN_POSTGRES_LEADER"] = "follower", "postgresql-other-1"
		},
		"nothing begins": nil,
	} {
		t.Run(name, func(t *testing.T) {
			c := newCrashing(t)
			c.loop()
			c.both(80 * time.Second)
			c.clearOps()
			if begin != nil {
				begin(c)
			}
			c.now = c.now.Add(autoFailoverGrace)
			_, err := c.h.promoteFollower(c.fol.ID, promoteOptions{PrimaryDown: true, Crashing: true, Target: 1})
			if begin == nil {
				if err != nil || !c.promoted() {
					t.Fatalf("%v; ops %v", err, c.ops)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), "nothing was changed") || c.promoted() || len(c.changed()) > 0 {
				t.Errorf("%v; ops %v", err, c.ops)
			}
			if app, _ := c.ctl.GetApp(c.fol.App); app.Meta[pluginkit.MetaCrashFailover] != "" {
				t.Error("this one does not count: nothing was stopped")
			}
		})
	}
}

// The list of this process can say that the instance is no primary any more.
func TestACrashLoopOfAnInstanceThatIsNoPrimary(t *testing.T) {
	for role, want := range map[postgres.Role]bool{postgres.RoleDeposed: false, postgres.RoleFollower: false, postgres.RolePrimary: true} {
		c := newCrashing(t)
		c.loop()
		c.both(80 * time.Second)
		c.now = c.now.Add(autoFailoverGrace)
		c.clearOps()
		jobs, err := c.h.listAppJobs(c.leader.App)
		if err != nil {
			t.Fatal(err)
		}
		leader := *c.leader
		leader.Role = role
		c.h.considerCrashLoop(nil, newFailoverDowntime(), c.fol, &leader, jobs)
		if c.promoted() != want || !want && len(c.changed()) > 0 {
			t.Errorf("%s: promoted %v; ops %v; log %v", role, c.promoted(), c.ops, c.said)
		}
	}
}

// It takes writes while it is being stopped, and shuts down cleanly. That says exactly what
// the follower has to have.
func TestWritesWhileACrashLoopIsStopped(t *testing.T) {
	for name, tc := range map[string]struct {
		cut   bool
		other bool // the other process reads the primary then, and it crashes
		want  bool
	}{
		"the follower gets them":                 {want: true},
		"the follower does not":                  {cut: true},
		"it crashes, and the other process knew": {cut: true, other: true},
	} {
		t.Run(name, func(t *testing.T) {
			c := newCrashing(t)
			c.loop()
			c.node(c.fol.App).severed = tc.cut
			c.ctl.failUpdate = func(app *ct.App) error {
				if app.Name != c.fol.App || app.Meta[pluginkit.MetaCrashFailover] == "" || c.node(c.leader.App).up {
					return nil
				}
				p := c.node(c.leader.App)
				p.up, p.killed = true, tc.other
				p.wal += 500
				if tc.other {
					run := *c.primary.jobs[len(c.primary.jobs)-1]
					run.State = ct.JobStateUp
					c.two.look(c.leader, []*ct.Job{&run}, c.now)
					if err := c.two.sightings.Save(c.now); err != nil {
						t.Error(err)
					}
				}
				return nil
			}
			c.clearOps()
			c.both(3 * time.Minute)
			if c.promoted() != tc.want {
				t.Fatalf("promoted %v; ops %v; log %v", c.promoted(), c.ops, c.said)
			}
			for _, name := range []string{c.leader.App, c.fol.App} {
				// One of them can be replaced within the hour, and that is no new try.
				if app, _ := c.ctl.GetApp(name); app.Meta[pluginkit.MetaCrashFailover] == "" {
					t.Errorf("%s has no mark of this try: %v", name, app.Meta)
				}
			}
			if !tc.want && c.ctl.runningRelease(c.leader.App) == "" {
				t.Errorf("the old primary does not run again; ops %v", c.ops)
			}
			if n := len(c.opsWith("scale " + c.leader.App)); !tc.want && n != 2 {
				t.Errorf("%d scales of the primary, want one stop and one start: %v", n, c.ops)
			}
		})
	}
}

func TestInfoOfACrashLoop(t *testing.T) {
	c := newCrashing(t)
	note := func() string {
		w := httptest.NewRecorder()
		c.h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/databases/"+c.leader.ID, nil))
		var info postgres.Info
		if err := json.Unmarshal(w.Body.Bytes(), &info); err != nil || w.Code != 200 {
			t.Fatal(w.Code, w.Body, err)
		}
		return info.CrashLoop
	}
	if got := note(); got != "" {
		t.Errorf("a primary that runs: %q", got)
	}
	c.loop()
	if got := note(); got != "restarted 4 times in a row" {
		t.Errorf("%q", got)
	}
	if err := pluginkit.MarkCrashFailover(c.ctl, c.leader.App, c.now); err != nil {
		t.Fatal(err)
	}
	if got := note(); !strings.Contains(got, "starts no other one before") {
		t.Errorf("%q", got)
	}
	c.h.jobs = func(string) ([]*ct.Job, error) { return nil, errors.New("down") }
	if got := note(); got != "" {
		t.Errorf("the controller does not answer: %q", got)
	}
}

// One that recovers takes no writes. One that is full, or that shuts down, does or did.
func TestAPrimaryThatStartsTakesNoWrites(t *testing.T) {
	run := runSQL
	t.Cleanup(func() { runSQL = run })
	for msg, want := range map[string]bool{
		"starting up": true, "in recovery mode": true, "not yet accepting connections": true, "shutting down": false,
		"not accepting connections": true, // It begins a new timeline.
	} {
		runSQL = func(string, string) (string, error) { return "", errors.New("FATAL:  the database system is " + msg) }
		if _, err := readPosition("postgres://x"); errors.Is(err, pluginkit.ErrStarting) != want || !errors.Is(err, pluginkit.ErrNoPosition) {
			t.Errorf("%s: %v", msg, err)
		}
	}
}

// Somebody restarts or replaces it, in this process or in one that is gone.
func TestNoTryWhileASwitchOfTheCrashLoopIsStored(t *testing.T) {
	c := newCrashing(t)
	c.loop()
	c.both(80 * time.Second)
	c.ctl.apps[c.ctl.key(c.leader.App)].Meta[pluginkit.MetaSwitch] = "a switch"
	c.said = nil
	for range 12 {
		c.now = c.now.Add(autoFailoverTick)
		c.h.considerFailover(nil, c.down, c.fol)
	}
	if len(c.said) != 1 || !strings.Contains(c.said[0], primaryChanges) || c.promoted() {
		t.Errorf("log %v", c.said)
	}
}
