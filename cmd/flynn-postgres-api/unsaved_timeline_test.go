package main

import (
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/randy-girard/flynn-plugin-postgres"
)

// A follower on an image from before DATA-112 that is killed soon after the promote of another one
// loses all since then when it is started as a primary. So nothing starts it until its data names
// the new timeline.
func TestAnOlderImageIsPromotedWhenItsTimelineIsSaved(t *testing.T) {
	old := func(r *promoteRig, app string) {
		r.change(app, func(rec *postgres.InstanceRecord) { rec.NewTimeline = false })
	}
	for path, body := range map[string]string{"promote": "{}", "promote ": `{"force":true}`, "unfollow": "{}"} {
		path = strings.TrimSpace(path)
		rig, _, fol := newPromoteRig(t, false)
		old(rig, fol.App)
		rig.node(fol.App).unsaved = true
		rec := rig.post("/databases/"+fol.ID+"/"+path, body)
		if rec.Code == http.StatusOK || !strings.Contains(rec.Body.String(), "new timeline") || !strings.Contains(rec.Body.String(), "othing was changed") {
			t.Errorf("%s %s: %d %s", path, body, rec.Code, rec.Body)
		}
		if ops := append(rig.opsWith("scale "), rig.opsWith("open ")...); len(ops) > 0 {
			t.Errorf("%s: it did %v", path, ops)
		}
		rig.node(fol.App).unsaved = false
		if rec := rig.post("/databases/"+fol.ID+"/"+path, body); rec.Code != http.StatusOK {
			t.Errorf("%s when it is saved: %d %s", path, rec.Code, rec.Body)
		}

		rig, _, fol = newPromoteRig(t, false)
		rig.node(fol.App).unsaved = true // On this image that is no danger.
		if rec := rig.post("/databases/"+fol.ID+"/"+path, body); rec.Code != http.StatusOK {
			t.Errorf("%s on this image: %d %s", path, rec.Code, rec.Body)
		}
	}
}

func TestAFailoverWaitsUntilTheTimelineIsSaved(t *testing.T) {
	o := newOutage(t)
	o.change(o.fol.App, func(rec *postgres.InstanceRecord) { rec.NewTimeline = false })
	o.node(o.fol.App).unsaved = true
	down := newFailoverDowntime()
	o.run(down, 3*autoFailoverTick)
	logged := o.logged(o.h)
	o.kill()
	o.run(down, 5*time.Minute)
	if o.promoted() {
		t.Fatal("it is promoted, and can lose what the last promote has brought")
	}
	if logged(unsavedTimeline) != 1 || logged("--force") != 0 {
		t.Errorf("the log says it %d times, and --force %d times", logged(unsavedTimeline), logged("--force"))
	}
	o.node(o.fol.App).unsaved = false
	o.run(down, 2*autoFailoverTick)
	if !o.promoted() {
		t.Errorf("it is not promoted; ops %v", o.ops)
	}
}
