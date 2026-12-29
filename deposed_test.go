package postgres

import (
	"testing"
	"time"
)

// DATA-144: what the release of a replaced primary says about its data.
func TestDeposedIsReadAsItWasWritten(t *testing.T) {
	at := time.Date(2026, 12, 28, 11, 0, 0, 0, time.FixedZone("", 3600))
	for name, d := range map[string]Deposed{
		"complete": {At: at, System: "7724416988197789910", Timeline: 3, End: 5<<32 + 0x19AC858},
		"unproven": {At: at},
	} {
		got, ok := ParseDeposed(d.String())
		if !ok || !got.At.Equal(at) || got.System != d.System || got.Timeline != d.Timeline || got.End != d.End {
			t.Errorf("%s: %q is read as %+v, %v", name, d.String(), got, ok)
		}
		if got.Complete() != (name == "complete") {
			t.Errorf("%s: complete is %v", name, got.Complete())
		}
	}
	if s := (Deposed{At: at, System: "7", Timeline: 1, End: 0x19AC858}).String(); s != "2026-12-28T10:00:00Z 7 1 0/19AC858" {
		t.Errorf("written as %q", s)
	}
}

// A value that cannot be read says nothing, so its primary stays.
func TestDeposedThatCannotBeRead(t *testing.T) {
	for _, bad := range []string{
		"", "yesterday", "2026-12-28T10:00:00Z 7 1", "2026-12-28T10:00:00Z 7 1 0/19AC858 more",
		"2026-12-28T10:00:00Z 7 0 0/19AC858", "2026-12-28T10:00:00Z 7 x 0/19AC858", "2026-12-28T10:00:00Z 7 1 19AC858",
		"2026-12-28T10:00:00Z 7 1 0/0", "2026-12-28T10:00:00Z 7 1 0/G",
	} {
		if d, ok := ParseDeposed(bad); ok {
			t.Errorf("%q is read as %+v", bad, d)
		}
	}
}

// The history of a timeline says where each one before it ended. A primary has all of an older
// one when it left that one at or after its end.
func TestTimelineHas(t *testing.T) {
	// What psql prints for TIMELINE_HISTORY 3.
	history := "00000003.history|1\t0/3000148\tno recovery target specified\n\n2\t0/5000000\tno recovery target specified\n"
	for name, tc := range map[string]struct {
		history  string
		timeline uint32
		end      int64
		want     bool
	}{
		"it left the first one after its end":  {history, 1, 0x3000100, true},
		"at its end":                           {history, 1, 0x3000148, true},
		"before its end":                       {history, 1, 0x3000149, false},
		"the second one":                       {history, 2, 0x5000000, true},
		"the second one, before its end":       {history, 2, 0x5000001, false},
		"a timeline that it never had":         {history, 4, 1, false},
		"its own timeline is not in the file":  {history, 3, 1, false},
		"no history":                           {"", 1, 1, false},
		"a line that cannot be read":           {"00000002.history|1\tnowhere\tx\n", 1, 1, false},
		"the timeline twice, one of them less": {"00000003.history|1\t0/10\tx\n1\t0/30\tx\n", 1, 0x20, false},
		"a comment":                            {"00000002.history|# of a tool\n1\t0/30\tx\n", 1, 0x20, true},
	} {
		if got := TimelineHas(tc.history, tc.timeline, tc.end); got != tc.want {
			t.Errorf("%s: %v, want %v", name, got, tc.want)
		}
	}
}

func TestReplayedToEnd(t *testing.T) {
	for _, tc := range []struct {
		stop, replayed int64
		want           bool
	}{
		{1000, 1120, true},
		{1000, 1160, true},
		{1000, 1000, false}, // It has not replayed the stop.
		{1000, 999, false},
		{1000, 1000 + 8192, false}, // It did not follow this run.
		{0, 120, false},            // No stop is known.
	} {
		if got := ReplayedToEnd(tc.stop, tc.replayed); got != tc.want {
			t.Errorf("stop %d, replayed %d: %v", tc.stop, tc.replayed, got)
		}
	}
}
