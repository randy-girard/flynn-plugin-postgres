package postgres

import (
	"fmt"
	"strconv"
	"strings"
	"time"
)

// EnvDeposed is in the release of a primary that a promote or a failover replaced (DATA-144): when
// that was, and which data the primary had when the new one was shown to have all of them. Then
// the plugin removes it, with its volume, DeposedGrace later. One without that can have writes
// that nobody else has, and stays. A release without the variable is of an older version of the
// plugin, or its user took the variable away to keep the instance.
const EnvDeposed = "FLYNN_POSTGRES_DEPOSED"

// DeposedGrace is how long a replaced primary keeps its volume at least.
const DeposedGrace = 7 * 24 * time.Hour

// Deposed is a value of EnvDeposed.
type Deposed struct {
	// At is when the primary was replaced, by the clock of the API process that did it.
	At time.Time
	// System is the identifier of its data, and End the WAL position on Timeline that the new
	// primary had replayed: past the shutdown checkpoint, the last thing that a server writes.
	// They are zero when that was not shown.
	System   string
	Timeline uint32
	End      int64
}

// Complete tells whether the new primary was shown to have every write.
func (d Deposed) Complete() bool { return d.System != "" && d.Timeline > 0 && d.End > 0 }

func (d Deposed) String() string {
	at := d.At.UTC().Format(time.RFC3339)
	if !d.Complete() {
		return at
	}
	return fmt.Sprintf("%s %s %d %s", at, d.System, d.Timeline, formatLSN(d.End))
}

// ParseDeposed reads a value of EnvDeposed. ok is false for one that says nothing.
func ParseDeposed(value string) (d Deposed, ok bool) {
	parts := strings.Fields(value)
	if len(parts) != 1 && len(parts) != 4 {
		return d, false
	}
	at, err := time.Parse(time.RFC3339, parts[0])
	if err != nil {
		return d, false
	}
	d.At = at
	if len(parts) == 1 {
		return d, true
	}
	timeline, err := strconv.ParseUint(parts[2], 10, 32)
	end, known := parseLSN(parts[3])
	if err != nil || !known {
		return Deposed{}, false
	}
	d.System, d.Timeline, d.End = parts[1], uint32(timeline), end
	return d, d.Complete()
}

func formatLSN(wal int64) string { return fmt.Sprintf("%X/%X", uint64(wal)>>32, uint32(wal)) }

func parseLSN(s string) (int64, bool) {
	high, low, found := strings.Cut(s, "/")
	h, errHigh := strconv.ParseUint(high, 16, 31)
	l, errLow := strconv.ParseUint(low, 16, 32)
	return int64(h<<32 | l), found && errHigh == nil && errLow == nil
}

// TimelineHas reads the history of the timeline of a server, as psql prints the answer to
// TIMELINE_HISTORY: the name of the file, and a line with a timeline before it, the position at
// which the server left that one, and a reason. It tells whether the server left timeline at end
// or later: then it has all that was written there up to end. A promoted follower leaves the
// timeline where it has replayed to. Every doubt is a no.
func TimelineHas(history string, timeline uint32, end int64) bool {
	found := false
	for i, line := range strings.Split(history, "\n") {
		if i == 0 {
			_, line, _ = strings.Cut(line, ".history|")
		}
		fields := strings.Fields(line)
		if len(fields) < 2 || fields[0] != strconv.FormatUint(uint64(timeline), 10) {
			continue
		}
		left, ok := parseLSN(fields[1])
		if !ok || left < end {
			return false
		}
		found = true
	}
	return found
}

// stopRecordMax is more than a shutdown checkpoint takes in the WAL: 120 bytes in postgres 16, and
// 40 more for the header of the page when it goes over the end of a segment (a real server:
// TestServerAFollowerEndsWithinTheStopRecord).
const stopRecordMax = 256

// ReplayedToEnd tells whether a follower that replayed to replayed is at the end of a primary
// whose shutdown checkpoint begins at stop: past that record and no further, because a server
// writes nothing after it. A follower that is further did not follow this run of the primary,
// and has other data after stop, whatever its identifier says.
func ReplayedToEnd(stop, replayed int64) bool {
	return stop > 0 && replayed > stop && replayed-stop <= stopRecordMax
}
