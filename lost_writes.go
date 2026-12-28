package postgres

import (
	"fmt"
	"strings"
	"time"
)

// EnvLostAfter is in the release of a primary that a failover replaced while nobody could ask it
// how far it was (DATA-152): the WAL position that the plugin read last, when it did, and the
// volume, if it is known. What the primary acknowledged after that can be only on this volume.
const EnvLostAfter = "FLYNN_POSTGRES_LOST_AFTER"

// LostAfter is a value of EnvLostAfter.
func LostAfter(wal int64, readAt time.Time, volume string) string {
	return strings.TrimSpace(fmt.Sprintf("%X/%X %s %s", uint64(wal)>>32, uint32(wal), readAt.UTC().Format(time.RFC3339), volume))
}

// LostWrites is what the user has to know about the primary app with this value of EnvLostAfter,
// "" without one.
func LostWrites(app, lostAfter string) string {
	parts := strings.Fields(lostAfter)
	if len(parts) < 2 {
		return ""
	}
	at, err := time.Parse(time.RFC3339, parts[1])
	if err != nil {
		return ""
	}
	volume := strings.Join(append([]string{"volume"}, parts[2:]...), " ")
	return fmt.Sprintf("writes that %s acknowledged after %s (WAL position %s) can be missing. Its %s keeps them", app, at.UTC().Format("2006-01-02 15:04:05 MST"), parts[0], volume)
}
