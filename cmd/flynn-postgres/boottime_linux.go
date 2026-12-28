package main

import (
	"time"

	"golang.org/x/sys/unix"
)

// boottime is a clock that nobody can set and that goes on while the host sleeps.
func boottime() time.Duration {
	var ts unix.Timespec
	if err := unix.ClockGettime(unix.CLOCK_BOOTTIME, &ts); err != nil {
		panic(err) // Linux has it since 2.6.39.
	}
	return time.Duration(ts.Nano())
}
