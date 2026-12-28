//go:build !linux

package main

import "time"

var processStart = time.Now()

// boottime is for the tests on a Mac. An instance runs on Linux.
func boottime() time.Duration { return time.Since(processStart) }
