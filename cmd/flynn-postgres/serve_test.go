package main

import (
	"net"
	"strings"
	"testing"
	"time"
)

// A primary that ends at once, as with a broken pg_control, must not look like one that starts
// for a minute: the crash loop is only seen between the restarts (DATA-111).
func TestTheWaitForThePortEndsWithPostgres(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	exited := make(chan struct{})
	if err := waitLocalPort(addr, time.Minute, exited); err != nil {
		t.Fatalf("it listens: %v", err)
	}
	ln.Close()
	time.AfterFunc(100*time.Millisecond, func() { close(exited) })
	start := time.Now()
	if err := waitLocalPort(addr, 20*time.Second, exited); err == nil || !strings.Contains(err.Error(), "ended") {
		t.Fatalf("postgres ended: %v", err)
	}
	if d := time.Since(start); d > 5*time.Second {
		t.Fatalf("it waited %s", d)
	}
	if err := waitLocalPort(addr, 300*time.Millisecond, make(chan struct{})); err == nil || !strings.Contains(err.Error(), "did not listen") {
		t.Fatalf("it runs and does not listen: %v", err)
	}
}
