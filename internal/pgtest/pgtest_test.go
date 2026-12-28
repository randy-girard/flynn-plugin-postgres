package pgtest

import (
	"net"
	"os"
	"strconv"
	"strings"
	"testing"
)

// A server starts seconds after it got its port, and again later in the test. Until then no other
// test and no outgoing connection may get it.
func TestAServerKeepsItsPort(t *testing.T) {
	first := 49152 // macOS
	if raw, err := os.ReadFile("/proc/sys/net/ipv4/ip_local_port_range"); err == nil {
		first, _ = strconv.Atoi(strings.Fields(string(raw))[0])
	}
	var port string
	t.Run("a test", func(t *testing.T) {
		port = freePort(t)
		if n, _ := strconv.Atoi(port); n < 1024 || n >= first {
			t.Errorf("an outgoing connection can get %s: those begin at %d", port, first)
		}
		if other, ok := takePort(port); ok {
			other()
			t.Error("another test gets it too")
		}
	})
	release, ok := takePort(port)
	if !ok {
		t.Fatal("it is not free after the test")
	}
	release()
	ln, err := net.Listen("tcp", "127.0.0.1:"+port)
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	if release, ok := takePort(port); ok {
		release()
		t.Error("another program has it")
	}
}
