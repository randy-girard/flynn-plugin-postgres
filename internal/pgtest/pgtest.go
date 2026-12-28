// Package pgtest runs a real postgres for tests.
package pgtest

import (
	"bytes"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"os/user"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

// major is the version that the image of an instance has.
const major = "16"

// binDir has the programs of the server. It is empty on a machine without this
// version. The Docker image of the tests and the CI runner have it.
func binDir() string {
	dirs := []string{"/usr/lib/postgresql/" + major + "/bin"}
	if path, err := exec.LookPath("initdb"); err == nil {
		dirs = append(dirs, filepath.Dir(path))
	}
	for _, dir := range dirs {
		out, err := exec.Command(filepath.Join(dir, "postgres"), "--version").Output()
		if err == nil && strings.Contains(string(out), " "+major+".") {
			return dir
		}
	}
	return ""
}

// Server is a postgres with the databases that initdb makes.
type Server struct {
	t               *testing.T
	bin, port, host string
	data            string
	cred            *syscall.SysProcAttr
}

// Start starts a server that ends with the test, and puts its clients first in the
// PATH. It skips the test on a machine without postgres.
func Start(t *testing.T) *Server { return start(t, "", "") }

// StartTLS is Start for a server that has this certificate, and that also listens on the
// address that other hosts use (HostURL).
func StartTLS(t *testing.T, cert, key string) *Server { return start(t, cert, key) }

// pathLock is for the PATH, which keeps the clients after the test: tests that start servers side
// by side (t.Parallel) cannot change the environment for themselves.
var pathLock sync.Mutex

func start(t *testing.T, cert, key string) *Server {
	t.Helper()
	bin := binDir()
	if bin == "" {
		t.Skipf("no postgres %s here; the Docker image of the tests has it", major)
	}
	pathLock.Lock()
	if first := bin + string(os.PathListSeparator); !strings.HasPrefix(os.Getenv("PATH"), first) {
		os.Setenv("PATH", first+os.Getenv("PATH"))
	}
	pathLock.Unlock()
	s := &Server{t: t, bin: bin}
	// Not t.TempDir: another user cannot open it.
	dir, err := os.MkdirTemp("", "flynn-pgtest-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	if os.Geteuid() == 0 {
		s.dropRoot(dir)
	}
	s.port = freePort(t)

	data := filepath.Join(dir, "data")
	s.data = data
	s.run("initdb", "-D", data, "-U", "postgres", "-A", "trust", "-E", "UTF8", "--locale=C.UTF-8", "--no-sync")
	// wal_keep_size is that of start.sh: a follower can be away while the server starts again.
	conf := "port = " + s.port + "\nlisten_addresses = '127.0.0.1'\nunix_socket_directories = ''\nfsync = off\nwal_keep_size = '1GB'\n"
	if cert != "" {
		if s.host = otherAddress(); s.host == "" {
			t.Skip("this machine has only a loopback address")
		}
		conf += "listen_addresses = '*'\nssl = on\n"
		s.write("server.crt", cert)
		s.write("server.key", key)
	}
	if s.has("timescaledb") {
		conf += "shared_preload_libraries = 'timescaledb'\n"
	}
	f, err := os.OpenFile(filepath.Join(data, "postgresql.conf"), os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	_, err = f.WriteString(conf)
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	if err != nil {
		t.Fatal(err)
	}
	s.run("pg_ctl", "-D", data, "-l", filepath.Join(dir, "log"), "-w", "start")
	t.Cleanup(func() {
		if s.Runs() {
			s.run("pg_ctl", "-D", data, "-m", "immediate", "-w", "stop")
		}
	})
	s.Admin("postgres", "REVOKE CONNECT ON DATABASE postgres, template1 FROM PUBLIC")
	s.Admin("template1", "CREATE EXTENSION IF NOT EXISTS pg_stat_statements")
	return s
}

func freePort(t *testing.T) string {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	return strconv.Itoa(ln.Addr().(*net.TCPAddr).Port)
}

// otherAddress is an address of this machine that is not the loopback one.
func otherAddress() string {
	addrs, _ := net.InterfaceAddrs()
	for _, a := range addrs {
		if ip, ok := a.(*net.IPNet); ok && ip.IP.To4() != nil && !ip.IP.IsLoopback() {
			return ip.IP.String()
		}
	}
	return ""
}

// write writes a file of the data directory.
func (s *Server) write(name, body string) {
	s.t.Helper()
	path := filepath.Join(s.data, name)
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		s.t.Fatal(err)
	}
	if s.cred != nil {
		if err := os.Chown(path, int(s.cred.Credential.Uid), int(s.cred.Credential.Gid)); err != nil {
			s.t.Fatal(err)
		}
	}
}

// SetRules restarts the server with this pg_hba.conf. Admin and Resource need the one from before.
func (s *Server) SetRules(rules string) {
	s.t.Helper()
	s.write("pg_hba.conf", rules)
	s.restart()
}

// Restart starts the server again, also after a stop by Signal.
func (s *Server) Restart() {
	s.t.Helper()
	s.restart()
}

// pid is that of the postmaster, 0 when the server is stopped.
func (s *Server) pid() int {
	raw, _ := os.ReadFile(filepath.Join(s.data, "postmaster.pid"))
	line, _, _ := strings.Cut(string(raw), "\n")
	pid, _ := strconv.Atoi(line)
	return pid
}

// Signal sends sig to the postmaster.
func (s *Server) Signal(sig os.Signal) error {
	pid := s.pid()
	if pid == 0 {
		return os.ErrProcessDone
	}
	return syscall.Kill(pid, sig.(syscall.Signal))
}

// Runs is whether the postmaster runs. It removes its file last.
func (s *Server) Runs() bool { return s.pid() != 0 }

// Session is one session of the superuser, for statements that end with a new line. wait
// waits for its end.
func (s *Server) Session(db string) (in io.Writer, out io.Reader, wait func()) {
	s.t.Helper()
	cmd := exec.Command("psql", s.url("postgres", db), "-X", "-A", "-t", "-q")
	in, err := cmd.StdinPipe()
	if err == nil {
		out, err = cmd.StdoutPipe()
	}
	if err == nil {
		err = cmd.Start()
	}
	if err != nil {
		s.t.Fatal(err)
	}
	return in, out, func() { _ = cmd.Wait() }
}

// Dir is the data directory.
func (s *Server) Dir() string { return s.data }

// Bin is the directory with the programs of the server.
func (s *Server) Bin() string { return s.bin }

// Stop stops the server: fast, or immediate as in a crash.
func (s *Server) Stop(mode string) {
	s.t.Helper()
	s.run("pg_ctl", "-D", s.data, "-m", mode, "-w", "stop")
}

// Begin starts the server with further args of postgres and does not wait for it.
func (s *Server) Begin(args ...string) {
	s.t.Helper()
	s.run("pg_ctl", "-D", s.data, "-l", filepath.Join(filepath.Dir(s.data), "log"), "-o", strings.Join(args, " "), "-W", "start")
}

// BeginAndWait is Begin that waits until the server takes statements: pg_ctl does not wait for the
// end of a promote.
func (s *Server) BeginAndWait(args string) {
	s.t.Helper()
	s.run("pg_ctl", "-D", s.data, "-l", filepath.Join(filepath.Dir(s.data), "log"), "-o", args, "-w", "start")
	for n := 0; exec.Command("psql", s.URL("postgres"), "-X", "-c", "SELECT 1").Run() != nil; n++ {
		if n > 600 {
			s.t.Fatalf("it takes no statement: %s", s.Log())
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// Log is what the server has said.
func (s *Server) Log() string {
	b, _ := os.ReadFile(filepath.Join(filepath.Dir(s.data), "log"))
	return string(b)
}

// Host is the address of the server.
func (s *Server) Host() string { return "127.0.0.1:" + s.port }

func (s *Server) restart() {
	s.t.Helper()
	s.run("pg_ctl", "-D", s.data, "-l", filepath.Join(filepath.Dir(s.data), "log"), "-m", "fast", "-w", "restart")
}

// SetCertificate restarts the server with another certificate.
func (s *Server) SetCertificate(cert, key string) {
	s.t.Helper()
	s.write("server.crt", cert)
	s.write("server.key", key)
	s.restart()
}

// Follow starts a standby of the server at url, which has to be the URL of a login for
// replication. It ends with the test. args are further ones of postgres.
func (s *Server) Follow(url string, args ...string) *Server {
	s.t.Helper()
	dir, err := os.MkdirTemp("", "flynn-pgtest-")
	if err != nil {
		s.t.Fatal(err)
	}
	f := &Server{t: s.t, bin: s.bin, port: freePort(s.t), data: filepath.Join(dir, "data"), cred: s.cred}
	s.t.Cleanup(func() { os.RemoveAll(dir) })
	if s.cred != nil {
		if err := os.Chown(dir, int(s.cred.Credential.Uid), int(s.cred.Credential.Gid)); err != nil {
			s.t.Fatal(err)
		}
	}
	f.run("pg_basebackup", "-d", url, "-D", f.data, "-R", "-X", "stream", "--checkpoint=fast", "--no-password")
	f.write("postgresql.conf", "port = "+f.port+"\nlisten_addresses = '127.0.0.1'\nunix_socket_directories = ''\nfsync = off\nwal_retrieve_retry_interval = '200ms'\n")
	f.run("pg_ctl", "-D", f.data, "-l", filepath.Join(dir, "log"), "-o", strings.Join(args, " "), "-w", "start")
	s.t.Cleanup(func() {
		if f.Runs() {
			f.run("pg_ctl", "-D", f.data, "-m", "immediate", "-w", "stop")
		}
	})
	return f
}

// HostURL is the URL that Resource returned, for the address that another host uses.
func (s *Server) HostURL(url, query string) string {
	base, _, _ := strings.Cut(url, "?")
	return strings.Replace(base, "127.0.0.1:", s.host+":", 1) + "?" + query
}

// dropRoot runs the server as the user postgres: it refuses root.
func (s *Server) dropRoot(dir string) {
	s.t.Helper()
	u, err := user.Lookup("postgres")
	if err != nil {
		s.t.Fatal(err)
	}
	uid, _ := strconv.Atoi(u.Uid)
	gid, _ := strconv.Atoi(u.Gid)
	if err := os.Chown(dir, uid, gid); err != nil {
		s.t.Fatal(err)
	}
	s.cred = &syscall.SysProcAttr{Credential: &syscall.Credential{Uid: uint32(uid), Gid: uint32(gid)}}
}

func (s *Server) has(extension string) bool {
	out, err := exec.Command(filepath.Join(s.bin, "pg_config"), "--sharedir").Output()
	if err != nil {
		return false
	}
	_, err = os.Stat(filepath.Join(strings.TrimSpace(string(out)), "extension", extension+".control"))
	return err == nil
}

func (s *Server) run(name string, args ...string) {
	s.t.Helper()
	cmd := exec.Command(filepath.Join(s.bin, name), args...)
	cmd.SysProcAttr, cmd.Dir = s.cred, "/"
	if s.cred != nil {
		// As in a job. libpq looks for a client certificate there, and may not enter /root.
		cmd.Env = append(os.Environ(), "HOME=/")
	}
	if out, err := cmd.CombinedOutput(); err != nil {
		s.t.Fatalf("%s: %v: %s", name, err, out)
	}
}

// NeedsExtension skips the test if the server does not have the extension.
func (s *Server) NeedsExtension(name string) {
	s.t.Helper()
	if !s.has(name) {
		s.t.Skipf("this postgres has no %s", name)
	}
}

// Resource makes the login and the database of a resource, as start.sh does, and
// returns the URL of the app.
func (s *Server) Resource(name string) string {
	s.t.Helper()
	login, db := "app_"+name, "db_"+name
	s.Admin("postgres",
		"CREATE ROLE "+login+" LOGIN PASSWORD 'secret' CONNECTION LIMIT 20 NOSUPERUSER CREATEDB CREATEROLE REPLICATION",
		"GRANT pg_monitor, pg_read_all_data TO "+login,
		"CREATE DATABASE "+db+" OWNER "+login,
		"REVOKE CONNECT ON DATABASE "+db+" FROM PUBLIC",
		"GRANT CONNECT ON DATABASE "+db+" TO "+login)
	s.Admin(db, `CREATE EXTENSION IF NOT EXISTS "uuid-ossp"`, "CREATE EXTENSION IF NOT EXISTS pgcrypto")
	return s.url(login+":secret", db)
}

func (s *Server) url(login, db string) string {
	return fmt.Sprintf("postgres://%s@127.0.0.1:%s/%s?sslmode=disable", login, s.port, db)
}

// URL is the one of the superuser.
func (s *Server) URL(db string) string { return s.url("postgres", db) }

// Admin runs statements as the superuser. It returns what Exec does.
func (s *Server) Admin(db string, sql ...string) string {
	s.t.Helper()
	return Exec(s.t, s.url("postgres", db), sql...)
}

// Exec runs statements at url and returns the rows, with | between the columns.
func Exec(t *testing.T, url string, sql ...string) string {
	t.Helper()
	args := []string{url, "-X", "-A", "-t", "-q", "-v", "ON_ERROR_STOP=1"}
	for _, q := range sql {
		args = append(args, "-c", q)
	}
	cmd := exec.Command("psql", args...)
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	if err := cmd.Run(); err != nil {
		t.Fatalf("%q: %v: %s", sql, err, stderr.String())
	}
	return strings.TrimSpace(stdout.String())
}
