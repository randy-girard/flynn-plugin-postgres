// Package pgtest runs a real postgres for tests.
package pgtest

import (
	"bytes"
	"fmt"
	"net"
	"os"
	"os/exec"
	"os/user"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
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
	t         *testing.T
	bin, port string
	cred      *syscall.SysProcAttr
}

// Start starts a server that ends with the test, and puts its clients first in the
// PATH. It skips the test on a machine without postgres.
func Start(t *testing.T) *Server {
	t.Helper()
	bin := binDir()
	if bin == "" {
		t.Skipf("no postgres %s here; the Docker image of the tests has it", major)
	}
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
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
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	s.port = strconv.Itoa(ln.Addr().(*net.TCPAddr).Port)
	ln.Close()

	data := filepath.Join(dir, "data")
	s.run("initdb", "-D", data, "-U", "postgres", "-A", "trust", "-E", "UTF8", "--locale=C.UTF-8", "--no-sync")
	conf := "port = " + s.port + "\nlisten_addresses = '127.0.0.1'\nunix_socket_directories = ''\nfsync = off\n"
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
	t.Cleanup(func() { s.run("pg_ctl", "-D", data, "-m", "immediate", "-w", "stop") })
	s.Admin("postgres", "REVOKE CONNECT ON DATABASE postgres, template1 FROM PUBLIC")
	s.Admin("template1", "CREATE EXTENSION IF NOT EXISTS pg_stat_statements")
	return s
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
