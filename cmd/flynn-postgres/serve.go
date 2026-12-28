package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/randy-girard/flynn-plugin-postgres"
	"github.com/randy-girard/flynn/discoverd/client"
	"github.com/randy-girard/flynn/pkg/httphelper"
	"github.com/randy-girard/flynn/pkg/shutdown"
)

// servePostgres runs the database as a child and registers it with discoverd.
// The API waits for that registration before it returns the resource.
//
// Clients can find the instance only after its record says so (DATA-21): a
// primary first leaves recovery and takes a write, and a release that the API
// has given up never registers.
func servePostgres() error {
	bin := os.Getenv("POSTGRES_BIN")
	service := os.Getenv("FLYNN_POSTGRES")
	if bin == "" || service == "" {
		return fmt.Errorf("POSTGRES_BIN and FLYNN_POSTGRES are required")
	}
	disc := postgres.NewDiscoverdClient()
	// Isolated databases are LeaderTypeManual. Oldest election never runs, so
	// leader.<service>.discoverd stays empty after a reboot until this process
	// claims its own service. A service that already elects its own leader
	// rejects SetLeader.
	if err := disc.AddService(service, &discoverd.ServiceConfig{LeaderType: discoverd.LeaderTypeManual}); err != nil && !httphelper.IsObjectExistsError(err) {
		return postgres.WrapDiscoverdAuth(err)
	}
	role := strings.TrimSpace(firstSet(os.Getenv("FLYNN_POSTGRES_ROLE"), os.Getenv("POSTGRES_ROLE")))
	records := postgres.NewInstanceRecords(disc)
	var running atomic.Pointer[instance]
	shutdown.BeforeExit(func() {
		if inst := running.Load(); inst != nil {
			inst.stop()
		}
	})
	var last standDown
	for {
		inst := &instance{
			service:     service,
			release:     os.Getenv("FLYNN_RELEASE_ID"),
			role:        strings.ToLower(role),
			leader:      strings.TrimSpace(firstSet(os.Getenv("FLYNN_POSTGRES_LEADER"), os.Getenv("POSTGRES_LEADER"))),
			records:     records,
			exited:      make(chan struct{}),
			controlData: func() (string, error) { return pgControlData(bin) },
			walRecords:  func(timeline uint64, from string, n int) []walRecord { return pgWALRecords(bin, timeline, from, n) },
			last:        last,
		}
		if err := inst.begin(); err != nil {
			return fmt.Errorf("postgres not started: %w", err)
		}
		err := runPostgres(bin, disc, inst, &running)
		if last = inst.stoodDown(); last.at.IsZero() {
			return err
		}
		// It starts again in this job, when discoverd says that nobody took its place. If
		// somebody did, the scheduler stops this job.
		<-inst.gone // A late removal would hit the next registration.
	}
}

var serveMetricsOnce sync.Once

// runPostgres runs postgres until it ends.
func runPostgres(bin string, disc *discoverd.Client, inst *instance, running *atomic.Pointer[instance]) error {
	service, role := inst.service, inst.role
	cmd := exec.Command("setpriv", append([]string{"--reuid=postgres", "--regid=postgres", "--init-groups", "--inh-caps=-all", bin}, inst.args()...)...)
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		return err
	}
	inst.signal = cmd.Process.Signal
	go func() {
		inst.err = cmd.Wait()
		close(inst.exited)
	}()
	running.Store(inst)
	// Also when postgres ends first: the process must not exit while stop
	// still records how.
	defer inst.stop()
	if role != "follower" {
		g := newGuard(inst.release, boottime, inst.since, inst.before)
		g.discoverd, g.replies, g.confirm = discoverdContact(disc, inst.records, service), followerReplies, inst.confirm
		g.record = func(app string) (postgres.InstanceRecord, error) {
			rec, _, err := inst.records.Get(app)
			return rec, err
		}
		go inst.guardedBy(g)
	}

	if err := waitLocalPort("127.0.0.1:5432", 60*time.Second, inst.exited); err != nil {
		select {
		case <-inst.exited:
			return fmt.Errorf("%w: %v", err, inst.err)
		default:
			return err
		}
	}
	go newSyncer(inst).run()
	postgres.LogEngineVersion(os.Stderr)
	if _, err := os.Stat(filepath.Join(dataDir, "standby.signal")); err != nil && os.Getenv("FLYNN_POSTGRES_PRIMARY_URL") == "" {
		// It writes, so it also proves that a primary has left recovery.
		isolated := make(chan error, 1)
		go func() { isolated <- ensureConnectIsolation(bin) }()
		select {
		case err := <-isolated:
			if err != nil {
				return err
			}
		case <-inst.exited:
			return endedInStart(dataDir, freeSpace, inst.err)
		}
	}
	ensurePgStatStatements(bin)
	ensureWalKeepSize()
	if err := inst.open(); err != nil {
		return fmt.Errorf("postgres is not opened to clients: %w", err)
	}
	// Before the first client can find this instance: the API takes one that
	// refuses this port for an old image.
	serveMetricsOnce.Do(func() { go serveInstanceMetrics() })
	reg := &discoverd.Instance{
		Addr: ":5432",
		Meta: map[string]string{"flynn-datastore": "true"},
	}
	// FLYNN_POSTGRES is this job's own service. A follower must claim it too:
	// image-swap reads replay from leader.<follower>.discoverd. That claim
	// does not point leader.<primary>.discoverd at the replica.
	// A promoted primary also claims FLYNN_POSTGRES_SERVICE_ALIAS, the original
	// primary name, so DATABASE_URL stays on leader.<original>.discoverd.
	names := []string{service}
	for _, name := range postgres.LeaderServices(role, service, strings.TrimSpace(os.Getenv(postgres.EnvServiceAlias))) {
		if name != service {
			names = append(names, name)
		}
	}
	for _, name := range names {
		if name != service {
			if err := disc.AddService(name, &discoverd.ServiceConfig{LeaderType: discoverd.LeaderTypeManual}); err != nil && !httphelper.IsObjectExistsError(err) {
				return postgres.WrapDiscoverdAuth(err)
			}
		}
		hb, err := disc.RegisterInstance(name, reg)
		if err != nil {
			return postgres.WrapDiscoverdAuth(err)
		}
		inst.registered(hb)
		if !inst.stoodDown().at.IsZero() {
			return errors.New("postgres was stopped") // The name can belong to a new primary now.
		}
		if err := claimServiceLeader(func() error { return disc.Service(name).SetLeader(reg.ID) }); err != nil {
			return postgres.WrapDiscoverdAuth(err)
		}
	}

	logInstanceTopology()
	<-inst.exited
	inst.ended()
	return inst.err
}

// claimServiceLeader sets this instance as the manual leader. discoverd checks
// the leader type on whichever peer takes the request, and a peer that has not
// applied AddService yet answers "not manual". Retry that answer for a while;
// only a service that stays non-manual (it elects its own leader) is ignored.
func claimServiceLeader(set func() error) error {
	deadline := time.Now().Add(leaderClaimTimeout)
	for {
		err := set()
		if err == nil || ignoreLeaderElectionError(err) != nil {
			return err
		}
		if time.Now().After(deadline) {
			return nil
		}
		time.Sleep(leaderClaimDelay)
	}
}

var (
	leaderClaimDelay   = 500 * time.Millisecond
	leaderClaimTimeout = 15 * time.Second
)

// ignoreLeaderElectionError drops SetLeader failures from services that elect
// their own leader. A manual service has no leader until the primary claims it.
func ignoreLeaderElectionError(err error) error {
	if err == nil || strings.Contains(err.Error(), "not manual") {
		return nil
	}
	return err
}

// instanceMetricsTimeout bounds collection under flynn-host's 2s scrape timeout.
const instanceMetricsTimeout = 1500 * time.Millisecond

// instancePsql runs a query of the metrics. The server ends one that takes longer than a scrape, and
// says that only to the client: the log is the tenant's.
var instancePsql = func(ctx context.Context, query string) (string, error) {
	return databasePsql(ctx, tenantDB(), query, fmt.Sprintf("-c statement_timeout=%d", instanceMetricsTimeout.Milliseconds()), "-c log_min_messages=fatal")
}

var instanceMetricsLog = func(line string) {
	// stdout so flynn-host can promote the line to StreamTypeSystem
	// (flynn[postgres.N], white). stderr is painted red as app errors.
	fmt.Fprintln(os.Stdout, line)
}

// dataDir is the data volume. Tests replace it.
var dataDir = "/data"

// serveInstanceMetrics serves GET /metrics/log and GET /disk on
// :$FLYNN_METRICS_PORT.
// flynn-host scrapes it once a minute; tenant jobs cannot reach the port.
func serveInstanceMetrics() {
	addr := ":" + postgres.InstanceMetricsPort()
	srv := &http.Server{
		Addr:              addr,
		Handler:           instanceMetricsHandler(),
		ReadHeaderTimeout: 5 * time.Second,
	}
	if err := srv.ListenAndServe(); err != nil {
		fmt.Fprintf(os.Stderr, "metrics listener %s: %s\n", addr, err)
	}
}

func instanceMetricsHandler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET "+postgres.MetricsLogPath, func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), instanceMetricsTimeout)
		defer cancel()
		line := instanceMetricLine(ctx)
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, line)
	})
	mux.HandleFunc("GET "+postgres.DiskSpacePath, func(w http.ResponseWriter, r *http.Request) {
		var st syscall.Statfs_t
		if err := syscall.Statfs(dataDir, &st); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		size := uint64(st.Bsize)
		_ = json.NewEncoder(w).Encode(postgres.DiskSpace{Total: st.Blocks * size, Free: st.Bavail * size})
	})
	return mux
}

func instanceMetricLine(ctx context.Context) string {
	series := collectInstanceSeries(ctx)
	source, addon := postgres.InstanceMetricIDs()
	return postgres.FormatFlynnPostgresLine(source, addon, series)
}

func logInstanceTopology() {
	source, _ := postgres.InstanceMetricIDs()
	role := strings.ToLower(strings.TrimSpace(firstSet(os.Getenv("FLYNN_POSTGRES_ROLE"), os.Getenv("POSTGRES_ROLE"))))
	leader := strings.TrimSpace(firstSet(os.Getenv("FLYNN_POSTGRES_LEADER"), os.Getenv("POSTGRES_LEADER")))
	event := "primary"
	msg := "role=primary"
	switch role {
	case "follower":
		event = "follower"
		msg = "role=follower"
		if leader != "" {
			msg += " leader=" + leader
		}
	case "deposed":
		event = "deposed"
		msg = "role=deposed"
		if leader != "" {
			msg += " leader=" + leader
		}
	}
	instanceMetricsLog(postgres.FormatTopologyLine(source, event, msg))
}

// scrapeTurn has room for the one query of the metrics that may run.
var scrapeTurn = make(chan struct{}, 1)

// scrape is the answer of the tenant's database to a query of the metrics. A lock of the tenant can
// hold up the query, and the connection before it, for hours while commits wait for a follower
// (DATA-151). Such a connection stays when its client is killed, and it is one of a superuser: many
// of them take the last ones, which the job needs to end the wait. So nobody kills the client, and
// while it waits there is no other one.
func scrape(ctx context.Context, query string) (string, error) {
	turn, ask := scrapeTurn, instancePsql
	select {
	case turn <- struct{}{}:
	case <-ctx.Done():
		return "", ctx.Err()
	}
	type answer struct {
		out string
		err error
	}
	got := make(chan answer, 1)
	go func() {
		out, err := ask(context.WithoutCancel(ctx), query)
		<-turn
		got <- answer{out, err}
	}()
	select {
	case a := <-got:
		return a.out, a.err
	case <-ctx.Done():
		return "", ctx.Err()
	}
}

func collectInstanceSeries(ctx context.Context) map[string]float64 {
	series := map[string]float64{"service_available": 0, "errors": 1}
	raw, err := scrape(ctx, postgres.SnapshotSQL)
	if err != nil {
		return series
	}
	parsed, ok := postgres.ParsePostgresSnapshot(raw)
	if !ok {
		return series
	}
	for k, v := range parsed {
		series[k] = v
	}
	series["service_available"] = 1
	series["errors"] = 0
	if n, ok := countLocalSlowQueries(ctx); ok {
		series["slow_query_count"] = float64(n)
	}
	return series
}

func countLocalSlowQueries(ctx context.Context) (int, bool) {
	query := postgres.ActivitySlowSQL
	if exists, err := scrape(ctx, postgres.StatStatementsExistsSQL); err == nil {
		v := strings.ToLower(strings.TrimSpace(exists))
		if i := strings.IndexByte(v, '\n'); i >= 0 {
			v = strings.TrimSpace(v[:i])
		}
		if v == "t" || v == "true" {
			query = postgres.StatStatementsSQL
		}
	}
	raw, err := scrape(ctx, query)
	if err != nil {
		return 0, false
	}
	raw = strings.TrimSpace(raw)
	if raw == "" || raw == "[]" {
		return 0, true
	}
	return strings.Count(raw, `"query"`), true
}

func localPsql(query string) (string, error) {
	return databasePsql(context.Background(), tenantDB(), query)
}

func tenantDB() string { return firstSet(os.Getenv("POSTGRES_DB"), "postgres") }

// serverPsqlLimit is how long a query of serverPsql may take.
var serverPsqlLimit = 10 * time.Second

// serverPsql is a query about the whole server. It uses a database that no tenant can lock: a
// VACUUM FULL of the system tables that waits for a follower stops every connection to its own one.
var serverPsql = func(ctx context.Context, query string) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, serverPsqlLimit)
	defer cancel()
	return databasePsql(ctx, "postgres", query)
}

// databasePsql runs query in db. options are more settings of its session.
func databasePsql(ctx context.Context, db, query string, options ...string) (string, error) {
	bin := os.Getenv("POSTGRES_BIN")
	if bin == "" || strings.TrimSpace(query) == "" {
		return "", fmt.Errorf("missing POSTGRES_BIN or query")
	}
	psql := filepath.Join(filepath.Dir(bin), "psql")
	cmd := exec.CommandContext(ctx, "setpriv", "--reuid=postgres", "--regid=postgres", "--init-groups", "--inh-caps=-all",
		psql, "-h", "/tmp", "-d", db, "-v", "ON_ERROR_STOP=1", "-t", "-A", "-c", query)
	cmd.Env = localCommit(options...)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return "", fmt.Errorf("psql: %s: %s", err, strings.TrimSpace(string(out)))
	}
	return string(out), nil
}

// localCommit is the environment of a psql whose commits wait for no follower (DATA-151). Each
// start of a primary runs these statements again, also one after a failover, so none is lost. With
// a wait a new primary would never open: its first follower comes after that.
func localCommit(options ...string) []string {
	return append(os.Environ(), strings.Join(append([]string{"PGOPTIONS=-c synchronous_commit=local"}, options...), " "))
}

func ensureWalKeepSize() {
	if _, err := os.Stat(filepath.Join(dataDir, "standby.signal")); err == nil {
		return
	}
	// Own statements: ALTER SYSTEM cannot run in a multi-command transaction.
	_, _ = localPsql("ALTER SYSTEM SET wal_keep_size = '1GB'")
	_, _ = localPsql("SELECT pg_reload_conf()")
}

func ensurePgStatStatements(postgresBin string) {
	psql := filepath.Join(filepath.Dir(postgresBin), "psql")
	asPostgres := []string{"setpriv", "--reuid=postgres", "--regid=postgres", "--init-groups", "--inh-caps=-all", psql, "-h", "/tmp"}
	names := map[string]bool{"template1": true}
	if db := os.Getenv("POSTGRES_DB"); postgresIdentOK(db) {
		names[db] = true
	}
	list := append(append([]string{}, asPostgres...), "-d", "postgres", "-At", "-c",
		"SELECT datname FROM pg_database WHERE datallowconn AND datname <> 'template0'")
	if out, err := exec.Command(list[0], list[1:]...).Output(); err == nil {
		for _, line := range strings.Split(string(out), "\n") {
			line = strings.TrimSpace(line)
			if postgresIdentOK(line) {
				names[line] = true
			}
		}
	}
	for db := range names {
		cmd := exec.Command(asPostgres[0], append(asPostgres[1:], "-d", db, "-c", "CREATE EXTENSION IF NOT EXISTS pg_stat_statements;")...)
		cmd.Env = localCommit()
		cmd.Stdout = os.Stdout
		cmd.Stderr = os.Stderr
		_ = cmd.Run()
	}
}

func postgresIdentOK(s string) bool {
	if s == "" {
		return false
	}
	for _, c := range s {
		if (c < 'a' || c > 'z') && (c < 'A' || c > 'Z') && (c < '0' || c > '9') && c != '_' {
			return false
		}
	}
	return true
}

func ensureConnectIsolation(postgresBin string) error {
	sql, err := postgres.ConnectIsolationSQL(os.Getenv("POSTGRES_USER"), os.Getenv("POSTGRES_DB"))
	if err != nil {
		return err
	}
	admin, err := postgres.AdminPrivilegesSQL(os.Getenv("POSTGRES_USER"))
	if err != nil {
		return err
	}
	sql = sql + admin
	psql := filepath.Join(filepath.Dir(postgresBin), "psql")
	err = whileStarting(func() error { return runIsolationPsql(psql, sql) }, func() (string, error) { return startWork(dataDir), nil })
	if err != nil {
		return fmt.Errorf("postgres CONNECT isolation: %w", err)
	}
	return nil
}

func postgresStillStarting(err error) bool {
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "no such file or directory") ||
		strings.Contains(msg, "not yet accepting connections") ||
		strings.Contains(msg, "the database system is not accepting connections") || // a promote
		strings.Contains(msg, "the database system is starting up") ||
		strings.Contains(msg, "the database system is in recovery mode")
}

// runIsolationPsql runs the isolation SQL as the OS superuser. Tests replace it.
var runIsolationPsql = func(psql, sql string) error {
	cmd := exec.Command("setpriv", "--reuid=postgres", "--regid=postgres", "--init-groups", "--inh-caps=-all",
		psql, "-h", "/tmp", "-d", "postgres", "-v", "ON_ERROR_STOP=1", "-c", sql)
	var stderr strings.Builder
	cmd.Env = localCommit()
	cmd.Stdout = os.Stdout
	cmd.Stderr = io.MultiWriter(os.Stderr, &stderr)
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("%w: %s", err, strings.TrimSpace(stderr.String()))
	}
	return nil
}

func firstSet(vals ...string) string {
	for _, v := range vals {
		if strings.TrimSpace(v) != "" {
			return v
		}
	}
	return ""
}

// waitLocalPort waits until addr answers, at most for timeout and not after postgres has exited.
func waitLocalPort(addr string, timeout time.Duration, exited <-chan struct{}) error {
	deadline := time.Now().Add(timeout)
	for {
		conn, err := net.DialTimeout("tcp", addr, time.Second)
		if err == nil {
			conn.Close()
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("postgres did not listen on %s: %w", addr, err)
		}
		select {
		case <-exited:
			return errors.New("postgres ended during its start")
		case <-time.After(200 * time.Millisecond):
		}
	}
}
