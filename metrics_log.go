package postgres

import (
	"fmt"
	"os"
	"regexp"
	"strconv"
	"strings"
)

// MetricsPortEnv is the port the isolated postgres job serves GET /metrics/log
// on. The plugin API stamps it on every instance release; flynn-host scrapes
// it once a minute and appends the line to its `metrics ...` log line.
const MetricsPortEnv = "FLYNN_METRICS_PORT"

// DefaultMetricsPort is used when MetricsPortEnv is unset.
const DefaultMetricsPort = "9180"

// Routes on the instance metrics listener.
const (
	MetricsLogPath = "/metrics/log"
	DiskSpacePath  = "/disk"
)

// DiskSpace is the answer of DiskSpacePath: the size of the data volume and
// what is left of it, in bytes.
type DiskSpace struct {
	Total uint64 `json:"total"`
	Free  uint64 `json:"free"`
}

// Reserve is what a restore must leave free. Postgres stops, and does not start
// again, when it cannot write its log.
func (d DiskSpace) Reserve() uint64 { return min(d.Total/10, 1<<30) }

func (d DiskSpace) Low() bool { return d.Free < d.Reserve() }

// InstanceMetricsPort is $FLYNN_METRICS_PORT, or DefaultMetricsPort.
func InstanceMetricsPort() string {
	return firstNonEmpty(strings.TrimSpace(os.Getenv(MetricsPortEnv)), DefaultMetricsPort)
}

// SnapshotSQL is the instance metrics probe. The isolated postgres job runs it
// when flynn-host requests GET /metrics/log and returns the formatted sample.
const SnapshotSQL = `SELECT concat_ws('|',
  COALESCE((SELECT SUM(pg_database_size(oid)) FROM pg_database WHERE datallowconn),0),
  COALESCE((SELECT COUNT(*) FROM pg_stat_user_tables),0),
  COALESCE((SELECT COUNT(*) FROM pg_stat_activity WHERE state IS DISTINCT FROM 'idle' AND pid <> pg_backend_pid()),0),
  COALESCE((SELECT COUNT(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock'),0),
  COALESCE((SELECT setting::int FROM pg_settings WHERE name = 'max_connections'),0),
  COALESCE((SELECT CASE WHEN SUM(idx_blks_hit+idx_blks_read)=0 THEN 1 ELSE SUM(idx_blks_hit)::float/SUM(idx_blks_hit+idx_blks_read) END FROM pg_statio_user_indexes),1),
  COALESCE((SELECT CASE WHEN SUM(heap_blks_hit+heap_blks_read)=0 THEN 1 ELSE SUM(heap_blks_hit)::float/SUM(heap_blks_hit+heap_blks_read) END FROM pg_statio_user_tables),1),
  COALESCE((SELECT SUM(xact_commit) FROM pg_stat_database),0),
  COALESCE((SELECT SUM(wal_bytes) FROM pg_stat_wal),0),
  COALESCE((SELECT CASE WHEN pg_is_in_recovery() THEN 0 ELSE pg_current_xact_id()::text::bigint END),0),
  COALESCE((SELECT CASE WHEN pg_is_in_recovery() THEN EXTRACT(EPOCH FROM (now() - pg_last_xact_replay_timestamp())) ELSE 0 END),0),
  COALESCE((SELECT CASE WHEN pg_is_in_recovery() THEN pg_wal_lsn_diff(pg_last_wal_receive_lsn(), pg_last_wal_replay_lsn()) ELSE 0 END),0),
  COALESCE((SELECT SUM(pg_relation_size(indexrelid)) FROM pg_stat_user_indexes),0)
);`

const StatStatementsExistsSQL = `SELECT EXISTS(SELECT 1 FROM pg_extension WHERE extname = 'pg_stat_statements')`

// StatStatementsSQL is the slow-query list. Bootstrap runs as the postgres
// superuser before the tenant exists. Statements that read pg_* relations
// or information_schema are catalog traffic and stay off the Slow queries tab.
const StatStatementsSQL = `SELECT COALESCE(json_agg(t), '[]'::json) FROM (
  SELECT left(regexp_replace(s.query, E'[\\n\\r]+', ' ', 'g'), 240) AS query,
         s.calls,
         s.mean_exec_time AS mean_ms,
         s.total_exec_time AS total_ms,
         s.max_exec_time AS max_ms
  FROM pg_stat_statements s
  LEFT JOIN pg_catalog.pg_roles r ON r.oid = s.userid
  LEFT JOIN pg_catalog.pg_database d ON d.oid = s.dbid
  WHERE s.query !~* '(^|[^[:alnum:]_])pg_[[:alnum:]_]+'
    AND s.query NOT ILIKE '%information_schema%'
    AND COALESCE(r.rolname, '') <> 'postgres'
    AND COALESCE(d.datname, '') NOT IN ('postgres', 'template0', 'template1')
    AND s.query !~* '^[[:space:]]*(CREATE|ALTER)[[:space:]]+(ROLE|USER|DATABASE|EXTENSION)\M'
    AND s.query !~* '^[[:space:]]*(GRANT|REVOKE)\M'
  ORDER BY s.mean_exec_time DESC
  LIMIT 15
) t`

const ActivitySlowSQL = `SELECT COALESCE(json_agg(t), '[]'::json) FROM (
  SELECT left(regexp_replace(query, E'[\\n\\r]+', ' ', 'g'), 240) AS query,
         1::bigint AS calls,
         EXTRACT(EPOCH FROM (now()-query_start))*1000 AS mean_ms,
         EXTRACT(EPOCH FROM (now()-query_start))*1000 AS total_ms,
         EXTRACT(EPOCH FROM (now()-query_start))*1000 AS max_ms
  FROM pg_stat_activity
  WHERE state = 'active'
    AND pid <> pg_backend_pid()
    AND query_start < now() - interval '500 milliseconds'
    AND query !~* '(^|[^[:alnum:]_])pg_[[:alnum:]_]+'
    AND query NOT ILIKE '%information_schema%'
    AND usename IS DISTINCT FROM 'postgres'
    AND datname NOT IN ('postgres', 'template0', 'template1')
    AND query !~* '^[[:space:]]*(CREATE|ALTER)[[:space:]]+(ROLE|USER|DATABASE|EXTENSION)\M'
    AND query !~* '^[[:space:]]*(GRANT|REVOKE)\M'
  ORDER BY query_start
  LIMIT 15
) t`

// InstanceMetricIDs are the source/addon fields stamped on sample# lines from
// the isolated postgres job (FLYNN_POSTGRES is the resource app name).
func InstanceMetricIDs() (source, addon string) {
	source = firstNonEmpty(os.Getenv("FLYNN_POSTGRES"), os.Getenv("FLYNN_APP_NAME"), os.Getenv("POSTGRES_DB"), "postgres")
	addon = firstNonEmpty(os.Getenv(ResourceIDEnv), source)
	return source, addon
}

// catalogSlowQuery matches pg_* relations and information_schema. PostgreSQL
// \m is not a word boundary in this build, so the class form is what the
// slow-query SQL uses too.
var catalogSlowQuery = regexp.MustCompile(`(?i)(^|[^[:alnum:]_])pg_[[:alnum:]_]+|information_schema`)

// IsCatalogSlowQuery reports a statement that reads catalog tables. Those
// rows stay in pg_stat_statements after provisioning and metrics probes.
func IsCatalogSlowQuery(query string) bool {
	return catalogSlowQuery.MatchString(query)
}

func ParsePostgresSnapshot(raw string) (map[string]float64, bool) {
	line := strings.TrimSpace(raw)
	if i := strings.IndexByte(line, '\n'); i >= 0 {
		line = strings.TrimSpace(line[:i])
	}
	parts := strings.Split(line, "|")
	if len(parts) < 12 {
		return nil, false
	}
	nums := make([]float64, 12)
	for i := 0; i < 12; i++ {
		n, err := strconv.ParseFloat(strings.TrimSpace(parts[i]), 64)
		if err != nil {
			return nil, false
		}
		nums[i] = n
	}
	out := map[string]float64{
		"db_size_bytes":        nums[0],
		"tables":               nums[1],
		"active_connections":   nums[2],
		"waiting_connections":  nums[3],
		"max_connections":      nums[4],
		"index_cache_hit_rate": nums[5],
		"table_cache_hit_rate": nums[6],
		"xact_commit":          nums[7],
		"wal_bytes":            nums[8],
		"current_transaction":  nums[9],
		"replay_lag_seconds":   nums[10],
		"follower_lag_bytes":   nums[11],
	}
	// Index size is a 13th column; older probes return 12.
	if len(parts) > 12 {
		if n, err := strconv.ParseFloat(strings.TrimSpace(parts[12]), 64); err == nil {
			out["index_size_bytes"] = n
		}
	}
	return out, true
}

func FormatFlynnPostgresLine(source, addon string, series map[string]float64) string {
	if series == nil {
		series = map[string]float64{}
	}
	parts := []string{
		"flynn-postgres",
		"source=" + firstNonEmpty(source, "postgres"),
		"addon=" + firstNonEmpty(addon, source),
	}
	// Only emit keys that were actually collected. A failed scrape must not
	// print sample#db_size=0bytes (and the rest) or charts sawtooth to zero.
	appendSample := func(key, format string) {
		v, ok := series[key]
		if !ok {
			return
		}
		parts = append(parts, fmt.Sprintf(format, v))
	}
	appendSample("service_available", "sample#service-available=%.0f")
	appendSample("db_size_bytes", "sample#db_size=%.0fbytes")
	appendSample("index_size_bytes", "sample#index_size=%.0fbytes")
	appendSample("tables", "sample#tables=%.0f")
	appendSample("active_connections", "sample#active-connections=%.0f")
	appendSample("waiting_connections", "sample#waiting-connections=%.0f")
	appendSample("max_connections", "sample#max-connections=%.0f")
	appendSample("index_cache_hit_rate", "sample#index-cache-hit-rate=%.5f")
	appendSample("table_cache_hit_rate", "sample#table-cache-hit-rate=%.5f")
	appendSample("current_transaction", "sample#current_transaction=%.0f")
	appendSample("xact_commit", "sample#xact-commit=%.0f")
	appendSample("wal_bytes", "sample#wal-bytes=%.0f")
	appendSample("follower_lag_bytes", "sample#follower-lag-bytes=%.0f")
	appendSample("replay_lag_seconds", "sample#replay-lag-seconds=%.3f")
	appendSample("slow_query_count", "sample#slow-queries=%.0f")
	return strings.Join(parts, " ")
}
