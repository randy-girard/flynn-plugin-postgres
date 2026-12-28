#!/bin/bash
set -euo pipefail

if [[ "${1:-}" == "api" ]]; then
  exec /bin/flynn-postgres-api
fi

if [[ "${1:-}" != "postgres" ]]; then
  exec /bin/flynn-postgres "$@"
fi

# One data directory, one process. Credentials come from the release env.
echo "flynn-plugin-postgres engine version ${ENGINE_VERSION:-16.16} PG_VERSION=$(cat /data/PG_VERSION 2>/dev/null || echo new)"
PG_BIN="$(ls -d /usr/lib/postgresql/*/bin | sort -V | tail -1)"
as_postgres() {
  setpriv --reuid=postgres --regid=postgres --init-groups --inh-caps=-all "$@"
}

# primary_auth splits the URL of the primary into primary_dsn, without the
# password, and primary_pw. The password goes in PGPASSWORD: the argv of a
# program is readable by every process in the job (/proc/<pid>/cmdline).
primary_auth() {
  primary_dsn="$1" primary_pw=""
  if [[ "${primary_dsn}" =~ ^([A-Za-z][A-Za-z0-9+.-]*://)([^:@/]*):([^@/]*)@(.*)$ ]]; then
    primary_dsn="${BASH_REMATCH[1]}${BASH_REMATCH[2]}@${BASH_REMATCH[4]}"
    primary_pw="${BASH_REMATCH[3]}"
    primary_pw="$(printf '%b' "${primary_pw//%/\\x}")"
  fi
}

# primary_tls prints the URL $1 of the primary with TLS required, whatever it said before
# (DATA-36). With the CA of the primary in the release, the server also has to prove that it is
# that primary. The certificate is checked without its name: after a failover the new primary
# also serves the name of the old one, and the CA belongs to one instance only.
primary_tls() {
  local url="${1%%\?*}" rest="" part query="" mode=sslmode=require
  if [[ "$1" == *\?* ]]; then rest="${1#*\?}&"; fi
  while [[ -n "${rest}" ]]; do
    part="${rest%%&*}" rest="${rest#*&}"
    case "${part}" in
      "" | sslmode=* | sslrootcert=*) ;;
      *) query+="${part}&" ;;
    esac
  done
  if [[ -n "${FLYNN_POSTGRES_PRIMARY_CA_CERT:-}" && -n "${FLYNN_POSTGRES_LEADER:-}" && "${FLYNN_POSTGRES_PRIMARY_CA_OF:-}" == "${FLYNN_POSTGRES_LEADER}" ]]; then
    printf '%s\n' "${FLYNN_POSTGRES_PRIMARY_CA_CERT}" > "${primary_ca}"
    chmod 0644 "${primary_ca}"
    mode="sslmode=verify-ca&sslrootcert=${primary_ca}"
  fi
  printf '%s' "${url}?${query}${mode}"
}

# follower_basebackup seeds a follower's data directory from the primary. -R
# writes the password into primary_conninfo in postgresql.auto.conf (0600).
follower_basebackup() {
  local primary_dsn primary_pw dir="$2"
  primary_auth "$1"
  PGPASSWORD="${primary_pw}" as_postgres "${PG_BIN}/pg_basebackup" -d "${primary_dsn}" -D "${dir}" -Fp -Xs -R --checkpoint=fast --no-password
}

# same_database is true when the primary answers and has the database that the
# data directory is a copy of. A primary that came back on an empty volume has
# another one, and then the copy can be the only one (NEW-213). Without a control
# file there is no database, and the answer of the primary is enough.
same_database() {
  local primary_dsn primary_pw theirs ours
  primary_auth "$1"
  if [[ "${primary_dsn}" == *\?* ]]; then primary_dsn+="&"; else primary_dsn+="?"; fi
  theirs="$(PGPASSWORD="${primary_pw}" PGCONNECT_TIMEOUT=5 as_postgres "${PG_BIN}/psql" -XAt --no-password -d "${primary_dsn}replication=true" -c IDENTIFY_SYSTEM)" || return 1
  theirs="${theirs%%|*}"
  if [[ -n "${theirs}" && ! -s "$2/global/pg_control" ]]; then
    return 0
  fi
  ours="$(as_postgres "${PG_BIN}/pg_controldata" -D "$2" | sed -n 's/^Database system identifier: *//p')"
  [[ -n "${theirs}" ]] || return 1
  if [[ "${theirs}" != "${ours}" ]]; then
    echo "the primary has another database (${theirs}, not ${ours}): it runs on a new volume, or its data are gone. This copy stays" >&2
    return 1
  fi
}

# copy_primary makes the data directory $2 a copy of the primary at $1, for the
# value $3 of FLYNN_POSTGRES_RESEED. It deletes what is there, so the primary has
# to have answered. The job can be killed at any point: .flynn-copy can be a part
# of a copy until it has a backup_manifest, .flynn-copied is a whole one, and PG_VERSION
# comes last.
copy_primary() {
  local dir="$2" copy="$2/.flynn-copy"
  # First what makes a database, or a copy, look whole.
  rm -f "${dir}/PG_VERSION" "${copy}/backup_manifest"
  find "${dir}" -mindepth 1 -delete
  follower_basebackup "$1" "${copy}"
  if [[ -n "$3" ]]; then
    echo "$3" > "${copy}/.flynn-reseed"
  fi
  mv "${copy}" "${dir}/.flynn-copied"
  finish_copy "${dir}"
}

# finish_copy moves a whole copy to its place in the data directory $1. The next
# start goes on with it when the job is killed: the primary can be lost by then.
# The primary's own side directories are no part of its database.
finish_copy() {
  local dir="$1" copy="$1/.flynn-copied" file
  for file in "${copy}"/* "${copy}"/.[!.]*; do
    case "${file##*/}" in
      PG_VERSION | .flynn-copy | .flynn-copied) continue ;;
    esac
    if [[ -e "${file}" ]]; then
      mv "${file}" "${dir}/"
    fi
  done
  mv "${copy}/PG_VERSION" "${dir}/"
  rm -rf "${copy}"
}

install -d -o postgres -g postgres -m 0700 /data
# The API sets FLYNN_POSTGRES_PRIMARY_URL. POSTGRES_PRIMARY_URL is the older
# name. Gating on only the old name initdb's a follower, then standby.signal
# has no primary_conninfo and the replica polls pg_wal forever.
primary_url="${FLYNN_POSTGRES_PRIMARY_URL:-${POSTGRES_PRIMARY_URL:-}}"
# Not in the data directory: a new copy of the primary empties that.
primary_ca=/tmp/flynn-primary-ca.pem
if [[ -n "${primary_url}" ]]; then
  primary_url="$(primary_tls "${primary_url}")"
fi
# A follower that had started as a primary, before its promotion was undone, has
# WAL that its primary does not have. On a timeline of its own it cannot follow any
# more. One of an image that keeps the timeline would go on over it with wrong data.
# The API then asks for a new copy, once per value.
# The old files stay until the primary answers with the same database.
reseed="${FLYNN_POSTGRES_RESEED:-}"
if [[ "${FLYNN_POSTGRES_ROLE:-}" != "follower" || -z "${primary_url}" ]]; then
  reseed=""
fi
# pg_basebackup writes backup_manifest when all other files are on the disk. A copy with it is
# whole, also when the job was killed before this script had renamed it. It never ran, so it
# is right for each value of FLYNN_POSTGRES_RESEED.
if [[ ! -s /data/PG_VERSION && ! -e /data/.flynn-copied && -s /data/.flynn-copy/backup_manifest ]]; then
  if [[ -n "${reseed}" ]]; then
    echo "${reseed}" > /data/.flynn-copy/.flynn-reseed
  fi
  mv /data/.flynn-copy /data/.flynn-copied
fi
if [[ ! -s /data/PG_VERSION && -s /data/.flynn-copied/PG_VERSION ]]; then
  echo "the copy of the primary is whole: move it to its place"
  finish_copy /data
  chown -R postgres:postgres /data
fi
# pg_basebackup writes global/pg_control last. An older start.sh that was killed
# in the copy left the other files. They are no database, and nobody can start
# them.
if [[ "${FLYNN_POSTGRES_ROLE:-}" == "follower" && -n "${primary_url}" && -s /data/PG_VERSION && ! -s /data/global/pg_control ]]; then
  echo "the last copy of the primary did not end: copy it again"
  rm -f /data/PG_VERSION
fi
if [[ -s /data/PG_VERSION && -s /data/global/pg_control ]]; then
  # The job was killed at the end of a copy.
  rm -rf /data/.flynn-copy /data/.flynn-copied
fi
copy_again=""
if [[ -n "${reseed}" && -s /data/PG_VERSION && "$(cat /data/.flynn-reseed 2>/dev/null || true)" != "${reseed}" ]]; then
  echo "this data left the history of the primary: copy it again"
  copy_again=yes
fi
if [[ -n "${copy_again}" || ! -s /data/PG_VERSION && -n "${primary_url}" ]]; then
  # What is there can be the only copy, also the one that a killed job left in
  # .flynn-copy: nothing is deleted before the primary answers.
  if [[ -n "$(ls -A /data)" ]]; then
    until same_database "${primary_url}" /data && same_database "${primary_url}" /data/.flynn-copy; do
      echo "waiting for the primary"
      sleep 5
    done
  fi
  # --checkpoint=fast: spread (the default) waits for the next scheduled
  # checkpoint, which on an idle/empty primary can be checkpoint_timeout
  # (5 minutes) because nothing fills WAL.
  copy_primary "${primary_url}" /data "${reseed}"
  chown -R postgres:postgres /data
elif [[ ! -s /data/PG_VERSION ]]; then
  as_postgres "${PG_BIN}/initdb" -D /data --auth-local=trust --auth-host=md5
  # A restore runs in one transaction and locks every table in it. The
  # default (64) is enough for about 700 tables. apply_lock_limit is for the
  # instances that were made before.
  echo "max_locks_per_transaction = 1024" >> /data/postgresql.conf
fi

conf=/data/postgresql.conf
sed -i "s/^#listen_addresses.*/listen_addresses = '*'/" "${conf}"
sed -i "s/^listen_addresses.*/listen_addresses = '*'/" "${conf}"
sed -i "s/^#port .*/port = 5432/" "${conf}"
sed -i "s/^port =.*/port = 5432/" "${conf}"
grep -q "^listen_addresses" "${conf}" || echo "listen_addresses = '*'" >> "${conf}"
grep -q "^port " "${conf}" || echo "port = 5432" >> "${conf}"
grep -q "^unix_socket_directories" "${conf}" || echo "unix_socket_directories = '/tmp'" >> "${conf}"
grep -q "^wal_level" "${conf}" || echo "wal_level = replica" >> "${conf}"
grep -q "^max_wal_senders" "${conf}" || echo "max_wal_senders = 10" >> "${conf}"
grep -q "^max_replication_slots" "${conf}" || echo "max_replication_slots = 10" >> "${conf}"
# Image-refresh basebackup jumps WAL by tens of MB, then checkpoints recycle
# segments. Without a keep size, an existing follower (upland) requests WAL
# that is already gone: "requested WAL segment ... has already been removed".
grep -q "^wal_keep_size" "${conf}" || echo "wal_keep_size = '1GB'" >> "${conf}"
# flynn-postgres serve starts postgres with this file. The setting of synchronous replication
# (pg:sync) is in flynn_sync.conf, which only that program writes. postgresql.conf does not
# include it: the bootstrap below, and an image from before the option, start without it.
sync_config() {
  printf "include 'postgresql.conf'\ninclude_if_exists 'flynn_sync.conf'\n" > "$1/flynn.conf"
  chmod 0644 "$1/flynn.conf"
}
sync_config /data
# The plugin derives shared_buffers and effective_cache_size from the job's
# memory limit (FLYNN_DB_* on the release, NEW-26). Rewrite them on every
# start: initdb wrote its own shared_buffers, and a follower copied the
# leader's file. Unset leaves the file as it is (instances made before).
apply_memory_settings() {
  local conf="$1" key val tmp
  for key in shared_buffers effective_cache_size; do
    case "${key}" in
      shared_buffers) val="${FLYNN_DB_SHARED_BUFFERS:-}" ;;
      effective_cache_size) val="${FLYNN_DB_EFFECTIVE_CACHE_SIZE:-}" ;;
    esac
    [[ -n "${val}" ]] || continue
    if ! [[ "${val}" =~ ^[0-9]+(kB|MB|GB)$ ]]; then
      echo "ignoring ${key} '${val}': not a size" >&2
      continue
    fi
    tmp="$(mktemp)"
    grep -Ev "^[[:space:]]*${key}[[:space:]]*=" "${conf}" > "${tmp}" || true
    echo "${key} = '${val}'" >> "${tmp}"
    # cat keeps the file's owner and mode (postgres, 0600).
    cat "${tmp}" > "${conf}"
    rm -f "${tmp}"
  done
}
apply_memory_settings "${conf}"
# access_rules writes the whole pg_hba.conf $1, also over the one of an older image or of the
# primary. From another host only TLS gets in, for replication too (DATA-36). Inside the job
# the socket and the loopback address stay as initdb makes them.
access_rules() {
  # cat keeps the file's owner and mode (postgres, 0600).
  cat > "$1" <<'HBA'
local all all trust
local replication all trust
host all all 127.0.0.1/32 md5
host all all ::1/128 md5
host replication all 127.0.0.1/32 md5
host replication all ::1/128 md5
hostssl all all 0.0.0.0/0 md5
hostssl all all ::/0 md5
hostssl replication all 0.0.0.0/0 md5
hostssl replication all ::/0 md5
HBA
}
access_rules /data/pg_hba.conf
# The release carries this instance's own CA-signed certificate; the plugin
# verifies it (sslmode=verify-full). Install it on every start: a follower's
# pg_basebackup copied the primary's files. An instance whose release has no
# bundle keeps a local self-signed certificate (sslmode=require).
/bin/flynn-postgres install-tls /data
if [[ ! -s /data/server.crt || ! -s /data/server.key ]]; then
  openssl req -new -x509 -days 3650 -nodes -text \
    -out /data/server.crt -keyout /data/server.key \
    -subj "/CN=postgres"
  chown postgres:postgres /data/server.crt /data/server.key
  chmod 600 /data/server.key
fi
grep -q "^ssl " "${conf}" || echo "ssl = on" >> "${conf}"
grep -q "^ssl_cert_file" "${conf}" || echo "ssl_cert_file = '/data/server.crt'" >> "${conf}"
grep -q "^ssl_key_file" "${conf}" || echo "ssl_key_file = '/data/server.key'" >> "${conf}"
# timescaledb must stay first. pg_stat_statements feeds slow-query metrics.
if grep -q "^shared_preload_libraries" "${conf}"; then
  if ! grep -q "pg_stat_statements" "${conf}"; then
    sed -i "s/^shared_preload_libraries = '\\([^']*\\)'/shared_preload_libraries = '\\1,pg_stat_statements'/" "${conf}"
  fi
else
  echo "shared_preload_libraries = 'timescaledb,pg_stat_statements'" >> "${conf}"
fi
# none until bootstrap finishes. The block below turns tracking on and
# resets the view so CREATE ROLE / CREATE DATABASE never become slow queries.
grep -q "^pg_stat_statements.track" "${conf}" || echo "pg_stat_statements.track = none" >> "${conf}"
grep -q "^timescaledb.max_background_workers" "${conf}" || echo "timescaledb.max_background_workers = 8" >> "${conf}"

# A follower that becomes the primary gets POSTGRES_ROLE=primary and a new job.
# pg_basebackup -R left standby.signal, which would keep it read-only. If that job
# is put back to follower, the signal is already gone and bootstrap would treat the
# copied data directory as a new primary.
role="${FLYNN_POSTGRES_ROLE:-${POSTGRES_ROLE:-}}"
# A fenced primary is deposed. It must not accept writes if the host starts
# the volume again. An empty role still bootstraps a new primary.
if [[ "${role}" == "deposed" ]]; then
  echo "refusing writable start: postgres role is deposed" >&2
  exit 1
fi

# role_signals makes the files in the data directory $2 that say how postgres starts in the role
# $1. A follower that is promoted begins a new timeline (DATA-112). A job that is killed before its
# server takes writes goes on with that: postgres takes recovery.signal away a little too early, so
# .flynn-promotes stays until flynn-postgres removes it. A later start is one of a primary. An older
# image removes both signals, and stays on the timeline.
role_signals() {
  if [[ "$1" == "primary" && ( -f "$2/standby.signal" || -f "$2/.flynn-promotes" ) ]]; then
    touch "$2/.flynn-promotes" "$2/recovery.signal"
    chown postgres:postgres "$2/recovery.signal"
    # After a loss of power it must not be without all three: it would stay on the old timeline.
    sync "$2/.flynn-promotes" "$2/recovery.signal" "$2"
    rm -f "$2/standby.signal"
  elif [[ "$1" == "follower" ]]; then
    touch "$2/standby.signal"
    chown postgres:postgres "$2/standby.signal"
    rm -f "$2/recovery.signal" "$2/.flynn-promotes"
  fi
}
role_signals "${role}" /data

# apply_lock_limit sets max_locks_per_transaction in the file $1. $2 is not empty for a
# follower. $3 is the value that the data was written with. postgres does not replay on a
# follower with less than that. So a follower gets 1024 before its primary does, in a line
# of its own: when it is promoted, the other followers can still have less. A primary gets
# FLYNN_POSTGRES_MAX_LOCKS, which the API sets when all its followers have that much.
apply_lock_limit() {
  local conf="$1" follower="$2" own want val tmp
  tmp="$(mktemp)"
  grep -Ev '^max_locks_per_transaction = [0-9]+ # follower$' "${conf}" > "${tmp}" || true
  own="$(sed -nE 's/^[[:space:]]*max_locks_per_transaction[[:space:]]*=?[[:space:]]*([0-9]+).*/\1/p' "${tmp}" | tail -1)"
  own="${own:-64}"
  want="${own}"
  for val in "$3" "$([[ -n "${follower}" ]] && echo 1024 || echo "${FLYNN_POSTGRES_MAX_LOCKS:-}")"; do
    if [[ "${val}" =~ ^[1-9][0-9]{0,6}$ ]] && (( val > want )); then
      want="${val}"
    fi
  done
  if (( want > own )); then
    echo "max_locks_per_transaction = ${want}${follower:+ # follower}" >> "${tmp}"
  fi
  # cat keeps the file's owner and mode (postgres, 0600).
  cat "${tmp}" > "${conf}"
  rm -f "${tmp}"
}
standby=""
if [[ -f /data/standby.signal ]]; then
  standby=yes
fi
apply_lock_limit "${conf}" "${standby}" "$(as_postgres "${PG_BIN}/pg_controldata" -D /data | sed -n 's/^max_locks_per_xact setting: *//p')"

if [[ "${role}" != "follower" && ! -f /data/standby.signal && ! -f /data/.flynn-bootstrapped ]]; then
  user="${POSTGRES_USER:?POSTGRES_USER is required}"
  pass="${POSTGRES_PASSWORD:?POSTGRES_PASSWORD is required}"
  db="${POSTGRES_DB:?POSTGRES_DB is required}"
  if ! [[ "${user}" =~ ^[a-zA-Z0-9_]+$ && "${db}" =~ ^[a-zA-Z0-9_]+$ && "${pass}" =~ ^[a-zA-Z0-9_]+$ ]]; then
    echo "postgres credentials must be alphanumeric" >&2
    exit 1
  fi
  # Not pg_ctl -w: that does not wait for the end of a long replay (replay.go), and the copy of
  # such a primary can be promoted here.
  POSTGRES_BIN="${PG_BIN}/postgres" /bin/flynn-postgres start
  # Older images finished bootstrap without .flynn-bootstrapped. CREATE ROLE
  # and CREATE DATABASE then fail, the marker is never written, and the job
  # crash-loops. Skip the ones that already exist.
  as_postgres "${PG_BIN}/psql" -h /tmp -v ON_ERROR_STOP=1 -d postgres <<SQL
SELECT format('CREATE ROLE %I LOGIN PASSWORD %L CONNECTION LIMIT 20 NOSUPERUSER CREATEDB CREATEROLE REPLICATION;', '${user}', '${pass}')
WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '${user}')
\gexec
GRANT pg_monitor TO ${user};
SELECT format('CREATE DATABASE %I OWNER %I', '${db}', '${user}')
WHERE NOT EXISTS (SELECT 1 FROM pg_database WHERE datname = '${db}')
\gexec
REVOKE CONNECT ON DATABASE postgres FROM PUBLIC;
REVOKE CONNECT ON DATABASE template1 FROM PUBLIC;
REVOKE CONNECT ON DATABASE ${db} FROM PUBLIC;
GRANT CONNECT ON DATABASE ${db} TO ${user};
SQL
  as_postgres "${PG_BIN}/psql" -h /tmp -v ON_ERROR_STOP=1 -d template1 <<'SQL'
CREATE EXTENSION IF NOT EXISTS pg_stat_statements;
SQL
  as_postgres "${PG_BIN}/psql" -h /tmp -v ON_ERROR_STOP=1 -d "${db}" <<'SQL'
CREATE EXTENSION IF NOT EXISTS "uuid-ossp";
CREATE EXTENSION IF NOT EXISTS pgcrypto;
CREATE EXTENSION IF NOT EXISTS pg_stat_statements;
SQL
  # The bootstrap session runs in the postgres database. Resetting stats there
  # before the extension exists makes ON_ERROR_STOP abort init, the marker is
  # never written, and the job crash-loops.
  as_postgres "${PG_BIN}/psql" -h /tmp -v ON_ERROR_STOP=1 -d postgres <<'SQL'
CREATE EXTENSION IF NOT EXISTS pg_stat_statements;
SQL
  # Tenant queries start here. Clear anything the bootstrap session recorded.
  sed -i "s/^pg_stat_statements.track.*/pg_stat_statements.track = all/" "${conf}"
  as_postgres "${PG_BIN}/psql" -h /tmp -v ON_ERROR_STOP=1 -d postgres -c "SELECT pg_stat_statements_reset();"
  as_postgres "${PG_BIN}/psql" -h /tmp -v ON_ERROR_STOP=1 -d "${db}" -c "SELECT pg_stat_statements_reset();"
  as_postgres "${PG_BIN}/pg_ctl" -D /data -m fast -w stop
  touch /data/.flynn-bootstrapped
  chown postgres:postgres /data/.flynn-bootstrapped
fi

# A restarted follower keeps its data directory, so pg_basebackup does not
# run again. primary_conninfo would still name the previous primary. Rewrite
# it from FLYNN_POSTGRES_PRIMARY_URL before postgres reads the file.
if [[ "${role}" == "follower" && -n "${primary_url}" && -s /data/PG_VERSION ]]; then
  auto=/data/postgresql.auto.conf
  touch "${auto}"
  grep -v '^primary_conninfo' "${auto}" > "${auto}.flynn" || true
  escaped=${primary_url//\'/\'\'}
  printf "primary_conninfo = '%s'\n" "${escaped}" >> "${auto}.flynn"
  mv "${auto}.flynn" "${auto}"
  chown postgres:postgres "${auto}"
fi

# The Go process stays up so discoverd keeps the registration. exec cannot
# call a shell function, and a bare postgres process never registers.
export POSTGRES_BIN="${PG_BIN}/postgres"
exec /bin/flynn-postgres serve
