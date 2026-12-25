# Sourced by experiments/failover/run.sh: a primary (A), a physical standby of it (B) and a
# sink server, each a throw-away container, and what the parts ask them.
# Set before sourcing: bin (directory of cdc, producer, verifier), logs (directory).
# From the environment: PG_VERSION (default 17).
version=${PG_VERSION:-17}
PG_IMAGE=postgres:$version-alpine
TOXIPROXY=ghcr.io/shopify/toxiproxy:2.12.0
A=pg-row-cdc-failover-a
B=pg-row-cdc-failover-b
S=pg-row-cdc-failover-sink
P=pg-row-cdc-failover-proxy
N=pg-row-cdc-failover-net
A_PORT=55541
B_PORT=55542
S_PORT=55543
API_PORT=55544
PROXY_PORT=55545
PW=local_only
PHYS=failover_b
REP=failover_rep
SLOT=row_lab_slot

# use_source PORT: every program reads and writes the source on that port from now on.
use_source() {
  export CDC_SOURCE_URL=postgresql://cdc_replicator:$PW@127.0.0.1:$1/row_lab
  export CDC_SOURCE_ADMIN_URL=postgresql://postgres:$PW@127.0.0.1:$1/row_lab
  export VERIFIER_SOURCE_URL=postgresql://cdc_verifier:$PW@127.0.0.1:$1/row_lab
}
# Never the lab of compose.yaml, which the programs use when a URL is not set.
use_source "$A_PORT"
export CDC_SINK_URL=postgresql://postgres:$PW@127.0.0.1:$S_PORT/row_sink
export VERIFIER_SINK_URL=$CDC_SINK_URL
export VERIFIER_WORK_URL=postgresql://postgres:$PW@127.0.0.1:$S_PORT/row_verify

# sql CONTAINER DATABASE SQL
sql() { docker exec -i "$1" psql -XAtq -v ON_ERROR_STOP=1 -U postgres -d "$2" -c "$3"; }
qa() { sql "$A" row_lab "$1"; }
qb() { sql "$B" row_lab "$1"; }
qs() { sql "$S" row_sink "$1"; }
# repl CONTAINER COMMAND: a replication command, on a replication connection to row_lab;
# given up after 8 s (exit code 124 or 143).
repl() { docker exec -i "$1" timeout 8 psql -XAtq -v ON_ERROR_STOP=1 "dbname=row_lab user=postgres replication=database" -c "$2"; }

pg_wait() { # CONTAINER DATABASE
  for _ in $(seq 1 120); do
    if docker exec "$1" psql -XAtq -U postgres -d "$2" -c "SELECT 1" >/dev/null 2>&1; then
      sleep 1
      docker exec "$1" psql -XAtq -U postgres -d "$2" -c "SELECT 1" >/dev/null 2>&1 && return 0
    fi
    sleep 0.5
  done
  echo "FAIL  the server $1 did not start"
  docker logs "$1" 2>&1 | tail -n 20
  return 1
}

lab_stop() {
  docker rm -f "$A" "$B" "$S" "$P" >/dev/null 2>&1 || :
  docker network rm "$N" >/dev/null 2>&1 || :
}

# at_least N: the servers are of that major version or a later one.
at_least() { [ "$version" -ge "$1" ]; }

# lab_start [settings of the primary...]: a new primary with the physical slot of the standby,
# and a new sink. Nothing of the pipeline is set up.
lab_start() {
  lab_stop
  docker network create "$N" >/dev/null
  docker run -d --name "$A" --network "$N" -p "127.0.0.1:$A_PORT:5432" -e POSTGRES_PASSWORD=$PW \
    -e POSTGRES_DB=row_lab "$PG_IMAGE" postgres -c wal_level=logical -c max_replication_slots=10 \
    -c max_wal_senders=10 "$@" >/dev/null
  docker run -d --name "$S" --network "$N" -p "127.0.0.1:$S_PORT:5432" -e POSTGRES_PASSWORD=$PW \
    -e POSTGRES_DB=row_sink "$PG_IMAGE" postgres >/dev/null
  pg_wait "$A" row_lab
  pg_wait "$S" row_sink
  qs "CREATE DATABASE row_verify"
  # The standby and its base backup connect from the network of the containers.
  docker exec "$A" sh -c 'echo "host replication all all scram-sha-256" >>"$PGDATA/pg_hba.conf"'
  qa "SELECT pg_reload_conf()" >/dev/null
  qa "SELECT pg_create_physical_replication_slot('$PHYS')" >/dev/null
  # The standby's own role, so that the standby can be cut off from the primary.
  qa "CREATE ROLE $REP LOGIN REPLICATION PASSWORD '$PW'"
  use_source "$A_PORT"
}

# standby_start [settings of the standby...]: a base backup of the primary, started as its
# standby with the physical slot; from PostgreSQL 17 it synchronises the failover slots.
standby_start() {
  docker rm -f "$B" >/dev/null 2>&1 || :
  sync=""
  at_least 17 && sync="-c sync_replication_slots=on"
  docker run -d --name "$B" --network "$N" -p "127.0.0.1:$B_PORT:5432" --user postgres \
    -e PGPASSWORD=$PW --entrypoint sh "$PG_IMAGE" -c "
      set -e
      mkdir -m 700 /tmp/pgb
      pg_basebackup -h $A -U $REP -D /tmp/pgb -X stream -c fast >/dev/null
      touch /tmp/pgb/standby.signal
      exec postgres -D /tmp/pgb -c wal_level=logical -c hot_standby=on -c hot_standby_feedback=on \
        -c primary_slot_name=$PHYS -c max_replication_slots=10 -c max_wal_senders=10 $sync \
        -c \"primary_conninfo=host=$A port=5432 user=$REP password=$PW dbname=row_lab application_name=$B\" $*" >/dev/null
  pg_wait "$B" row_lab
  for _ in $(seq 1 60); do
    [ "$(qa "SELECT count(*) FROM pg_stat_replication WHERE application_name='$B' AND state='streaming'")" = 1 ] && return 0
    sleep 0.5
  done
  echo "FAIL  the standby does not stream"
  return 1
}

# standby_slots on|off: whether the primary holds the logical walsenders of failover slots
# back until the standby has the WAL (synchronized_standby_slots, PostgreSQL 17).
standby_slots() {
  case $1 in
  on) qa "ALTER SYSTEM SET synchronized_standby_slots='$PHYS'" ;;
  off) qa "ALTER SYSTEM RESET synchronized_standby_slots" ;;
  esac
  qa "SELECT pg_reload_conf()" >/dev/null
  sleep 1
}

# standby_cut: the standby receives nothing more from the primary, and cannot connect again.
standby_cut() {
  qa "ALTER ROLE $REP NOLOGIN"
  for _ in $(seq 1 20); do
    qa "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE usename = '$REP'" >/dev/null
    sleep 0.5
    [ "$(qa "SELECT count(*) FROM pg_stat_activity WHERE usename = '$REP'")" = 0 ] && return 0
  done
  return 1
}

# promote: the standby becomes a primary; the programs use it from now on.
promote() {
  qb "SELECT pg_promote(true, 60)" >/dev/null
  use_source "$B_PORT"
}

# slot_line CONTAINER: the pipeline's slot as that server has it, in one line.
slot_line() {
  if at_least 17; then
    cols="'confirmed_flush_lsn=' || coalesce(confirmed_flush_lsn::text, '-') || ' restart_lsn=' || coalesce(restart_lsn::text, '-') || ' synced=' || synced || ' failover=' || failover || ' temporary=' || temporary || ' invalidation_reason=' || coalesce(invalidation_reason, '-') || ' active=' || active"
  else
    cols="'confirmed_flush_lsn=' || coalesce(confirmed_flush_lsn::text, '-') || ' restart_lsn=' || coalesce(restart_lsn::text, '-') || ' temporary=' || temporary || ' active=' || active"
  fi
  out=$(sql "$1" row_lab "SELECT $cols FROM pg_replication_slots WHERE slot_name='$SLOT'")
  echo "${out:-absent}"
}
# identity CONTAINER: system identifier, the timeline of the last checkpoint (what `cdc`
# asks), and the timeline WAL is written or replayed on now.
identity() {
  sql "$1" row_lab "SELECT 'system=' || (SELECT system_identifier FROM pg_control_system())
    || ' checkpoint_timeline=' || (SELECT timeline_id FROM pg_control_checkpoint())
    || ' wal_timeline=' || CASE WHEN pg_is_in_recovery()
         THEN (SELECT coalesce(max(received_tli), 0) FROM pg_stat_wal_receiver)::text
         ELSE ('x' || substr(pg_walfile_name(pg_current_wal_lsn()), 1, 8))::bit(32)::int::text END
    || ' in_recovery=' || pg_is_in_recovery()"
}
sink_position() { qs "SELECT end_lsn FROM row_checkpoint"; }

# --- the pipeline and the load ------------------------------------------------------------
pids=""
cdc_start() { # NAME [environment as VAR=value...]: the pipeline in the background, its log in $logs/NAME
  cname=$1
  shift
  env "$@" "$bin/cdc" >"$logs/$cname" 2>&1 &
  cp=$!
  pids="$pids $cp"
}
cdc_kill() { { kill -9 "$cp"; wait "$cp"; } 2>/dev/null || :; }
cdc_stop() { kill -TERM "$cp" 2>/dev/null; wait "$cp" 2>/dev/null; }
alive() { kill -0 "$cp" 2>/dev/null; }
said() { # NAME TEXT SECONDS
  for _ in $(seq 1 "$3"); do
    grep -q "$2" "$logs/$1" && return 0
    sleep 1
  done
  return 1
}
# caught_up CONTAINER SECONDS: the sink's position reached the end of that server's WAL as
# it is now.
caught_up() {
  target=$(sql "$1" row_lab "SELECT pg_current_wal_lsn()")
  for _ in $(seq 1 "$2"); do
    [ "$(qs "SELECT end_lsn >= '$target'::pg_lsn FROM row_checkpoint")" = t ] && return 0
    sleep 1
  done
  return 1
}
# synced_to_sink SECONDS: the standby's copy of the slot has the position the primary's has.
slot_synced() {
  for _ in $(seq 1 "$1"); do
    want=$(qa "SELECT confirmed_flush_lsn FROM pg_replication_slots WHERE slot_name='$SLOT'")
    [ "$(qb "SELECT count(*) FROM pg_replication_slots WHERE slot_name='$SLOT' AND NOT temporary AND confirmed_flush_lsn = '$want'::pg_lsn")" = 1 ] && return 0
    sleep 1
  done
  return 1
}
load() { # RUN [arguments of producer load...]
  run=$1
  shift
  "$bin/producer" load --seed "${LOAD_SEED:-1}" --sessions "${LOAD_SESSIONS:-4}" \
    --transactions "${LOAD_TRANSACTIONS:-150}" --big-rows "${LOAD_BIG_ROWS:-3000}" --ddl-one-in 0 \
    --run "$run" "$@"
}
# state NAME: `verifier state`, its output in $logs/NAME.out; prints its result line.
state() {
  "$bin/verifier" state >"$logs/$1.out" 2>&1
  src=$?
  grep "^state " "$logs/$1.out" | tail -n 1
  return $src
}
lsn_cmp() { # A OP B on the sink server: prints t or f
  qs "SELECT '$1'::pg_lsn $2 '$3'::pg_lsn"
}

# --- Toxiproxy between a pipeline and the source ---------------------------------------------
api() {
  if [ $# = 3 ]; then
    curl -fsS -X "$1" -H 'Content-Type: application/json' -d "$3" "http://127.0.0.1:$API_PORT$2" >/dev/null
  else
    curl -fsS -X "$1" "http://127.0.0.1:$API_PORT$2" >/dev/null
  fi
}
proxy_start() {
  docker rm -f "$P" >/dev/null 2>&1 || :
  docker run -d --name "$P" --network "$N" -p "127.0.0.1:$API_PORT:8474" \
    -p "127.0.0.1:$PROXY_PORT:15432" "$TOXIPROXY" >/dev/null
  for _ in $(seq 1 30); do
    api GET /version 2>/dev/null && break
    sleep 1
  done
  api POST /proxies "{\"name\":\"source\",\"listen\":\"0.0.0.0:15432\",\"upstream\":\"$A:5432\"}"
}
# Data is dropped in both directions and the connections stay open.
proxy_cut() {
  api POST /proxies/source/toxics '{"name":"cut_up","type":"timeout","stream":"upstream","attributes":{"timeout":0}}'
  api POST /proxies/source/toxics '{"name":"cut_down","type":"timeout","stream":"downstream","attributes":{"timeout":0}}'
}
