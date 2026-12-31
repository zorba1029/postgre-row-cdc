# Sourced by the scripts that need a throw-away source and sink. Set before sourcing:
#   C            name of the source container; the sink container is $C-sink
#   SOURCE_PORT  SINK_PORT   host ports
#   bin          directory of the binaries
# From the environment: PG_VERSION (default 17), the major version of both servers, or
# PG_SOURCE_VERSION and PG_SINK_VERSION, that of one.
# Provides q (SQL on the source), qs (SQL on the sink), pair_start, pair_stop, pg_wait, and
# exports the connection settings of every program.
# For a script that puts a proxy between the pipeline and the servers (set as well:
# PROXY_SOURCE_PORT, PROXY_SINK_PORT, API_PORT): proxy_start, proxy_stop, api, toxic, heal, and
# PROXY_SOURCE_URL and PROXY_SINK_URL for the pipeline. Everything else connects directly.
S=$C-sink
PG_IMAGE=postgres:${PG_SOURCE_VERSION:-${PG_VERSION:-17}}-alpine
PG_SINK_IMAGE=postgres:${PG_SINK_VERSION:-${PG_VERSION:-17}}-alpine
# The pipeline and the verifier use the roles `cdc setup source` creates; only setup and the
# producer use the administrator's connection.
export CDC_SOURCE_URL=postgresql://cdc_replicator:local_only@127.0.0.1:$SOURCE_PORT/row_lab
export CDC_SOURCE_ADMIN_URL=postgresql://postgres:local_only@127.0.0.1:$SOURCE_PORT/row_lab
export CDC_SINK_URL=postgresql://postgres:local_only@127.0.0.1:$SINK_PORT/row_sink
export VERIFIER_SOURCE_URL=postgresql://cdc_verifier:local_only@127.0.0.1:$SOURCE_PORT/row_lab
export VERIFIER_SINK_URL=$CDC_SINK_URL
export VERIFIER_WORK_URL=postgresql://postgres:local_only@127.0.0.1:$SINK_PORT/row_verify

# as ROLE SQL: on the source, over TCP with the role's password.
as() { docker exec -i -e PGPASSWORD=local_only "$C" psql -XAtq -v ON_ERROR_STOP=1 -h 127.0.0.1 -U "$1" -d row_lab -c "$2"; }
q() { docker exec -i "$C" psql -XAtq -v ON_ERROR_STOP=1 -U postgres -d row_lab -c "$1"; }
qs() { docker exec -i "$S" psql -XAtq -v ON_ERROR_STOP=1 -U postgres -d row_sink -c "$1"; }

# pg_wait CONTAINER DATABASE: the server answers twice, one second apart (the image restarts
# the server once while it initialises).
pg_wait() {
  for _ in $(seq 1 60); do
    if docker exec "$1" psql -XAtq -U postgres -d "$2" -c "SELECT 1" >/dev/null 2>&1; then
      sleep 1
      docker exec "$1" psql -XAtq -U postgres -d "$2" -c "SELECT 1" >/dev/null 2>&1 && return 0
    fi
    sleep 1
  done
  echo "FAIL  $1 did not start" >&2
  return 1
}

pair_stop() {
  docker stop "$C" "$S" >/dev/null 2>&1 || :
}

# pg_run NAME ARGS...: a container that is removed when it stops. Tried again when it does
# not start: a host port can be in use for a moment (the ports of these scripts are in the
# range a Linux kernel takes local ports of outgoing connections from).
pg_run() {
  pg_name=$1
  shift
  for _ in 1 2 3 4 5; do
    docker run -d --rm --name "$pg_name" "$@" >/dev/null && return 0
    docker rm -f "$pg_name" >/dev/null 2>&1 || :
    sleep 3
  done
  return 1
}

# pair_start [server settings of the source...]: fresh source and sink, then `cdc setup`.
# SINK_SETTINGS holds server settings of the sink; PAIR_SETUP another form of the setup
# (`setup --no-slot`).
pair_start() {
  pair_stop
  pg_run "$C" -p "127.0.0.1:$SOURCE_PORT:5432" -e POSTGRES_PASSWORD=local_only \
    -e POSTGRES_DB=row_lab "$PG_IMAGE" postgres -c wal_level=logical "$@"
  # shellcheck disable=SC2086
  pg_run "$S" -p "127.0.0.1:$SINK_PORT:5432" -e POSTGRES_PASSWORD=local_only \
    -e POSTGRES_DB=row_sink "$PG_SINK_IMAGE" postgres ${SINK_SETTINGS:-}
  pg_wait "$C" row_lab
  pg_wait "$S" row_sink
  docker exec -i "$S" psql -Xq -v ON_ERROR_STOP=1 -U postgres -d row_sink <sql/sink-instance.sql
  # shellcheck disable=SC2086
  "$bin/cdc" ${PAIR_SETUP:-setup}
}

# --- Toxiproxy between the pipeline and the two servers --------------------------------
TOXIPROXY=ghcr.io/shopify/toxiproxy:2.12.0
P=$C-proxy
N=$C-net
PROXY_SOURCE_URL=postgresql://cdc_replicator:local_only@127.0.0.1:${PROXY_SOURCE_PORT:-0}/row_lab
PROXY_SINK_URL=postgresql://postgres:local_only@127.0.0.1:${PROXY_SINK_PORT:-0}/row_sink

# api METHOD PATH [JSON]: Toxiproxy's HTTP API.
api() {
  if [ $# = 3 ]; then
    curl -fsS -X "$1" -H 'Content-Type: application/json' -d "$3" "http://127.0.0.1:$API_PORT$2" >/dev/null
  else
    curl -fsS -X "$1" "http://127.0.0.1:$API_PORT$2" >/dev/null
  fi
}
# toxic SIDE NAME TYPE STREAM ATTRIBUTES: disturbs one direction of one proxy. upstream is
# what the pipeline sends, downstream what the server sends.
toxic() {
  api POST "/proxies/$1/toxics" "{\"name\":\"$2\",\"type\":\"$3\",\"stream\":\"$4\",\"attributes\":$5}"
}
heal() { api DELETE "/proxies/$1/toxics/$2"; }
# Data is dropped and the connection stays open.
SILENT='{"timeout":0}'

# proxy_start: after pair_start. The proxies are named source and sink.
proxy_start() {
  proxy_stop
  docker network create "$N" >/dev/null
  docker network connect "$N" "$C"
  docker network connect "$N" "$S"
  docker run -d --rm --name "$P" --network "$N" -p "127.0.0.1:$API_PORT:8474" \
    -p "127.0.0.1:$PROXY_SOURCE_PORT:15432" -p "127.0.0.1:$PROXY_SINK_PORT:15433" "$TOXIPROXY" >/dev/null
  for _ in $(seq 1 30); do
    api GET /version 2>/dev/null && break
    sleep 1
  done
  api POST /proxies "{\"name\":\"source\",\"listen\":\"0.0.0.0:15432\",\"upstream\":\"$C:5432\"}" &&
    api POST /proxies "{\"name\":\"sink\",\"listen\":\"0.0.0.0:15433\",\"upstream\":\"$S:5432\"}"
}

# proxy_stop: before pair_stop is fine too; the network goes once nothing is attached.
proxy_stop() {
  docker stop "$P" >/dev/null 2>&1 || :
  docker network disconnect "$N" "$C" >/dev/null 2>&1 || :
  docker network disconnect "$N" "$S" >/dev/null 2>&1 || :
  docker network rm "$N" >/dev/null 2>&1 || :
}
