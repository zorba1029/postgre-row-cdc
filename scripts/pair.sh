# Sourced by the scripts that need a throw-away source and sink. Set before sourcing:
#   C            name of the source container; the sink container is $C-sink
#   SOURCE_PORT  SINK_PORT   host ports
#   bin          directory of the binaries
# Provides q (SQL on the source), qs (SQL on the sink), pair_start, pair_stop, pg_wait, and
# exports the connection settings of every program.
S=$C-sink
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

# pair_start [server settings of the source...]: fresh source and sink, then `cdc setup`.
# SINK_SETTINGS holds server settings of the sink.
pair_start() {
  pair_stop
  docker run -d --rm --name "$C" -p "127.0.0.1:$SOURCE_PORT:5432" -e POSTGRES_PASSWORD=local_only \
    -e POSTGRES_DB=row_lab postgres:17-alpine postgres -c wal_level=logical "$@" >/dev/null
  # shellcheck disable=SC2086
  docker run -d --rm --name "$S" -p "127.0.0.1:$SINK_PORT:5432" -e POSTGRES_PASSWORD=local_only \
    -e POSTGRES_DB=row_sink postgres:17-alpine postgres ${SINK_SETTINGS:-} >/dev/null
  pg_wait "$C" row_lab
  pg_wait "$S" row_sink
  docker exec -i "$S" psql -Xq -v ON_ERROR_STOP=1 -U postgres -d row_sink <sql/sink-instance.sql
  "$bin/cdc" setup
}
