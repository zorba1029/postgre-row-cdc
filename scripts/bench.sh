#!/bin/sh
# Measures the pipeline with release binaries, source and sink in different PostgreSQL
# servers. Results of the recorded runs: notes/measurement.md.
# Uses its own throw-away containers on ports 55434 (source) and 55444 (sink); the lab is not touched.
#   LAT_N=200        single-row transactions for the latency sample
#   LAT_GAP_MS=50    pause between them. When it is shorter than a sink transaction takes,
#                    a transaction waits for the one before it and the latency includes that
#   ONLY_LATENCY=    not empty: stop after the latency sample
#   IDLE_SECS=30     length of the idle window
#   SMALL_TX=20000   backlog of single-row transactions
#   BIG_ROWS=200000  backlog of one transaction with this many rows
#   RTT_MS=0         round trip added between the pipeline and each server, through Toxiproxy
#                    (ports 55464-55466); half of it in each direction
#                    RTT_MS=1 adds nothing (half of 1 is 0) and shows what the proxy alone costs
# Latency and drain time are read from commit timestamps on the two servers, which run on
# the same host and share its clock; the consumer's own output plays no part.
set -eu
C=pg-row-cdc-bench
LAT_N=${LAT_N:-200}
LAT_GAP_MS=${LAT_GAP_MS:-50}
IDLE_SECS=${IDLE_SECS:-30}
SMALL_TX=${SMALL_TX:-20000}
BIG_ROWS=${BIG_ROWS:-200000}
RTT_MS=${RTT_MS:-0}
SOURCE_PORT=55434
SINK_PORT=55444
PROXY_SOURCE_PORT=55464
PROXY_SINK_PORT=55465
API_PORT=55466
SINK_SETTINGS="-c track_commit_timestamp=on"
bin=./target/release
. scripts/pair.sh
cp=""

die() {
  echo "FAIL  $*"
  exit 1
}
cleanup() {
  [ -z "$cp" ] || kill -9 "$cp" 2>/dev/null || :
  [ "$RTT_MS" = 0 ] || proxy_stop
  pair_stop
}
trap cleanup EXIT

consumer_start() {
  if [ "$RTT_MS" = 0 ]; then
    "$bin/cdc" >/dev/null 2>&1 &
  else
    CDC_SOURCE_URL=$PROXY_SOURCE_URL CDC_SINK_URL=$PROXY_SINK_URL "$bin/cdc" >/dev/null 2>&1 &
  fi
  cp=$!
}
consumer_stop() {
  kill -TERM "$cp" 2>/dev/null || :
  wait "$cp" 2>/dev/null || :
  cp=""
}
events() { qs "SELECT count(*) FROM row_events"; }
# CPU of the server processes that serve the consumer, in clock ticks (10 ms).
ticks() { # container database
  pids=$(docker exec -i "$1" psql -XAtq -U postgres -d "$2" -c "SELECT string_agg(pid::text, ' ')
    FROM pg_stat_activity WHERE pid <> pg_backend_pid() AND backend_type IN ('client backend','walsender')")
  # shellcheck disable=SC2086
  docker exec "$1" sh -c "for p in $pids; do cat /proc/\$p/stat; done" | awk '{s += $14 + $15} END {print s + 0}'
}
# CPU of the consumer process, in milliseconds.
client_ms() {
  ps -o time= -p "$cp" | awk -F: '{s = 0; for (i = 1; i <= NF; i++) s = s * 60 + $i; printf "%d", s * 1000}'
}
out() { printf 'RESULT\t%s\t%s\n' "$1" "$2"; }

# Stores a backlog and reports rows per second and the consumer's peak memory.
drain() { # label rows
  n=$(events)
  t0=$(q "SELECT clock_timestamp()")
  consumer_start
  max=0
  i=0
  while [ "$(events)" -lt $((n + $2)) ]; do
    kill -0 "$cp" 2>/dev/null || die "$1: consumer exited"
    rss=$(ps -o rss= -p "$cp" 2>/dev/null | tr -d ' ' || :)
    [ -n "$rss" ] && [ "$rss" -gt "$max" ] && max=$rss
    i=$((i + 1))
    [ $i -lt 3000 ] || die "$1: timed out"
    sleep 0.2
  done
  secs=$(qs "SELECT round(extract(epoch FROM max(pg_xact_commit_timestamp(xmin)) - '$t0')::numeric, 2) FROM row_events")
  out "$1 seconds" "$secs"
  out "$1 rows/s" "$(qs "SELECT round($2 / $secs)")"
  out "$1 peak RSS MB" "$((max / 1024))"
  consumer_stop
}

pair_start -c track_commit_timestamp=on || die "databases did not start"
if [ "$RTT_MS" != 0 ]; then
  proxy_start || die "the proxies did not start"
  for side in source sink; do
    toxic "$side" late-up latency upstream "{\"latency\":$((RTT_MS / 2))}"
    toxic "$side" late-down latency downstream "{\"latency\":$((RTT_MS / 2))}"
  done
fi
out "added round trip ms" "$RTT_MS"
consumer_start
# Streaming before the first row is written; with an added round trip the start takes longer.
for _ in $(seq 1 30); do
  [ -n "$(q "SELECT pid FROM pg_stat_replication WHERE application_name='pg-row-cdc'")" ] && break
  sleep 1
done
kill -0 "$cp" 2>/dev/null || die "consumer did not start"

# 1. Latency from the source commit to the sink commit. The sink's commit times are taken
#    to the source, which knows the commit time of each source transaction.
for _ in $(seq 1 "$LAT_N"); do
  echo "INSERT INTO orders(customer,total_cents) VALUES ('lat',1); SELECT pg_sleep($LAT_GAP_MS / 1000.0);"
done | docker exec -i "$C" psql -Xq -U postgres -d row_lab >/dev/null
out "pause between transactions ms" "$LAT_GAP_MS"
for _ in $(seq 1 30); do
  [ "$(events)" -ge "$LAT_N" ] && break
  sleep 1
done
[ "$(events)" = "$LAT_N" ] || die "latency: expected $LAT_N events, found $(events)"
out "latency ms p50 / p95 / max" "$({
  echo "CREATE TEMP TABLE stored(xid bigint, at timestamptz); COPY stored FROM STDIN;"
  qs "COPY (SELECT xid, pg_xact_commit_timestamp(xmin) FROM row_events) TO STDOUT"
  echo '\.'
  echo "SELECT round(percentile_cont(0.5) WITHIN GROUP (ORDER BY ms)::numeric, 1) || ' / ' ||
           round(percentile_cont(0.95) WITHIN GROUP (ORDER BY ms)::numeric, 1) || ' / ' ||
           round(max(ms)::numeric, 1)
    FROM (SELECT extract(epoch FROM at - pg_xact_commit_timestamp(xid::text::xid)) * 1000 AS ms FROM stored) t;"
} | docker exec -i "$C" psql -XAtq -v ON_ERROR_STOP=1 -U postgres -d row_lab)"
[ -z "${ONLY_LATENCY:-}" ] || {
  consumer_stop
  echo DONE
  exit 0
}

# 2. Cost of doing nothing.
s0=$(($(ticks "$C" row_lab) + $(ticks "$S" row_sink)))
c0=$(client_ms)
w0=$(q "SELECT pg_current_wal_lsn()")
sleep "$IDLE_SECS"
out "idle ${IDLE_SECS}s server CPU ms (source + sink)" "$((($(ticks "$C" row_lab) + $(ticks "$S" row_sink) - s0) * 10))"
out "idle ${IDLE_SECS}s consumer CPU ms" "$(($(client_ms) - c0))"
out "idle ${IDLE_SECS}s source WAL bytes" "$(q "SELECT pg_current_wal_lsn() - '$w0'")"
consumer_stop

# 3. Backlog of small transactions.
q "DO \$\$ BEGIN FOR i IN 1..$SMALL_TX LOOP
     INSERT INTO orders(customer,total_cents) VALUES ('small', i); COMMIT;
   END LOOP; END \$\$"
drain "$SMALL_TX single-row transactions:" "$SMALL_TX"

# 4. Backlog of one large transaction.
q "INSERT INTO orders(customer,total_cents) SELECT 'big', g FROM generate_series(1,$BIG_ROWS) g"
drain "one transaction of $BIG_ROWS rows:" "$BIG_ROWS"

"$bin/verifier" state >/dev/null 2>&1 || die "state differs"
echo DONE
