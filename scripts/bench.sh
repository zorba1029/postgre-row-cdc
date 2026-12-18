#!/bin/sh
# Measures polling against streaming with release binaries. Results: notes/measurement.md.
# Uses its own throw-away PostgreSQL container on port 55434; the lab database is not touched.
#   MODES="polling streaming"
#   LAT_N=200        single-row transactions for the latency sample, 20 per second
#   IDLE_SECS=30     length of the idle window
#   SMALL_TX=20000   backlog of single-row transactions
#   BIG_ROWS=200000  backlog of one transaction with this many rows
# Latency and drain time are read from commit timestamps on the server, so the host clock
# and the consumer's own output play no part.
set -eu
C=pg-row-cdc-bench
MODES=${MODES:-"polling streaming"}
LAT_N=${LAT_N:-200}
IDLE_SECS=${IDLE_SECS:-30}
SMALL_TX=${SMALL_TX:-20000}
BIG_ROWS=${BIG_ROWS:-200000}
export DATABASE_URL=postgresql://postgres:local_only@127.0.0.1:55434/row_lab
bin=./target/release
cp=""

q() { docker exec -i $C psql -XAtq -v ON_ERROR_STOP=1 -U postgres -d row_lab -c "$1"; }
die() {
  echo "FAIL  $*"
  exit 1
}
cleanup() {
  [ -z "$cp" ] || kill -9 "$cp" 2>/dev/null || :
  docker stop $C >/dev/null 2>&1 || :
}
trap cleanup EXIT

pg_start() {
  docker stop $C >/dev/null 2>&1 || :
  docker run -d --rm --name $C -p 127.0.0.1:55434:5432 -e POSTGRES_PASSWORD=local_only \
    -e POSTGRES_DB=row_lab postgres:17-alpine postgres -c wal_level=logical \
    -c track_commit_timestamp=on >/dev/null
  for _ in $(seq 1 60); do
    if q "SELECT 1" >/dev/null 2>&1; then sleep 1; q "SELECT 1" >/dev/null 2>&1 && break; fi
    sleep 1
  done
  "$bin/consumer" setup
}
consumer_start() { # mode
  "$bin/consumer" --mode "$1" >/dev/null 2>&1 &
  cp=$!
}
consumer_stop() {
  kill -TERM "$cp" 2>/dev/null || :
  wait "$cp" 2>/dev/null || :
  cp=""
}
events() { q "SELECT count(*) FROM row_events"; }
# CPU of the consumer's server processes, in clock ticks (10 ms).
server_ticks() {
  pids=$(q "SELECT string_agg(pid::text, ' ') FROM pg_stat_activity
            WHERE pid <> pg_backend_pid() AND backend_type IN ('client backend','walsender')")
  # shellcheck disable=SC2086
  docker exec $C sh -c "for p in $pids; do cat /proc/\$p/stat; done" | awk '{s += $14 + $15} END {print s + 0}'
}
# CPU of the consumer process, in milliseconds.
client_ms() {
  ps -o time= -p "$cp" | awk -F: '{s = 0; for (i = 1; i <= NF; i++) s = s * 60 + $i; printf "%d", s * 1000}'
}
out() { printf 'RESULT\t%s\t%s\t%s\n' "$1" "$2" "$3"; }

# Stores a backlog and reports rows per second and the consumer's peak memory.
drain() { # mode label rows
  n=$(events)
  t0=$(q "SELECT clock_timestamp()")
  consumer_start "$1"
  max=0
  i=0
  while [ "$(events)" -lt $((n + $3)) ]; do
    kill -0 "$cp" 2>/dev/null || die "$1 $2: consumer exited"
    rss=$(ps -o rss= -p "$cp" 2>/dev/null | tr -d ' ' || :)
    [ -n "$rss" ] && [ "$rss" -gt "$max" ] && max=$rss
    i=$((i + 1))
    [ $i -lt 3000 ] || die "$1 $2: timed out"
    sleep 0.2
  done
  secs=$(q "SELECT round(extract(epoch FROM max(pg_xact_commit_timestamp(xmin)) - '$t0')::numeric, 2) FROM row_events")
  out "$1" "$2 seconds" "$secs"
  out "$1" "$2 rows/s" "$(q "SELECT round($3 / $secs)")"
  out "$1" "$2 peak RSS MB" "$((max / 1024))"
  consumer_stop
}

for mode in $MODES; do
  pg_start
  consumer_start "$mode"
  sleep 2
  kill -0 "$cp" 2>/dev/null || die "$mode: consumer did not start"

  # 1. Latency from the source commit to the sink commit.
  for _ in $(seq 1 "$LAT_N"); do
    echo "INSERT INTO orders(customer,total_cents) VALUES ('lat',1); SELECT pg_sleep(0.05);"
  done | docker exec -i $C psql -Xq -U postgres -d row_lab >/dev/null
  sleep 2
  [ "$(events)" = "$LAT_N" ] || die "$mode latency: expected $LAT_N events, found $(events)"
  out "$mode" "latency ms p50 / p95 / max" "$(q "
    SELECT round(percentile_cont(0.5) WITHIN GROUP (ORDER BY ms)::numeric, 1) || ' / ' ||
           round(percentile_cont(0.95) WITHIN GROUP (ORDER BY ms)::numeric, 1) || ' / ' ||
           round(max(ms)::numeric, 1)
    FROM (SELECT extract(epoch FROM pg_xact_commit_timestamp(xmin)
                 - pg_xact_commit_timestamp(xid::text::xid)) * 1000 AS ms FROM row_events) t")"

  # 2. Cost of doing nothing.
  s0=$(server_ticks)
  c0=$(client_ms)
  sleep "$IDLE_SECS"
  out "$mode" "idle ${IDLE_SECS}s server CPU ms" "$((($(server_ticks) - s0) * 10))"
  out "$mode" "idle ${IDLE_SECS}s consumer CPU ms" "$(($(client_ms) - c0))"
  consumer_stop

  # 3. Backlog of small transactions.
  q "DO \$\$ BEGIN FOR i IN 1..$SMALL_TX LOOP
       INSERT INTO orders(customer,total_cents) VALUES ('small', i); COMMIT;
     END LOOP; END \$\$"
  drain "$mode" "$SMALL_TX single-row transactions:" "$SMALL_TX"

  # 4. Backlog of one large transaction.
  q "INSERT INTO orders(customer,total_cents) SELECT 'big', g FROM generate_series(1,$BIG_ROWS) g"
  drain "$mode" "one transaction of $BIG_ROWS rows:" "$BIG_ROWS"

  [ -z "$(docker exec -i $C psql -XAtq -U postgres -d row_lab <sql/state-check.sql)" ] || die "$mode: state differs"
done
echo DONE
