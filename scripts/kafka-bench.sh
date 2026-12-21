#!/bin/sh
# Measures the Kafka path with release binaries (completion condition 14 of
# notes/v0.6-spec.md). Results of the recorded runs: notes/measurement.md.
# Uses its own throw-away containers on ports 55468 (source), 55469 (not used by the
# pipeline; scripts/pair.sh starts it) and 55481-55483 (broker); the lab is not touched.
#   BATCHES="1000"    values of CDC_BATCH_ROWS to measure the backlogs with, each on a fresh
#                     source and sink; latency and idle cost are measured with the first
#   LAT_N=200         single-row transactions for the latency sample
#   LAT_GAP_MS=50     pause between them
#   IDLE_SECS=30      length of the idle window
#   SMALL_TX=100000   backlog of single-row transactions
#   BIG_ROWS=1000000  backlog of one transaction with this many rows
#   ONLY_BACKLOGS=    not empty: no latency sample and no idle window
# CDC_KAFKA_PARTITIONS, CDC_KAFKA_QUEUE_KBYTES and CDC_KAFKA_CLIENT are passed on.
# Every time is this machine's clock: the latency is taken by a consumer of committed
# records that also writes the rows (apps/verifier/examples/kafka_bench.rs), and a backlog
# is stored when a consumer is given the position record that covers it.
set -eu
C=pg-row-cdc-kbench
K=$C-broker
SOURCE_PORT=55468
SINK_PORT=55469
KAFKA_PORT=55481
BATCHES=${BATCHES:-1000}
LAT_N=${LAT_N:-200}
LAT_GAP_MS=${LAT_GAP_MS:-50}
IDLE_SECS=${IDLE_SECS:-30}
SMALL_TX=${SMALL_TX:-100000}
BIG_ROWS=${BIG_ROWS:-1000000}
bin=./target/release
probe=./target/release/examples/kafka_bench
. scripts/pair.sh
. scripts/broker.sh
cp=""
work=$(mktemp -d)

die() {
  echo "FAIL  $*"
  exit 1
}
cleanup() {
  [ -z "$cp" ] || kill -9 "$cp" 2>/dev/null || :
  pkill -9 -f "$probe until $KAFKA_BROKERS" 2>/dev/null || :
  pair_stop
  broker_stop
  rm -rf "$work"
}
trap cleanup EXIT

consumer_start() {
  "$bin/cdc" >"$work/cdc.log" 2>&1 &
  cp=$!
}
consumer_stop() {
  kill -TERM "$cp" 2>/dev/null || :
  wait "$cp" 2>/dev/null || :
  cp=""
}
now() { perl -MTime::HiRes=time -e 'printf "%.3f\n", time'; }
calc() { awk "BEGIN { printf \"$1\", $2 }"; }
# CPU of every process in a container, in clock ticks (10 ms).
ticks() { docker exec "$1" sh -c 'cat /proc/[0-9]*/stat 2>/dev/null' | awk '{s += $14 + $15} END {print s + 0}'; }
client_ms() {
  ps -o time= -p "$cp" | awk -F: '{s = 0; for (i = 1; i <= NF; i++) s = s * 60 + $i; printf "%d", s * 1000}'
}
out() { printf 'RESULT\t%s\t%s\n' "$1" "$2"; }

# fresh PREFIX: a new source, and a sink set up for it.
fresh() {
  PREFIX=$1
  export CDC_SINK_URL=kafka://$KAFKA_BROKERS/$PREFIX
  export VERIFIER_KAFKA_URL=$CDC_SINK_URL
  pair_start -c track_commit_timestamp=on >"$work/setup" 2>&1 || die "databases did not start"
}
# stored SECONDS: the sink's position reaches the end of the source's WAL as it is now.
stored() {
  target=$(q "SELECT pg_current_wal_lsn()")
  "$probe" until "$KAFKA_BROKERS" "$PREFIX.checkpoint" "$target" >"$work/until" 2>"$work/until.err" &
  waiter=$!
  i=0
  while kill -0 "$waiter" 2>/dev/null; do
    [ -z "$cp" ] || kill -0 "$cp" 2>/dev/null || die "the pipeline ended: $(tail -1 "$work/cdc.log")"
    rss=$(ps -o rss= -p "$cp" 2>/dev/null | tr -d ' ' || :)
    [ -n "$rss" ] && [ "$rss" -gt "$max" ] && max=$rss
    i=$((i + 1))
    [ "$i" -lt $(($1 * 5)) ] || die "not stored within $1 s"
    sleep 0.2
  done
}
# drain LABEL ROWS: starts the pipeline on a backlog; rows per second and peak memory.
drain() {
  max=0
  t0=$(now)
  consumer_start
  stored 900
  [ -s "$work/until" ] || die "$1: $(tail -2 "$work/until.err")"
  secs=$(calc %.2f "$(cat "$work/until") - $t0")
  out "$1 seconds" "$secs"
  if [ "$2" = 1 ]; then
    start_secs=$secs
  else
    out "$1 rows/s" "$(calc %d "$2 / $secs")"
    # Without what starting took by itself, measured just before on this source and sink.
    out "$1 rows/s after the start" "$(calc %d "($secs > $start_secs) ? $2 / ($secs - $start_secs) : 0")"
  fi
  out "$1 peak RSS MB" "$((max / 1024))"
  consumer_stop
}

broker_start || die "the broker did not start"
first=yes
for batch in $BATCHES; do
  export CDC_BATCH_ROWS=$batch
  fresh "b$batch"
  out "CDC_BATCH_ROWS" "$batch"
  out "partitions / queue kbytes" "${CDC_KAFKA_PARTITIONS:-1} / ${CDC_KAFKA_QUEUE_KBYTES:-32768}"

  # What starting costs: the pipeline on a backlog of one row.
  q "INSERT INTO orders(customer,total_cents) VALUES ('warm', 0)"
  drain "start and one row:" 1

  if [ -n "$first" ] && [ -z "${ONLY_BACKLOGS:-}" ]; then
    consumer_start
    for _ in $(seq 1 30); do
      [ -n "$(q "SELECT pid FROM pg_stat_replication WHERE application_name='pg-row-cdc'")" ] && break
      sleep 1
    done
    kill -0 "$cp" 2>/dev/null || die "the pipeline did not start"
    # 1. From the source's answer to COMMIT until a consumer of committed records has the event.
    "$probe" latency "$KAFKA_BROKERS" "$PREFIX.public.orders" "$LAT_N" "$LAT_GAP_MS" >"$work/latency" 2>"$work/latency.err" ||
      die "latency: the sample failed: $(tail -2 "$work/latency.err")"
    out "pause between transactions ms" "$LAT_GAP_MS"
    out "latency ms p50 / p95 / max, from the answer to COMMIT" "$(awk -F'\t' '$1 == "ack" { print $2 }' "$work/latency")"
    out "latency ms p50 / p95 / max, from sending the INSERT" "$(awk -F'\t' '$1 == "sent" { print $2 }' "$work/latency")"
    # 2. Cost of doing nothing.
    sleep 3
    s0=$(ticks "$C")
    b0=$(ticks "$K")
    c0=$(client_ms)
    w0=$(q "SELECT pg_current_wal_lsn()")
    sleep "$IDLE_SECS"
    out "idle ${IDLE_SECS}s source CPU ms" "$((($(ticks "$C") - s0) * 10))"
    out "idle ${IDLE_SECS}s broker CPU ms" "$((($(ticks "$K") - b0) * 10))"
    out "idle ${IDLE_SECS}s pipeline CPU ms" "$(($(client_ms) - c0))"
    out "idle ${IDLE_SECS}s source WAL bytes" "$(q "SELECT pg_current_wal_lsn() - '$w0'")"
    consumer_stop
    # The broker by itself, for what the figure above is worth.
    b0=$(ticks "$K")
    sleep "$IDLE_SECS"
    out "idle ${IDLE_SECS}s broker CPU ms without the pipeline" "$((($(ticks "$K") - b0) * 10))"
  fi
  first=""

  # 3. Backlog of small transactions.
  q "DO \$\$ BEGIN FOR i IN 1..$SMALL_TX LOOP
       INSERT INTO orders(customer,total_cents) VALUES ('small', i); COMMIT;
     END LOOP; END \$\$"
  drain "$SMALL_TX single-row transactions:" "$SMALL_TX"

  # 4. Backlog of one large transaction.
  q "INSERT INTO orders(customer,total_cents) SELECT 'big', g FROM generate_series(1,$BIG_ROWS) g"
  drain "one transaction of $BIG_ROWS rows:" "$BIG_ROWS"

  # What was measured is what was stored.
  "$bin/verifier" kafka >"$work/kafka" 2>&1 || die "the verifier reports the sink: $(tail -1 "$work/kafka")"
  "$bin/verifier" state >"$work/state" 2>&1 || die "state differs"
  out "events stored" "$(sed -n 's/^kafka .* events=\([0-9]*\) .*/\1/p' "$work/kafka")"
done
echo DONE
