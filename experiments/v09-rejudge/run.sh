#!/bin/sh
# The numbers behind two of the three things Phase 9 judges again (notes/v0.9-spec.md 3.9):
#
#   big       a transaction of N rows written while the pipeline streams: how long the source
#             took to write it, how long after its COMMIT the pipeline was sent its first row
#             and had stored its last one, and what the source's decoding put on disk for it
#             (streaming of transactions in progress would move the sending before the COMMIT)
#   snapshot  the first start on a table of SNAP_ROWS rows while single-row transactions are
#             written at a fixed rate: how long the snapshot takes, how much WAL the slot
#             holds when it is done, and how long the stream takes to catch up afterwards
#             (the stream only begins when the snapshot is done)
#
# The third (a source transaction that outlasts Kafka's transaction timeout) is arithmetic on
# the throughput notes/measurement.md has; nothing is run for it.
#
#   sh experiments/v09-rejudge/run.sh
#   ONLY=big BIG="1000000" sh experiments/v09-rejudge/run.sh
#
# BIG ("1000000 5000000"): the sizes of the transactions. SNAP_ROWS (10000000). WRITE_TPS
# ("500 2000"): the rates of the writes during the snapshot, one run each. KEEP_LOGS=1 keeps
# target/rejudge-logs. Release binaries, a PostgreSQL sink, default settings. Its own
# throw-away containers on ports 55651 (source) and 55652 (sink); the pipeline's pages on
# 55653. Run it from the repository's root, on a machine that does nothing else. Not in CI.
set -eu
C=pg-row-cdc-rejudge
SOURCE_PORT=55651
SINK_PORT=55652
ADMIN=127.0.0.1:55653
BIG=${BIG:-1000000 5000000}
SNAP_ROWS=${SNAP_ROWS:-10000000}
WRITE_TPS=${WRITE_TPS:-500 2000}
ONLY=${ONLY:-big snapshot}
bin=./target/release
. scripts/pair.sh
work=target/rejudge-logs
rm -rf "$work"
mkdir -p "$work"
pipeline=""
sampler=""
writer=""

die() {
  echo "FAIL  $*"
  exit 1
}
stop_all() {
  for p in $sampler $writer $pipeline; do kill "$p" 2>/dev/null || :; done
  # shellcheck disable=SC2086
  [ -z "$sampler$writer$pipeline" ] || wait $sampler $writer $pipeline 2>/dev/null || :
  sampler=""
  writer=""
  pipeline=""
}
cleanup() {
  stop_all
  pair_stop
  [ -n "${KEEP_LOGS:-}" ] || rm -rf "$work"
}
trap cleanup EXIT
trap 'exit 1' INT TERM
now() { perl -MTime::HiRes=time -e 'printf "%.3f\n", time'; }
calc() { awk "BEGIN { printf \"$1\", $2 }"; }
chosen() {
  case " $ONLY " in *" $1 "*) return 0 ;; esac
  return 1
}
# sample FILE: every 0.1 s a line "time received committed rss_kb" of the pipeline.
sample() {
  while kill -0 "$pipeline" 2>/dev/null; do
    page=$(curl -fsS -m 2 "http://$ADMIN/metrics" 2>/dev/null || :)
    echo "$(now) $(echo "$page" | awk '$1 == "cdc_rows_received_total" { r = $2 } $1 == "cdc_rows_committed_total" { c = $2 } END { printf "%d %d", r, c }') $(ps -o rss= -p "$pipeline" 2>/dev/null | tr -d ' ')"
    sleep 0.1
  done >"$1"
}
# streaming: waits until the pipeline delivers changes.
streaming() {
  for _ in $(seq 1 "$1"); do
    [ "$(curl -s -m 2 -o /dev/null -w '%{http_code}' "http://$ADMIN/health" 2>/dev/null || :)" = 200 ] &&
      curl -fsS -m 2 "http://$ADMIN/status" 2>/dev/null | grep -q '"phase":"streaming"' && return 0
    kill -0 "$pipeline" 2>/dev/null || return 1
    sleep 0.5
  done
  return 1
}

cargo build --release --locked --bin cdc >"$work/build.log" 2>&1 || die "the build failed: $(tail -n 3 "$work/build.log")"
echo "RESULT conditions postgres=$(docker run --rm "$PG_IMAGE" postgres --version | awk '{print $3}') sink=postgresql" \
  "commit=$(git rev-parse --short HEAD)$(git diff --quiet HEAD -- crates apps Cargo.toml Cargo.lock || echo +changes)" \
  "host=\"$(uname -sm), $(getconf _NPROCESSORS_ONLN) CPUs\" settings=default"

# --- big: a large transaction while the pipeline streams -----------------------------------
big() {
  rows=$1
  pair_start >"$work/big-$rows.setup" 2>&1 || die "big $rows: the databases did not start"
  work_mem=$(q "SHOW logical_decoding_work_mem")
  CDC_ADMIN_LISTEN=$ADMIN "$bin/cdc" >"$work/big-$rows.cdc.log" 2>&1 &
  pipeline=$!
  streaming 120 || die "big $rows: the pipeline did not begin to stream: $(tail -n 1 "$work/big-$rows.cdc.log")"
  sample "$work/big-$rows.samples" &
  sampler=$!
  sleep 1
  t0=$(now)
  q "INSERT INTO orders(customer,total_cents) SELECT 'big', g FROM generate_series(1,$rows) g"
  t1=$(now)
  for _ in $(seq 1 36000); do
    [ "$(tail -n 1 "$work/big-$rows.samples" | awk '{print $3 + 0}')" -ge "$rows" ] && break
    kill -0 "$pipeline" 2>/dev/null || die "big $rows: the pipeline ended: $(tail -n 1 "$work/big-$rows.cdc.log")"
    sleep 0.1
  done
  sleep 2
  spill=$(q "SELECT spill_txns || ' ' || spill_count || ' ' || spill_bytes FROM pg_stat_replication_slots WHERE slot_name = 'row_lab_slot'")
  # shellcheck disable=SC2086
  set -- ${spill:-0 0 0}
  echo "RESULT big rows=$rows write_seconds=$(calc %.2f "$t1 - $t0")" \
    "$(awk -v commit="$t1" -v rows="$rows" '
        $2 > 0 && !first { first = $1 }
        $3 >= rows && !done { done = $1 }
        $4 > rss { rss = $4 }
        END { printf "first_row_after_commit_s=%.2f stored_after_commit_s=%.2f pipeline_peak_rss_mb=%d", first - commit, done - commit, rss / 1024 }' "$work/big-$rows.samples")" \
    "source_spill_txns=$1 source_spill_count=$2 source_spill_mb=$(($3 / 1048576)) logical_decoding_work_mem=$work_mem" \
    "table_mb=$(q "SELECT pg_table_size('orders') / 1048576")"
  stop_all
  pair_stop
}

# --- snapshot: the stream waits for the snapshot ------------------------------------------
snapshot() {
  tps=$1
  PAIR_SETUP="setup --no-slot" pair_start >"$work/snap-$tps.setup" 2>&1 || die "snapshot $tps: the databases did not start"
  i=0
  while [ "$i" -lt $((SNAP_ROWS / 1000000)) ]; do
    q "INSERT INTO orders(customer,total_cents) SELECT 'big', g FROM generate_series(1,1000000) g"
    i=$((i + 1))
  done
  q "VACUUM ANALYZE orders"
  echo "INSERT INTO orders(customer,total_cents) VALUES ('while', 1);" | docker exec -i "$C" sh -c 'cat >/tmp/write.sql'
  docker exec "$C" pgbench -n -U postgres -f /tmp/write.sql -c 4 -R "$tps" -T 36000 row_lab >"$work/snap-$tps.pgbench" 2>&1 &
  writer=$!
  sleep 3
  before=$(q "SELECT count(*) FROM orders WHERE customer = 'while'")
  t0=$(now)
  CDC_ADMIN_LISTEN=$ADMIN "$bin/cdc" >"$work/snap-$tps.cdc.log" 2>&1 &
  pipeline=$!
  # Every half second: time, the phase, and the WAL the slot holds.
  (while kill -0 "$pipeline" 2>/dev/null; do
    phase=$(curl -fsS -m 2 "http://$ADMIN/status" 2>/dev/null | sed -n 's/.*"phase":"\([a-z]*\)".*/\1/p')
    held=$(q "SELECT coalesce((SELECT pg_current_wal_lsn() - confirmed_flush_lsn FROM pg_replication_slots WHERE slot_name = 'row_lab_slot'), -1)" 2>/dev/null || :)
    echo "$(now) ${phase:-none} ${held:--1}"
    sleep 0.5
  done >"$work/snap-$tps.samples") &
  sampler=$!
  for _ in $(seq 1 72000); do
    grep -q "snapshot done" "$work/snap-$tps.cdc.log" && break
    kill -0 "$pipeline" 2>/dev/null || die "snapshot $tps: the pipeline ended: $(tail -n 1 "$work/snap-$tps.cdc.log")"
    sleep 0.1
  done
  t1=$(now)
  written=$(($(q "SELECT count(*) FROM orders WHERE customer = 'while'") - before))
  # Caught up: the slot holds less than what a second of the writes makes, three samples in a row.
  for _ in $(seq 1 7200); do
    [ "$(tail -n 3 "$work/snap-$tps.samples" | awk -v t="$t1" '$1 > t && $3 >= 0 && $3 < 1048576 { n++ } END { print n + 0 }')" = 3 ] && break
    kill -0 "$pipeline" 2>/dev/null || die "snapshot $tps: the pipeline ended: $(tail -n 1 "$work/snap-$tps.cdc.log")"
    sleep 0.5
  done
  echo "RESULT snapshot rows=$SNAP_ROWS write_tps=$tps snapshot_seconds=$(calc %.1f "$t1 - $t0")" \
    "written_meanwhile=$written" \
    "$(awk -v done="$t1" '
        $3 > most && $1 <= done + 1 { most = $3 }
        $1 > done && $3 >= 0 && $3 < 1048576 { if (!since) since = $1; n++ } $1 > done && $3 >= 1048576 { since = 0; n = 0 }
        n >= 3 && !caught { caught = since }
        END { printf "slot_wal_at_end_mb=%.1f caught_up_after_s=%.1f", most / 1048576, caught - done }' "$work/snap-$tps.samples")" \
    "table_mb=$(q "SELECT pg_table_size('orders') / 1048576")"
  stop_all
  pair_stop
}

if chosen big; then
  for n in $BIG; do big "$n"; done
fi
if chosen snapshot; then
  for r in $WRITE_TPS; do snapshot "$r"; done
fi
echo DONE
