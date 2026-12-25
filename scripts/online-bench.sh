#!/bin/sh
# What `verifier state --online` costs on a large table (notes/v0.9-spec.md 3.4): how long
# it takes, the verifier's peak memory, and how long its session holds back the source's
# xmin. Release binaries. Results of the recorded runs: notes/measurement.md.
# Uses its own throw-away containers on ports 55591 (source) and 55592 (sink); the lab is
# not touched.
#   ROWS=10000000   rows of the table `orders`, written in transactions of a million
#   WRITE_MS=50     pause between the single-row transactions that are written while the
#                   comparison runs
#   KEEP_LOGS=      not empty: the logs stay in target/online-bench-logs
set -eu
C=pg-row-cdc-online
SOURCE_PORT=55591
SINK_PORT=55592
ROWS=${ROWS:-10000000}
WRITE_MS=${WRITE_MS:-50}
bin=./target/release
. scripts/pair.sh
work=target/online-bench-logs
rm -rf "$work"
mkdir -p "$work"
pipeline=""
writer=""
watcher=""

die() {
  echo "FAIL  $*"
  exit 1
}
cleanup() {
  for p in $writer $watcher $pipeline; do kill "$p" 2>/dev/null || :; done
  pair_stop
  [ -n "${KEEP_LOGS:-}" ] || rm -rf "$work"
}
trap cleanup EXIT
now() { perl -MTime::HiRes=time -e 'printf "%.3f\n", time'; }
out() { printf 'RESULT\t%s\t%s\n' "$1" "$2"; }

cargo build --release --locked --workspace --bins
pair_start >"$work/setup" 2>&1 || die "databases did not start: $(tail -1 "$work/setup")"

millions=$((ROWS / 1000000))
[ "$millions" -ge 1 ] || die "ROWS must be a million or more"
i=0
while [ "$i" -lt "$millions" ]; do
  q "INSERT INTO orders(customer,total_cents) SELECT 'big', g FROM generate_series(1,1000000) g"
  i=$((i + 1))
done
t0=$(now)
"$bin/cdc" --once >"$work/fill.log" 2>&1 || die "the pipeline failed: $(grep -v ' stored ' "$work/fill.log" | tail -1)"
out "storing $ROWS rows seconds" "$(echo "$t0 $(now)" | awk '{printf "%.1f", $2 - $1}')"
out "source table MB / sink events MB" "$(q "SELECT pg_total_relation_size('orders') / 1048576") / $(qs "SELECT pg_total_relation_size('row_events') / 1048576")"

# The pipeline runs and the table is written to while it is compared.
"$bin/cdc" >"$work/cdc.log" 2>&1 &
pipeline=$!
(while :; do
  q "INSERT INTO orders(customer,total_cents) VALUES ('while', 1)" >/dev/null 2>&1 || exit 0
  sleep "$(awk "BEGIN { print $WRITE_MS / 1000 }")"
done) &
writer=$!
# Every 0.2 s: does a session of the verifier hold an xmin, and how old is it.
(while :; do
  q "SELECT extract(epoch FROM clock_timestamp()), count(*), coalesce(max(age(backend_xmin)), 0)
     FROM pg_stat_activity WHERE usename = 'cdc_verifier' AND backend_xmin IS NOT NULL" 2>/dev/null || exit 0
  sleep 0.2
done) >"$work/xmin" &
watcher=$!
sleep 2

t0=$(now)
rc=0
/usr/bin/time -l "$bin/verifier" state --online --wait 900 >"$work/state.out" 2>"$work/state.err" || rc=$?
t1=$(now)
kill "$writer" "$watcher" 2>/dev/null || :
wait "$writer" "$watcher" 2>/dev/null || :
writer=""
watcher=""
[ "$rc" = 0 ] || die "verifier state --online ended with code $rc: $(grep -v '^ ' "$work/state.err" | tail -2)"
cat "$work/state.out"
out "verifier state --online seconds" "$(echo "$t0 $t1" | awk '{printf "%.1f", $2 - $1}')"
out "verifier peak RSS MB" "$(awk '/maximum resident set size/ {printf "%d", $1 / 1048576}' "$work/state.err")"
out "seconds a session of the verifier held an xmin / its greatest age in transactions" \
  "$(awk -F'|' '$2 > 0 { if (!first) first = $1; last = $1; if ($3 > age) age = $3 }
       END { printf "%.1f / %d", last - first, age }' "$work/xmin")"
out "rows written to the source meanwhile" "$(q "SELECT count(*) FROM orders WHERE customer = 'while'")"
out "work database of the verifier MB" "$(docker exec "$S" psql -XAtq -U postgres -d row_verify -c "SELECT pg_database_size('row_verify') / 1048576")"
echo DONE
