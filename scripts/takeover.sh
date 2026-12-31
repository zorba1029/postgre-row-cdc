#!/bin/sh
# Condition 8 of notes/v1.0-spec.md: a sink that an earlier version filled is taken over by this
# one, and given back. For the PostgreSQL sink and the Kafka sink:
#   1. the earlier version sets the sink up, takes the snapshot and streams while a load runs;
#   2. it is killed in the middle of the load, and this version goes on;
#   3. tables are asked for again with this version;
#   4. the earlier version goes on once more (going back is possible), then this one.
# Then this version's verifier compares the whole.
#   OLD=target/v09-bin   the binaries of the earlier version (`cdc`)
#   ONLY="postgres kafka"
# Ports 55691 (source), 55692 (sink), 55694-55696 (broker); the lab is not touched. ~3 min.
set -eu
C=pg-row-cdc-takeover
K=$C-broker
KAFKA_PORT=55694
SOURCE_PORT=55691
SINK_PORT=55692
OLD=${OLD:-target/v09-bin}
new=${BIN:-./target/debug}
ONLY=${ONLY:-"postgres kafka"}
bin=$OLD
PAIR_SETUP="setup source --no-slot"
. scripts/pair.sh
. scripts/broker.sh
logs=$(mktemp -d)
pids=""
pass() { echo "PASS  $*"; }
fail() {
  echo "FAIL  $*"
  rm -rf target/takeover-logs
  cp -R "$logs" target/takeover-logs 2>/dev/null && echo "logs kept in target/takeover-logs"
  exit 1
}
cleanup() {
  for p in $pids; do kill -9 "$p" 2>/dev/null || :; done
  pair_stop
  broker_stop
  rm -rf "$logs"
}
trap cleanup EXIT
last() { tail -n 2 "$1" | cut -c1-400; }
run() { # name command...
  name=$1
  shift
  "$@" >"$logs/$name" 2>"$logs/$name.err" || fail "$to: $name: $(last "$logs/$name.err") $(last "$logs/$name")"
}
load="load --seed 7 --sessions 4 --transactions 300 --big-rows 3000"

[ -x "$OLD/cdc" ] || fail "no binaries of the earlier version in $OLD"
[ -n "${BIN:-}" ] || cargo build --locked --workspace --bins
sink_pg=$CDC_SINK_URL
for to in $ONLY; do
  export CDC_SINK_URL=$sink_pg
  if [ "$to" = kafka ]; then
    broker_start || fail "the broker did not start"
    export CDC_SINK_URL=kafka://$KAFKA_BROKERS/old CDC_KAFKA_PARTITIONS=3 VERIFIER_KAFKA_URL=kafka://$KAFKA_BROKERS/old
  fi
  pair_start -c logical_decoding_work_mem=64kB >"$logs/$to.pair" 2>&1 || fail "databases did not start"
  q "INSERT INTO orders(customer, total_cents) SELECT 'before-' || n, n FROM generate_series(1, 2000) n"
  run "$to.setup" "$OLD/cdc" setup sink
  run "$to.start" "$OLD/cdc" --once
  run "$to.reference" "$new/verifier" reference start
  # shellcheck disable=SC2086
  "$new/producer" $load --run 1 --pause-ms 40 --journal "$logs/$to.journal1" >"$logs/$to.load1" 2>&1 &
  lp=$!
  pids="$pids $lp"
  "$OLD/cdc" >"$logs/$to.old" 2>&1 &
  cp=$!
  pids="$pids $cp"
  sleep 5
  kill -0 "$cp" 2>/dev/null || fail "$to: the earlier version ended: $(last "$logs/$to.old")"
  kill -9 "$cp"
  wait "$cp" 2>/dev/null || :
  kill -0 "$lp" 2>/dev/null || fail "$to: the load was over before the earlier version was killed"
  # `cdc setup sink` on a sink in use changes nothing of it: an operator may run it.
  run "$to.setup2" "$new/cdc" setup sink
  "$new/cdc" >"$logs/$to.new" 2>&1 &
  cp=$!
  pids="$pids $cp"
  wait "$lp" || fail "$to: run 1 failed: $(last "$logs/$to.load1")"
  kill -TERM "$cp"
  wait "$cp" || fail "$to: this version did not stop cleanly: $(last "$logs/$to.new")"
  if grep -q restarting "$logs/$to.new"; then fail "$to: this version restarted: $(grep -m1 restarting "$logs/$to.new" | cut -c1-300)"; fi
  # Before the table is read again: afterwards its rows are there twice, as INSERT and READ.
  [ "$to" = postgres ] || run "$to.kafka1" "$new/verifier" kafka
  run "$to.journal" "$new/verifier" journal "$logs/$to.journal1"
  run "$to.ask" "$new/cdc" snapshot public.orders
  run "$to.read" "$new/cdc" --once
  # shellcheck disable=SC2086
  "$new/producer" $load --run 2 --journal "$logs/$to.journal2" >"$logs/$to.load2" 2>&1 || fail "$to: run 2 failed"
  run "$to.back" "$OLD/cdc" --once
  q "INSERT INTO accounts(code, balance) VALUES ('last', 1)"
  run "$to.forth" "$new/cdc" --once
  if [ "$to" = kafka ]; then
    # The copy goes where a PostgreSQL sink would be.
    run "$to.kafka" "$new/verifier" kafka
    pass "kafka: $(grep '^kafka ' "$logs/$to.kafka")"
  fi
  run "$to.state" "$new/verifier" state
  run "$to.snapshot" "$new/verifier" snapshot
  run "$to.events" "$new/verifier" events --wait 0
  run "$to.journal-2" "$new/verifier" journal "$logs/$to.journal2"
  run "$to.schemas" "$new/verifier" schemas "$logs/$to.journal1" "$logs/$to.journal2"
  for one in state snapshot events journal journal-2 schemas; do pass "$to: $(grep "^${one%-2} " "$logs/$to.$one")"; done
  pass "$to: filled by $("$OLD/cdc" --version 2>/dev/null || echo "the earlier version"), which was killed under load; this version went on, read a table again, gave the sink back and took it once more"
done
echo "ALL PASS: $ONLY"
