#!/bin/sh
# The Kafka sink on a throw-away source and broker (notes/v0.6-spec.md, conditions 3 and 11).
#   contract  the sink contract S1-S6, the sink called as the pipeline calls it
#             (crates/sink-kafka/tests/broker.rs)
#   setup     `cdc setup sink` and the start check
#   events    the pipeline end to end: keys, partitions, TRUNCATE, schema versions
#   crash     the four crash points: nothing is lost and nothing is read twice
#   batch     CDC_BATCH_ROWS decides how many source transactions share a Kafka transaction
#   one       another pipeline opens the sink: this one ends and does not come back
# What the topics hold is read with `cdc inspect`, as a consumer of committed records, and
# with the tools of the broker's distribution. The verifier does not read Kafka yet.
# Uses its own containers on ports 55439 (source), 55449 and 55497-55499 (broker).
#   ONLY="setup one"   run only these
# A failed run leaves its logs in target/kafka-sink-logs.
set -eu
C=pg-row-cdc-ksink
K=$C-broker
SOURCE_PORT=55439
SINK_PORT=55449
KAFKA_PORT=55497
ONLY=${ONLY:-"contract setup events crash batch one"}
bin=./target/debug
. scripts/pair.sh
. scripts/broker.sh
logs=$(mktemp -d)
pids=""
TAB=$(printf '\t')

pass() { echo "PASS  $*"; }
fail() {
  echo "FAIL  $*"
  rm -rf target/kafka-sink-logs
  mkdir -p target && cp -R "$logs" target/kafka-sink-logs
  for f in "$logs"/*; do echo "--- $f"; tail -n 5 "$f" | cut -c1-400; done
  exit 1
}
cleanup() {
  for p in $pids; do kill -9 "$p" 2>/dev/null || :; done
  pair_stop
  broker_stop
  rm -rf "$logs"
}
trap cleanup EXIT
wants() { case " $ONLY " in *" $1 "*) return 0 ;; esac; return 1; }

# sink PREFIX [PARTITIONS]: a sink of its own for one part of the run, set up where the
# slot is now.
sink() {
  PREFIX=$1
  export CDC_SINK_URL=kafka://$KAFKA_BROKERS/$PREFIX CDC_KAFKA_PARTITIONS=${2:-1}
  "$bin/cdc" setup sink >"$logs/$PREFIX.setup" 2>&1 || fail "$PREFIX: setup"
}
# once NAME [ARGS]: one run of the pipeline up to where the source is now; sets rc.
once() {
  name=$1
  shift
  rc=0
  "$bin/cdc" --once "$@" >"$logs/$name" 2>&1 || rc=$?
}
consumer_start() { # name
  "$bin/cdc" >"$logs/$1" 2>&1 &
  cp=$!
  pids="$pids $cp"
}
alive() { kill -0 "$cp" 2>/dev/null; }
restarts() { grep -c restarting "$logs/$1" || :; }
# Every committed record of the sink: topic, partition, offset, key, value.
records() { "$bin/cdc" inspect --last 0 2>>"$logs/inspect"; }
# of TABLE: the committed events of a table.
of() { records | awk -F"$TAB" -v t="$PREFIX.public.$1" '$1 == t'; }
count() { of "$1" | wc -l | tr -d ' '; }
# The position record that is read last: what the sink says about itself.
position() { records | awk -F"$TAB" -v t="$PREFIX.checkpoint" '$1 == t { v = $5 } END { print v }'; }
# field NAME: of a JSON object on stdin, a member that is a string or a number.
field() { sed -n "s/.*\"$1\":\"\{0,1\}\([^\",}]*\).*/\1/p"; }
# `topic partition lsn index` of each event on stdin: where it was read, and its key.
ids() {
  awk -F"$TAB" '{
    s = $5
    sub(/.*"source":\{"commit_time":[^,]*,"index":/, "", s)
    index_ = s
    sub(/,.*/, "", index_)
    sub(/^[0-9]*,"lsn":"/, "", s)
    sub(/".*/, "", s)
    print $1, $2, s, index_
  }'
}
# An event read twice from one partition: the same key `(lsn, index)` twice.
twice() { records | awk -F"$TAB" '$1 ~ /\.public\./' | ids | sort | uniq -d | wc -l | tr -d ' '; }
slot() { q "SELECT confirmed_flush_lsn FROM pg_replication_slots WHERE slot_name='row_lab_slot'"; }

ccontract() {
  KAFKA_TEST_BROKERS=$KAFKA_BROKERS cargo test --locked -p sink-kafka --test broker -- --nocapture \
    >"$logs/contract" 2>&1 || fail "contract: $(grep -E 'panicked|FAILED' "$logs/contract" | head -3)"
  ran=$(grep -c '^RAN ' "$logs/contract" || :)
  skipped=$(grep -c '^SKIPPED ' "$logs/contract" || :)
  [ "$ran" = 10 ] && [ "$skipped" = 0 ] || fail "contract: $ran scenarios ran, $skipped were skipped"
  pass "contract: $ran scenarios on the broker: commit, what is not committed, a position that moved, one writer, a transaction open for too long, schema versions, partitions and TRUNCATE, a sink that was not set up, a record that is too large, two tables for one topic"
}

csetup() {
  sink setup
  grep -q "sink initialised" "$logs/setup.setup" || fail "setup: not initialised"
  for topic in setup.checkpoint setup.schemas; do
    said=$(kafka topics --describe --topic "$topic" 2>/dev/null | head -1)
    case "$said" in
    *"PartitionCount: 1"*"cleanup.policy=compact"*) ;;
    *) fail "setup: $topic is $said" ;;
    esac
  done
  first=$(position)
  [ "$(echo "$first" | field lsn)" = "$(slot)" ] || fail "setup: the sink starts at $first, the slot is at $(slot)"
  [ "$(echo "$first" | field generation)" = 0 ] || fail "setup: $first"
  # Again: an initialised sink is left as it is.
  sink setup
  grep -q "left unchanged" "$logs/setup.setup" || fail "setup: a second setup did not leave the sink"
  [ "$(position)" = "$first" ] || fail "setup: a second setup changed the position record"
  # A sink that was never set up is refused, and nothing is created for it.
  CDC_SINK_URL=kafka://$KAFKA_BROKERS/bare once bare
  [ "$rc" != 0 ] || fail "setup: a sink that was not set up was used"
  grep -q "the sink is not initialised" "$logs/bare" || fail "setup: wrong message for a sink that was not set up"
  [ -z "$(kafka topics --list | grep '^bare\.' || :)" ] || fail "setup: topics were created for a sink that was not set up"
  # An address that names no sink.
  CDC_SINK_URL=kafka://$KAFKA_BROKERS/a.b once badurl
  [ "$rc" != 0 ] && grep -q "the prefix of a Kafka sink" "$logs/badurl" || fail "setup: a prefix with a dot was taken"
  # A broker that does not answer: the start check gives up within its time limit.
  t0=$(date +%s)
  CDC_SINK_URL=kafka://127.0.0.1:1/setup once nobroker
  waited=$(($(date +%s) - t0))
  [ "$rc" != 0 ] || fail "setup: a run without a broker ended with code 0"
  [ "$waited" -le 15 ] || fail "setup: without a broker the start check took $waited s"
  # The first run opens the sink: the record names it from then on.
  once first
  [ "$rc" = 0 ] || fail "setup: the first run failed"
  now=$(position)
  [ "$(echo "$now" | field generation)" = 1 ] && [ -n "$(echo "$now" | field owner)" ] || fail "setup: after a run the record is $now"
  [ "$(echo "$now" | field lsn)" = "$(slot)" ] || fail "setup: position $(echo "$now" | field lsn), slot $(slot)"
  pass "setup: two compacted topics and the first position record at the slot's position $(echo "$first" | field lsn); a second setup changes nothing; a sink that was not set up, a prefix with a dot and a broker that does not answer ($waited s) are refused"
}

cevents() {
  sink events 3
  q "INSERT INTO orders(customer,total_cents) SELECT 'c' || n, n FROM generate_series(1,5) n;
     INSERT INTO accounts(code,balance) VALUES ('a-1',10),('a-2',20);
     INSERT INTO order_items(order_id,line,sku) SELECT n / 3, n % 3, 's' || n FROM generate_series(100,129) n;"
  q "BEGIN;
     UPDATE order_items SET sku = sku || '!' WHERE order_id = 40;
     UPDATE order_items SET line = 9 WHERE order_id = 41 AND line = 0;
     DELETE FROM order_items WHERE order_id = 42;
     UPDATE accounts SET balance = 11 WHERE code = 'a-1';
     UPDATE orders SET status = 'paid' WHERE customer = 'c1';
     COMMIT;"
  once events1
  [ "$rc" = 0 ] || fail "events: the run failed"
  [ "$(count orders)" = 6 ] && [ "$(count accounts)" = 3 ] && [ "$(count order_items)" = 37 ] ||
    fail "events: orders $(count orders), accounts $(count accounts), order_items $(count order_items); expected 6, 3, 37"
  # Nothing names a row of a table with identity FULL: no key, one partition.
  [ "$(of orders | awk -F"$TAB" '$2 != 0 || $4 != "-"' | wc -l | tr -d ' ')" = 0 ] || fail "events: orders has a key or left partition 0"
  # The key is the identity: of a primary key, of the index that was named.
  [ "$(of accounts | awk -F"$TAB" '{ print $4 }' | sort -u | tr '\n' ' ')" = '{"code":"a-1"} {"code":"a-2"} ' ] || fail "events: keys of accounts"
  of order_items | awk -F"$TAB" '{ print $4 "\t" $2 }' | sort -u >"$logs/ours"
  [ "$(wc -l <"$logs/ours" | tr -d ' ')" = 30 ] || fail "events: a key of order_items is in more than one partition"
  [ "$(awk -F"$TAB" '{ print $2 }' "$logs/ours" | sort -u | wc -l | tr -d ' ')" = 3 ] || fail "events: order_items does not use its three partitions"
  # The partition of a key is the one Kafka's own client chooses for the same bytes.
  kafka topics --create --topic scratch.keys --partitions 3 --replication-factor 1 >/dev/null 2>&1
  awk -F"$TAB" '{ print $1 "\tx" }' "$logs/ours" |
    kafka console-producer --topic scratch.keys --reader-property parse.key=true >/dev/null 2>"$logs/java-producer"
  kafka console-consumer --topic scratch.keys --from-beginning --timeout-ms 8000 \
    --formatter-property print.partition=true --formatter-property print.key=true \
    --formatter-property print.value=false 2>"$logs/java-consumer" |
    awk -F"$TAB" '{ sub(/^Partition:/, "", $1); print $2 "\t" $1 }' | sort -u >"$logs/java" || :
  cmp -s "$logs/ours" "$logs/java" || fail "events: partitions differ from those of the Java client: $(diff "$logs/ours" "$logs/java" | head -3)"
  # A key that changes: one event, read where the row was before.
  moved=$(of order_items | grep '"key":{"line":0,"order_id":41}' | grep -c '"after":{"line":9,' || :)
  [ "$moved" = 1 ] || fail "events: the change of a key is not one event under the old key"
  # The second transaction, in the order of the source within each partition.
  second=$(of order_items | ids | awk '{ print $3 }' | sort -u | wc -l | tr -d ' ')
  [ "$second" = 2 ] || fail "events: order_items holds $second transactions, expected 2"
  of order_items | ids | awk '{ split($3, at, "/"); print $2, at[1], at[2], $4 }' >"$logs/order"
  disorder=$(awk '{ lsn = sprintf("%s/%8s", $2, $3); if (seen[$1] && (lsn < last[$1] || (lsn == last[$1] && $4 + 0 < idx[$1]))) n++; seen[$1] = 1; last[$1] = lsn; idx[$1] = $4 + 0 } END { print n + 0 }' "$logs/order")
  [ "$disorder" = 0 ] || fail "events: $disorder events of order_items come before an earlier one of their partition"
  # TRUNCATE: read from every partition, with one key.
  q "TRUNCATE order_items"
  once events2
  copies=$(of order_items | grep '"op":"TRUNCATE"' | awk -F"$TAB" '{ print $2 }' | sort -u | tr '\n' ' ')
  [ "$copies" = "0 1 2 " ] || fail "events: TRUNCATE is in partitions $copies"
  [ "$(of order_items | grep '"op":"TRUNCATE"' | ids | awk '{ print $3, $4 }' | sort -u | wc -l | tr -d ' ')" = 1 ] || fail "events: the copies of TRUNCATE differ"
  # A changed schema is a new version in the schema topic, once; events point to it.
  q "ALTER TABLE accounts ADD COLUMN note text"
  q "INSERT INTO accounts(code,balance,note) VALUES ('a-3',30,'n')"
  once events3
  once events4
  versions=$(records | awk -F"$TAB" -v t="$PREFIX.schemas" '$1 == t' | grep -c '"table":"accounts"' || :)
  [ "$versions" = 2 ] || fail "events: accounts has $versions schema versions, expected 2"
  [ "$(of accounts | grep '"key":{"code":"a-3"}' | grep -c '"schema_version":2' || :)" = 1 ] || fail "events: the event after the DDL does not point to version 2"
  [ "$(records | awk -F"$TAB" -v t="$PREFIX.schemas" '$1 == t' | wc -l | tr -d ' ')" = 4 ] || fail "events: the schema topic does not hold four versions"
  [ "$(twice)" = 0 ] || fail "events: $(twice) events are read twice"
  [ "$(position | field lsn)" = "$(slot)" ] || fail "events: position $(position | field lsn), slot $(slot)"
  pass "events: 46 events of three tables in topics of 3 partitions; no key and partition 0 for identity FULL; 30 keys in the partitions Kafka's Java client chooses; a changed key is one event under the old key; order within each partition; TRUNCATE once in every partition; a changed schema is version 2, once"
}

ccrash() {
  sink crash 3
  expected=0
  n=0
  for point in before-sink mid-sink after-sink after-feedback; do
    n=$((n + 1))
    q "INSERT INTO order_items(order_id,line,sku) SELECT 500 + $n, m, '$point' FROM generate_series(1,6) m;
       INSERT INTO accounts(code,balance) VALUES ('crash-$n', $n);"
    expected=$((expected + 7))
    before=$(($(count order_items) + $(count accounts)))
    once "crash-$point" --crash-at "$point"
    [ "$rc" = 86 ] || fail "crash $point: the pipeline ended with $rc, not at the point"
    at=$(($(count order_items) + $(count accounts) - before))
    case "$point" in
    before-sink | mid-sink) [ "$at" = 0 ] || fail "crash $point: $at events are read before the commit" ;;
    *) [ "$at" = 7 ] || fail "crash $point: $at of 7 events are read after the commit" ;;
    esac
    if [ "$point" = mid-sink ]; then
      # What was sent and never committed is in the log. Only a consumer that asks for
      # everything gets it.
      all=$(kafka console-consumer --topic crash.public.order_items --from-beginning --timeout-ms 8000 \
        --isolation-level read_uncommitted 2>/dev/null | grep -c "$point" || :)
      [ "$all" = 6 ] || fail "crash $point: a consumer of everything reads $all events that were sent, expected 6"
    fi
    once "after-$point"
    [ "$rc" = 0 ] || fail "crash $point: the next run failed"
    total=$(($(count order_items) + $(count accounts)))
    [ "$total" = "$expected" ] || fail "crash $point: $total events are read, expected $expected"
    [ "$(twice)" = 0 ] || fail "crash $point: $(twice) events are read twice"
    [ "$(position | field lsn)" = "$(slot)" ] || fail "crash $point: position $(position | field lsn), slot $(slot)"
  done
  all=$(kafka console-consumer --topic crash.public.order_items --from-beginning --timeout-ms 8000 \
    --isolation-level read_uncommitted 2>/dev/null | grep -c mid-sink || :)
  [ "$all" = 12 ] || fail "crash: a consumer of everything reads the events of the interrupted commit $all times, expected 12"
  pass "crash: the pipeline ended at each of the four points and the next run went on: $expected events are read, none twice; before the commit none of them was read, after it all; the 6 events of the commit that was interrupted are in the log twice for a consumer that does not ask for committed records"
}

cbatch() {
  sink batch 3
  # Kafka transactions that stored events, in the log of one run.
  commits() { grep -c "sink transaction committed.* rows=[1-9]" "$logs/$1" || :; }
  for limit in 1 1000; do
    # Waiting transactions: the pipeline finds more to read whenever it could commit.
    for n in $(seq 1 40); do
      q "INSERT INTO order_items(order_id,line,sku) SELECT 700 + $n, m, 'batch-$limit' FROM generate_series(1,25) m" >/dev/null
    done
    CDC_BATCH_ROWS=$limit RUST_LOG=info,cdc_engine=debug once "batch-$limit"
    [ "$rc" = 0 ] || fail "batch: the run with a limit of $limit failed"
    q "DELETE FROM order_items WHERE order_id > 700" >/dev/null
    once "batch-$limit-clear"
  done
  one=$(commits batch-1)
  default=$(commits batch-1000)
  [ "$one" = 40 ] || fail "batch: with a limit of 1 row, 40 source transactions were $one Kafka transactions"
  [ "$default" -lt 40 ] || fail "batch: with a limit of 1000 rows, 40 source transactions of 25 rows were $default Kafka transactions"
  [ "$(count order_items)" = 4000 ] || fail "batch: $(count order_items) events are read, expected 4000"
  [ "$(twice)" = 0 ] || fail "batch: $(twice) events are read twice"
  CDC_BATCH_ROWS=0 once batch-zero
  [ "$rc" != 0 ] && grep -q "CDC_BATCH_ROWS must be at least 1" "$logs/batch-zero" || fail "batch: a limit of 0 was taken"
  pass "batch: 40 waiting source transactions of 25 rows were $one Kafka transactions with CDC_BATCH_ROWS=1 and $default with the default of 1000; 4000 events are read, none twice; a limit of 0 is refused"
}

# another: what another pipeline that opens the sink leaves behind, made with the broker's
# own tools: a producer with the sink's transactional id, which turns the running one down,
# and its name in the position record. A real pipeline does both in one step, after which
# the position cannot move under it. Here the running pipeline is held still meanwhile, so
# that the record that is copied is the newest one. It goes on when `resume` is called.
another() {
  kill -STOP "$cp"
  sleep 1
  now=$(position)
  taken=$(($(echo "$now" | field generation) + 1))
  printf 'row_lab_slot\t%s\n' "$(echo "$now" | sed "s/\"generation\":[0-9]*/\"generation\":$taken/; s/\"owner\":\"[^\"]*\"/\"owner\":\"another-pipeline\"/")" |
    kafka console-producer --topic "$PREFIX.checkpoint" --reader-property parse.key=true >/dev/null 2>>"$logs/another"
  [ "$(position | field owner)" = another-pipeline ] || fail "one: the record of another pipeline was not written"
  kafka topics --create --if-not-exists --topic scratch.fence --partitions 1 --replication-factor 1 >/dev/null 2>&1
  kafka producer-perf-test --topic scratch.fence --num-records 1 --record-size 16 --throughput -1 \
    --transactional-id "pg-row-cdc.$PREFIX" >>"$logs/another" 2>&1 || fail "one: no producer with the sink's id"
}
resume() { kill -CONT "$cp"; }
# The source writes a record of its own up to 15 s after the last change, and a pipeline
# that sees its WAL move stores its position. Wait until nothing is due.
at_rest() {
  for _ in $(seq 1 8); do
    w=$(q "SELECT pg_current_wal_lsn()")
    sleep 16
    [ "$(q "SELECT pg_current_wal_lsn()")" != "$w" ] || return 0
  done
  fail "one: the source does not come to rest"
}
ended() { # name seconds: the pipeline ended as superseded, without trying again
  for _ in $(seq 1 "$2"); do
    alive || break
    sleep 1
  done
  alive && fail "one: a superseded pipeline kept running ($1)"
  rc=0
  wait "$cp" || rc=$?
  [ "$rc" != 0 ] || fail "one: a superseded pipeline ended with code 0 ($1)"
  grep -q "superseded" "$logs/$1" || fail "one: wrong message for a superseded pipeline ($1)"
  [ "$(restarts "$1")" = "${3:-0}" ] || fail "one: a superseded pipeline started again $(restarts "$1") times ($1)"
  [ "$(position | field generation)" = "$taken" ] || fail "one: the superseded pipeline opened the sink again ($1)"
}

cone() {
  sink one
  q "CREATE TABLE IF NOT EXISTS other(x int)"
  # Another pipeline opens the sink while this one is running: its next commit fails, and
  # the position record tells it why.
  consumer_start busy
  sleep 4
  alive || fail "one: the pipeline did not start"
  q "INSERT INTO accounts(code,balance) VALUES ('one-1',1)"
  sleep 2
  [ "$(count accounts)" = 1 ] || fail "one: the first event was not stored"
  another
  resume
  q "INSERT INTO accounts(code,balance) VALUES ('one-2',2)"
  ended busy 20
  grep -q "sink stopped: superseded" "$logs/busy" || fail "one: the pipeline was not superseded at its commit"
  [ "$(count accounts)" = 1 ] || fail "one: a superseded pipeline committed"
  once takeover
  [ "$rc" = 0 ] || fail "one: the next pipeline did not start"
  [ "$(count accounts)" = 2 ] || fail "one: after the takeover $(count accounts) events are read, expected 2"
  # The same while this one has nothing to store: it uses its sink at the next idle advance,
  # at most 10 s away, and there is one only when the source's WAL has moved.
  consumer_start idle
  sleep 4
  alive || fail "one: the pipeline did not start (idle)"
  another
  resume
  q "INSERT INTO other SELECT generate_series(1,100)"
  ended idle 40
  grep -q "sink stopped: superseded" "$logs/idle" || fail "one: the idle pipeline was not superseded at its commit"
  # The same, and this one starts again for another reason (the source ends the stream)
  # before it has anything to store: it must find out when it reads the sink's state, before
  # it opens a producer of its own, which would turn the new pipeline down in turn.
  once takeover2
  [ "$rc" = 0 ] || fail "one: the next pipeline did not start (2)"
  at_rest
  consumer_start restarted
  sleep 4
  alive || fail "one: the pipeline did not start (restarted)"
  another
  q "SELECT pg_terminate_backend(pid) FROM pg_stat_replication WHERE application_name='pg-row-cdc'" >/dev/null
  resume
  ended restarted 30 1
  grep -q "sink stopped" "$logs/restarted" && fail "one: the restarted pipeline used its sink before it ended"
  once takeover3
  [ "$rc" = 0 ] || fail "one: the next pipeline did not start (3)"
  q "INSERT INTO accounts(code,balance) VALUES ('one-3',3)"
  once last
  [ "$(count accounts)" = 3 ] || fail "one: $(count accounts) events are read at the end, expected 3"
  [ "$(twice)" = 0 ] || fail "one: $(twice) events are read twice"
  pass "one: a pipeline whose sink another pipeline opened ended as superseded at its next commit, at its next idle advance, and at its restart before opening the sink; it did not start again and did not write the position record; the next pipeline went on and no event is read twice"
}

cargo build --locked --workspace --bins
broker_start || fail "the broker did not start"
pair_start || fail "databases did not start"
for part in contract setup events crash batch one; do
  if wants "$part"; then "c$part"; fi
done
echo "ALL PASS: $ONLY"
