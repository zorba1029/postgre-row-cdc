#!/bin/sh
# The Kafka sink on a throw-away source and broker (notes/v0.6-spec.md, conditions 3 to 6,
# 9 to 11 and 13).
#   contract  the sink contract S1-S6, the sink called as the pipeline calls it
#             (crates/sink-kafka/tests/broker.rs)
#   new       topics created inside the transaction that writes to them, while the broker is
#             slow: no event is lost (crates/sink-kafka/tests/new_topics.rs)
#   setup     `cdc setup sink` and the start check
#   events    the pipeline end to end: keys, partitions, TRUNCATE, schema versions
#   crash     the four crash points: nothing is lost and nothing is read twice
#   batch     CDC_BATCH_ROWS decides how many source transactions share a Kafka transaction
#   one       another pipeline opens the sink: this one ends and does not come back
#   multi     typed values, a transaction over every kind of identity, TRUNCATE: the verifier
#             reads Kafka and compares with the source
#   load      the seeded workload with DDL, on topics of 1 and of 3 partitions: the four
#             comparisons of the verifier and what only Kafka can get wrong
#   damage    a Kafka sink damaged on purpose: the verifier must report each damage
# The first parts read the topics with `cdc inspect`, as a consumer of committed records,
# and with the tools of the broker's distribution. The last three use `verifier kafka`,
# which stores a copy of the sink in the database of the throw-away sink server.
#   LOAD_SEED=1  LOAD_SESSIONS=6  LOAD_TRANSACTIONS=300  LOAD_BIG_ROWS=20000   the workload
#   NEW_TOPICS=20  NEW_CPUS=0.25   `new`: how many topics, and the broker's share of a CPU
# Uses its own containers on ports 55439 (source), 55449 and 55497-55499 (broker).
#   ONLY="setup one"   run only these
# A failed run leaves its logs in target/kafka-sink-logs.
set -eu
C=pg-row-cdc-ksink
K=$C-broker
SOURCE_PORT=55439
SINK_PORT=55449
KAFKA_PORT=55497
ONLY=${ONLY:-"contract new setup events crash batch one multi load damage"}
NEW_TOPICS=${NEW_TOPICS:-20}
NEW_CPUS=${NEW_CPUS:-0.25}
LOAD_SEED=${LOAD_SEED:-1}
LOAD_SESSIONS=${LOAD_SESSIONS:-6}
LOAD_TRANSACTIONS=${LOAD_TRANSACTIONS:-300}
LOAD_BIG_ROWS=${LOAD_BIG_ROWS:-20000}
bin=./target/debug
. scripts/pair.sh
. scripts/broker.sh
logs=$(mktemp -d)
pids=""
TAB=$(printf '\t')

pass() { echo "PASS  $*"; }
fail() {
  echo "FAIL  $*"
  # What the broker holds of the topics whose events are missing or differ: a consumer is
  # not given the sequence numbers of the batches nor the markers of the transactions.
  # shellcheck disable=SC2046
  broker_evidence "$logs" $({
    for f in "$logs"/*.events; do
      [ -e "$f" ] || continue
      prefix=$(basename "$f" .events)
      sed -n -E "s/^(missing|different|extra|misordered) .* reference=([a-z_0-9]+\.[a-z_0-9]+) .*/$prefix.\2/p" "$f"
    done
    sed -n 's/^MISSING \([^ ]*\) .*/\1/p' "$logs/new" 2>/dev/null
  } | sort -u | head -n 20)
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
  export VERIFIER_KAFKA_URL=$CDC_SINK_URL
  "$bin/cdc" setup sink >"$logs/$PREFIX.setup" 2>&1 || fail "$PREFIX: setup"
}
# fresh PREFIX PARTITIONS [server settings of the source...]: a new source, and a sink that
# is set up for it from its beginning, so that the events give the tables.
fresh() {
  PREFIX=$1
  export CDC_SINK_URL=kafka://$KAFKA_BROKERS/$PREFIX CDC_KAFKA_PARTITIONS=$2
  export VERIFIER_KAFKA_URL=$CDC_SINK_URL
  shift 2
  pair_start "$@" >"$logs/$PREFIX.setup" 2>&1 || fail "$PREFIX: databases did not start"
}
# The sink's position, from the newest records of its topic.
position_now() {
  "$bin/cdc" inspect --last 2 2>>"$logs/inspect" |
    awk -F"$TAB" -v t="$PREFIX.checkpoint" '$1 == t { v = $5 } END { print v }' | field lsn
}
# caught_up SECONDS: the sink's position reaches the end of the WAL as it is now.
caught_up() {
  target=$(q "SELECT pg_current_wal_lsn()")
  for _ in $(seq 1 "$1"); do
    at=$(position_now)
    [ "$(q "SELECT '${at:-0/0}'::pg_lsn >= '$target'::pg_lsn")" = t ] && return 0
    alive || return 1
    sleep 1
  done
  return 1
}
# settle NAME SECONDS: the running pipeline catches up and stops, so that no transaction
# of it is open when the sink is read.
settle() {
  caught_up "$2" || fail "$1: the pipeline did not catch up"
  [ "$(restarts "$1")" = 0 ] || fail "$1: the pipeline restarted"
  kill -TERM "$cp"
  wait "$cp" || fail "$1: the pipeline did not stop cleanly"
}
# copy NAME: the verifier reads the sink, checks what only Kafka can get wrong, and stores
# the copy the other comparisons read. Sets rc; the result line is in $logs/NAME.
copy() {
  rc=0
  "$bin/verifier" kafka >"$logs/$1" 2>"$logs/$1.err" || rc=$?
}
kafka_line() { grep '^kafka ' "$logs/$1"; }
# The comparisons with the source, on the copy. `events` compares up to where the sink is.
compare() { # name what [arguments]
  name=$1
  shift
  "$bin/verifier" "$@" >"$logs/$name" 2>"$logs/$name.err"
}
rebuilt() { sed -n 's/^state .* rebuilt_rows=\([0-9]*\) .*/\1/p' "$logs/$1"; }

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
      # The transaction of the pipeline that died is still open: the verifier does not
      # take what it can read for all there is.
      copy crash-open
      [ "$rc" = 2 ] && grep -q "a transaction is open" "$logs/crash-open.err" ||
        fail "crash $point: the verifier read a sink with an open transaction (exit code $rc)"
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
  copy crash-end
  [ "$rc" = 0 ] || fail "crash: the verifier reports $(kafka_line crash-end)"
  # Not committed: the 7 records of the commit that was interrupted (6 and 1 of two tables).
  case "$(kafka_line crash-end)" in
  *" events=$expected "*" uncommitted=7 "*) ;;
  *) fail "crash: $(kafka_line crash-end)" ;;
  esac
  pass "crash: the pipeline ended at each of the four points and the next run went on: $expected events are read, none twice; before the commit none of them was read, after it all; the 6 events of the commit that was interrupted are in the log twice for a consumer that does not ask for committed records; the verifier refuses to read while that transaction is open"
  pass "crash: $(kafka_line crash-end)"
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
  stopped_at=$(date +%s)
  step() { echo "$(($(date +%s) - stopped_at)) s after the stop: $1" >>"$logs/another"; }
  sleep 1
  now=$(position)
  step "position read"
  taken=$(($(echo "$now" | field generation) + 1))
  printf 'row_lab_slot\t%s\n' "$(echo "$now" | sed "s/\"generation\":[0-9]*/\"generation\":$taken/; s/\"owner\":\"[^\"]*\"/\"owner\":\"another-pipeline\"/")" |
    kafka console-producer --topic "$PREFIX.checkpoint" --reader-property parse.key=true >/dev/null 2>>"$logs/another"
  step "record written"
  [ "$(position | field owner)" = another-pipeline ] || fail "one: the record of another pipeline was not written"
  step "position read again"
  kafka topics --create --if-not-exists --topic scratch.fence --partitions 1 --replication-factor 1 >/dev/null 2>&1
  step "topic for the other producer"
  kafka producer-perf-test --topic scratch.fence --num-records 1 --record-size 16 --throughput -1 \
    --transactional-id "pg-row-cdc.$PREFIX" >>"$logs/another" 2>&1 || fail "one: no producer with the sink's id"
  step "producer with the sink's id"
}
# A pipeline that was stopped for longer than the source may be silent (60 s) takes the
# source for dead when it goes on, and starts again: that is not what is checked here.
resume() {
  stopped=$(($(date +%s) - stopped_at))
  kill -CONT "$cp"
  [ "$stopped" -lt 45 ] || fail "one: the pipeline was stopped for $stopped s while another one took the sink; the check needs less than 45 s"
}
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

# tx_shape XID: the events of a transaction in their order, as "table op" (on the copy).
tx_shape() {
  qs "SELECT string_agg(s.table_name || ' ' || (e.event->>'op'), ', ' ORDER BY e.event_index)
      FROM row_events e JOIN row_schemas s ON s.relation_oid = e.relation_oid AND s.version = e.schema_version
      WHERE e.xid = $1"
}
# nth XID N FIELD: a field of the N-th event of a transaction (from 0), as JSON text.
nth() { qs "SELECT coalesce((event->'$3')::text, 'absent') FROM row_events WHERE xid = $1 ORDER BY event_index OFFSET $2 LIMIT 1"; }

cmulti() { # condition 10: what `multi` of scripts/verify.sh checks, read from Kafka
  fresh multi 3
  q "CREATE TABLE other(x int)" # not published
  "$bin/verifier" reference start >"$logs/reference" 2>&1 || fail "multi: the reference slot was not created"
  consumer_start multi
  sleep 3
  alive || fail "multi: the pipeline did not start"
  # The ends of each type's range, and what another representation would lose.
  q "INSERT INTO type_lab VALUES
   (1, 'm', true, -32768, -2147483648, -9223372036854775808, 0.1, '-0', 1.50, 1234567890.12, '', 'abc', 'ab',
    '00000000-0000-0000-0000-000000000000', '2026-12-19', '23:59:59.999999', '2026-12-19 15:00:00.123456',
    '2026-12-19 15:00:00+09', '1 year 2 mons 3 days 04:05:06.789', '\\x00ff', '{\"a\": 1,  \"a\": 2}', 'null',
    '{1,NULL,3}', 'ok', 5, '10.0.0.1'),
   (2, 'm', false, 32767, 2147483647, 9223372036854775807, 'NaN', 1e308, 'NaN', -0.01, 'null', '', '   ',
    'ffffffff-ffff-ffff-ffff-ffffffffffff', 'infinity', '24:00:00', 'infinity', '-infinity', '-1 day', '\\x',
    'null', '{\"k\": null}', '{}', 'sad', 9223372036854775807, '::1'),
   (3, NULL, NULL, NULL, NULL, NULL, '-Infinity', 5e-324, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL,
    NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL),
   (4, 'm', true, 0, 0, 0, 16777216, 1.7976931348623157e308, 1e-20, 0, E'tab\\there\\nline \\\\ back', '0123456789',
    'xyz', NULL, '0044-03-15 BC', '00:00:00', '0001-01-01 00:00:00 BC', '1970-01-01 00:00:00+00', '178000000 years',
    '\\xdeadbeef', '\"text\"', '\"null\"', '{{1,2},{3,4}}', 'happy', 0, '192.168.0.0/16');
   UPDATE type_lab SET f8 = 0.30000000000000004, f4 = '-0', jb = '[]', i8 = 1 WHERE id = 2"
  # One transaction over tables that identify their rows in three ways.
  q "BEGIN;
   INSERT INTO orders(id,customer,total_cents) VALUES (9001,'multi',1);
   INSERT INTO order_items SELECT 1, 1, 'm', 'sku-a', string_agg(md5(random()::text), '') FROM generate_series(1,200);
   INSERT INTO order_items VALUES (1, 2, 'm', 'sku-b', NULL);
   INSERT INTO accounts VALUES ('a1','m',10), ('a2','m',20);
   COMMIT"
  q "BEGIN;
   UPDATE orders SET status='paid' WHERE id=9001;
   UPDATE order_items SET sku='sku-c' WHERE order_id=1 AND line=1;
   UPDATE order_items SET line=3 WHERE order_id=1 AND line=1;
   UPDATE accounts SET code='a3' WHERE code='a1';
   UPDATE accounts SET balance=21 WHERE code='a2';
   INSERT INTO other VALUES (1);
   DELETE FROM order_items WHERE order_id=1 AND line=2;
   DELETE FROM accounts WHERE code='a2';
   COMMIT"
  settle multi 40
  copy multi1.kafka
  [ "$rc" = 0 ] || fail "multi: the verifier reports $(kafka_line multi1.kafka)"
  xid=$(qs "SELECT xid FROM row_events WHERE event->>'op' = 'DELETE' ORDER BY commit_lsn DESC LIMIT 1")
  shape=$(tx_shape "$xid")
  [ "$shape" = "orders UPDATE, order_items UPDATE, order_items UPDATE, accounts UPDATE, accounts UPDATE, order_items DELETE, accounts DELETE" ] ||
    fail "multi: the events of the transaction are: $shape"
  [ "$(nth "$xid" 0 key) $(qs "SELECT event#>>'{before,status}' FROM row_events WHERE xid = $xid AND event_index = 0")" = "null created" ] ||
    fail "multi: orders: key $(nth "$xid" 0 key)"
  [ "$(nth "$xid" 1 key) $(nth "$xid" 1 before) $(nth "$xid" 1 unchanged)" = '{"line": 1, "order_id": 1} null ["memo"]' ] ||
    fail "multi: unchanged key: $(nth "$xid" 1 key) $(nth "$xid" 1 before) $(nth "$xid" 1 unchanged)"
  [ "$(nth "$xid" 2 key) $(qs "SELECT event#>>'{after,line}' FROM row_events WHERE xid = $xid AND event_index = 2") $(nth "$xid" 2 unchanged)" = '{"line": 1, "order_id": 1} 3 ["memo"]' ] ||
    fail "multi: changed key: $(nth "$xid" 2 key)"
  [ "$(nth "$xid" 3 key) $(qs "SELECT event#>>'{after,code}' FROM row_events WHERE xid = $xid AND event_index = 3")" = '{"code": "a1"} a3' ] ||
    fail "multi: changed key of the index: $(nth "$xid" 3 key)"
  [ "$(nth "$xid" 5 key) $(nth "$xid" 5 before) $(nth "$xid" 5 after)" = '{"line": 2, "order_id": 1} null null' ] ||
    fail "multi: delete: $(nth "$xid" 5 key) $(nth "$xid" 5 before)"
  types=$(qs "SELECT concat_ws(' ', jsonb_typeof(event#>'{after,i8}'), event#>>'{after,i8}', jsonb_typeof(event#>'{after,f8}'),
      event#>'{after,f8}', jsonb_typeof(event#>'{after,jb}'), event#>'{after,jb}', jsonb_typeof(event#>'{after,amount}'),
      jsonb_typeof(event#>'{after,b}'), jsonb_typeof(event#>'{after,n}'), event#>'{after,m}')
    FROM row_events WHERE event#>>'{after,id}' = '1' AND event->>'op' = 'INSERT'
      AND relation_oid = (SELECT relation_oid FROM row_schemas WHERE table_name = 'type_lab')")
  [ "$types" = 'number -9223372036854775808 string "-0" string "null" number boolean string "ok"' ] || fail "multi: types: $types"
  compare multi1.state state || fail "multi: state differs before TRUNCATE"
  [ "$(rebuilt multi1.state)" = 7 ] || fail "multi: rows: $(cat "$logs/multi1.state")"
  # One TRUNCATE of three tables, one of which is not published.
  consumer_start multi2
  sleep 3
  alive || fail "multi: the pipeline did not start again"
  q "TRUNCATE order_items, other, accounts RESTART IDENTITY CASCADE; INSERT INTO accounts VALUES ('after','m',1)"
  q "TRUNCATE type_lab"
  settle multi2 40
  copy multi2.kafka
  [ "$rc" = 0 ] || fail "multi: after TRUNCATE the verifier reports $(kafka_line multi2.kafka)"
  truncated=$(qs "SELECT string_agg(s.table_name || ' ' || e.event_index || ' ' || (e.event->>'cascade') || ' ' || (e.event->>'restart_identity'), ', ' ORDER BY e.commit_lsn, e.event_index)
    FROM row_events e JOIN row_schemas s ON s.relation_oid = e.relation_oid AND s.version = e.schema_version
    WHERE e.event->>'op' = 'TRUNCATE'")
  [ "$truncated" = "order_items 0 true true, accounts 1 true true, type_lab 0 false false" ] || fail "multi: TRUNCATE events: $truncated"
  # 17 events before, the INSERT, and three TRUNCATE events with a record in each of the
  # three partitions.
  case "$(kafka_line multi2.kafka)" in
  *" records=27 events=21 "*) ;;
  *) fail "multi: expected 21 events in 27 records: $(kafka_line multi2.kafka)" ;;
  esac
  compare multi2.state state || fail "multi: state differs after TRUNCATE"
  [ "$(rebuilt multi2.state)" = 2 ] || fail "multi: rows after TRUNCATE: $(cat "$logs/multi2.state")"
  compare multi.events events --wait 0 || fail "multi: the events differ from the reference"
  compare multi.schemas schemas || fail "multi: the record of the schemas is not right"
  pass "multi: 4 rows of 26 typed columns; a transaction over three kinds of identity in order ($shape); TRUNCATE of two published tables as two events, each in every partition"
  pass "multi: $(kafka_line multi2.kafka)"
  pass "multi: $(grep '^events ' "$logs/multi.events")"
  pass "multi: $(grep '^state ' "$logs/multi2.state"); $(grep '^schemas ' "$logs/multi.schemas")"
}

cload() { # conditions 4, 5, 6 and 9: the seeded workload, read from Kafka
  for parts in 1 3; do
    fresh "load$parts" "$parts" -c logical_decoding_work_mem=64kB -c max_prepared_transactions=20 -c deadlock_timeout=100ms
    "$bin/verifier" reference start >"$logs/reference" 2>&1 || fail "load: the reference slot was not created"
    consumer_start "load$parts"
    sleep 3
    alive || fail "load: the pipeline did not start"
    "$bin/producer" load --seed "$LOAD_SEED" --sessions "$LOAD_SESSIONS" --transactions "$LOAD_TRANSACTIONS" \
      --big-rows "$LOAD_BIG_ROWS" --two-phase --journal "$logs/journal$parts" >"$logs/load$parts.out" 2>"$logs/load$parts.err" ||
      fail "load: the workload failed"
    result=$(cat "$logs/load$parts.out")
    case $result in *" unknown=0 "*) ;; *) fail "load: an outcome is unknown without a fault: $result" ;; esac
    wal=$(q "SELECT pg_current_wal_lsn()")
    settle "load$parts" 300
    copy "load$parts.kafka"
    line=$(kafka_line "load$parts.kafka" || :)
    [ "$rc" = 0 ] || fail "load ($parts): the verifier reports ${line:-nothing} $(tail -1 "$logs/load$parts.kafka.err")"
    # Every partition of the tables' topics is used, or the checks of order say little.
    used=$("$bin/cdc" inspect --last 1 2>/dev/null | awk -F"$TAB" -v p="$PREFIX.public." 'index($1, p) == 1 { print $2 }' | sort -u | wc -l | tr -d ' ')
    [ "$used" = "$parts" ] || fail "load ($parts): the events are in $used partitions"
    compare "load$parts.state" state || fail "load ($parts): state differs"
    compare "load$parts.events" events --wait 0 || fail "load ($parts): the events differ from the reference"
    upto=$(sed -n 's/^events .* upto=\([^ ]*\) .*/\1/p' "$logs/load$parts.events")
    [ "$(q "SELECT '$upto'::pg_lsn >= '$wal'::pg_lsn")" = t ] || fail "load ($parts): compared up to $upto, the workload ended at $wal"
    compare "load$parts.journal" journal "$logs/journal$parts" || fail "load ($parts): the events differ from the journal"
    compare "load$parts.schemas" schemas "$logs/journal$parts" || fail "load ($parts): the record of the schemas is not right"
    ddl=$(sed -n 's/.* ddl=\([0-9]*\) .*/\1/p' "$logs/load$parts.out")
    [ "$ddl" -gt 10 ] || fail "load ($parts): only $ddl DDL statements"
    [ "$(qs "SELECT count(*) - count(DISTINCT relation_oid) FROM row_schemas")" = "$(grep -c '"changed":true' "$logs/journal$parts")" ] ||
      fail "load ($parts): the versions are not one for each DDL that changed a schema"
    shapes=$(qs "SELECT count(*) FILTER (WHERE e.event ? 'unchanged') || ' not delivered, ' ||
        count(*) FILTER (WHERE e.event->>'op' = 'UPDATE' AND e.event->'key' <> 'null'
                         AND NOT e.event->'after' @> (e.event->'key')) || ' changed keys, ' ||
        count(*) FILTER (WHERE e.event->>'op' = 'TRUNCATE') || ' TRUNCATE, ' ||
        count(DISTINCT e.relation_oid) || ' tables'
      FROM row_events e")
    case " $shapes" in *" 0 "*) fail "load ($parts): a shape of event did not occur: $shapes" ;; esac
    pass "load ($parts partition(s)): $result"
    pass "load ($parts partition(s)): $line"
    pass "load ($parts partition(s)): $(grep '^state ' "$logs/load$parts.state")"
    pass "load ($parts partition(s)): $(grep '^events ' "$logs/load$parts.events")"
    pass "load ($parts partition(s)): $(grep '^journal ' "$logs/load$parts.journal")"
    pass "load ($parts partition(s)): $shapes; $(grep '^schemas ' "$logs/load$parts.schemas")"
  done
}

# expect CODE [KIND=COUNT...]: the verifier ends with that code, and its result line has
# these counts of damage and 0 for every other kind.
expect() {
  want=$1
  shift
  copy damage.kafka
  [ "$rc" = "$want" ] || fail "damage, $label: exit code $rc, expected $want: $(kafka_line damage.kafka || tail -1 "$logs/damage.kafka.err")"
  line=$(kafka_line damage.kafka)
  for kind in duplicated misordered misplaced split truncate_copies malformed ahead position_back schema_twice changed unknown_topics; do
    count=0
    for given in "$@"; do
      case $given in "$kind="*) count=${given#*=} ;; esac
    done
    case "$line " in
    *" $kind=$count "*) ;;
    *) fail "damage, $label: expected $kind=$count: $line" ;;
    esac
  done
}
# put TOPIC PARTITION [--abort|--hang]: the records on stdin, written past the pipeline.
put() { ./target/debug/examples/kafka_put "$KAFKA_BROKERS" "$@" 2>>"$logs/put"; }
# The record of an event as the tool takes it: key, value and the two headers. On stdin:
# lines of `cdc inspect`.
as_records() {
  awk -F"$TAB" '{
    s = $5
    sub(/.*"source":\{"commit_time":[^,]*,"index":/, "", s)
    n = s
    sub(/,.*/, "", n)
    sub(/^[0-9]*,"lsn":"/, "", s)
    sub(/".*/, "", s)
    print $4 "\t" $5 "\t" s "\t" n
  }'
}
# renumbered INDEX [LSN]: the same events under another key `(lsn, index)`.
renumbered() {
  awk -F"$TAB" -v OFS="$TAB" -v n="$1" -v l="${2:-}" '{
    if (l == "") l = $3
    sub(/"index":[0-9]*,"lsn":"[^"]*"/, "\"index\":" n ",\"lsn\":\"" l "\"", $2)
    print $1, $2, l, n
  }'
}

cdamage() { # condition 13: the verifier reports a Kafka sink that was damaged
  cargo build --locked -q -p verifier --example kafka_put
  fresh damage 3
  q "INSERT INTO accounts(code,balance) SELECT 'd-' || n, n FROM generate_series(1,30) n;
     INSERT INTO order_items(order_id,line,sku) SELECT n, 1, 's' FROM generate_series(1,30) n;
     INSERT INTO orders(customer,total_cents) VALUES ('d', 1);"
  q "UPDATE accounts SET balance = balance + 1; TRUNCATE order_items"
  once damage
  [ "$rc" = 0 ] || fail "damage: the pipeline failed"
  label="undamaged"
  expect 0
  compare damage.state state || fail "damage: the undamaged sink differs from the source"
  pass "undamaged: $line"
  topic=damage.public.accounts
  all=$(mktemp)
  "$bin/cdc" inspect --last 0 2>/dev/null | awk -F"$TAB" -v t="$topic" '$1 == t' >"$all"
  # An event of partition 0, one of partition 1, and the newest event of the topic.
  in0=$(awk -F"$TAB" '$2 == 0' "$all" | head -1)
  in1=$(awk -F"$TAB" '$2 == 1' "$all" | head -1)
  newest=$(as_records <"$all" | sort -t"$TAB" -k3,3 -k4,4n | tail -1)
  last_lsn=$(echo "$newest" | cut -f3)
  first_lsn=$(as_records <"$all" | sort -t"$TAB" -k3,3 | head -1 | cut -f3)
  rm -f "$all"

  label="a record added"
  echo "$in0" | as_records | put "$topic" 0
  expect 1 duplicated=1
  pass "an event that is in its partition twice is reported: duplicated=1"

  label="a record in another partition"
  echo "$in1" | as_records | put "$topic" 2
  expect 1 duplicated=2 misplaced=1 split=1 misordered=1
  pass "an event that is also in another partition is reported: misplaced=1 split=1, as read twice, and as out of order behind the later events of that partition"

  label="order"
  echo "$in0" | as_records | renumbered 9000 "$first_lsn" | put "$topic" 0
  expect 1 duplicated=2 misplaced=1 split=1 misordered=2
  pass "an event of an earlier transaction after a later one is reported: misordered=2"

  label="a key that is not the event's"
  echo "$newest" | renumbered 9001 | sed "s/^[^$TAB]*/{\"code\":\"not-it\"}/" | put "$topic" -1
  expect 1 duplicated=2 misplaced=1 split=1 misordered=2 malformed=1
  pass "a record whose key is not the key of its event is reported: malformed=1"

  label="TRUNCATE in one partition"
  "$bin/cdc" inspect --last 0 2>/dev/null | awk -F"$TAB" '$1 == "damage.public.order_items" && $5 ~ /"op":"TRUNCATE"/' |
    head -1 | as_records | renumbered 9002 "$last_lsn" | put damage.public.order_items 1
  expect 1 duplicated=2 misplaced=1 split=1 misordered=2 malformed=1 truncate_copies=1
  pass "a TRUNCATE that is not in every partition is reported: truncate_copies=1"

  label="another content, not committed"
  echo "$in1" | as_records | sed 's/"balance":[0-9]*/"balance":-1/' | put "$topic" 1 --abort
  expect 1 duplicated=2 misplaced=1 split=1 misordered=2 malformed=1 truncate_copies=1 changed=1
  case "$line" in *" uncommitted=1 "*) ;; *) fail "damage, $label: $line" ;; esac
  pass "a copy with another content that was never committed is reported: changed=1 (and not as read twice)"

  label="an open transaction"
  echo "$newest" | renumbered 9003 | put "$topic" -1 --hang
  copy damage.open
  [ "$rc" = 2 ] && grep -q "a transaction is open" "$logs/damage.open.err" || fail "damage, $label: exit code $rc"
  # The broker ends it: after its time limit of 10 s, at its next look.
  for _ in $(seq 1 40); do
    copy damage.kafka
    [ "$rc" = 2 ] || break
    sleep 1
  done
  expect 1 duplicated=2 misplaced=1 split=1 misordered=2 malformed=1 truncate_copies=1 changed=1
  pass "a transaction that is open is not read past: exit code 2 until the broker ended it"

  label="a schema version twice"
  "$bin/cdc" inspect --last 0 2>/dev/null | awk -F"$TAB" -v OFS="$TAB" '$1 == "damage.schemas" { print $4, $5 }' | head -1 |
    put damage.schemas 0
  expect 1 duplicated=2 misplaced=1 split=1 misordered=2 malformed=1 truncate_copies=1 changed=1 schema_twice=1
  pass "a schema version that is recorded twice is reported: schema_twice=1"

  label="beyond the position"
  echo "$newest" | renumbered 0 "FFFF/0" | put "$topic" -1
  expect 1 duplicated=2 misplaced=1 split=1 misordered=2 malformed=1 truncate_copies=1 changed=1 schema_twice=1 ahead=1
  pass "an event beyond the position the sink recorded is reported: ahead=1"

  label="a position that moved back"
  "$bin/cdc" inspect --last 1 2>/dev/null | awk -F"$TAB" -v OFS="$TAB" '$1 == "damage.checkpoint" { print $4, $5 }' |
    sed 's|"lsn":"[^"]*"|"lsn":"0/1"|' | put damage.checkpoint 0
  copy damage.kafka
  [ "$rc" = 1 ] || fail "damage, $label: exit code $rc"
  case "$(kafka_line damage.kafka) " in *" position_back=1 "*) ;; *) fail "damage, $label: $(kafka_line damage.kafka)" ;; esac
  pass "a position that moved back is reported: position_back=1"
}

# A record was lost without an error when the first request to a partition met a broker that
# had listed the partition and not opened it yet (notes/dev-log-v0.7.md). Many partitions
# and a slow broker make that moment long. The client's own log says how often a request was
# turned down for it, so that a run in which it never happened does not pass, and whether
# the client took a record for stored without an answer of the broker to it.
cnew() {
  repro() {
    KAFKA_REPRO_BROKERS=$KAFKA_BROKERS KAFKA_REPRO_TOPICS=$1 KAFKA_REPRO_PARTITIONS=64 KAFKA_REPRO_NEW=256 \
      KAFKA_REPRO_CLIENT='debug=eos,msg' RUST_LOG=debug \
      cargo test --locked -p sink-kafka --test new_topics -- --nocapture
  }
  # A broker that has just started is slow in another way: it does not list a new topic in time.
  repro 5 >"$logs/new.warm" 2>&1 || fail "new: the run before the broker was slowed down failed: $(grep -E '^RESULT|panicked' "$logs/new.warm" | head -3)"
  docker update --cpus "$NEW_CPUS" "$K" >/dev/null || fail "new: the broker's CPU could not be limited"
  rc=0
  repro "$NEW_TOPICS" >"$logs/new" 2>&1 || rc=$?
  # `--cpus 0` leaves the limit as it is: the limit is set to all the CPUs there are.
  docker update --cpus "$(docker info --format '{{.NCPU}}')" "$K" >/dev/null || fail "new: the limit of the broker's CPU could not be taken away"
  [ "$(docker inspect -f '{{.HostConfig.NanoCpus}}' "$K")" != "$(docker inspect -f '{{.HostConfig.NanoCpus}}' "$K" | awk -v c="$NEW_CPUS" '{ printf "%d", c * 1000000000 }')" ] ||
    fail "new: the broker's CPU is still limited to $NEW_CPUS"
  result=$(grep '^RESULT ' "$logs/new" || :)
  turned=$(grep -c 'Not leader for partition' "$logs/new" || :)
  assumed=$(grep -c 'IMPLICITACK' "$logs/new" || :)
  case "$result " in *" missing=0 "*) ;; *) fail "new: events are missing: ${result:-no result} $(grep -c '^MISSING ' "$logs/new" || :) line(s)" ;; esac
  [ "$rc" = 0 ] || fail "new: the test failed: $(grep -A1 panicked "$logs/new" | head -2)"
  [ "$assumed" = 0 ] || fail "new: the client took records for stored without an answer to them, $assumed time(s)"
  [ "$turned" -ge 1 ] || fail "new: the broker never turned a request down for a partition it had not opened: nothing was checked"
  pass "new: ${result#RESULT prefix=* }; topics of 64 partitions created inside the transaction that wrote to them, the broker on $NEW_CPUS CPU; it turned down $turned requests for a partition it had not opened yet, and the client assumed nothing"
  rm -f "$logs/new" "$logs/new.warm"
}

cargo build --locked --workspace --bins
broker_start || fail "the broker did not start"
# The sink of the first parts is set up by each of them; this one only keeps `cdc setup`
# from creating the tables of a PostgreSQL sink where the verifier's copy goes.
export CDC_SINK_URL=kafka://$KAFKA_BROKERS/init
pair_start || fail "databases did not start"
for part in contract new setup events crash batch one multi load damage; do
  if wants "$part"; then "c$part"; fi
done
echo "ALL PASS: $ONLY"
