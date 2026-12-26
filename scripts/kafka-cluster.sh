#!/bin/sh
# Completion conditions 7 and 8 of notes/v0.9-spec.md: the Kafka sink on three brokers
# (KRaft, each one controller and broker; topics with three replicas, min.insync.replicas=2).
# The load generator writes without a break while brokers are killed and started again;
# afterwards the verifier reads Kafka, and neither its own checks nor the four comparisons
# with the source may find anything.
#   leader       the leader of a partition of the table `orders` is killed and started
#                again, KILLS times
#   coordinator  the same with the coordinator of the pipeline's transactions
#   two          two of the three are killed for DOWN_SECS: the controllers have no quorum and
#                nothing is refused, requests only time out. Then once more with a survivor
#                that was restarted just before (a Java producer waited without an end there)
#   minisr       min.insync.replicas is 3 and one broker is killed: the brokers refuse what
#                the pipeline sends until the third is back
#   unsettled    a commit that the brokers have accepted and cannot finish (its markers wait
#                for min.insync.replicas): a second pipeline with a slot and a sink of its
#                own must wait at its start, not end because its slot is ahead of the
#                position that can be read (crates/sink-kafka/tests/unsettled.rs)
#   rolling      each broker in turn is stopped and started, ROLLS times
#   snapshot     every table is asked for again (`cdc snapshot --all`), and the leader of a
#                partition is killed while they are read
#
# Uses its own throw-away containers on ports 55601 (source), 55602 (the server that holds
# the verifier's copy) and 55605-55607 (brokers); the lab is not touched. About 25 minutes.
#   LOAD_SEED=1   seed of the first run of the load; each further run adds one
#   ONLY="leader two"   parts to run (default: all)
#   KILLS=3   ROLLS=3   DOWN_SECS=45   SNAP_ROWS=100000
#   KEEP_LOGS=   not empty: the logs are kept also when the run passes
#   BIN=         a directory with the binaries to use; nothing is built then
# A failed run leaves its logs in target/kafka-cluster-logs.
set -eu
C=pg-row-cdc-kcluster
K=$C-k
SOURCE_PORT=55601
SINK_PORT=55602
KAFKA_PORT=55605
LOAD_SEED=${LOAD_SEED:-1}
ONLY=${ONLY:-"leader coordinator two minisr unsettled rolling snapshot"}
KILLS=${KILLS:-3}
ROLLS=${ROLLS:-3}
DOWN_SECS=${DOWN_SECS:-45}
SNAP_ROWS=${SNAP_ROWS:-100000}
PARTITIONS=3
PREFIX=cluster
bin=${BIN:-./target/debug}
. scripts/cluster.sh
. scripts/pair.sh
logs=$(mktemp -d)
pids=""
export RUST_LOG=${RUST_LOG:-info,cdc_engine=debug,source_postgres=debug,cdc=debug}
export CDC_SINK_URL=kafka://$KAFKA_BROKERS/$PREFIX CDC_KAFKA_PARTITIONS=$PARTITIONS CDC_KAFKA_REPLICATION=3
export VERIFIER_KAFKA_URL=$CDC_SINK_URL

pass() { echo "PASS  $*"; }
fail() {
  echo "FAIL  $*"
  cluster_evidence "$logs"
  rm -rf target/kafka-cluster-logs
  cp -R "$logs" target/kafka-cluster-logs 2>/dev/null && echo "logs kept in target/kafka-cluster-logs"
  echo "--- brokers: running=$(running) registered=$(registered)"
  for f in "$logs"/main "$logs"/snap "$logs"/loads "$logs"/loads.err "$logs"/kafka "$logs"/kafka.err \
    "$logs"/state "$logs"/events "$logs"/journal.out "$logs"/schemas; do
    [ -e "$f" ] || continue
    echo "--- $f"
    grep -v "DEBUG\|sink: stored" "$f" | tail -n 8 | cut -c1-400
  done
  exit 1
}
cleanup() {
  touch "$logs/stop"
  for p in $pids; do kill -9 "$p" 2>/dev/null || :; done
  pkill -9 -f "producer load .* --journal $logs/" 2>/dev/null || :
  if [ -n "${KEEP_LOGS:-}" ] && [ ! -d target/kafka-cluster-logs ]; then cp -R "$logs" target/kafka-cluster-logs; fi
  cluster_stop
  pair_stop
  rm -rf "$logs"
}
trap cleanup EXIT
wants() { case " $ONLY " in *" $1 "*) return 0 ;; esac; return 1; }

# consumer_start [LOG [args]]: the pipeline.
consumer_start() {
  log=${1:-main}
  [ $# -gt 0 ] && shift
  "$bin/cdc" "$@" >>"$logs/$log" 2>&1 &
  cp=$!
  pids="$pids $cp"
}
alive() { kill -0 "$cp" 2>/dev/null; }
restarts() { cat "$logs"/main "$logs"/snap 2>/dev/null | grep -c restarting || :; }
# Why the pipeline started again since line FROM of its log, shortened; for the result lines.
reasons() {
  tail -n "+$1" "$logs/main" | grep restarting | sed -E 's/.*error=//; s/[0-9]+/N/g' | cut -c1-140 | sort | uniq -c | sort -rn |
    head -n 4 | awk '{ $1 = $1 "x"; print }' | paste -sd';' -
}
lines() { wc -l <"$logs/main" | tr -d ' '; }
# The position the sink recorded last; nothing if no broker answers.
position() { "$bin/verifier" kafka position 2>/dev/null | sed -n 's/.* lsn=\([^ ]*\) .*/\1/p'; }
# recovered LABEL SECONDS: the sink becomes complete up to where the source's WAL ends now.
# The load keeps writing, so this is progress past the fault, not the end of the work.
recovered() {
  target=$(q "SELECT pg_current_wal_lsn()")
  for _ in $(seq 1 "$2"); do
    alive || fail "$1: the pipeline ended: $(grep -v DEBUG "$logs/main" | tail -n 1 | cut -c1-300)"
    at=$(position)
    [ -n "$at" ] && [ "$(q "SELECT '$at'::pg_lsn >= '$target'::pg_lsn")" = t ] && return 0
    sleep 1
  done
  fail "$1: the sink did not reach $target within $2 s (it is at ${at:-an unknown position})"
}
# whole LABEL SECONDS: three brokers are registered and every partition has all its replicas.
whole() {
  for _ in $(seq 1 "$2"); do
    in_sync && return 0
    sleep 1
  done
  fail "$1: the cluster was not whole again within $2 s (running: $(running), registered: $(registered))"
}
# down_and_up LABEL NODE: the node is killed, the pipeline has to go on with the other two,
# the node starts again, and the pipeline has to go on then too.
down_and_up() {
  node_kill "$2"
  recovered "$1, node $2 down" 180
  # A table that is new to the sink while the node is away, and after the cluster has
  # noticed (broker.session.timeout.ms, 9 s): its topic is to get three replicas, and two
  # brokers are there.
  sleep 12
  made=$((made + 1))
  q "CREATE TABLE while_down_$made(id int PRIMARY KEY, note text);
     ALTER PUBLICATION row_lab_pub ADD TABLE while_down_$made;
     GRANT SELECT ON while_down_$made TO cdc_replicator, cdc_verifier;
     INSERT INTO while_down_$made VALUES (1, '$1')"
  sleep 20
  alive || fail "$1: the pipeline ended when a table was new while node $2 was down: $(grep -v DEBUG "$logs/main" | tail -n 1 | cut -c1-300)"
  node_start "$2" || fail "$1: node $2 did not start again"
  whole "$1" 180
  recovered "$1, node $2 back" 180
}
# The load: one run after the other, each with its own seed, keys and journal, until told to stop.
load_loop() {
  run=0
  while [ ! -e "$logs/stop" ]; do
    run=$((run + 1))
    "$bin/producer" load --seed $((LOAD_SEED + run - 1)) --run "$run" --sessions 4 --transactions 150 \
      --big-rows 300 --two-phase --pause-ms 100 --journal "$logs/journal.$run" \
      >>"$logs/loads" 2>>"$logs/loads.err" || echo "FAILED run $run" >>"$logs/loads"
  done
}

made=0
rm -rf target/kafka-cluster-logs
[ -n "${BIN:-}" ] || cargo build --locked --workspace --bins
cluster_start || fail "the cluster did not start"
pair_start -c wal_sender_timeout=10s -c logical_decoding_work_mem=64kB -c max_prepared_transactions=20 \
  -c deadlock_timeout=100ms >"$logs/setup" 2>&1 || fail "databases did not start: $(tail -n 1 "$logs/setup")"
"$bin/verifier" reference start >"$logs/reference" 2>&1 || fail "the reference slot was not created"
load_loop &
pids="$pids $!"
loader=$!
sleep 3
consumer_start
recovered "start" 180
topic=$PREFIX.public.orders
replicas=$(kafka topics --describe --topic "$topic" 2>/dev/null | sed -n 's/.*ReplicationFactor: \([0-9]*\).*/\1/p')
[ "$replicas" = 3 ] || fail "the topic $topic has ${replicas:-no} replicas, not 3"
for t in $PREFIX.checkpoint $PREFIX.schemas $PREFIX.snapshots; do
  [ "$(isr "$t" 0 | tr ',' '\n' | grep -c .)" = 3 ] || fail "the topic $t has the in-sync replicas $(isr "$t" 0), not three"
done
pass "start: three brokers, the topics of the sink with three replicas; the pipeline stores the load"

if wants leader; then
  from=$(lines)
  n=$(restarts)
  killed=""
  i=0
  while [ "$i" -lt "$KILLS" ]; do
    i=$((i + 1))
    victim=$(leader "$topic" $(((i - 1) % PARTITIONS)))
    case $victim in [123]) ;; *) fail "leader: the partition has no leader ($victim)" ;; esac
    killed="$killed $victim"
    down_and_up leader "$victim"
  done
  pass "leader: the leader of a partition of $topic killed and started again $KILLS times (nodes$killed); the pipeline started again $(($(restarts) - n)) times: $(reasons "$from")"
fi

if wants coordinator; then
  from=$(lines)
  n=$(restarts)
  killed=""
  i=0
  while [ "$i" -lt "$KILLS" ]; do
    i=$((i + 1))
    victim=$(txn_coordinator "pg-row-cdc.$PREFIX")
    case $victim in [123]) ;; *) fail "coordinator: the transactions of the pipeline have no coordinator ($victim)" ;; esac
    killed="$killed $victim"
    down_and_up coordinator "$victim"
  done
  pass "coordinator: the coordinator of the pipeline's transactions killed and started again $KILLS times (nodes$killed); the pipeline started again $(($(restarts) - n)) times: $(reasons "$from")"
fi

if wants two; then
  # two_down LABEL: nodes 2 and 3 are gone for DOWN_SECS. The pipeline must neither end nor
  # wait without a word: it gives its calls up and starts again until the two are back.
  two_down() {
    from=$(lines)
    n=$(restarts)
    before=$(position)
    node_kill 2
    node_kill 3
    sleep "$DOWN_SECS"
    alive || fail "$1: the pipeline ended while two brokers were down: $(grep -v DEBUG "$logs/main" | tail -n 1 | cut -c1-300)"
    [ "$(restarts)" -gt "$n" ] || fail "$1: the pipeline did not give anything up in $DOWN_SECS s with two brokers down"
    during=$(($(restarts) - n))
    node_start 2 || fail "$1: node 2 did not start again"
    node_start 3 || fail "$1: node 3 did not start again"
    whole "$1" 240
    recovered "$1" 300
    pass "$1: two of three brokers down for $DOWN_SECS s (the sink was at $before); the pipeline started again $during times meanwhile and went on when they were back: $(reasons "$from")"
  }
  two_down "two"
  # The survivor has handed out no producer id since its own restart.
  node_kill 1
  node_start 1 || fail "two: node 1 did not start again"
  whole "two, node 1 restarted" 180
  two_down "two, after the survivor was restarted"
fi

if wants minisr; then
  from=$(lines)
  n=$(restarts)
  kafka configs --alter --entity-type brokers --entity-default --add-config min.insync.replicas=3 >"$logs/minisr" 2>&1 ||
    fail "minisr: min.insync.replicas was not set: $(tail -n 1 "$logs/minisr")"
  sleep 5
  before=$(position)
  victim=$(leader "$topic" 0)
  node_kill "$victim"
  refused=""
  for _ in $(seq 1 120); do
    alive || fail "minisr: the pipeline ended: $(grep -v DEBUG "$logs/main" | tail -n 1 | cut -c1-300)"
    [ "$(restarts)" -gt "$n" ] && refused=yes && break
    sleep 1
  done
  [ -n "$refused" ] || fail "minisr: the pipeline did not give anything up in 120 s with two of three required replicas"
  sleep 20
  alive || fail "minisr: the pipeline ended: $(grep -v DEBUG "$logs/main" | tail -n 1 | cut -c1-300)"
  during=$(($(restarts) - n))
  node_start "$victim" || fail "minisr: node $victim did not start again"
  whole minisr 180
  recovered "minisr, three replicas required" 300
  kafka configs --alter --entity-type brokers --entity-default --add-config min.insync.replicas=2 >>"$logs/minisr" 2>&1 ||
    fail "minisr: min.insync.replicas was not set back: $(tail -n 1 "$logs/minisr")"
  sleep 5
  recovered minisr 180
  pass "minisr: with min.insync.replicas=3 and node $victim down the pipeline started again $during times (the sink was at $before) and went on when the node was back: $(reasons "$from")"
fi

if wants unsettled; then
  # A pipeline of its own: one empty table, its own slot, its own sink in the same brokers.
  # The pipeline under load goes on meanwhile and is not looked at here.
  usink=kafka://$KAFKA_BROKERS/unsettled
  ucdc() { CDC_SLOT=unsettled_slot CDC_PUBLICATION=unsettled_pub CDC_SINK_URL=$usink "$bin/cdc" "$@"; }
  uposition() {
    VERIFIER_SLOT=unsettled_slot VERIFIER_KAFKA_URL=$usink "$bin/verifier" kafka position 2>/dev/null |
      sed -n 's/.* lsn=\([^ ]*\) .*/\1/p'
  }
  # The position, asked for until a broker answers (one of the three is down for a while).
  uposition_sure() {
    for _ in $(seq 1 60); do
      now=$(uposition)
      [ -n "$now" ] && echo "$now" && return 0
      sleep 1
    done
    return 1
  }
  q "CREATE TABLE unsettled_t(id int PRIMARY KEY);
     CREATE PUBLICATION unsettled_pub FOR TABLE unsettled_t;
     GRANT SELECT ON unsettled_t TO cdc_replicator"
  ucdc setup sink >"$logs/unsettled.setup" 2>&1 || fail "unsettled: the sink was not set up: $(tail -n 1 "$logs/unsettled.setup")"
  # Not `ucdc &`: that would be a shell, and the signal below would end the shell only.
  CDC_SLOT=unsettled_slot CDC_PUBLICATION=unsettled_pub CDC_SINK_URL=$usink "$bin/cdc" >"$logs/unsettled.first" 2>&1 &
  up=$!
  pids="$pids $up"
  first=""
  for _ in $(seq 1 180); do
    kill -0 "$up" 2>/dev/null || fail "unsettled: the second pipeline ended: $(grep -v DEBUG "$logs/unsettled.first" | tail -n 1 | cut -c1-300)"
    grep -q "consumer ready mode=streaming" "$logs/unsettled.first" && first=yes && break
    sleep 1
  done
  [ -n "$first" ] || fail "unsettled: the second pipeline did not come to its stream in 180 s"
  sleep 2
  kill -TERM "$up"
  wait "$up" 2>/dev/null || :
  first=$(uposition_sure) || fail "unsettled: the position of the second sink cannot be read"
  # Two of three replicas in sync, and two are asked for: the record below is accepted.
  victim=3
  node_kill "$victim"
  sleep 15
  for _ in $(seq 1 60); do
    [ "$(q "SELECT active FROM pg_replication_slots WHERE slot_name = 'unsettled_slot'")" = f ] && break
    sleep 1
  done
  # What the pipeline does after a commit that was answered: the slot is told the position.
  ahead=$(q "SELECT end_lsn FROM pg_replication_slot_advance('unsettled_slot', pg_current_wal_lsn())")
  [ "$(q "SELECT '$ahead'::pg_lsn > '$first'::pg_lsn")" = t ] || fail "unsettled: the slot was not moved beyond $first (it is at $ahead)"
  mkdir "$logs/unsettled.d"
  UNSETTLED_SINK=$usink UNSETTLED_SLOT=unsettled_slot UNSETTLED_LSN=$ahead UNSETTLED_DIR=$logs/unsettled.d \
    cargo test --locked -p sink-kafka --test unsettled -- --nocapture >"$logs/unsettled.test" 2>&1 &
  ut=$!
  pids="$pids $ut"
  for _ in $(seq 1 600); do
    [ -e "$logs/unsettled.d/sent" ] && break
    kill -0 "$ut" 2>/dev/null || fail "unsettled: the record was not written: $(grep -v '^ *$' "$logs/unsettled.test" | tail -n 3 | cut -c1-300)"
    sleep 1
  done
  [ -e "$logs/unsettled.d/sent" ] || fail "unsettled: the record was not written in 600 s"
  kafka configs --alter --entity-type topics --entity-name unsettled.checkpoint --add-config min.insync.replicas=3 \
    >"$logs/unsettled.config" 2>&1 || fail "unsettled: min.insync.replicas was not set: $(tail -n 1 "$logs/unsettled.config")"
  sleep 3
  touch "$logs/unsettled.d/raised"
  wait "$ut" || fail "unsettled: the state was not made: $(grep -v '^ *$' "$logs/unsettled.test" | grep -v '^test result\|^error' | tail -n 3 | cut -c1-400)"
  readable=$(uposition_sure) || fail "unsettled: the position of the second sink cannot be read after the commit"
  [ "$readable" = "$first" ] || fail "unsettled: the position that can be read is $readable, not $first"
  # The start check: the slot is ahead of what can be read, and that is no verdict now.
  CDC_SLOT=unsettled_slot CDC_PUBLICATION=unsettled_pub CDC_SINK_URL=$usink "$bin/cdc" >"$logs/unsettled.second" 2>&1 &
  up=$!
  pids="$pids $up"
  sleep 20
  kill -0 "$up" 2>/dev/null || fail "unsettled: the pipeline ended while the commit could not be read: $(grep -v DEBUG "$logs/unsettled.second" | tail -n 1 | cut -c1-300)"
  waited=$(grep -c "a transaction of the sink has not ended" "$logs/unsettled.second" || :)
  [ "$waited" -gt 0 ] || fail "unsettled: the pipeline did not say that it waits for a transaction of the sink"
  kafka configs --alter --entity-type topics --entity-name unsettled.checkpoint --delete-config min.insync.replicas \
    >>"$logs/unsettled.config" 2>&1 || fail "unsettled: min.insync.replicas was not set back: $(tail -n 1 "$logs/unsettled.config")"
  reached=""
  for _ in $(seq 1 120); do
    kill -0 "$up" 2>/dev/null || fail "unsettled: the pipeline ended when the commit could be read: $(grep -v DEBUG "$logs/unsettled.second" | tail -n 1 | cut -c1-300)"
    now=$(uposition)
    [ -n "$now" ] && [ "$(q "SELECT '$now'::pg_lsn >= '$ahead'::pg_lsn")" = t ] && grep -q "consumer ready" "$logs/unsettled.second" && reached=yes && break
    sleep 1
  done
  [ -n "$reached" ] || fail "unsettled: the pipeline did not go on from $ahead within 120 s (the sink is at ${now:-an unknown position})"
  kill -TERM "$up"
  wait "$up" 2>/dev/null || :
  for _ in $(seq 1 60); do
    [ "$(q "SELECT active FROM pg_replication_slots WHERE slot_name = 'unsettled_slot'")" = f ] && break
    sleep 1
  done
  q "SELECT pg_drop_replication_slot('unsettled_slot')" >/dev/null
  q "DROP PUBLICATION unsettled_pub; DROP TABLE unsettled_t"
  node_start "$victim" || fail "unsettled: node $victim did not start again"
  whole unsettled 180
  recovered unsettled 300
  pass "unsettled: a commit the brokers had accepted and not made readable (the sink read $first, the slot was at $ahead): the second pipeline waited ($waited starts given up) and went on from $ahead when the markers were written"
fi

if wants rolling; then
  from=$(lines)
  n=$(restarts)
  i=0
  while [ "$i" -lt "$ROLLS" ]; do
    i=$((i + 1))
    for victim in 1 2 3; do
      docker restart -t 30 "$(node "$victim")" >/dev/null
      node_wait "$victim" || fail "rolling: node $victim did not come back"
      whole "rolling, round $i, node $victim" 180
    done
    recovered "rolling, round $i" 240
  done
  pass "rolling: each broker stopped and started in turn, $ROLLS times; the pipeline started again $(($(restarts) - n)) times: $(reasons "$from")"
fi

# The load ends; everything it wrote has to arrive.
touch "$logs/stop"
wait "$loader" 2>/dev/null || :
grep -q FAILED "$logs/loads" && fail "a run of the load failed"
runs=$(grep -c '^load ' "$logs/loads")
[ "$(q "SELECT count(*) FROM pg_prepared_xacts")" = 0 ] || fail "a prepared transaction is left on the source"
recovered "end of the load" 300
alive || fail "the pipeline ended"
kill -TERM "$cp"
wait "$cp" || fail "the pipeline did not stop cleanly"
rc=0
"$bin/verifier" kafka >"$logs/kafka" 2>"$logs/kafka.err" || rc=$?
[ "$rc" = 0 ] || fail "the verifier reports the Kafka sink (exit code $rc): $(grep '^kafka ' "$logs/kafka" || tail -n 1 "$logs/kafka.err")"
"$bin/verifier" events --wait 0 >"$logs/events" 2>&1 || fail "the events differ from the reference"
upto=$(sed -n 's/^events .* upto=\([^ ]*\) .*/\1/p' "$logs/events")
[ "$(q "SELECT '$upto'::pg_lsn >= '$target'::pg_lsn")" = t ] || fail "the events were compared up to $upto, the writes ended at $target"
"$bin/verifier" state >"$logs/state" 2>&1 || fail "the state differs"
# shellcheck disable=SC2046
"$bin/verifier" schemas $(ls "$logs"/journal.[0-9]*) >"$logs/schemas" 2>&1 || fail "the record of the schemas is not right"
# shellcheck disable=SC2046
"$bin/verifier" journal $(ls "$logs"/journal.[0-9]*) >"$logs/journal.out" 2>&1 || fail "the events differ from the journal"
[ "$(q "SELECT count(*) FROM pg_replication_slots")" = 1 ] || fail "the reference slot is left"
pass "load: $runs runs; the pipeline restarted $(restarts) times"
pass "$(grep '^kafka ' "$logs/kafka")"
pass "$(grep '^state ' "$logs/state")"
pass "$(grep '^events ' "$logs/events")"
pass "$(grep '^journal ' "$logs/journal.out")"
pass "$(grep '^schemas ' "$logs/schemas")"

if wants snapshot; then
  # Every table is read again, in small chunks, and a leader is killed while they are read.
  begun() { grep -c "snapshot of a table begins" "$logs/snap" || :; }
  q "INSERT INTO orders(customer,total_cents) SELECT 'again', g FROM generate_series(1,$SNAP_ROWS) g"
  CDC_SNAPSHOT_CHUNK_BLOCKS=8 consumer_start snap
  cp_main=$cp
  for _ in $(seq 1 300); do
    alive || fail "snapshot: the pipeline ended before the request"
    at=$(position)
    [ -n "$at" ] && [ "$(q "SELECT '$at'::pg_lsn >= pg_current_wal_lsn()")" = t ] && break
    sleep 1
  done
  "$bin/cdc" snapshot --all >"$logs/ask.out" 2>"$logs/ask" || fail "snapshot: the request was refused: $(tail -n 1 "$logs/ask" | cut -c1-300)"
  asked=$(wc -l <"$logs/ask.out" | tr -d ' ')
  # The pipeline that runs learns of the request at its next commit.
  q "INSERT INTO orders(customer,total_cents) VALUES ('after-request', 1)"
  for _ in $(seq 1 60); do
    kill -0 "$cp_main" 2>/dev/null || break
    sleep 1
  done
  if kill -0 "$cp_main" 2>/dev/null; then fail "snapshot: the pipeline that ran did not end"; fi
  wait "$cp_main" 2>/dev/null || :
  grep -q "superseded: another pipeline" "$logs/snap" || fail "snapshot: the pipeline that ran did not end as superseded"
  CDC_SNAPSHOT_CHUNK_BLOCKS=8 consumer_start snap
  for _ in $(seq 1 120); do
    alive || fail "snapshot: the pipeline ended: $(grep -v DEBUG "$logs/snap" | tail -n 1 | cut -c1-300)"
    [ "$(begun)" -gt 0 ] && break
    sleep 1
  done
  [ "$(begun)" -gt 0 ] || fail "snapshot: no table was begun within 120 s"
  victim=$(leader "$topic" 0)
  node_kill "$victim"
  early=no
  if grep -q "snapshot done" "$logs/snap"; then early=yes; fi
  for _ in $(seq 1 900); do
    alive || fail "snapshot: the pipeline ended after node $victim was killed: $(grep -v DEBUG "$logs/snap" | tail -n 1 | cut -c1-300)"
    grep -q "snapshot done" "$logs/snap" && break
    sleep 1
  done
  grep -q "snapshot done" "$logs/snap" || fail "snapshot: the tables were not read within 900 s"
  node_start "$victim" || fail "snapshot: node $victim did not start again"
  whole snapshot 180
  q "INSERT INTO orders(customer,total_cents) VALUES ('after-snapshot', 1)"
  target=$(q "SELECT pg_current_wal_lsn()")
  for _ in $(seq 1 300); do
    alive || fail "snapshot: the pipeline ended after the tables were read"
    at=$(position)
    [ -n "$at" ] && [ "$(q "SELECT '$at'::pg_lsn >= '$target'::pg_lsn")" = t ] && break
    sleep 1
  done
  kill -TERM "$cp"
  wait "$cp" || fail "snapshot: the pipeline did not stop cleanly"
  rc=0
  "$bin/verifier" kafka >"$logs/kafka2" 2>"$logs/kafka2.err" || rc=$?
  [ "$rc" = 0 ] || fail "snapshot: the verifier reports the Kafka sink (exit code $rc): $(grep '^kafka ' "$logs/kafka2" || tail -n 1 "$logs/kafka2.err")"
  "$bin/verifier" snapshot >"$logs/snapshot" 2>&1 || fail "snapshot: the snapshots are not in order: $(grep '^snapshot ' "$logs/snapshot")"
  case "$(grep '^snapshot ' "$logs/snapshot") " in
  *" tables=$asked done=$asked "*) ;;
  *) fail "snapshot: $asked tables were asked for: $(grep '^snapshot ' "$logs/snapshot")" ;;
  esac
  "$bin/verifier" state >"$logs/state2" 2>&1 || fail "snapshot: the state differs after the tables were read again"
  pass "snapshot: $asked tables asked for again and read with node $victim killed meanwhile (all read before the kill: $early; $(grep -c restarting "$logs/snap" || :) restarts of the pipeline)"
  pass "$(grep '^kafka ' "$logs/kafka2")"
  pass "$(grep '^snapshot ' "$logs/snapshot")"
  pass "$(grep '^state ' "$logs/state2")"
fi
echo "ALL PASS: $ONLY"
