#!/bin/sh
# The Kafka contract experiment (notes/v0.4-spec.md 3.9): runs the pipeline of cdc-engine with
# a Kafka sink against a throw-away broker and prints PASS or FAIL for each question, and the
# measured numbers. The findings are in notes/kafka-contract-report.md.
#
#   ONLY="s1 s3"   run only these: s1 s2 s3 s4 i6 cost discard errors
#   PARTS="1 3"    partition counts of the event topic to run with
#   PORT=55492     host port of the broker
#   KEEP=1         keep the broker container and the logs
set -eu
cd "$(dirname "$0")"

ONLY=${ONLY:-"s1 s2 s3 s4 i6 cost discard errors"}
PARTS=${PARTS:-"1 3"}
PORT=${PORT:-55492}
C=${C:-kc-broker}
IMAGE=apache/kafka:4.3.1
bin=./target/release/kafka-contract
logs=$(mktemp -d)
export KC_BROKERS=127.0.0.1:$PORT
export RUST_LOG=${RUST_LOG:-info,librdkafka=off,rdkafka=off}

pass() { echo "PASS  $*"; }
note() { echo "      $*"; }
fail() {
  echo "FAIL  $*" >&2
  echo "logs: $logs" >&2
  KEEP=1
  exit 1
}
cleanup() {
  [ -n "${pid:-}" ] && kill -9 "$pid" 2>/dev/null || :
  [ -n "${pid2:-}" ] && kill -9 "$pid2" 2>/dev/null || :
  if [ -z "${KEEP:-}" ]; then
    docker rm -f "$C" >/dev/null 2>&1 || :
    rm -rf "$logs"
  fi
}
trap cleanup EXIT
wants() {
  case " $ONLY " in *" $1 "*) return 0 ;; esac
  return 1
}

# One node that is broker and controller. The listener has the same port inside and outside,
# so the address the broker announces is right for the host and for the broker itself.
broker_run() {
  docker rm -f "$C" >/dev/null 2>&1 || :
  docker run -d --name "$C" -p "127.0.0.1:$PORT:$PORT" \
    -e KAFKA_NODE_ID=1 -e KAFKA_PROCESS_ROLES=broker,controller \
    -e "KAFKA_LISTENERS=PLAINTEXT://:$PORT,CONTROLLER://:9093" \
    -e "KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://127.0.0.1:$PORT" \
    -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
    -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT \
    -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093 \
    -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 \
    -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1 \
    -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 \
    -e KAFKA_AUTO_CREATE_TOPICS_ENABLE=false \
    "$IMAGE" >/dev/null
  broker_wait
}
broker_wait() {
  for _ in $(seq 1 90); do
    if KC_TOPIC=kc.ready "$bin" inspect >/dev/null 2>&1; then return 0; fi
    sleep 1
  done
  fail "broker not ready"
}

# Settings of the generator and the faults are environment variables; each scenario starts
# from none of them and from a topic of its own.
scenario() {
  unset KC_TRANSACTIONS KC_ROWS KC_PAYLOAD KC_PACE_MS KC_ACK_LOG KC_CRASH_AFTER_WRITES \
    KC_PAUSE_BEFORE_OPEN_MS KC_NO_RECHECK KC_ABANDON_COMMITS KC_STALL_FIRST_COMMIT_MS \
    KC_TXN_TIMEOUT_MS KC_QUEUE_KBYTES KC_MESSAGE_MAX_BYTES KC_TOPIC_CONFIG KC_CLIENT \
    KC_NO_DELIVERY_WAIT KC_BENCH_COMMITS
  name=$1
  export KC_TOPIC="kc.$1.p$parts.$$" KC_PARTITIONS="$parts"
}
setup() { "$bin" setup "$@" >"$logs/$name.setup" 2>&1 || fail "$name: setup"; }
# run LOG [--once]: the pipeline in the foreground; the exit code is in $rc.
run() {
  log=$1
  shift
  rc=0
  "$bin" run "$@" >"$logs/$log.out" 2>"$logs/$log.log" || rc=$?
}
# start LOG: the pipeline in the background; its process id is in $!.
start() { "$bin" run >"$logs/$1.out" 2>"$logs/$1.log" & }
# finish PID SECONDS: waits for the process; the exit code is in $rc.
finish() {
  for _ in $(seq 1 "$2"); do
    kill -0 "$1" 2>/dev/null || break
    sleep 1
  done
  if kill -0 "$1" 2>/dev/null; then
    kill -9 "$1"
    fail "$name: the pipeline did not end within $2 s"
  fi
  rc=0
  wait "$1" || rc=$?
}
restarts() { grep -c "restarting" "$logs/$1.log" || :; }
# check LOG [ARGS]: the checker's lines are in $logs/LOG.check; fails unless the verdict is ok.
check() {
  log=$1
  shift
  "$bin" check "$@" >"$logs/$log.check" 2>"$logs/$log.checklog" ||
    fail "$name: $(tail -1 "$logs/$log.check")"
}
# check_settled LOG ARGS: the same, for the moment after a broker came back. A broker that
# answers has not yet finished everything it does when it starts: for some seconds a
# partition has no leader, and what was committed last is not yet readable. The check is
# repeated for up to 30 s. A commit that was lost stays lost, so repeating hides nothing; every
# answer that was not good is kept in LOG.early.
check_settled() {
  log=$1
  shift
  : >"$logs/$log.early"
  for _ in $(seq 1 15); do
    if "$bin" check "$@" >"$logs/$log.check" 2>"$logs/$log.checklog"; then
      early=$(grep -c . "$logs/$log.early" || :)
      return 0
    fi
    { tail -1 "$logs/$log.check"; tail -1 "$logs/$log.checklog"; } | cut -c1-300 >>"$logs/$log.early"
    sleep 2
  done
  fail "$name: $(tail -1 "$logs/$log.check")"
}
# field LOG VIEW NAME: one number of a line the checker printed.
field() { sed -n "s/^view=$2.* $3=\([^ ]*\).*/\1/p" "$logs/$1.check"; }
result() { sed -n "s/^result.* $2=\([^ ]*\).*/\1/p" "$logs/$1.out"; }
# What the pipeline said when it restarted or ended.
said() { grep -E "restarting|ERROR" "$logs/$1.log" | head -1 | cut -c25-300; }

# S1. A commit that returned is durable: the broker is killed right after, and read again.
s1() {
  scenario s1
  export KC_TRANSACTIONS=4000 KC_ROWS=20 KC_PACE_MS=1 KC_ACK_LOG="$logs/s1.$parts.acks"
  setup
  start s1
  pid=$!
  sleep 4
  docker kill "$C" >/dev/null
  sleep 1
  kill -9 "$pid" 2>/dev/null || :
  wait "$pid" 2>/dev/null || :
  acked=$(tail -1 "$KC_ACK_LOG")
  commits=$(wc -l <"$KC_ACK_LOG" | tr -d ' ')
  [ "$commits" -gt 5 ] || fail "s1: only $commits commits before the broker was killed"
  docker start "$C" >/dev/null
  broker_wait
  check_settled s1a --acked "$acked"
  [ "$early" = 0 ] || note "s1: the first answers after the restart were not good: $(tr '\n' ' ' <"$logs/s1a.early")"
  run s1b
  [ "$rc" = 0 ] || fail "s1: the pipeline did not finish after the broker came back"
  check s1b --complete
  pass "S1 ($parts partition(s)): $commits commits were confirmed up to $acked, then the broker was killed; after its restart the checkpoint is $(sed -n 's/^check checkpoint=\([^ ]*\).*/\1/p' "$logs/s1a.check") and nothing up to $acked is missing; the rest arrived on the next run"
}

# S2. What an interrupted batch leaves behind.
s2() {
  scenario s2a
  export KC_TRANSACTIONS=1 KC_ROWS=200000 KC_CRASH_AFTER_WRITES=150000
  setup
  run s2a --once
  [ "$rc" = 86 ] || fail "s2: the pipeline did not crash where it was told to ($rc)"
  check s2a
  left=$(field s2a uncommitted total)
  [ "$(field s2a committed total)" = 0 ] || fail "s2: events of an unfinished batch are visible as committed"
  [ "$left" -gt 0 ] && [ "$left" -le 150000 ] || fail "s2: $left events were left of 150000 written"
  [ "$(field s2a uncommitted holes)" = 0 ] || fail "s2: the events left are not the first ones of their partitions"
  prefix=$(field s2a uncommitted global_prefix)
  unset KC_CRASH_AFTER_WRITES
  run s2a2
  [ "$rc" = 0 ] || fail "s2: no recovery after the crash"
  check s2a2 --complete
  [ "$(field s2a2 uncommitted duplicates)" = "$left" ] || fail "s2: the events left behind changed"
  pass "S2 pipeline killed ($parts partition(s)): of 150000 events written, $left were in the topic; none visible as committed; in each partition they are the first events, without holes; first events of the whole batch: $prefix; after the restart every event is committed once"

  scenario s2b
  export KC_TRANSACTIONS=60 KC_ROWS=20000
  setup
  start s2b
  pid=$!
  sleep 2
  docker kill "$C" >/dev/null
  sleep 3
  docker start "$C" >/dev/null
  finish "$pid" 240
  [ "$rc" = 0 ] || fail "s2: the pipeline ended with $rc after the broker was killed"
  check s2b --complete
  pass "S2 broker killed ($parts partition(s)): 1200000 events, broker killed after 2 s and started 3 s later; pipeline restarts: $(restarts s2b); every event committed once, $(field s2b uncommitted duplicates) left over from interrupted batches"
}

# S3, S5, S6. Where position and generation live, and that only the newest sink commits.
s3() {
  scenario s3a
  export KC_TRANSACTIONS=10 KC_ROWS=10
  [ "$("$bin" inspect 2>/dev/null)" = "sink state=uninitialised" ] || fail "s3: a topic that does not exist is not reported as uninitialised"
  setup --no-init
  [ "$("$bin" inspect 2>/dev/null)" = "sink state=uninitialised" ] || fail "s3: an empty checkpoint topic is not reported as uninitialised"
  run s3a --once
  [ "$rc" != 0 ] && grep -q "the sink is not initialised" "$logs/s3a.log" || fail "s3: ran with a sink that is not initialised"
  setup
  "$bin" inspect 2>/dev/null | grep -q "state=initialised source=generator/kc timeline=1 checkpoint=1/0 " || fail "s3: state after setup"
  run s3a2 --once
  [ "$rc" = 0 ] || fail "s3: run after setup"
  "$bin" inspect 2>/dev/null | grep -q "checkpoint=1/A000 " || fail "s3: position after the run"
  pass "S3/S5 ($parts partition(s)): no topic and an empty topic read as uninitialised and the run is refused; after setup and a run the last committed record of the checkpoint topic is the position"

  scenario s3b
  export KC_TRANSACTIONS=5000 KC_ROWS=5 KC_PACE_MS=2
  setup
  start s3b-first
  pid=$!
  sleep 4
  start s3b-second
  pid2=$!
  finish "$pid" 30
  [ "$rc" != 0 ] || fail "s3: the first pipeline ended with code 0"
  grep -q "superseded" "$logs/s3b-first.log" || fail "s3: the first pipeline did not report that it was superseded"
  # What the client reports to the superseded producer depends on the moment. It may look
  # transient; then the pipeline learns it before it would open the sink again.
  [ "$(grep -c "consumer ready" "$logs/s3b-first.log")" = 1 ] || fail "s3: the superseded pipeline opened the sink again"
  finish "$pid2" 120
  [ "$rc" = 0 ] || fail "s3: the second pipeline ended with $rc"
  check s3b --complete
  pass "S6 ($parts partition(s)): a second pipeline opened the sink; the first ended with 'superseded' and did not open the sink again (restarts it began before it knew: $(restarts s3b-first)); every event committed once"
  note "first pipeline: $(grep -E "restarting|ERROR" "$logs/s3b-first.log" | head -1 | cut -c25-260)"

  # The position is read before the sink is opened. If it is not compared again afterwards,
  # the newer pipeline starts from a position the older one has moved on from.
  scenario s3c
  export KC_TRANSACTIONS=5000 KC_ROWS=5 KC_PACE_MS=2
  setup
  start s3c-first
  pid=$!
  sleep 3
  export KC_PAUSE_BEFORE_OPEN_MS=2500 KC_NO_RECHECK=1
  start s3c-second
  pid2=$!
  unset KC_PAUSE_BEFORE_OPEN_MS KC_NO_RECHECK
  finish "$pid" 30
  finish "$pid2" 120
  check s3c
  stale=$(field s3c committed duplicates)
  scenario s3d
  export KC_TRANSACTIONS=5000 KC_ROWS=5 KC_PACE_MS=2
  setup
  start s3d-first
  pid=$!
  sleep 3
  export KC_PAUSE_BEFORE_OPEN_MS=2500
  start s3d-second
  pid2=$!
  unset KC_PAUSE_BEFORE_OPEN_MS
  finish "$pid" 30
  finish "$pid2" 120
  [ "$rc" = 0 ] || fail "s3: the second pipeline ended with $rc"
  grep -q "position moved" "$logs/s3d-second.log" || fail "s3: the moved position was not noticed"
  check s3d --complete
  [ "$stale" -gt 0 ] || fail "s3: starting from a stale position left no repeated events; the case was not reproduced"
  pass "S6 start position ($parts partition(s)): without comparing the position after opening, $stale events were committed twice; with the comparison the second pipeline noticed, started again, and every event is committed once"
}

# S4. Events that arrive again can be recognised by their key.
s4() {
  scenario s4
  # The crash comes in the middle of a transaction of 10000 rows, when its first rows have
  # left the client.
  export KC_TRANSACTIONS=30 KC_ROWS=10000 KC_CRASH_AFTER_WRITES=127000
  setup
  run s4a --once
  [ "$rc" = 86 ] || fail "s4: no crash ($rc)"
  unset KC_CRASH_AFTER_WRITES
  run s4b
  [ "$rc" = 0 ] || fail "s4: no recovery"
  check s4 --complete
  again=$(field s4 uncommitted duplicates)
  [ "$again" -gt 0 ] || fail "s4: nothing arrived twice"
  pass "S4 ($parts partition(s)): $again events are in the topic twice (one copy aborted); every copy equals the first; keeping the first of each key gives all $(field s4 uncommitted distinct) events in order; a consumer that reads committed messages only sees each once"
}

# I6. Memory while the broker is slow: `write` returns before the broker has the event.
i6() {
  scenario i6
  export KC_TRANSACTIONS=1 KC_ROWS=3000000 KC_PAYLOAD=200 KC_QUEUE_KBYTES=32768
  setup
  "$bin" run --once >"$logs/i6.out" 2>"$logs/i6.log" &
  pid=$!
  max=0
  ready=
  paused=
  # The broker stops answering as soon as the pipeline has started to send (not when the
  # sink is opened: the engine asks the sink for its state once more after that). The client takes
  # several hundred thousand events a second, so the transaction must be large for most of
  # it to be written while the broker is away.
  while kill -0 "$pid" 2>/dev/null; do
    rss=$(ps -o rss= -p "$pid" 2>/dev/null | tr -d ' ' || :)
    [ -n "$rss" ] && [ "$rss" -gt "$max" ] && max=$rss
    now=$(date +%s)
    if [ -z "$ready" ]; then
      if grep -q "the first event is being written" "$logs/i6.log"; then ready=$now; fi
    fi
    if [ -n "$ready" ] && [ -z "$paused" ]; then
      docker pause "$C" >/dev/null
      paused=$now
    elif [ -n "$paused" ] && [ "$paused" != done ] && [ "$now" -ge $((paused + 10)) ]; then
      docker unpause "$C" >/dev/null
      paused=done
    fi
    sleep 0.2
  done
  [ "$paused" = done ] || { docker unpause "$C" >/dev/null 2>&1 || :; }
  rc=0
  wait "$pid" || rc=$?
  [ "$rc" = 0 ] || fail "i6: the pipeline ended with $rc"
  [ "$paused" = done ] || fail "i6: the run ended before the broker was paused for 10 s"
  check i6 --complete
  waits=$(result i6 queue_full)
  [ "$waits" -gt 0 ] || fail "i6: write never had to wait; the limit was not reached"
  [ "$max" -lt $((300 * 1024)) ] || fail "i6: peak RSS $((max / 1024)) MB"
  pass "I6: one transaction of 3000000 rows (about 1.1 GB of messages), broker paused for 10 s right after the start, client queue limited to 32 MB: peak RSS $((max / 1024)) MB, write waited $waits times, every event committed once"
}

# The cost of a commit.
cost() {
  scenario cost
  setup
  "$bin" bench >"$logs/cost.$parts.default" 2>/dev/null || fail "cost: bench"
  KC_CLIENT=linger.ms=0 "$bin" bench >"$logs/cost.$parts.linger0" 2>/dev/null || fail "cost: bench"
  KC_NO_DELIVERY_WAIT=1 KC_BENCH_COMMITS=30 "$bin" bench >"$logs/cost.$parts.nowait" 2>/dev/null || fail "cost: bench"
  echo "COST  commit on the sink alone, $parts partition(s)"
  for setting in default linger0 nowait; do
    case $setting in
    default) note "client defaults (linger.ms=5):" ;;
    linger0) note "linger.ms=0:" ;;
    nowait) note "client defaults, commit called while results are outstanding:" ;;
    esac
    sed 's/^bench /        /' "$logs/cost.$parts.$setting"
  done
  for shape in "20000 1" "2000 100" "300 1000"; do
    scenario "cost$(echo "$shape" | tr -d ' ')"
    set -- $shape
    export KC_TRANSACTIONS=$1 KC_ROWS=$2
    setup
    run "$name" --once
    [ "$rc" = 0 ] || fail "cost: run $shape"
    note "pipeline, $1 transactions of $2 row(s): $(sed 's/^result ok=true //' "$logs/$name.out")"
  done
}

# What discard means, and a commit the pipeline stopped waiting for.
discard() {
  scenario discard
  export KC_TRANSACTIONS=5 KC_ROWS=1000
  setup
  "$bin" discard 2>"$logs/discard.log" || fail "discard: the command failed"
  check discard-a
  [ "$(field discard-a committed total)" = 0 ] || fail "discard: discarded events are visible as committed"
  [ "$(field discard-a uncommitted total)" = 1000 ] || fail "discard: $(field discard-a uncommitted total) discarded events in the topic, expected 1000"
  run discard --once
  [ "$rc" = 0 ] || fail "discard: run after a discard"
  check discard-b --complete
  pass "discard ($parts partition(s)): 1000 events written and discarded stay in the topic as aborted; committed readers never see them; the same events sent again are committed once"

  scenario abandon
  export KC_TRANSACTIONS=3000 KC_ROWS=10 KC_PACE_MS=1 KC_ABANDON_COMMITS=3,20,40
  setup
  run abandon
  [ "$rc" = 0 ] || fail "abandon: the pipeline ended with $rc"
  [ "$(grep -c "commit given up" "$logs/abandon.log")" -ge 3 ] || fail "abandon: fewer than 3 commits were given up"
  check abandon --complete
  pass "abandoned commit ($parts partition(s)): 3 commits were given up while the call went on; pipeline restarts: $(restarts abandon); position moved before opening: $(grep -c "position moved" "$logs/abandon.log" || :) time(s); every event committed once"
}

# Which errors of the broker are worth a restart.
errors() {
  scenario down
  export KC_TRANSACTIONS=200 KC_ROWS=10
  setup
  docker stop "$C" >/dev/null
  start down
  pid=$!
  sleep 8
  docker start "$C" >/dev/null
  finish "$pid" 180
  [ "$rc" = 0 ] || fail "errors: the pipeline ended with $rc while the broker was down"
  [ "$(restarts down)" -ge 1 ] || fail "errors: no restart while the broker was down"
  check down --complete
  pass "errors, broker down: transient; $(restarts down) restart(s), then every event committed once"
  note "$(said down)"

  scenario notopic
  export KC_TRANSACTIONS=20 KC_ROWS=10
  setup
  docker exec "$C" /opt/kafka/bin/kafka-topics.sh --bootstrap-server "127.0.0.1:$PORT" --delete --topic "$KC_TOPIC" >/dev/null 2>&1 || fail "errors: could not delete the topic"
  t0=$(date +%s)
  start notopic
  pid=$!
  finish "$pid" 400
  [ "$rc" != 0 ] || fail "errors: ran without the event topic"
  [ "$(restarts notopic)" = 0 ] || fail "errors: a missing topic was retried"
  pass "errors, event topic missing: fatal after $(($(date +%s) - t0)) s, no restart"
  note "$(said notopic)"

  scenario bigclient
  export KC_TRANSACTIONS=1 KC_ROWS=1 KC_PAYLOAD=2000000
  setup
  run bigclient
  [ "$rc" != 0 ] && [ "$(restarts bigclient)" = 0 ] || fail "errors: an event above the client's limit: code $rc, $(restarts bigclient) restart(s)"
  pass "errors, event larger than the client's message.max.bytes: fatal, no restart"
  note "$(said bigclient)"

  scenario bigbroker
  export KC_TRANSACTIONS=1 KC_ROWS=1 KC_PAYLOAD=100000 KC_TOPIC_CONFIG=max.message.bytes=20000
  setup
  run bigbroker
  [ "$rc" != 0 ] && [ "$(restarts bigbroker)" = 0 ] || fail "errors: an event above the topic's limit: code $rc, $(restarts bigbroker) restart(s)"
  pass "errors, event larger than the topic's max.message.bytes: fatal, no restart"
  note "$(said bigbroker)"

  # The broker aborts a transaction that stays open longer than transaction.timeout.ms. It
  # looks for such transactions every 10 s.
  scenario timeout
  export KC_TRANSACTIONS=50 KC_ROWS=10
  setup
  export KC_TXN_TIMEOUT_MS=3000 KC_STALL_FIRST_COMMIT_MS=20000
  run timeout
  note "transaction open longer than transaction.timeout.ms: exit code $rc, restarts $(restarts timeout)"
  note "$(said timeout)"
  [ "$rc" = 0 ] || fail "errors: a transaction the broker timed out ended the pipeline"
  check timeout --complete
  pass "errors, transaction timed out by the broker: transient; $(restarts timeout) restart(s), then every event committed once"
}

cargo build --release --quiet
broker_run
echo "broker: $IMAGE, client: $(grep -A1 'name = "rdkafka"' Cargo.lock | sed -n 's/version = "\(.*\)"/rdkafka \1/p'), $(grep -A1 'name = "rdkafka-sys"' Cargo.lock | sed -n 's/version = "\(.*\)"/rdkafka-sys \1/p')"
for parts in $PARTS; do
  for s in s1 s2 s3 s4 discard cost; do
    if wants $s; then $s; fi
  done
done
parts=1
for s in i6 errors; do
  if wants $s; then $s; fi
done
echo "DONE: $ONLY (partitions: $PARTS)"
