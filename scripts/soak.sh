#!/bin/sh
# Completion condition 10 of notes/v0.9-spec.md (3.7): the long run. One source, and two
# pipelines that read it with a slot each: one into a PostgreSQL sink, one into Kafka on three
# brokers. A cycle is: the load runs, faults are made one after the other, the sinks are
# compared with the source while it is written to, and when the load has ended every check
# of the verifier is run on both sinks. Then a line with the resources is written.
#
# The sinks only grow, so they live for EPOCH cycles; then everything is thrown away and the
# next cycle begins with a first start (a snapshot of what a load wrote before the slots).
# The first HARD cycles of an epoch also kill the pipelines and ask for a table again, which
# ends a pipeline; in the other cycles the two processes stay, so that what they hold (memory,
# file descriptors) can be compared over their life.
#
# The run is resumable: the lines of every cycle are appended to target/soak/results, and a
# run that is started again goes on with the next cycle (a fresh epoch) until the cycles
# that passed add up to HOURS. A cycle that was cut off (the machine slept, the run was
# stopped) is recorded as INTERRUPTED and does not count. A cycle that fails stops the run
# and leaves its containers and logs (target/soak/logs); `CLEAN=1` removes them, `RESET=1`
# the record too.
#
# Ports 55621-55629, 55631, 55632; the lab is not touched.
#   HOURS=6     the sum of the passed cycles' time at which the run ends
#   CYCLES=0    not 0: stop after this many cycles of this invocation
#   EPOCH=6     cycles a sink lives        HARD=2   cycles of an epoch that end the pipelines
#   GAP=60      seconds of load between two faults
#   LOAD_TX=4000 LOAD_PAUSE=100   transactions a session and the pause between them: a run
#               of about nine minutes. A run makes eight new tables, which are new topics:
#               a broker with 512 MB of heap ended with 700 of them, and the verifier
#               takes more than a second a topic to read a Kafka sink. So few long runs. A
#               run is not cut short: the load ends up to one run after it is told to
#   SEED=1
set -eu
C=pg-row-cdc-soak
K=$C-k
V=$C-copy
SOURCE_PORT=55621
SINK_PORT=55622
COPY_PORT=55623
API_PORT=55624
KAFKA_PORT=55625
PROXY_SOURCE_PORT=55628
PROXY_SINK_PORT=55629
ADMIN_A=55631
ADMIN_B=55632
HOURS=${HOURS:-6}
CYCLES=${CYCLES:-0}
EPOCH=${EPOCH:-6}
HARD=${HARD:-2}
GAP=${GAP:-60}
LOAD_TX=${LOAD_TX:-4000}
LOAD_PAUSE=${LOAD_PAUSE:-100}
SEED=${SEED:-1}
KAFKA_HEAP=${KAFKA_HEAP:--Xmx1g -Xms1g}
bin=${BIN:-./target/debug}
dir=${SOAK_DIR:-target/soak}
logs=$dir/logs
KSLOT=soak_kafka_slot
PREFIX=soak
UNDECODABLE="was terminated by signal|could not map filenumber"
. scripts/pair.sh
. scripts/cluster.sh
pg_sink=$CDC_SINK_URL
kafka_sink=kafka://$KAFKA_BROKERS/$PREFIX
copy_url=postgresql://postgres:local_only@127.0.0.1:$COPY_PORT/row_sink
copy_work=postgresql://postgres:local_only@127.0.0.1:$COPY_PORT/row_verify
topic=$PREFIX.public.orders
export RUST_LOG=${RUST_LOG:-info}
pa=
pb=
loader=
failed=
cycle=0

servers_stop() {
  proxy_stop
  pair_stop
  docker stop "$V" >/dev/null 2>&1 || :
  cluster_stop
}
if [ -n "${RESET:-}" ] || [ -n "${CLEAN:-}" ]; then
  servers_stop
  rm -rf "$logs" "$dir/failed" "$dir/running"
  [ -z "${RESET:-}" ] || rm -rf "$dir"
  echo "removed"
  exit 0
fi
mkdir -p "$dir"
if [ -e "$dir/failed" ]; then
  echo "a cycle failed and was kept: $(cat "$dir/failed")"
  echo "its logs are in $logs and its containers are still there; CLEAN=1 removes them"
  exit 1
fi

say() {
  line="$(date '+%Y-%m-%d %H:%M:%S') $*"
  echo "$line"
  echo "$line" >>"$dir/results"
}
total() { cat "$dir/seconds" 2>/dev/null || echo 0; }
passed() { cat "$dir/cycles" 2>/dev/null || echo 0; }
stop_children() {
  touch "$logs/stop.load" "$logs/stop.burst" 2>/dev/null || :
  for p in $pa $pb $loader; do kill -9 "$p" 2>/dev/null || :; done
  pkill -9 -f "producer load .* --journal $logs/" 2>/dev/null || :
}
cleanup() {
  stop_children
  [ -n "$failed" ] || servers_stop
}
trap cleanup EXIT
trap 'exit 1' INT TERM
# once_more REASON: this cycle does not count; the run goes on with a fresh epoch.
once_more() {
  say "$1"
  stop_children
  servers_stop
  rm -f "$dir/running"
  [ "${SOAK_AGAIN:-0}" -lt 20 ] || {
    say "STOP  the run began again 20 times"
    exit 1
  }
  trap - EXIT
  SOAK_AGAIN=$((${SOAK_AGAIN:-0} + 1)) SOAK_DONE=$invoked exec sh "$0"
}
fail() {
  # A slot the source server itself cannot decode is a known defect of the server
  # (notes/dev-log-v0.7.md, Step 3): the cycle is run again, and counted.
  if docker logs "$C" 2>&1 | grep -Eq "$UNDECODABLE"; then
    once_more "NOTE  cycle=$cycle the source server could not decode the WAL of a slot ($(docker logs "$C" 2>&1 | grep -m1 -Eo "($UNDECODABLE).*" | cut -c1-100)); the cycle is run again: $*"
  fi
  failed=yes
  say "FAIL  cycle=$cycle $*"
  echo "cycle $cycle: $*" >"$dir/failed"
  for kn in $KAFKA_NODES; do docker logs "$(node "$kn")" 2>&1 | gzip >"$logs/broker$kn.out.gz" || :; done
  docker logs "$C" >"$logs/source.out" 2>&1 || :
  docker logs "$S" >"$logs/sink.out" 2>&1 || :
  rm -f "$dir/running"
  exit 1
}
# ended CODE: the exit code of a program that a signal ended (the run is being stopped).
ended() {
  [ "$1" -lt 126 ] || {
    say "INTERRUPTED  cycle=$cycle a check was ended from outside (exit code $1); the cycle does not count"
    rm -f "$dir/running"
    exit 1
  }
}
# nap: one second. A second that took much longer means that the machine slept; what the
# servers and the pipelines did meanwhile says nothing about them.
nap() {
  t0=$(date +%s)
  sleep 1
  t1=$(date +%s)
  [ $((t1 - t0)) -lt 60 ] || once_more "INTERRUPTED  cycle=$cycle the clock went on by $((t1 - t0)) s in one second (the machine slept); the cycle does not count"
}
rest() { for _ in $(seq 1 "$1"); do nap; done; }

# ---------------------------------------------------------------- the two pipelines
# A stores into PostgreSQL, B into Kafka. Both reach the source through the proxy.
cdc_b() {
  CDC_SINK_URL=$kafka_sink CDC_SLOT=$KSLOT CDC_KAFKA_PARTITIONS=3 CDC_KAFKA_REPLICATION=3 "$bin/cdc" "$@"
}
start_a() {
  CDC_SOURCE_URL=$PROXY_SOURCE_URL CDC_SINK_URL=$PROXY_SINK_URL CDC_ADMIN_LISTEN=127.0.0.1:$ADMIN_A \
    "$bin/cdc" >>"$logs/a.main" 2>&1 &
  pa=$!
  born_a=$(date +%s)
}
start_b() {
  # Not through cdc_b: the process id must be the pipeline's, not a shell's.
  CDC_SOURCE_URL=$PROXY_SOURCE_URL CDC_ADMIN_LISTEN=127.0.0.1:$ADMIN_B CDC_SINK_URL=$kafka_sink CDC_SLOT=$KSLOT \
    CDC_KAFKA_PARTITIONS=3 CDC_KAFKA_REPLICATION=3 "$bin/cdc" >>"$logs/b.main" 2>&1 &
  pb=$!
  born_b=$(date +%s)
}
alive_a() { kill -0 "$pa" 2>/dev/null; }
alive_b() { kill -0 "$pb" 2>/dev/null; }
last() { grep -v DEBUG "$logs/$1.main" | tail -n 1 | cut -c1-300; }
both_alive() {
  alive_a || fail "$1: the pipeline of the PostgreSQL sink ended: $(last a)"
  alive_b || fail "$1: the pipeline of the Kafka sink ended: $(last b)"
}
# stop_a, stop_b: asked to end, which they must do cleanly.
stop_a() {
  kill -TERM "$pa"
  wait "$pa" || fail "$1: the pipeline of the PostgreSQL sink did not stop cleanly: $(last a)"
}
stop_b() {
  kill -TERM "$pb"
  wait "$pb" || fail "$1: the pipeline of the Kafka sink did not stop cleanly: $(last b)"
}
# The verifier on the PostgreSQL sink, and on the Kafka sink with its copy.
va() { "$bin/verifier" "$@"; }
vb() {
  VERIFIER_SLOT=$KSLOT VERIFIER_SINK_URL=$copy_url VERIFIER_WORK_URL=$copy_work VERIFIER_KAFKA_URL=$kafka_sink \
    "$bin/verifier" "$@"
}
pos_a() { qs "SELECT end_lsn FROM row_checkpoint" 2>/dev/null || :; }
pos_b() { vb kafka position 2>/dev/null | sed -n 's/.* lsn=\([^ ]*\) .*/\1/p'; }
beyond() { [ -n "$1" ] && [ "$(q "SELECT '$1'::pg_lsn >= '$2'::pg_lsn" 2>/dev/null)" = t ]; }
# caught LABEL SECONDS: both sinks get everything the source has written until now.
caught() {
  target=
  for _ in $(seq 1 30); do
    target=$(q "SELECT pg_current_wal_lsn()" 2>/dev/null) && break
    nap
  done
  [ -n "$target" ] || fail "$1: the source does not answer"
  got_a=
  got_b=
  for _ in $(seq 1 "$2"); do
    both_alive "$1"
    [ -n "$got_a" ] || { beyond "$(pos_a)" "$target" && got_a=yes; } || :
    [ -n "$got_b" ] || { beyond "$(pos_b)" "$target" && got_b=yes; } || :
    [ -n "$got_a" ] && [ -n "$got_b" ] && return 0
    nap
  done
  fail "$1: within $2 s the sinks did not reach $target (PostgreSQL: $(pos_a), Kafka: $(pos_b))"
}
# said PIPELINE TEXT COUNT SECONDS: its log has TEXT more than COUNT times.
said() {
  for _ in $(seq 1 "$4"); do
    [ "$(grep -c "$2" "$logs/$1.main" || :)" -gt "$3" ] && return 0
    nap
  done
  return 1
}
count() { grep -c "$2" "$logs/$1.main" || :; }

# ---------------------------------------------------------------- an epoch
epoch_start() {
  stop_children
  servers_stop
  rm -rf "$logs"
  mkdir -p "$logs"
  pa=
  pb=
  cluster_start || fail "epoch: the brokers did not start"
  PAIR_SETUP="setup source --no-slot"
  pair_start -c wal_sender_timeout=10s -c logical_decoding_work_mem=64kB -c max_prepared_transactions=20 \
    -c deadlock_timeout=100ms >"$logs/setup" 2>&1 || fail "epoch: the databases did not start: $(tail -n 1 "$logs/setup")"
  pg_run "$V" -p "127.0.0.1:$COPY_PORT:5432" -e POSTGRES_PASSWORD=local_only -e POSTGRES_DB=row_sink "$PG_IMAGE" postgres ||
    fail "epoch: the server of the copy did not start"
  pg_wait "$V" row_sink || fail "epoch: the server of the copy did not start"
  docker exec -i "$V" psql -Xq -v ON_ERROR_STOP=1 -U postgres -d row_sink <sql/sink-instance.sql
  "$bin/cdc" setup sink >>"$logs/setup" 2>&1 || fail "epoch: the PostgreSQL sink was not set up: $(tail -n 1 "$logs/setup")"
  cdc_b setup sink >>"$logs/setup" 2>&1 || fail "epoch: the Kafka sink was not set up: $(tail -n 1 "$logs/setup")"
  proxy_start || fail "epoch: the proxy did not start"
  # Before there is a slot: what this run writes is in the snapshots only.
  "$bin/producer" load --seed $((SEED + cycle * 50)) --run 1 --sessions 4 --transactions 200 --big-rows 300 --two-phase \
    --journal "$logs/journal.first" >"$logs/load.first" 2>>"$logs/loads.err" || fail "epoch: the load before the slots failed"
  echo 1 >"$logs/run"
  start_a
  start_b
  said a "snapshot done" 0 300 || fail "epoch: the first start of the PostgreSQL sink's pipeline did not finish: $(last a)"
  said b "snapshot done" 0 300 || fail "epoch: the first start of the Kafka sink's pipeline did not finish: $(last b)"
  caught "epoch" 300
  [ "$(q "SELECT count(*) FROM pg_replication_slots")" = 2 ] || fail "epoch: the source does not have the two slots"
}

# ---------------------------------------------------------------- the load
# One run after the other until told to stop, each with its own seed, tables and journal.
load_loop() {
  while [ ! -e "$logs/stop.load" ]; do
    run=$(($(cat "$logs/run") + 1))
    echo "$run" >"$logs/run"
    "$bin/producer" load --seed $((SEED + cycle * 50 + run)) --run "$run" --sessions 4 --transactions "$LOAD_TX" \
      --big-rows 300 --two-phase --pause-ms "$LOAD_PAUSE" \
      --journal "$logs/journal.$cycle.$run" >>"$logs/loads.$cycle" 2>>"$logs/loads.err" || echo "FAILED run $run" >>"$logs/loads.$cycle"
  done
}

# ---------------------------------------------------------------- the faults
f_kill() {
  kill -9 "$pa"
  wait "$pa" 2>/dev/null || :
  start_a
  rest 5
  kill -9 "$pb"
  wait "$pb" 2>/dev/null || :
  start_b
  caught "the pipelines killed" 300
}
f_source() {
  docker restart -t 5 "$C" >/dev/null
  caught "the source restarted" 300
}
f_sink() {
  docker restart -t 5 "$S" >/dev/null
  caught "the PostgreSQL sink restarted" 300
}
f_broker() {
  victim=$(leader "$topic" 0)
  case $victim in [123]) ;; *) fail "a broker killed: the partition has no leader ($victim)" ;; esac
  node_kill "$victim"
  rest 30
  both_alive "a broker killed"
  node_start "$victim" || fail "a broker killed: node $victim did not start again"
  for _ in $(seq 1 240); do
    in_sync && break
    nap
  done
  in_sync || fail "a broker killed: the cluster was not whole again within 240 s (running: $(running))"
  caught "a broker killed" 300
}
f_slow() {
  for side in source sink; do
    toxic "$side" late-up latency upstream '{"latency":200,"jitter":50}'
    toxic "$side" late-down latency downstream '{"latency":200,"jitter":50}'
  done
  rest 30
  both_alive "a slow network"
  for side in source sink; do
    heal "$side" late-up
    heal "$side" late-down
  done
  caught "a slow network" 300
}
# f_cut SIDE: nothing gets through to that server for 40 s, and the connection stays open.
f_cut() {
  toxic "$1" silent-upstream timeout upstream "$SILENT"
  toxic "$1" silent-downstream timeout downstream "$SILENT"
  rest 40
  heal "$1" silent-upstream
  heal "$1" silent-downstream
  both_alive "the $1 cut off"
  caught "the $1 cut off" 300
}
# f_online: both sinks compared with the source while it is written to. A comparison that
# could not be made (exit code 2) is counted, one that differs fails the cycle.
f_online() {
  rc=0
  va state --online --wait 180 >"$logs/online.a" 2>"$logs/online.a.err" || rc=$?
  ended "$rc"
  case $rc in
  0) online_made=$((online_made + 1)) ;;
  2) online_unmade=$((online_unmade + 1)) ;;
  *) fail "online: the PostgreSQL sink differs from the source: $(grep '^state ' "$logs/online.a" || tail -n 1 "$logs/online.a.err" | cut -c1-300)" ;;
  esac
  rc=0
  vb state --online --kafka --wait 180 >"$logs/online.b" 2>"$logs/online.b.err" || rc=$?
  ended "$rc"
  case $rc in
  0) online_made=$((online_made + 1)) ;;
  2) online_unmade=$((online_unmade + 1)) ;;
  *) fail "online: the Kafka sink differs from the source: $(grep -E '^(state|kafka) ' "$logs/online.b" | tr '\n' ' ' || tail -n 1 "$logs/online.b.err" | cut -c1-300)" ;;
  esac
  both_alive "online"
}

# ---------------------------------------------------------------- the checks of a cycle
# check NAME verifier-arguments: on the PostgreSQL sink; its output is kept.
check_a() {
  name=$1
  shift
  rc=0
  va "$@" >"$logs/a.$name" 2>"$logs/a.$name.err" || rc=$?
  ended "$rc"
  [ "$rc" = 0 ] || fail "PostgreSQL sink: $name (exit code $rc): $(grep -E "^[a-z]+ " "$logs/a.$name" | tail -n 1 | cut -c1-400) $(tail -n 1 "$logs/a.$name.err" | cut -c1-300)"
}
check_b() {
  name=$1
  shift
  rc=0
  vb "$@" >"$logs/b.$name" 2>"$logs/b.$name.err" || rc=$?
  ended "$rc"
  [ "$rc" = 0 ] || fail "Kafka sink: $name (exit code $rc): $(grep -E "^[a-z]+ " "$logs/b.$name" | tail -n 1 | cut -c1-400) $(tail -n 1 "$logs/b.$name.err" | cut -c1-300)"
}
# copy_b: the Kafka sink read to its end and copied. A pipeline that is idle opens a
# transaction every few seconds to move its position: then the verifier says so (exit code
# 2) and is asked again.
copy_b() {
  for _ in 1 2 3 4 5 6 7 8 9 10; do
    rc=0
    vb kafka >"$logs/b.kafka" 2>"$logs/b.kafka.err" || rc=$?
    ended "$rc"
    [ "$rc" = 2 ] || break
    rest 3
  done
  [ "$rc" = 0 ] || fail "Kafka sink: the verifier reports (exit code $rc): $(grep '^kafka ' "$logs/b.kafka" || tail -n 1 "$logs/b.kafka.err" | cut -c1-300)"
}
field() { sed -n "s/.* $2=\([^ ]*\).*/\1/p" "$logs/$1" | tail -n 1; }
# The WAL the source keeps for a slot, in MB.
kept_mb() {
  q "SELECT ((pg_current_wal_lsn() - restart_lsn) / 1048576)::int FROM pg_replication_slots WHERE slot_name = '$1'"
}
metric() { curl -fsS "http://127.0.0.1:$1/metrics" 2>/dev/null | awk -v m="$2" '$1 == m { printf "%d", $2 }'; }
rss_mb() { ps -o rss= -p "$1" 2>/dev/null | awk '{ printf "%d", $1 / 1024 }'; }
fds() { lsof -p "$1" 2>/dev/null | awk 'NR > 1' | wc -l | tr -d ' '; }
data_mb() { docker exec "$1" du -sm /var/lib/postgresql/data 2>/dev/null | cut -f1; }
brokers_mb() {
  sum=0
  for kn in $KAFKA_NODES; do
    one=$(docker exec "$(node "$kn")" sh -c 'du -sm "$(dirname "$(find / -xdev -name meta.properties -not -path "/proc/*" 2>/dev/null | head -n 1)")" | cut -f1' 2>/dev/null || echo 0)
    sum=$((sum + ${one:-0}))
  done
  echo "$sum"
}
# resources KIND: one line. The slots must have let go of the WAL first.
resources() {
  for _ in $(seq 1 90); do
    q "CHECKPOINT"
    slot_a=$(kept_mb row_lab_slot)
    slot_b=$(kept_mb "$KSLOT")
    [ "$slot_a" -lt 8 ] && [ "$slot_b" -lt 8 ] && break
    both_alive "the slots"
    nap
  done
  [ "$slot_a" -lt 8 ] && [ "$slot_b" -lt 8 ] ||
    fail "the source still keeps WAL for the slots after both sinks had everything: $slot_a MB and $slot_b MB"
  now=$(date +%s)
  say "RESOURCE cycle=$cycle epoch=$epoch kind=$1 a_rss_mb=$(rss_mb "$pa") a_fds=$(fds "$pa") a_age_s=$((now - born_a))" \
    "b_rss_mb=$(rss_mb "$pb") b_fds=$(fds "$pb") b_age_s=$((now - born_b)) slot_a_mb=$slot_a slot_b_mb=$slot_b" \
    "source_mb=$(data_mb "$C") sink_mb=$(data_mb "$S") brokers_mb=$(brokers_mb)" \
    "events_a=$(qs "SELECT count(*) FROM row_events") topics=$(kafka topics --list 2>/dev/null | grep -c "^$PREFIX\\." || :)" \
    "a_restarts=$(metric "$ADMIN_A" cdc_restarts_total) b_restarts=$(metric "$ADMIN_B" cdc_restarts_total)" \
    "a_rows=$(metric "$ADMIN_A" cdc_rows_committed_total) b_rows=$(metric "$ADMIN_B" cdc_rows_committed_total)"
}
# again_orders: the table `orders` is asked for again in both sinks while rows are written
# to it. The pipeline that runs ends as superseded; the next one reads the table.
again_orders() {
  rm -f "$logs/stop.burst"
  (while [ ! -e "$logs/stop.burst" ]; do
    q "INSERT INTO orders(customer,total_cents) SELECT 'again', g FROM generate_series(1,200) g" >/dev/null 2>&1 || :
    sleep 0.3
  done) &
  burst=$!
  done_a=$(count a "snapshot done")
  done_b=$(count b "snapshot done")
  "$bin/cdc" snapshot public.orders >"$logs/ask.a" 2>&1 || fail "again: the request was refused (PostgreSQL sink): $(tail -n 1 "$logs/ask.a" | cut -c1-300)"
  cdc_b snapshot public.orders >"$logs/ask.b" 2>&1 || fail "again: the request was refused (Kafka sink): $(tail -n 1 "$logs/ask.b" | cut -c1-300)"
  for _ in $(seq 1 90); do
    alive_a || alive_b || break
    nap
  done
  if alive_a || alive_b; then fail "again: a pipeline went on after the table was asked for again"; fi
  wait "$pa" 2>/dev/null || :
  wait "$pb" 2>/dev/null || :
  tail -n 3 "$logs/a.main" | grep -q superseded || fail "again: the pipeline of the PostgreSQL sink did not end as superseded: $(last a)"
  tail -n 3 "$logs/b.main" | grep -q superseded || fail "again: the pipeline of the Kafka sink did not end as superseded: $(last b)"
  start_a
  start_b
  said a "snapshot done" "$done_a" 300 || fail "again: the PostgreSQL sink's pipeline did not read the table: $(last a)"
  said b "snapshot done" "$done_b" 300 || fail "again: the Kafka sink's pipeline did not read the table: $(last b)"
  touch "$logs/stop.burst"
  wait "$burst" 2>/dev/null || :
  caught "again" 300
  check_a again.snapshot snapshot
  check_a again.state state
  copy_b
  check_b again.snapshot snapshot
  check_b again.state state
}

one_cycle() {
  began=$(date +%s)
  echo "$cycle $(date '+%Y-%m-%d %H:%M:%S')" >"$dir/running"
  if [ -z "$pa" ] || [ "$in_epoch" -ge "$EPOCH" ]; then
    epoch=$((epoch + 1))
    echo "$epoch" >"$dir/epochs"
    in_epoch=0
    epoch_start
    first=yes
  else
    first=
  fi
  in_epoch=$((in_epoch + 1))
  if [ "$in_epoch" -le "$HARD" ]; then kind=hard; else kind=steady; fi
  online_made=0
  online_unmade=0
  # The events are compared change by change with what the server decodes, in one of the
  # two sinks: the reference slot is read once.
  if [ $((cycle % 2)) = 1 ]; then ref=a; else ref=b; fi
  if [ "$ref" = a ]; then check_a reference reference start; else check_b reference reference start; fi
  rm -f "$logs/stop.load"
  load_loop &
  loader=$!
  rest "$GAP"
  both_alive "the load"
  if [ "$kind" = hard ]; then
    f_kill
    rest "$GAP"
  fi
  f_online
  for fault in f_source f_sink f_broker f_slow "f_cut source" "f_cut sink"; do
    $fault
    rest "$GAP"
  done
  f_online
  touch "$logs/stop.load"
  wait "$loader" 2>/dev/null || :
  loader=
  if grep -q FAILED "$logs/loads.$cycle"; then fail "a run of the load failed: $(grep -v "NOTICE\|load starts" "$logs/loads.err" | tail -n 1 | cut -c1-300)"; fi
  runs=$(grep -c '^load ' "$logs/loads.$cycle" || :)
  load_end=$(q "SELECT pg_current_wal_lsn()")
  [ "$(q "SELECT count(*) FROM pg_prepared_xacts")" = 0 ] || fail "a prepared transaction is left on the source"
  caught "the end of the load" 600
  resources "$kind"
  if [ "$kind" = hard ]; then
    stop_a "the end of the load"
    stop_b "the end of the load"
  fi
  journals=$(ls "$logs"/journal."$cycle".*)
  check_a state state
  [ "$ref" != a ] || check_a events events --wait 0
  # shellcheck disable=SC2086
  check_a journal journal $journals
  # shellcheck disable=SC2086
  check_a schemas schemas $journals
  check_a snapshot snapshot
  copy_b
  check_b state state
  [ "$ref" != b ] || check_b events events --wait 0
  # shellcheck disable=SC2086
  check_b journal journal $journals
  # shellcheck disable=SC2086
  check_b schemas schemas $journals
  check_b snapshot snapshot
  if [ -n "$first" ]; then
    check_a journal.first journal --before-snapshot "$logs/journal.first"
    check_b journal.first journal --before-snapshot "$logs/journal.first"
  fi
  upto=$(field "$ref.events" upto)
  beyond "$upto" "$load_end" || fail "the events were compared up to ${upto:-nothing}, the load ended at $load_end"
  [ "$(q "SELECT count(*) FROM pg_replication_slots")" = 2 ] || fail "the source has $(q "SELECT count(*) FROM pg_replication_slots") slots, not the two of the pipelines"
  for n in duplicated position_back misordered misplaced split; do
    [ "$(field b.kafka "$n")" = 0 ] || fail "Kafka sink: $n=$(field b.kafka "$n")"
  done
  if [ "$kind" = hard ]; then
    start_a
    start_b
    caught "started again" 300
    again_orders
  fi
  both_alive "the end of the cycle"
  took=$(($(date +%s) - began))
  say "CYCLE cycle=$cycle epoch=$epoch kind=$kind seconds=$took runs=$runs online=$online_made unmade=$online_unmade events=$ref" \
    "state_a=$(field a.state source_rows)/$(field a.state events) state_b=$(field b.state source_rows)/$(field b.state events)" \
    "kafka_records=$(field b.kafka records) duplicated=$(field b.kafka duplicated) position_back=$(field b.kafka position_back)" \
    "journal_committed=$(field a.journal committed) journal_unknown=$(field a.journal unknown) PASS"
  echo $(($(total) + took)) >"$dir/seconds"
  echo $(($(passed) + 1)) >"$dir/cycles"
  rm -f "$dir/running"
}

[ -n "${BIN:-}" ] || cargo build --locked --workspace --bins
if [ -e "$dir/running" ]; then
  say "INTERRUPTED  cycle=$(cat "$dir/running") the run ended in this cycle; it does not count"
  rm -f "$dir/running"
fi
invoked=${SOAK_DONE:-0}
epoch=$(cat "$dir/epochs" 2>/dev/null || echo 0)
in_epoch=0
say "START hours=$HOURS epoch=$EPOCH hard=$HARD gap=$GAP load_tx=$LOAD_TX passed=$(passed) seconds=$(total)"
while [ "$(total)" -lt $((HOURS * 3600)) ]; do
  if [ "$CYCLES" != 0 ] && [ "$invoked" -ge "$CYCLES" ]; then break; fi
  cycle=$(($(passed) + 1))
  one_cycle
  invoked=$((invoked + 1))
done
say "END passed=$(passed) seconds=$(total)"
if [ "$(total)" -ge $((HOURS * 3600)) ]; then echo "ALL PASS: $(passed) cycles, $(total) s"; fi
