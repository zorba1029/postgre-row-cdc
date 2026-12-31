#!/bin/sh
# Completion conditions 6, 7, 8 and 12 of notes/v0.6-spec.md: faults on the Kafka path.
# The load generator writes without a break while the pipeline is killed, the source and the
# broker are restarted, the network between the pipeline and each of them is disturbed and a
# second pipeline takes the sink; afterwards the verifier reads Kafka, and neither its own
# checks nor the four comparisons with the source may find anything. Then one large
# transaction goes through while the broker is frozen for a while, and memory stays bounded.
#   crash    the pipeline dies at the four points and by a signal
#   servers  the walsender ends, the source restarts, the broker restarts and is killed
#   down     the broker cannot be reached for a minute
#   net      silence, delay, little bandwidth and resets, on each side
#   two      a second pipeline opens the sink of one that is frozen: that one ends as superseded
#   big      BIG_ROWS rows in one transaction that arrives while the broker is frozen
#   snapshot every table is asked for again (`cdc snapshot --all`); while they are read the
#            pipeline is killed, and the broker restarted (notes/v0.7-spec.md, condition 4)
#
# The pipeline reaches the source and the broker through a Toxiproxy container; the load
# generator, the verifier and the script itself connect directly. Uses its own throw-away
# containers on ports 55461 (source), 55462 (the server that holds the verifier's copy), 55463
# (proxy of the source), 55464 (Toxiproxy's API), 55465-55467 (broker; 55467 is its proxy);
# the lab is not touched. About 30 minutes.
#   LOAD_SEED=1        seed of the first run of the load; each further run adds one
#   ONLY="crash net"   parts to run (default: all)
#   BIG_ROWS=1000000   RSS_LIMIT_MB=200   FREEZE_SECS=40   the large transaction, its bound, the freeze
#   SNAP_ROWS=100000   SNAP_RATE=100   `snapshot`: rows added before the tables are asked for, and
#                      the kB/s the broker is sent while the faults are made, so that the
#                      tables are still being read then on any machine
#   FORMAT=debezium    the events in the Debezium format, with tombstones and with a chosen key for
#                      `orders` (condition 4 of notes/v1.0-spec.md)
# A failed run leaves its logs in target/kafka-faults-logs.
set -eu
C=pg-row-cdc-kfaults
K=$C-broker
SOURCE_PORT=55461
SINK_PORT=55462
PROXY_SOURCE_PORT=55463
API_PORT=55464
KAFKA_PORT=55465
LOAD_SEED=${LOAD_SEED:-1}
ONLY=${ONLY:-"crash servers down net two big snapshot"}
SNAP_ROWS=${SNAP_ROWS:-100000}
SNAP_RATE=${SNAP_RATE:-100}
BIG_ROWS=${BIG_ROWS:-1000000}
RSS_LIMIT_MB=${RSS_LIMIT_MB:-200}
FREEZE_SECS=${FREEZE_SECS:-40}
PARTITIONS=3
bin=./target/debug
. scripts/broker.sh
# The proxy named sink listens where the broker's second listener says it is.
PROXY_SINK_PORT=$KAFKA_PROXIED
. scripts/pair.sh
logs=$(mktemp -d)
pids=""
export RUST_LOG=${RUST_LOG:-info,cdc_engine=debug,source_postgres=debug,cdc=debug}
# The sink: directly for setup, the verifier and this script, through the proxy for the pipeline.
export CDC_SINK_URL=kafka://$KAFKA_BROKERS/faults CDC_KAFKA_PARTITIONS=$PARTITIONS
export VERIFIER_KAFKA_URL=$CDC_SINK_URL
PIPE_SINK_URL=kafka://127.0.0.1:$KAFKA_PROXIED/faults

FORMAT=${FORMAT:-native}
if [ "$FORMAT" = debezium ]; then
  export CDC_KAFKA_FORMAT=debezium CDC_KAFKA_KEYS=public.orders=id VERIFIER_KAFKA_TOMBSTONES=1
fi

pass() { echo "PASS  $*"; }
fail() {
  echo "FAIL  $*"
  # The topics of the tables whose events differ: what the broker holds of them.
  # shellcheck disable=SC2046
  broker_evidence "$logs" $(sed -n -E 's/^(missing|different|extra|misordered) .* reference=([a-z_0-9]+\.[a-z_0-9]+) .*/faults.\2/p' \
    "$logs/events" 2>/dev/null | sort -u | head -n 20)
  rm -rf target/kafka-faults-logs
  cp -R "$logs" target/kafka-faults-logs 2>/dev/null && echo "logs kept in target/kafka-faults-logs"
  for f in "$logs"/main "$logs"/second "$logs"/snap "$logs"/loads "$logs"/loads.err "$logs"/kafka "$logs"/kafka.err \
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
  docker unpause "$K" >/dev/null 2>&1 || :
  # The broker first: it is attached to the network the proxy's end removes.
  broker_stop
  proxy_stop
  pair_stop
  rm -rf "$logs"
}
trap cleanup EXIT
wants() { case " $ONLY " in *" $1 "*) return 0 ;; esac; return 1; }

# The pipeline, through the proxies. consumer_start [LOG [args]].
consumer_start() {
  log=${1:-main}
  [ $# -gt 0 ] && shift
  CDC_SOURCE_URL=$PROXY_SOURCE_URL CDC_SINK_URL=$PIPE_SINK_URL "$bin/cdc" "$@" >>"$logs/$log" 2>&1 &
  cp=$!
  pids="$pids $cp"
}
alive() { kill -0 "$cp" 2>/dev/null; }
restarts() { cat "$logs"/main "$logs"/second 2>/dev/null | grep -c restarting || :; }
# The position the sink recorded last; nothing if the broker does not answer.
position() { "$bin/verifier" kafka position 2>/dev/null | sed -n 's/.* lsn=\([^ ]*\) .*/\1/p'; }

# recovered LABEL SECONDS: the sink becomes complete up to where the source's WAL ends now.
# The load keeps writing, so this is progress past the fault, not the end of the work.
recovered() {
  target=$(q "SELECT pg_current_wal_lsn()")
  for _ in $(seq 1 "$2"); do
    alive || fail "$1: the pipeline ended"
    at=$(position)
    [ -n "$at" ] && [ "$(q "SELECT '$at'::pg_lsn >= '$target'::pg_lsn")" = t ] && return 0
    sleep 1
  done
  fail "$1: the sink did not reach $target within $2 s (it is at ${at:-an unknown position})"
}
# noticed LABEL COUNT SECONDS: the pipeline gives its connections up and starts again.
noticed() {
  for _ in $(seq 1 "$3"); do
    alive || fail "$1: the pipeline ended during the fault"
    [ "$(restarts)" -gt "$2" ] && return 0
    sleep 1
  done
  return 1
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

cargo build --locked --workspace --bins
broker_start || fail "the broker did not start"
pair_start -c wal_sender_timeout=10s -c logical_decoding_work_mem=64kB -c max_prepared_transactions=20 \
  -c deadlock_timeout=100ms >"$logs/setup" 2>&1 || fail "databases did not start"
proxy_start || fail "the proxies did not start"
# The proxy named sink leads to the broker's second listener, not to the PostgreSQL server
# that only holds the verifier's copy.
docker network connect "$N" "$K"
api POST /proxies/sink "{\"upstream\":\"$K:$KAFKA_INNER\"}" || fail "the proxy of the broker was not set"

"$bin/verifier" reference start >"$logs/reference" 2>&1 || fail "the reference slot was not created"
load_loop &
pids="$pids $!"
loader=$!
sleep 3

if wants crash; then
  for point in before-sink mid-sink after-sink after-feedback; do
    rc=0
    CDC_SOURCE_URL=$PROXY_SOURCE_URL CDC_SINK_URL=$PIPE_SINK_URL "$bin/cdc" --crash-at "$point" >>"$logs/main" 2>&1 || rc=$?
    [ "$rc" = 86 ] || fail "crash: --crash-at $point exited with $rc"
  done
  consumer_start
  sleep 2
  kill -9 "$cp"
  wait "$cp" 2>/dev/null || :
  consumer_start
  recovered "crash" 120
  pass "crash: the pipeline died at four points and by a signal, and went on each time"
else
  consumer_start
  recovered "start" 120
fi

if wants servers; then
  n=$(restarts)
  t=0
  until [ "$(q "SELECT count(*) FROM pg_stat_replication WHERE application_name='pg-row-cdc' AND state='streaming'")" = 1 ]; do
    t=$((t + 1))
    [ "$t" -le 60 ] || fail "walsender: the pipeline did not start streaming in 30 s"
    sleep 0.5
  done
  ended=$(q "SELECT count(*) FILTER (WHERE pg_terminate_backend(pid)) FROM pg_stat_replication WHERE application_name='pg-row-cdc'")
  [ "$ended" = 1 ] || fail "walsender: $ended were told to end instead of one"
  noticed "walsender" "$n" 20 || fail "walsender: its end was not noticed"
  recovered "walsender" 120
  # A transaction that has written to the table is open when the source goes down.
  n=$(restarts)
  echo "BEGIN; INSERT INTO orders(customer,total_cents) VALUES ('open-at-restart',1); SELECT pg_sleep(60); COMMIT;" |
    docker exec -i "$C" psql -Xq -U postgres -d row_lab >/dev/null 2>&1 &
  sleep 2
  open=$(q "SELECT count(*) FROM pg_stat_activity WHERE backend_type = 'client backend' AND pid <> pg_backend_pid() AND xact_start IS NOT NULL")
  [ "$open" -ge 1 ] || fail "source restart: no transaction was open"
  docker restart -t 5 "$C" >/dev/null
  pg_wait "$C" row_lab || fail "source restart: the source did not come back"
  noticed "source restart" "$n" 30 || fail "source restart: not noticed"
  recovered "source restart" 180
  # The broker is stopped as an operator stops it, then killed. The client may go on with
  # its connections or the pipeline may start again: either way nothing may be lost, and
  # what was committed before must still be there (the comparisons at the end say so).
  n=$(restarts)
  docker restart -t 20 "$K" >/dev/null
  broker_wait || fail "broker restart: the broker did not come back"
  recovered "broker restart" 240
  after_restart=$(($(restarts) - n))
  n=$(restarts)
  docker kill "$K" >/dev/null
  sleep 5
  docker start "$K" >/dev/null
  broker_wait || fail "broker kill: the broker did not come back"
  recovered "broker kill" 240
  pass "servers: walsender ended, source restarted with $open transactions open, broker restarted ($after_restart restarts of the pipeline) and killed ($(($(restarts) - n))); $(restarts) restarts so far"
fi

if wants down; then
  # The broker cannot be reached for a minute; the source keeps the WAL meanwhile.
  n=$(restarts)
  api POST /proxies/sink '{"enabled":false}'
  sleep 60
  alive || fail "down: the pipeline ended while the broker was away"
  api POST /proxies/sink '{"enabled":true}'
  recovered "down" 240
  pass "down: broker unreachable for 60 s, the pipeline stayed and went on afterwards ($(($(restarts) - n)) restarts meanwhile)"
fi

if wants net; then
  for side in source sink; do
    # Nothing gets through in either direction, then in one direction only. The limits are
    # 10 s of silence from the source and 30 s for a call of the sink.
    for streams in "upstream downstream" "upstream" "downstream"; do
      n=$(restarts)
      for stream in $streams; do toxic "$side" "silent-$stream" timeout "$stream" "$SILENT"; done
      noticed "$side silent ($streams)" "$n" 90 || {
        for stream in $streams; do heal "$side" "silent-$stream"; done
        fail "$side silent ($streams): not noticed within 90 s"
      }
      sleep 10
      alive || fail "$side silent ($streams): the pipeline ended"
      for stream in $streams; do heal "$side" "silent-$stream"; done
      recovered "$side silent ($streams)" 240
    done
    toxic "$side" late-up latency upstream '{"latency":300,"jitter":100}'
    toxic "$side" late-down latency downstream '{"latency":300,"jitter":100}'
    sleep 20
    alive || fail "$side latency: the pipeline ended"
    heal "$side" late-up
    heal "$side" late-down
    recovered "$side latency" 240
    toxic "$side" narrow-up bandwidth upstream '{"rate":20}'
    toxic "$side" narrow-down bandwidth downstream '{"rate":20}'
    sleep 20
    alive || fail "$side bandwidth: the pipeline ended"
    heal "$side" narrow-up
    heal "$side" narrow-down
    recovered "$side bandwidth" 240
    # Every connection is reset as soon as data arrives on it. The client of the broker
    # connects again by itself, so the pipeline need not start again for it.
    n=$(restarts)
    toxic "$side" reset reset_peer downstream '{"timeout":0}'
    if [ "$side" = source ]; then
      noticed "$side reset" "$n" 30 || {
        heal "$side" reset
        fail "$side reset: not noticed"
      }
    fi
    sleep 5
    alive || fail "$side reset: the pipeline ended"
    heal "$side" reset
    recovered "$side reset" 240
    pass "net $side: silent both ways, one way each, 300 ms late, 20 kB/s, reset; $(restarts) restarts so far"
  done
fi

if wants two; then
  # While the first pipeline holds the slot, a second one ends at its start check and never
  # touches the sink. The sink is taken from a pipeline that is running only when that one
  # has lost the slot without knowing: here it is frozen and its walsender is ended. The
  # second pipeline then gets the slot and opens the sink. When the first wakes up it still
  # has events to commit; it must end as superseded and commit none of them.
  first=$cp
  kill -STOP "$first"
  ended=$(q "SELECT count(*) FILTER (WHERE pg_terminate_backend(pid)) FROM pg_stat_replication WHERE application_name='pg-row-cdc'")
  [ "$ended" = 1 ] || fail "two: $ended walsenders were told to end instead of one"
  consumer_start second
  recovered "two, the second pipeline" 180
  kill -CONT "$first"
  for _ in $(seq 1 90); do
    kill -0 "$first" 2>/dev/null || break
    sleep 1
  done
  kill -0 "$first" 2>/dev/null && fail "two: the first pipeline is still running 90 s after it woke up"
  rc=0
  wait "$first" || rc=$?
  [ "$rc" != 0 ] && [ "$rc" != 86 ] || fail "two: the first pipeline ended with $rc"
  grep -q "superseded: another pipeline" "$logs/main" || fail "two: the first pipeline did not end as superseded"
  recovered "two" 180
  pass "two: a second pipeline opened the sink of a pipeline that was frozen; when that one woke up it ended as superseded (exit code $rc), and the second went on"
fi

# The load ends; everything it wrote has to arrive.
touch "$logs/stop"
wait "$loader" 2>/dev/null || :
grep -q FAILED "$logs/loads" && fail "a run of the load failed"
runs=$(grep -c '^load ' "$logs/loads")
total() { awk -v f="$1=" '{ for (i = 1; i <= NF; i++) if (index($i, f) == 1) s += substr($i, length(f) + 1) } END { print s + 0 }' "$logs/loads"; }
unknown=$(total unknown)
reconnects=$(total reconnects)
[ "$(q "SELECT count(*) FROM pg_prepared_xacts")" = 0 ] || fail "a prepared transaction is left on the source"
recovered "end of the load" 300

if wants big; then
  # One transaction of BIG_ROWS rows arrives while the broker is frozen: its connections stay
  # open and nothing is answered, for longer than a call of the sink may take (30 s). What
  # the pipeline has read and cannot hand on must not make it grow, and neither must the
  # transaction itself once the broker answers again.
  docker pause "$K" >/dev/null
  q "INSERT INTO orders(customer,total_cents) SELECT 'big', g FROM generate_series(1,$BIG_ROWS) g"
  n=$(restarts)
  max=0
  frozen=yes
  started=$(date +%s)
  target=$(q "SELECT pg_current_wal_lsn()")
  while :; do
    alive || {
      docker unpause "$K" >/dev/null 2>&1 || :
      fail "big: the pipeline ended"
    }
    rss=$(ps -o rss= -p "$cp" 2>/dev/null | tr -d ' ' || :)
    [ -n "$rss" ] && [ "$rss" -gt "$max" ] && max=$rss
    waited=$(($(date +%s) - started))
    if [ "$frozen" = yes ]; then
      if [ "$waited" -ge "$FREEZE_SECS" ]; then
        docker unpause "$K" >/dev/null
        frozen=no
        max_frozen=$max
      fi
    else
      at=$(position)
      [ -n "$at" ] && [ "$(q "SELECT '$at'::pg_lsn >= '$target'::pg_lsn")" = t ] && break
    fi
    [ "$waited" -le 900 ] || fail "big: not stored within 900 s"
    sleep 1
  done
  [ "$max" -lt $((RSS_LIMIT_MB * 1024)) ] || fail "big: peak RSS $((max / 1024)) MB, the bound is $RSS_LIMIT_MB MB"
  pass "big: $BIG_ROWS rows in one transaction while the broker was frozen for $FREEZE_SECS s; stored $waited s after the transaction, $(($(restarts) - n)) restarts; peak RSS $((max_frozen / 1024)) MB while frozen, $((max / 1024)) MB in all"
fi

alive || fail "the pipeline ended"
kill -TERM "$cp"
wait "$cp" || fail "the pipeline did not stop cleanly"
rc=0
"$bin/verifier" kafka >"$logs/kafka" 2>"$logs/kafka.err" || rc=$?
[ "$rc" = 0 ] || fail "the verifier reports the Kafka sink (exit code $rc): $(grep '^kafka ' "$logs/kafka" || tail -1 "$logs/kafka.err")"
[ "$(qs "SELECT count(*) FROM row_events WHERE event::text LIKE '%open-at-restart%'")" = 0 ] ||
  fail "the sink has an event of the transaction that was open when the source restarted"
"$bin/verifier" events --wait 0 >"$logs/events" 2>&1 || fail "the events differ from the reference"
upto=$(sed -n 's/^events .* upto=\([^ ]*\) .*/\1/p' "$logs/events")
[ "$(q "SELECT '$upto'::pg_lsn >= '$target'::pg_lsn")" = t ] || fail "the events were compared up to $upto, the writes ended at $target"
"$bin/verifier" state >"$logs/state" 2>&1 || fail "the state differs"
# shellcheck disable=SC2046
"$bin/verifier" schemas $(ls "$logs"/journal.[0-9]*) >"$logs/schemas" 2>&1 || fail "the record of the schemas is not right"
# shellcheck disable=SC2046
"$bin/verifier" journal $(ls "$logs"/journal.[0-9]*) >"$logs/journal.out" 2>&1 || fail "the events differ from the journal"
[ "$(q "SELECT count(*) FROM pg_replication_slots")" = 1 ] || fail "the reference slot is left"
pass "load: $runs runs, $reconnects reconnects of its sessions, $unknown transactions with unknown outcome; the pipeline restarted $(restarts) times"
pass "$(grep '^kafka ' "$logs/kafka")"
pass "$(grep '^state ' "$logs/state")"
pass "$(grep '^events ' "$logs/events")"
pass "$(grep '^journal ' "$logs/journal.out")"
pass "$(grep '^schemas ' "$logs/schemas")"

if wants snapshot; then
  # Every table is read again into a sink that is in use, in small chunks and through a
  # narrow connection to the broker, so that the faults come while tables are being read.
  begun() { grep -c "snapshot of a table begins" "$logs/snap" || :; }
  # reading LABEL COUNT SECONDS: more tables than COUNT were begun, and the snapshot is not done.
  reading() {
    for _ in $(seq 1 "$3"); do
      alive || fail "snapshot, $1: the pipeline ended"
      [ "$(begun)" -gt "$2" ] && break
      sleep 1
    done
    [ "$(begun)" -gt "$2" ] || fail "snapshot, $1: no table was begun within $3 s"
    sleep 3
    if grep -q "snapshot done" "$logs/snap"; then fail "snapshot, $1: the tables were read before the fault; a lower SNAP_RATE or more SNAP_ROWS make it last"; fi
  }
  q "INSERT INTO orders(customer,total_cents) SELECT 'again', g FROM generate_series(1,$SNAP_ROWS) g"
  CDC_SNAPSHOT_CHUNK_BLOCKS=8 consumer_start snap
  recovered "snapshot, before the request" 300
  # The pipeline that runs is committing while the request is made: the request reads the
  # sink's position and opens the sink after that, and must not fail when the position
  # moved in between (it did in CI, with one idle commit).
  (while :; do q "INSERT INTO orders(customer,total_cents) VALUES ('during-request', 1)" >/dev/null 2>&1; done) &
  writer=$!
  pids="$pids $writer"
  sleep 2
  "$bin/cdc" snapshot --all >"$logs/ask.out" 2>"$logs/ask" || fail "snapshot: the request was refused: $(tail -n 1 "$logs/ask" | cut -c1-300)"
  again=$(grep -c "the sink could not be opened for the request; once more" "$logs/ask" || :)
  kill "$writer" 2>/dev/null || :
  wait "$writer" 2>/dev/null || :
  asked=$(wc -l <"$logs/ask.out" | tr -d ' ')
  # The pipeline that runs learns of the request at its next commit.
  q "INSERT INTO orders(customer,total_cents) VALUES ('after-request', 1)"
  for _ in $(seq 1 60); do
    alive || break
    sleep 1
  done
  if alive; then fail "snapshot: the pipeline that ran did not end"; fi
  wait "$cp" 2>/dev/null || :
  grep -q "superseded: another pipeline" "$logs/snap" || fail "snapshot: the pipeline that ran did not end as superseded"
  toxic sink slow bandwidth upstream "{\"rate\":$SNAP_RATE}"
  CDC_SNAPSHOT_CHUNK_BLOCKS=8 consumer_start snap
  reading "kill" 0 120
  kill -9 "$cp"
  wait "$cp" 2>/dev/null || :
  killed_at=$(begun)
  CDC_SNAPSHOT_CHUNK_BLOCKS=8 consumer_start snap
  reading "broker restart" "$killed_at" 180
  n=$(grep -c restarting "$logs/snap" || :)
  docker restart -t 20 "$K" >/dev/null
  broker_wait || fail "snapshot: the broker did not come back"
  if grep -q "snapshot done" "$logs/snap"; then fail "snapshot: the tables were read before the broker was back"; fi
  heal sink slow
  for _ in $(seq 1 900); do
    alive || fail "snapshot: the pipeline ended after the broker was restarted"
    grep -q "snapshot done" "$logs/snap" && break
    sleep 1
  done
  grep -q "snapshot done" "$logs/snap" || fail "snapshot: the tables were not read within 900 s"
  recovered "snapshot" 300
  kill -TERM "$cp"
  wait "$cp" || fail "snapshot: the pipeline did not stop cleanly"
  rc=0
  "$bin/verifier" kafka >"$logs/kafka2" 2>"$logs/kafka2.err" || rc=$?
  [ "$rc" = 0 ] || fail "snapshot: the verifier reports the Kafka sink (exit code $rc): $(grep '^kafka ' "$logs/kafka2" || tail -1 "$logs/kafka2.err")"
  "$bin/verifier" snapshot >"$logs/snapshot" 2>&1 || fail "snapshot: the snapshots are not in order: $(grep '^snapshot ' "$logs/snapshot")"
  case "$(grep '^snapshot ' "$logs/snapshot") " in
  *" tables=$asked done=$asked "*) ;;
  *) fail "snapshot: $asked tables were asked for: $(grep '^snapshot ' "$logs/snapshot")" ;;
  esac
  "$bin/verifier" state >"$logs/state2" 2>&1 || fail "snapshot: the state differs after the tables were read again"
  given_up=$(qs "SELECT count(*) FILTER (WHERE event->>'op' = 'SNAPSHOT_BEGIN') - count(*) FILTER (WHERE event->>'op' = 'SNAPSHOT_END') FROM row_events")
  [ "$given_up" -ge 1 ] || fail "snapshot: no table was being read when the pipeline was killed or the broker restarted ($given_up beginnings without an end)"
  pass "snapshot: $asked tables asked for again while the pipeline committed (the request opened the sink $((again + 1)) time(s)); the pipeline killed and the broker restarted while they were read at $SNAP_RATE kB/s ($given_up snapshots of a table given up, $(($(grep -c restarting "$logs/snap" || :) - n)) restarts of the pipeline after the broker's)"
  pass "$(grep '^kafka ' "$logs/kafka2")"
  pass "$(grep '^snapshot ' "$logs/snapshot")"
  pass "$(grep '^state ' "$logs/state2")"
fi
echo "ALL PASS: $ONLY (format $FORMAT)"
