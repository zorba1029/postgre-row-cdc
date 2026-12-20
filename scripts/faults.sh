#!/bin/sh
# Completion condition 8 of notes/v0.4-spec.md, and the proxy part of condition 5: the load
# generator writes without a break while the pipeline is killed, the servers are restarted and
# the network between the pipeline and each server is disturbed; afterwards the three
# comparisons of the verifier must find nothing.
#
# The pipeline reaches source and sink through a Toxiproxy container; the load generator, the
# verifier and the script itself connect directly. Uses its own throw-away containers on ports
# 55435 (source), 55445 (sink), 55455 and 55456 (the two proxies), 55457 (Toxiproxy's API);
# the lab is not touched. About 12 minutes.
#   LOAD_SEED=1       seed of the first run of the load; each further run adds one
#   ONLY="crash net"  parts to run: crash servers down net (default: all)
set -eu
C=pg-row-cdc-faults
SOURCE_PORT=55435
SINK_PORT=55445
PROXY_SOURCE_PORT=55455
PROXY_SINK_PORT=55456
API_PORT=55457
LOAD_SEED=${LOAD_SEED:-1}
ONLY=${ONLY:-"crash servers down net"}
bin=./target/debug
. scripts/pair.sh
logs=$(mktemp -d)
pids=""
# The pipeline's decisions are in its debug lines; a failure here is rare and hard to repeat.
export RUST_LOG=${RUST_LOG:-info,cdc_engine=debug,source_postgres=debug,cdc=debug}

pass() { echo "PASS  $*"; }
fail() {
  echo "FAIL  $*"
  # The whole record of the run, for what the last lines do not explain.
  rm -rf target/faults-logs
  cp -R "$logs" target/faults-logs 2>/dev/null && echo "logs kept in target/faults-logs"
  for f in "$logs"/main "$logs"/loads "$logs"/loads.err "$logs"/state "$logs"/events "$logs"/journal.out; do
    [ -e "$f" ] || continue
    echo "--- $f"
    grep -v "DEBUG\|sink: stored" "$f" | tail -n 8 | cut -c1-400
  done
  exit 1
}
cleanup() {
  touch "$logs/stop"
  for p in $pids; do kill -9 "$p" 2>/dev/null || :; done
  # The run of the load that was under way when its loop was killed.
  pkill -9 -f "producer load .* --journal $logs/" 2>/dev/null || :
  proxy_stop
  pair_stop
  rm -rf "$logs"
}
trap cleanup EXIT
wants() { case " $ONLY " in *" $1 "*) return 0 ;; esac; return 1; }

# The pipeline, through the proxies.
consumer_start() { # [args]
  CDC_SOURCE_URL=$PROXY_SOURCE_URL CDC_SINK_URL=$PROXY_SINK_URL "$bin/cdc" "$@" >>"$logs/main" 2>&1 &
  cp=$!
  pids="$pids $cp"
}
alive() { kill -0 "$cp" 2>/dev/null; }
restarts() { grep -c restarting "$logs/main" || :; }
position() { qs "SELECT end_lsn FROM row_checkpoint"; }

# recovered LABEL SECONDS: the sink becomes complete up to where the source's WAL ends now.
# The load keeps writing, so this is progress past the fault, not the end of the work.
recovered() {
  target=$(q "SELECT pg_current_wal_lsn()")
  for _ in $(seq 1 "$2"); do
    alive || fail "$1: the pipeline ended"
    [ "$(qs "SELECT end_lsn >= '$target'::pg_lsn FROM row_checkpoint" 2>/dev/null)" = t ] && return 0
    sleep 1
  done
  fail "$1: the sink did not reach $target within $2 s (it is at $(position))"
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

pair_start -c wal_sender_timeout=10s -c logical_decoding_work_mem=64kB -c max_prepared_transactions=20 \
  -c deadlock_timeout=100ms 2>/dev/null || fail "databases did not start"
proxy_start || fail "the proxies did not start"

# The reference of the event-by-event comparison starts before anything is written.
"$bin/verifier" reference start >"$logs/reference" 2>&1 || fail "the reference slot was not created"
load_loop &
pids="$pids $!"
loader=$!
sleep 3

if wants crash; then
  # The pipeline dies at each of the four points, and once by a signal with a new one
  # started at once.
  for point in before-sink mid-sink after-sink after-feedback; do
    rc=0
    CDC_SOURCE_URL=$PROXY_SOURCE_URL CDC_SINK_URL=$PROXY_SINK_URL "$bin/cdc" --crash-at "$point" >>"$logs/main" 2>&1 || rc=$?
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
  # How many were told to end, and what is there afterwards: this check has failed twice
  # (notes/dev-log-v0.4.md Step 10, notes/dev-log-v0.5.md Step 5) without saying which.
  # `recovered` is true as soon as the sink has everything, which the pipeline killed above
  # may have stored already: the one started after it may not be streaming yet, and then
  # there is no walsender to end (seen in CI: 0 were told to end, and the walsender found
  # afterwards had started a second later). Wait for it.
  t=0
  until [ "$(q "SELECT count(*) FROM pg_stat_replication WHERE application_name='pg-row-cdc' AND state='streaming'")" = 1 ]; do
    t=$((t + 1))
    [ "$t" -le 60 ] || fail "walsender: the pipeline did not start streaming in 30 s"
    sleep 0.5
  done
  ended=$(q "SELECT count(*) FILTER (WHERE pg_terminate_backend(pid)) FROM pg_stat_replication WHERE application_name='pg-row-cdc'")
  [ "$ended" = 1 ] || fail "walsender: $ended were told to end instead of one"
  noticed "walsender" "$n" 20 || fail "walsender: its end was not noticed ($ended told to end at $(date -u +%H:%M:%S) minus 20 s; walsenders now: $(q "SELECT coalesce(string_agg(pid || ' ' || coalesce(application_name, '-') || ' ' || coalesce(state, '-') || ' ' || coalesce(wait_event, '-') || ' started ' || backend_start::time(0), ', '), 'none') FROM pg_stat_activity WHERE backend_type = 'walsender'"))"
  recovered "walsender" 120
  # A transaction that has written to the table is open when the source goes down, besides
  # whatever the sessions of the load have open. Nothing of it may reach the sink.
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
  n=$(restarts)
  docker restart -t 5 "$S" >/dev/null
  pg_wait "$S" row_sink || fail "sink restart: the sink did not come back"
  noticed "sink restart" "$n" 30 || fail "sink restart: not noticed"
  recovered "sink restart" 180
  pass "servers: walsender ended, source restarted with $open transactions open, sink restarted; $(restarts) restarts so far"
fi

if wants down; then
  # The sink cannot be reached for a minute; the source keeps the WAL meanwhile.
  n=$(restarts)
  lines=$(wc -l <"$logs/main")
  api POST /proxies/sink '{"enabled":false}'
  sleep 60
  alive || fail "down: the pipeline ended while the sink was away"
  [ "$(restarts)" -gt $((n + 2)) ] || fail "down: the pipeline did not keep trying ($n -> $(restarts) restarts)"
  kept=$(tail -n "+$((lines + 1))" "$logs/main" | grep "the source keeps the WAL" | sed -n 's/.*behind_bytes=\([0-9]*\).*/\1/p' | sort -n | tail -1)
  [ "${kept:-0}" -gt 0 ] || fail "down: the log does not say how much WAL the source keeps"
  api POST /proxies/sink '{"enabled":true}'
  recovered "down" 180
  pass "down: sink unreachable for 60 s, the pipeline kept trying; the log reported up to $kept bytes of WAL kept"
fi

if wants net; then
  for side in source sink; do
    # Nothing gets through in either direction, then in one direction only. The limits are
    # 10 s of silence from the source and 30 s for a call of the sink.
    for streams in "upstream downstream" "upstream" "downstream"; do
      n=$(restarts)
      for stream in $streams; do toxic "$side" "silent-$stream" timeout "$stream" "$SILENT"; done
      noticed "$side silent ($streams)" "$n" 60 || {
        for stream in $streams; do heal "$side" "silent-$stream"; done
        fail "$side silent ($streams): not noticed within 60 s"
      }
      sleep 10
      alive || fail "$side silent ($streams): the pipeline ended"
      for stream in $streams; do heal "$side" "silent-$stream"; done
      recovered "$side silent ($streams)" 180
    done
    # Slow, but working: every packet 300 ms late, then 20 kB a second.
    toxic "$side" late-up latency upstream '{"latency":300,"jitter":100}'
    toxic "$side" late-down latency downstream '{"latency":300,"jitter":100}'
    sleep 20
    alive || fail "$side latency: the pipeline ended"
    heal "$side" late-up
    heal "$side" late-down
    recovered "$side latency" 180
    toxic "$side" narrow-up bandwidth upstream '{"rate":20}'
    toxic "$side" narrow-down bandwidth downstream '{"rate":20}'
    sleep 20
    alive || fail "$side bandwidth: the pipeline ended"
    heal "$side" narrow-up
    heal "$side" narrow-down
    recovered "$side bandwidth" 180
    # Every connection is reset as soon as data arrives on it.
    n=$(restarts)
    toxic "$side" reset reset_peer downstream '{"timeout":0}'
    noticed "$side reset" "$n" 30 || {
      heal "$side" reset
      fail "$side reset: not noticed"
    }
    sleep 5
    heal "$side" reset
    recovered "$side reset" 180
    pass "net $side: silent both ways, one way each, 300 ms late, 20 kB/s, reset; $(restarts) restarts so far"
  done
fi

# The load ends; everything it wrote has to arrive.
touch "$logs/stop"
wait "$loader" 2>/dev/null || :
grep -q FAILED "$logs/loads" && fail "a run of the load failed"
runs=$(grep -c '^load ' "$logs/loads")
# total FIELD: the sum of a field over the result lines of all runs.
total() { awk -v f="$1=" '{ for (i = 1; i <= NF; i++) if (index($i, f) == 1) s += substr($i, length(f) + 1) } END { print s + 0 }' "$logs/loads"; }
unknown=$(total unknown)
reconnects=$(total reconnects)
[ "$(q "SELECT count(*) FROM pg_prepared_xacts")" = 0 ] || fail "a prepared transaction is left on the source"
[ "$(qs "SELECT count(*) FROM row_events WHERE event::text LIKE '%open-at-restart%'")" = 0 ] ||
  fail "the sink has an event of the transaction that was open when the source restarted"
alive || fail "the pipeline ended"
"$bin/verifier" events --wait 180 >"$logs/events" 2>&1 || fail "the events differ from the reference"
kill -TERM "$cp"
wait "$cp" || fail "the pipeline did not stop cleanly"
"$bin/verifier" state >"$logs/state" 2>&1 || fail "the state differs"
# shellcheck disable=SC2046
"$bin/verifier" schemas $(ls "$logs"/journal.[0-9]*) >"$logs/schemas" 2>&1 || fail "the record of the schemas is not right"
# shellcheck disable=SC2046
"$bin/verifier" journal $(ls "$logs"/journal.[0-9]*) >"$logs/journal.out" 2>&1 || fail "the events differ from the journal"
[ "$(q "SELECT count(*) FROM pg_replication_slots")" = 1 ] || fail "the reference slot is left"
pass "load: $runs runs, $reconnects reconnects of its sessions, $unknown transactions with unknown outcome; the pipeline restarted $(restarts) times"
pass "$(grep '^state ' "$logs/state")"
pass "$(grep '^events ' "$logs/events")"
pass "$(grep '^journal ' "$logs/journal.out")"
pass "$(grep '^schemas ' "$logs/schemas")"
echo "ALL PASS: $ONLY"
