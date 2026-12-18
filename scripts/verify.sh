#!/bin/sh
# Checks completion conditions 2-9 of notes/v0.2-spec.md in streaming mode.
# Uses its own throw-away PostgreSQL container on port 55433; the lab database is not touched.
#   BIG_ROWS=1000000  rows of the single large transaction (condition 9)
#   ROUNDS=12         crash rounds (condition 3)
#   RSS_LIMIT_MB=100  memory bound for condition 9
#   ONLY="4 6"        run only these conditions
set -eu
C=pg-row-cdc-verify
BIG_ROWS=${BIG_ROWS:-1000000}
ROUNDS=${ROUNDS:-12}
RSS_LIMIT_MB=${RSS_LIMIT_MB:-100}
ONLY=${ONLY:-"4 6 5 stop 3 9 8 7"}
export DATABASE_URL=postgresql://postgres:local_only@127.0.0.1:55433/row_lab
bin=./target/debug
logs=$(mktemp -d)
pids=""

q() { docker exec -i $C psql -XAtq -v ON_ERROR_STOP=1 -U postgres -d row_lab -c "$1"; }
pass() { echo "PASS  $*"; }
fail() {
  echo "FAIL  $*"
  for f in "$logs"/*; do echo "--- $f"; tail -n 5 "$f"; done
  exit 1
}
cleanup() {
  for p in $pids; do kill -9 "$p" 2>/dev/null || :; done
  docker stop $C >/dev/null 2>&1 || :
  rm -rf "$logs"
}
trap cleanup EXIT

# Starts a fresh database; arguments are extra server settings.
pg_start() {
  docker stop $C >/dev/null 2>&1 || :
  docker run -d --rm --name $C -p 127.0.0.1:55433:5432 -e POSTGRES_PASSWORD=local_only \
    -e POSTGRES_DB=row_lab postgres:17-alpine postgres -c wal_level=logical "$@" >/dev/null
  pg_wait
  "$bin/consumer" setup
  q "CREATE TABLE other(x int)"
}
pg_wait() {
  for _ in $(seq 1 60); do
    if q "SELECT 1" >/dev/null 2>&1; then sleep 1; q "SELECT 1" >/dev/null 2>&1 && return 0; fi
    sleep 1
  done
  fail "database did not start"
}
consumer_start() { # name [args]
  name=$1
  shift
  "$bin/consumer" "$@" >"$logs/$name" 2>&1 &
  cp=$!
  pids="$pids $cp"
}
alive() { kill -0 "$cp" 2>/dev/null; }
events() { q "SELECT count(*) FROM row_events"; }
wait_events() { # count seconds
  for _ in $(seq 1 "$2"); do
    [ "$(events)" -ge "$1" ] && return 0
    sleep 1
  done
  return 1
}
# Condition 2: replaying row_events gives exactly the rows of public.orders.
state_ok() { [ -z "$(docker exec -i $C psql -XAtq -U postgres -d row_lab <sql/state-check.sql)" ]; }
flush_is_checkpoint() {
  [ "$(q "SELECT confirmed_flush_lsn = end_lsn FROM pg_replication_slots JOIN row_checkpoint USING(slot_name)")" = t ]
}
walsender() { q "SELECT pid FROM pg_stat_replication WHERE application_name='pg-row-cdc'"; }
restarts() { grep -c restarting "$logs/$1" || :; }
wants() { case " $ONLY " in *" $1 "*) return 0 ;; esac; return 1; }

c4() { # the slot advances while the published table is quiet
  before=$(q "SELECT confirmed_flush_lsn FROM pg_replication_slots")
  q "INSERT INTO other SELECT generate_series(1,5000)"
  sleep 13
  [ "$(q "SELECT confirmed_flush_lsn > '$before' FROM pg_replication_slots")" = t ] || fail "4 slot did not advance"
  flush_is_checkpoint || fail "4 slot and checkpoint differ"
  pass "4 idle advance: slot moved from $before to $(q "SELECT confirmed_flush_lsn FROM pg_replication_slots") with no row events"
}

c6() { # recovery after a lost connection
  n=$(events)
  q "SELECT pg_terminate_backend($(walsender))" >/dev/null
  "$bin/producer" create after-walsender 1 >/dev/null
  wait_events $((n + 1)) 15 || fail "6 no recovery after walsender termination"
  q "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE application_name='pg-row-cdc-sink'" >/dev/null
  "$bin/producer" create after-sink 1 >/dev/null
  wait_events $((n + 2)) 15 || fail "6 no recovery after sink termination"
  docker restart -t 5 $C >/dev/null
  pg_wait
  "$bin/producer" create after-restart 1 >/dev/null
  wait_events $((n + 3)) 40 || fail "6 no recovery after database restart"
  alive || fail "6 consumer exited"
  [ "$(restarts main)" -ge 3 ] || fail "6 expected three restarts"
  state_ok || fail "6 state differs"
  pass "6 reconnect: recovered from walsender, sink and database restart ($(restarts main) restarts)"
}

c5() { # the connection survives a sink that is stuck longer than wal_sender_timeout (5 s)
  n=$(events)
  sender=$(walsender)
  r=$(restarts main)
  echo "BEGIN; LOCK TABLE row_events IN SHARE MODE; SELECT pg_sleep(15); COMMIT;" |
    docker exec -i $C psql -Xq -U postgres -d row_lab >/dev/null 2>&1 &
  sleep 1
  q "INSERT INTO orders(customer,total_cents) SELECT 'backpressure', g FROM generate_series(1,30000) g"
  sleep 11
  [ "$(events)" = "$n" ] || fail "5 sink was not blocked"
  [ "$(walsender)" = "$sender" ] || fail "5 connection was replaced while the sink was blocked"
  wait_events $((n + 30000)) 120 || fail "5 did not catch up"
  [ "$(walsender)" = "$sender" ] && [ "$(restarts main)" = "$r" ] || fail "5 connection did not survive"
  state_ok || fail "5 state differs"
  pass "5 backpressure: sink blocked 15 s, same connection, 30000 rows stored afterwards"
}

cstop() { # SIGTERM stores what is complete and reports it
  kill -TERM "$cp"
  wait "$cp" || fail "stop exit code $?"
  flush_is_checkpoint || fail "stop final position was not reported"
  [ "$(q "SELECT active FROM pg_replication_slots")" = f ] || fail "stop slot still active"
  pass "graceful stop: exit 0, slot position equals checkpoint"
}

c3() { # no loss, duplicate or reordering whatever the moment of death
  "$bin/producer" demo 20 >/dev/null 2>&1 &
  load1=$!
  "$bin/producer" demo 35 >/dev/null 2>&1 &
  load2=$!
  pids="$pids $load1 $load2"
  i=0
  crash_points="before-sink mid-sink after-sink after-feedback kill kill"
  while [ $i -lt "$ROUNDS" ]; do
    for point in $crash_points; do
      [ $i -lt "$ROUNDS" ] || break
      i=$((i + 1))
      if [ "$point" = kill ]; then
        consumer_start "crash$i"
        sleep "0.$((i * 37 % 9 + 1))"
        kill -9 "$cp" 2>/dev/null || :
        wait "$cp" 2>/dev/null || :
      else
        rc=0
        "$bin/consumer" --crash-at "$point" >"$logs/crash$i" 2>&1 || rc=$?
        [ "$rc" = 86 ] || fail "3 --crash-at $point exited with $rc"
      fi
      q "INSERT INTO orders(customer,total_cents) SELECT 'burst$i', g FROM generate_series(1,200) g"
    done
  done
  kill "$load1" "$load2"
  wait "$load1" "$load2" 2>/dev/null || :
  "$bin/consumer" --once >"$logs/final" 2>&1 || fail "3 final run failed"
  state_ok || fail "3 state differs after $ROUNDS crashes"
  flush_is_checkpoint || fail "3 slot and checkpoint differ"
  pass "3 crash safety: $ROUNDS crashes under load, $(events) events, state identical"
}

c9() { # one large transaction does not grow memory
  n=$(events)
  q "INSERT INTO orders(customer,total_cents) SELECT 'big', g FROM generate_series(1,$BIG_ROWS) g"
  RUST_LOG=warn "$bin/consumer" --once >"$logs/big" 2>&1 & # a million event lines are not written
  cp=$!
  pids="$pids $cp"
  max=0
  started=$(date +%s)
  while kill -0 "$cp" 2>/dev/null; do
    rss=$(ps -o rss= -p "$cp" 2>/dev/null | tr -d ' ' || :)
    [ -n "$rss" ] && [ "$rss" -gt "$max" ] && max=$rss
    sleep 1
  done
  wait "$cp" || fail "9 consumer failed"
  [ "$(events)" = $((n + BIG_ROWS)) ] || fail "9 expected $BIG_ROWS new events"
  [ "$max" -lt $((RSS_LIMIT_MB * 1024)) ] || fail "9 peak RSS $((max / 1024)) MB"
  state_ok || fail "9 state differs"
  pass "9 large transaction: $BIG_ROWS rows in $(($(date +%s) - started)) s, peak RSS $((max / 1024)) MB"
}

c8() { # refuses to start when the slot is ahead of the checkpoint
  "$bin/producer" create skipped 1 >/dev/null
  q "SELECT pg_replication_slot_advance('row_lab_slot', pg_current_wal_lsn())" >/dev/null
  rc=0
  "$bin/consumer" --once >"$logs/ahead" 2>&1 || rc=$?
  [ "$rc" != 0 ] && [ "$rc" != 86 ] || fail "8 started although the slot is ahead"
  grep -q "ahead of the sink checkpoint" "$logs/ahead" || fail "8 wrong message"
  [ "$(restarts ahead)" = 0 ] || fail "8 retried"
  pass "8 start check: refused, slot ahead of checkpoint"
}

c7() { # an invalidated slot ends the process instead of a retry loop
  pg_start -c max_slot_wal_keep_size=1MB
  consumer_start lost
  sleep 2
  # Hold the sink so the slot cannot advance, then produce more WAL than the slot may keep.
  echo "BEGIN; LOCK TABLE row_events, row_checkpoint IN SHARE MODE; SELECT pg_sleep(20); COMMIT;" |
    docker exec -i $C psql -Xq -U postgres -d row_lab >/dev/null 2>&1 &
  sleep 1
  "$bin/producer" create stuck 1 >/dev/null
  q "INSERT INTO other SELECT generate_series(1,600000)"
  q "CHECKPOINT"
  status=$(q "SELECT wal_status FROM pg_replication_slots")
  [ "$status" = lost ] || fail "7 slot was not invalidated (wal_status=$status)"
  for _ in $(seq 1 40); do
    alive || break
    sleep 1
  done
  alive && fail "7 consumer kept running with an invalidated slot"
  rc=0
  wait "$cp" || rc=$?
  [ "$rc" != 0 ] || fail "7 exit code 0"
  grep -q "invalidated" "$logs/lost" || fail "7 wrong message"
  rc=0
  "$bin/consumer" --once >"$logs/lost2" 2>&1 || rc=$?
  [ "$rc" != 0 ] && grep -q "invalidated" "$logs/lost2" || fail "7 restart was not refused"
  pass "7 slot invalidation: running consumer exited with $rc, restart refused"
}

pg_start -c wal_sender_timeout=5s
consumer_start main
sleep 2
alive || fail "consumer did not start"
for c in 4 6 5; do
  if wants $c; then c$c; fi
done
if wants stop; then cstop; else
  kill -TERM "$cp"
  wait "$cp" || :
fi
for c in 3 9 8 7; do
  if wants $c; then c$c; fi
done
echo "ALL PASS: $ONLY"
