#!/bin/sh
# Checks completion conditions 2-9 of notes/v0.2-spec.md with source and sink in different
# PostgreSQL servers, and conditions 1, 2, 3, 4 and 6 of notes/v0.4-spec.md: nothing of the
# pipeline is stored in the source (sep), the pipeline's role may replicate and read the
# published tables (for a snapshot, notes/v0.7-spec.md 3.3), nothing else, and owns nothing (role), an idle pipeline makes the source write no WAL (i7), a sink that
# does not fit the source is refused (match), one pipeline per slot (one); condition 2 of
# notes/v0.5-spec.md: logical messages do not stop the pipeline (msg); conditions 4 to 7:
# types come back as they went in, several tables in one transaction, keys and values that
# are not delivered, TRUNCATE (multi); conditions 8 and 9: a changed schema is a new version,
# once, wherever the pipeline dies (ddl), and the load changes schemas (load).
# The pipeline connects to the source as cdc_replicator in every condition.
# Uses its own throw-away containers on ports 55433 (source) and 55443 (sink); the lab is not touched.
#   BIG_ROWS=1000000  rows of the single large transaction (condition 9)
#   ROUNDS=12         crash rounds (condition 3)
#   RSS_LIMIT_MB=100  memory bound for condition 9
#   QUIET_SECS=600    how long the idle pipeline is watched for a false restart (quiet)
#   LOAD_SEED=1  LOAD_SESSIONS=6  LOAD_TRANSACTIONS=300  LOAD_BIG_ROWS=20000   the workload (load)
#   ONLY="4 6"        run only these conditions (i7 alone takes three minutes)
set -eu
C=pg-row-cdc-verify
BIG_ROWS=${BIG_ROWS:-1000000}
ROUNDS=${ROUNDS:-12}
RSS_LIMIT_MB=${RSS_LIMIT_MB:-100}
QUIET_SECS=${QUIET_SECS:-600}
ONLY=${ONLY:-"4 msg 6 5 stop 3 9 match one 8 7 hang quiet multi ddl load i7"}
LOAD_SEED=${LOAD_SEED:-1}
LOAD_SESSIONS=${LOAD_SESSIONS:-6}
LOAD_TRANSACTIONS=${LOAD_TRANSACTIONS:-300}
LOAD_BIG_ROWS=${LOAD_BIG_ROWS:-20000}
SOURCE_PORT=55433
SINK_PORT=55443
bin=./target/debug
. scripts/pair.sh
logs=$(mktemp -d)
pids=""

pass() { echo "PASS  $*"; }
fail() {
  echo "FAIL  $*"
  for f in "$logs"/*; do echo "--- $f"; tail -n 5 "$f"; done
  exit 1
}
cleanup() {
  for p in $pids; do kill -9 "$p" 2>/dev/null || :; done
  pair_stop
  rm -rf "$logs"
}
trap cleanup EXIT

# Starts a fresh source and sink; arguments are extra server settings of the source.
pg_start() {
  pair_start "$@" || fail "databases did not start"
  q "CREATE TABLE other(x int)"
}
consumer_start() { # name [args]
  name=$1
  shift
  "$bin/cdc" "$@" >"$logs/$name" 2>&1 &
  cp=$!
  pids="$pids $cp"
}
alive() { kill -0 "$cp" 2>/dev/null; }
events() { qs "SELECT count(*) FROM row_events"; }
wait_events() { # count seconds
  for _ in $(seq 1 "$2"); do
    [ "$(events)" -ge "$1" ] && return 0
    sleep 1
  done
  return 1
}
# Condition 2: every published table rebuilt from the sink's row_events equals the source's.
state_ok() { "$bin/verifier" state >"$logs/state" 2>&1; }
flush_is_checkpoint() {
  [ "$(q "SELECT confirmed_flush_lsn FROM pg_replication_slots WHERE slot_name='row_lab_slot'")" = \
    "$(qs "SELECT end_lsn FROM row_checkpoint WHERE slot_name='row_lab_slot'")" ]
}
# The pipeline stores nothing in the source (notes/v0.4-spec.md, condition 1).
source_is_clean() {
  [ "$(q "SELECT count(*) FROM pg_class WHERE relname IN ('row_events','row_checkpoint')")" = 0 ]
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

cmsg() { # logical messages are not row changes: the pipeline drops them and goes on (condition 2 of v0.5)
  n=$(events)
  r=$(restarts main)
  q "SELECT pg_logical_emit_message(false, 'lab', 'outside a transaction')" >/dev/null
  q "SELECT pg_logical_emit_message(true, 'lab', 'a transaction of its own')" >/dev/null
  q "BEGIN; SELECT pg_logical_emit_message(true, 'lab', 'before a row');
     INSERT INTO orders(customer,total_cents) VALUES ('with-message',1);
     SELECT pg_logical_emit_message(true, 'lab', 'after a row'); COMMIT" >/dev/null
  wait_events $((n + 1)) 15 || fail "msg: the row beside the messages was not stored"
  alive || fail "msg: the pipeline stopped at a logical message"
  [ "$(restarts main)" = "$r" ] || fail "msg: the pipeline restarted at a logical message"
  [ "$(events)" = $((n + 1)) ] || fail "msg: $(($(events) - n)) events for one row"
  state_ok || fail "msg state differs"
  pass "msg: four logical messages, in and outside transactions, were dropped; the row beside them was stored"
}

c6() { # recovery after a lost connection
  n=$(events)
  q "SELECT pg_terminate_backend($(walsender))" >/dev/null
  "$bin/producer" create after-walsender 1 >/dev/null
  wait_events $((n + 1)) 15 || fail "6 no recovery after walsender termination"
  qs "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE application_name='pg-row-cdc-sink'" >/dev/null
  "$bin/producer" create after-sink 1 >/dev/null
  wait_events $((n + 2)) 15 || fail "6 no recovery after sink termination"
  docker restart -t 5 "$C" >/dev/null
  pg_wait "$C" row_lab || fail "6 source did not come back"
  "$bin/producer" create after-restart 1 >/dev/null
  wait_events $((n + 3)) 40 || fail "6 no recovery after source restart"
  # Only the sink goes away; the source keeps running and keeps the WAL.
  docker restart -t 5 "$S" >/dev/null
  "$bin/producer" create during-sink-restart 1 >/dev/null
  pg_wait "$S" row_sink || fail "6 sink did not come back"
  wait_events $((n + 4)) 40 || fail "6 no recovery after sink restart"
  alive || fail "6 consumer exited"
  [ "$(restarts main)" -ge 4 ] || fail "6 expected four restarts"
  state_ok || fail "6 state differs"
  pass "6 reconnect: recovered from walsender, sink connection, source restart and sink restart ($(restarts main) restarts)"
}

c5() { # the connection survives a sink that is stuck longer than wal_sender_timeout (5 s)
  n=$(events)
  sender=$(walsender)
  r=$(restarts main)
  echo "BEGIN; LOCK TABLE row_events IN SHARE MODE; SELECT pg_sleep(15); COMMIT;" |
    docker exec -i "$S" psql -Xq -U postgres -d row_sink >/dev/null 2>&1 &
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
        "$bin/cdc" --crash-at "$point" >"$logs/crash$i" 2>&1 || rc=$?
        [ "$rc" = 86 ] || fail "3 --crash-at $point exited with $rc"
      fi
      q "INSERT INTO orders(customer,total_cents) SELECT 'burst$i', g FROM generate_series(1,200) g"
    done
  done
  kill "$load1" "$load2"
  wait "$load1" "$load2" 2>/dev/null || :
  "$bin/cdc" --once >"$logs/final" 2>&1 || fail "3 final run failed"
  state_ok || fail "3 state differs after $ROUNDS crashes"
  flush_is_checkpoint || fail "3 slot and checkpoint differ"
  pass "3 crash safety: $ROUNDS crashes under load, $(events) events, state identical"
}

c9() { # one large transaction does not grow memory
  n=$(events)
  q "INSERT INTO orders(customer,total_cents) SELECT 'big', g FROM generate_series(1,$BIG_ROWS) g"
  "$bin/cdc" --once >"$logs/big" 2>&1 & # default log level: one line for the transaction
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

# refused LABEL LOG TEXT: a run ends at once with TEXT, without a retry.
refused() {
  rc=0
  "$bin/cdc" --once >"$logs/$2" 2>&1 || rc=$?
  [ "$rc" != 0 ] && [ "$rc" != 86 ] || fail "match $1: the run started"
  grep -q "$3" "$logs/$2" || fail "match $1: wrong message"
  [ "$(restarts "$2")" = 0 ] || fail "match $1: retried"
}

cmatch() { # a sink that does not fit the source is refused
  qs "CREATE TABLE keep AS TABLE row_checkpoint"
  put_back() { qs "TRUNCATE row_checkpoint; INSERT INTO row_checkpoint TABLE keep"; }
  qs "TRUNCATE row_checkpoint"
  refused "empty sink" uninitialised "the sink is not initialised"
  put_back
  qs "UPDATE row_checkpoint SET system_identifier = '1'"
  refused "sink of another source" other "a different source"
  put_back
  qs "UPDATE row_checkpoint SET timeline = timeline + 1"
  refused "timeline" timeline "is on timeline"
  put_back
  # As after the source was taken back to an earlier state: its WAL ends before the checkpoint.
  qs "UPDATE row_checkpoint SET end_lsn = 'FFFF/0'"
  refused "source taken back" rewound "beyond the end of the source's WAL"
  put_back
  qs "DROP TABLE keep"
  # The source under another host name, given as the sink.
  CDC_SINK_URL=postgresql://postgres:local_only@localhost:$SOURCE_PORT/row_lab \
    refused "sink is the source" same "source and sink are the same database"
  # Without the publication the server would let the stream start and fail at the first
  # change. Under another name it is not there for the pipeline, and nothing else changes.
  q "ALTER PUBLICATION row_lab_pub RENAME TO row_lab_pub_away"
  refused "no publication" unpublished "the publication row_lab_pub does not exist on the source"
  q "ALTER PUBLICATION row_lab_pub_away RENAME TO row_lab_pub"
  "$bin/cdc" --once >"$logs/fits" 2>&1 || fail "match: a fitting sink was refused"
  state_ok || fail "match state differs"
  pass "match: refused an empty sink, a sink of another source, another timeline, a source taken back, the source as its own sink, and a source without the publication"
}

cone() { # one pipeline per slot and per sink
  consumer_start first
  sleep 2
  alive || fail "one: consumer did not start"
  t0=$(date +%s)
  rc=0
  "$bin/cdc" >"$logs/second" 2>&1 || rc=$?
  waited=$(($(date +%s) - t0))
  [ "$rc" != 0 ] || fail "one: a second pipeline ran"
  grep -q "in use by another connection" "$logs/second" || fail "one: wrong message"
  [ "$waited" -ge 25 ] || fail "one: the second pipeline gave up after $waited s"
  alive || fail "one: the first pipeline stopped"
  # A killed pipeline's connection may still be known to the server: the next start waits.
  kill -9 "$cp"
  wait "$cp" 2>/dev/null || :
  "$bin/cdc" --once >"$logs/after-kill" 2>&1 || fail "one: no start right after a kill"
  # Another pipeline opens the sink while this one is running: this one must end.
  consumer_start old
  sleep 2
  qs "UPDATE row_checkpoint SET generation = generation + 1, owner = 'another-pipeline'"
  "$bin/producer" create fenced 1 >/dev/null
  for _ in $(seq 1 15); do
    alive || break
    sleep 1
  done
  alive && fail "one: a superseded pipeline kept running"
  rc=0
  wait "$cp" || rc=$?
  [ "$rc" != 0 ] || fail "one: a superseded pipeline ended with code 0"
  grep -q "superseded" "$logs/old" || fail "one: wrong message for a superseded pipeline"
  [ "$(restarts old)" = 0 ] || fail "one: a superseded pipeline retried"
  "$bin/cdc" --once >"$logs/takeover" 2>&1 || fail "one: the next pipeline did not start"
  # Superseded while there is nothing to commit, then restarted for another reason (its sink
  # connections are closed): it must end, not open the sink again and take it back.
  consumer_start idle-old
  sleep 2
  qs "UPDATE row_checkpoint SET generation = generation + 1, owner = 'another-pipeline'"
  taken=$(qs "SELECT generation FROM row_checkpoint")
  qs "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE application_name LIKE 'pg-row-cdc-sink%'" >/dev/null
  # An idle pipeline uses its sink at the next idle advance, at most 10 s away, and there is
  # an idle advance only when the source's WAL has moved: write something unpublished.
  q "INSERT INTO other SELECT generate_series(1,100)"
  for _ in $(seq 1 40); do
    alive || break
    sleep 1
  done
  alive && fail "one: a pipeline superseded while idle kept running"
  rc=0
  wait "$cp" || rc=$?
  [ "$rc" != 0 ] || fail "one: a pipeline superseded while idle ended with code 0"
  grep -q "superseded" "$logs/idle-old" || fail "one: wrong message for a pipeline superseded while idle"
  [ "$(qs "SELECT generation FROM row_checkpoint")" = "$taken" ] || fail "one: the superseded pipeline opened the sink again"
  "$bin/cdc" --once >"$logs/takeover2" 2>&1 || fail "one: the next pipeline did not start"
  state_ok || fail "one state differs"
  pass "one: second pipeline ended after $waited s, start right after kill -9, superseded pipeline ended at its commit, and while idle at its restart"
}

ci7() { # an idle pipeline does not make the source write WAL
  # Fixed settings: nothing but the checkpointer writes WAL on its own, every 30 s at most.
  pg_start -c autovacuum=off -c checkpoint_timeout=30s
  # WAL written in 45 s, measured after the server has come to rest: a checkpoint and the
  # snapshot record that follows it are behind, and no further one is due without new WAL.
  quiet() {
    q "INSERT INTO other SELECT generate_series(1,1000)"
    sleep 50
    w0=$(q "SELECT pg_current_wal_lsn()")
    sleep 45
    q "SELECT pg_current_wal_lsn() - '$w0'"
  }
  without=$(quiet)
  consumer_start idle
  sleep 2
  alive || fail "i7 consumer did not start"
  before=$(q "SELECT confirmed_flush_lsn FROM pg_replication_slots")
  with=$(quiet)
  alive || fail "i7 consumer exited"
  [ "$(restarts idle)" = 0 ] || fail "i7 the pipeline started again on an idle source"
  [ "$(q "SELECT confirmed_flush_lsn > '$before' FROM pg_replication_slots")" = t ] || fail "i7 slot did not advance"
  [ "$with" = "$without" ] || fail "i7 source wrote $with bytes of WAL with the pipeline, $without without"
  kill -TERM "$cp"
  wait "$cp" || :
  pass "i7 idle source: $without bytes of WAL in 45 s without the pipeline, $with with it; the slot advanced meanwhile"
}

said() { # name text seconds: the text appears in the log within that time
  for _ in $(seq 1 "$3"); do
    grep -q "$2" "$logs/$1" && return 0
    sleep 1
  done
  return 1
}

chang() { # a server that is connected but does not answer (condition 5 of v0.4)
  pg_start -c wal_sender_timeout=10s
  consumer_start hang
  sleep 3
  alive || fail "hang consumer did not start"
  "$bin/producer" create before 1 >/dev/null
  wait_events 1 15 || fail "hang nothing stored before"
  # The source is frozen: its connections stay open and say nothing. Nothing is in flight.
  docker pause "$C" >/dev/null
  said hang "the source sent nothing for 10 s" 20 || {
    docker unpause "$C" >/dev/null
    fail "hang the silent source was not noticed"
  }
  sleep 15
  alive || {
    docker unpause "$C" >/dev/null
    fail "hang consumer exited while the source was frozen"
  }
  docker unpause "$C" >/dev/null
  "$bin/producer" create after-source 1 >/dev/null
  wait_events 2 60 || fail "hang no recovery after the source came back"
  source_restarts=$(restarts hang)
  # The sink is frozen while rows are on the way to it.
  docker pause "$S" >/dev/null
  q "INSERT INTO orders(customer,total_cents) SELECT 'frozen-sink', g FROM generate_series(1,5000) g"
  said hang "the sink did not answer" 45 || {
    docker unpause "$S" >/dev/null
    fail "hang the silent sink was not noticed"
  }
  sleep 15
  alive || {
    docker unpause "$S" >/dev/null
    fail "hang consumer exited while the sink was frozen"
  }
  docker unpause "$S" >/dev/null
  wait_events 5002 90 || fail "hang no recovery after the sink came back"
  alive || fail "hang consumer exited"
  grep -q "the source keeps the WAL" "$logs/hang" || fail "hang no warning about the WAL held back"
  state_ok || fail "hang state differs"
  kill -TERM "$cp"
  wait "$cp" || :
  pass "hang: source frozen, then sink frozen, each until 15 s after the pipeline noticed (limits: 10 s of silence, 30 s for a call); restarted $source_restarts and $(($(restarts hang) - source_restarts)) times, caught up, state identical"
}

cquiet() { # an idle source is not taken for a dead one (condition 5 of v0.4)
  pg_start -c wal_sender_timeout=10s -c autovacuum=off
  consumer_start quiet
  sleep 3
  alive || fail "quiet consumer did not start"
  sender=$(walsender)
  replied=$(q "SELECT reply_time FROM pg_stat_replication WHERE pid=$sender")
  sleep "$QUIET_SECS"
  alive || fail "quiet consumer exited"
  [ "$(restarts quiet)" = 0 ] || fail "quiet the pipeline started again $(restarts quiet) time(s) on an idle source"
  [ "$(walsender)" = "$sender" ] || fail "quiet the connection was replaced"
  # The server asked and was answered: that is what keeps the connection known to be alive.
  [ "$(q "SELECT reply_time > '$replied' FROM pg_stat_replication WHERE pid=$sender")" = t ] ||
    fail "quiet the server heard nothing from the pipeline"
  "$bin/producer" create after-quiet 1 >/dev/null
  wait_events 1 15 || fail "quiet nothing stored afterwards"
  kill -TERM "$cp"
  wait "$cp" || :
  pass "quiet: $QUIET_SECS s on an idle source with wal_sender_timeout=10s: no restart, same connection"
}

# caught_up SECONDS: the checkpoint reaches the end of the WAL as it is now.
caught_up() {
  target=$(q "SELECT pg_current_wal_lsn()")
  for _ in $(seq 1 "$1"); do
    [ "$(qs "SELECT end_lsn >= '$target'::pg_lsn FROM row_checkpoint")" = t ] && return 0
    alive || return 1
    sleep 1
  done
  return 1
}

# tx_shape XID: the events of a transaction in their order, as "table op".
tx_shape() {
  qs "SELECT string_agg(s.table_name || ' ' || (e.event->>'op'), ', ' ORDER BY e.event_index)
      FROM row_events e JOIN row_schemas s ON s.relation_oid = e.relation_oid AND s.version = e.schema_version
      WHERE e.xid = $1"
}
# nth XID N FIELD: a field of the N-th event of a transaction (from 0), as JSON text.
nth() { qs "SELECT coalesce((event->'$3')::text, 'absent') FROM row_events WHERE xid = $1 ORDER BY event_index OFFSET $2 LIMIT 1"; }

cmulti() { # conditions 4 to 7 of v0.5: types, tables with every kind of identity in one transaction, TRUNCATE
  pg_start
  "$bin/verifier" reference start >"$logs/reference" 2>&1 || fail "multi the reference slot was not created"
  consumer_start multi
  sleep 2
  alive || fail "multi consumer did not start"
  # Condition 4. The ends of each type's range, and what another representation would lose.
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
  # Conditions 5 and 6. One transaction over tables that identify their rows in three ways.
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
  caught_up 30 || fail "multi the pipeline did not catch up"
  xid=$(qs "SELECT xid FROM row_events WHERE event->>'op' = 'DELETE' ORDER BY commit_lsn DESC LIMIT 1")
  shape=$(tx_shape "$xid")
  [ "$shape" = "orders UPDATE, order_items UPDATE, order_items UPDATE, accounts UPDATE, accounts UPDATE, order_items DELETE, accounts DELETE" ] ||
    fail "multi the events of the transaction are: $shape"
  # The whole row is the identity: the old row, and no key.
  [ "$(nth "$xid" 0 key) $(qs "SELECT event#>>'{before,status}' FROM row_events WHERE xid = $xid AND event_index = 0")" = "null created" ] ||
    fail "multi orders: key $(nth "$xid" 0 key)"
  # The key did not change: no old row is sent, the key is the new row's, the long value is named.
  [ "$(nth "$xid" 1 key) $(nth "$xid" 1 before) $(nth "$xid" 1 unchanged)" = '{"line": 1, "order_id": 1} null ["memo"]' ] ||
    fail "multi unchanged key: $(nth "$xid" 1 key) $(nth "$xid" 1 before) $(nth "$xid" 1 unchanged)"
  [ "$(qs "SELECT (event->'after' ? 'memo')::text FROM row_events WHERE xid = $xid AND event_index = 1")" = false ] ||
    fail "multi a value that was not delivered is in the event"
  # The key changed: the event has the key the row had before.
  [ "$(nth "$xid" 2 key) $(qs "SELECT event#>>'{after,line}' FROM row_events WHERE xid = $xid AND event_index = 2") $(nth "$xid" 2 unchanged)" = '{"line": 1, "order_id": 1} 3 ["memo"]' ] ||
    fail "multi changed key: $(nth "$xid" 2 key)"
  [ "$(nth "$xid" 3 key) $(qs "SELECT event#>>'{after,code}' FROM row_events WHERE xid = $xid AND event_index = 3")" = '{"code": "a1"} a3' ] ||
    fail "multi changed key of the index: $(nth "$xid" 3 key)"
  # A DELETE has the key and nothing else.
  [ "$(nth "$xid" 5 key) $(nth "$xid" 5 before) $(nth "$xid" 5 after)" = '{"line": 2, "order_id": 1} null null' ] ||
    fail "multi delete: $(nth "$xid" 5 key) $(nth "$xid" 5 before)"
  # Values as they are carried: numbers, and text where a number would lose something.
  types=$(qs "SELECT concat_ws(' ', jsonb_typeof(event#>'{after,i8}'), event#>>'{after,i8}', jsonb_typeof(event#>'{after,f8}'),
      event#>'{after,f8}', jsonb_typeof(event#>'{after,jb}'), event#>'{after,jb}', jsonb_typeof(event#>'{after,amount}'),
      jsonb_typeof(event#>'{after,b}'), jsonb_typeof(event#>'{after,n}'), event#>'{after,m}')
    FROM row_events WHERE event#>>'{after,id}' = '1' AND event->>'op' = 'INSERT'
      AND relation_oid = (SELECT relation_oid FROM row_schemas WHERE table_name = 'type_lab')")
  [ "$types" = 'number -9223372036854775808 string "-0" string "null" number boolean string "ok"' ] || fail "multi types: $types"
  state_ok || fail "multi state differs before TRUNCATE"
  [ "$(sed -n 's/^state .* rebuilt_rows=\([0-9]*\) .*/\1/p' "$logs/state")" = 7 ] || fail "multi rows: $(cat "$logs/state")"
  # Condition 7. One TRUNCATE of three tables, one of which is not published.
  q "TRUNCATE order_items, other, accounts RESTART IDENTITY CASCADE; INSERT INTO accounts VALUES ('after','m',1)"
  q "TRUNCATE type_lab"
  caught_up 30 || fail "multi the pipeline did not catch up after TRUNCATE"
  truncated=$(qs "SELECT string_agg(s.table_name || ' ' || e.event_index || ' ' || (e.event->>'cascade') || ' ' || (e.event->>'restart_identity'), ', ' ORDER BY e.commit_lsn, e.event_index)
    FROM row_events e JOIN row_schemas s ON s.relation_oid = e.relation_oid AND s.version = e.schema_version
    WHERE e.event->>'op' = 'TRUNCATE'")
  [ "$truncated" = "order_items 0 true true, accounts 1 true true, type_lab 0 false false" ] || fail "multi TRUNCATE events: $truncated"
  [ "$(qs "SELECT count(DISTINCT commit_lsn) FROM row_events WHERE event->>'op' = 'TRUNCATE'")" = 2 ] ||
    fail "multi the tables of one TRUNCATE are not in one transaction"
  state_ok || fail "multi state differs after TRUNCATE"
  [ "$(sed -n 's/^state .* rebuilt_rows=\([0-9]*\) .*/\1/p' "$logs/state")" = 2 ] || fail "multi rows after TRUNCATE: $(cat "$logs/state")"
  "$bin/verifier" events --wait 60 >"$logs/events" 2>&1 || fail "multi the events differ from the reference"
  "$bin/verifier" schemas >"$logs/schemas" 2>&1 || fail "multi the record of the schemas is not right"
  [ "$(restarts multi)" = 0 ] || fail "multi the pipeline restarted"
  kill -TERM "$cp"
  wait "$cp" || fail "multi the pipeline did not stop cleanly"
  pass "multi: 4 rows of 26 typed columns; a transaction over three kinds of identity in order ($shape); TRUNCATE of two published tables as two events"
  pass "multi: $(grep '^events ' "$logs/events")"
  pass "multi: $(grep '^state ' "$logs/state"); $(grep '^schemas ' "$logs/schemas")"
}

# versions TABLE: the recorded versions of a table that had this name, as "number:identity:columns".
versions() {
  qs "SELECT coalesce(string_agg(version || ':' || replica_identity::text || ':' ||
        (SELECT string_agg(c->>'name', ',' ORDER BY n) FROM jsonb_array_elements(columns) WITH ORDINALITY AS t(c, n)),
        ' ' ORDER BY version), '')
      FROM row_schemas WHERE relation_oid = (SELECT relation_oid FROM row_schemas WHERE table_name = '$1' LIMIT 1)"
}

cddl() { # conditions 8 and 9 of v0.5: a changed schema is a new version, once, wherever the pipeline dies
  pg_start
  q "CREATE TABLE public.evolve(id bigint PRIMARY KEY, a int4, b text);
     ALTER PUBLICATION row_lab_pub ADD TABLE public.evolve;
     GRANT SELECT ON public.evolve TO cdc_verifier"
  "$bin/verifier" reference start >"$logs/reference" 2>&1 || fail "ddl the reference slot was not created"
  q "INSERT INTO evolve VALUES (1, 1, 'one')"
  "$bin/cdc" --once >"$logs/ddl0" 2>&1 || fail "ddl the first run failed"
  [ "$(versions evolve)" = "1:d:id,a,b" ] || fail "ddl versions at the start: $(versions evolve)"
  # The transaction that uses a schema first, with the pipeline dying at each point of it.
  # The source sends the transaction again, and the schema with it.
  want="1:d:id,a,b"
  columns="id,a,b"
  i=1
  for point in before-sink mid-sink after-sink after-feedback; do
    i=$((i + 1))
    columns="$columns,c$i"
    want="$want $i:d:$columns"
    q "ALTER TABLE evolve ADD COLUMN c$i int4; INSERT INTO evolve(id, a, c$i) VALUES ($i, $i, $i)"
    rc=0
    "$bin/cdc" --crash-at "$point" >"$logs/ddl-$point" 2>&1 || rc=$?
    [ "$rc" = 86 ] || fail "ddl --crash-at $point exited with $rc"
    "$bin/cdc" --once >>"$logs/ddl-$point" 2>&1 || fail "ddl the run after $point failed"
    [ "$(versions evolve)" = "$want" ] || fail "ddl after a crash at $point the versions are: $(versions evolve)"
    [ "$(qs "SELECT count(*) FROM row_events WHERE event#>>'{after,id}' = '$i' AND event->'after' ? 'c$i'")" = 1 ] ||
      fail "ddl the row written after the DDL is not stored once with its new column ($point)"
  done
  "$bin/verifier" schemas >"$logs/schemas" 2>&1 || fail "ddl the record of the schemas is not right after the crashes"
  # The kinds of change after which the events still give the rows: columns dropped and
  # added, one of them under a name that was there before, a wider type, another identity,
  # another name of the table.
  consumer_start ddl
  sleep 2
  alive || fail "ddl consumer did not start"
  q "ALTER TABLE evolve DROP COLUMN c2, DROP COLUMN c3, DROP COLUMN c4, DROP COLUMN c5;
     UPDATE evolve SET a = a + 10 WHERE id = 2"
  q "ALTER TABLE evolve DROP COLUMN b; INSERT INTO evolve VALUES (10, 10)"
  # Row 1 had a value in b and is not written again: the events must not give it back.
  q "ALTER TABLE evolve ADD COLUMN b text; INSERT INTO evolve VALUES (11, 11, 'again')"
  q "ALTER TABLE evolve ALTER COLUMN a TYPE int8; UPDATE evolve SET a = 5000000000 WHERE id = 3"
  q "ALTER TABLE evolve REPLICA IDENTITY FULL; UPDATE evolve SET b = 'full' WHERE id = 4; DELETE FROM evolve WHERE id = 5"
  q "ALTER TABLE evolve REPLICA IDENTITY DEFAULT; UPDATE evolve SET id = 50 WHERE id = 10; DELETE FROM evolve WHERE id = 11"
  q "ALTER TABLE evolve RENAME TO evolved; INSERT INTO evolved VALUES (12, 12, 'renamed'); UPDATE evolved SET b = 'last' WHERE id = 2"
  # DDL inside a transaction, between two changes of the table.
  q "BEGIN; INSERT INTO evolved VALUES (13, 13, 'before'); ALTER TABLE evolved ADD COLUMN z int4;
     INSERT INTO evolved VALUES (14, 14, 'after', 1); COMMIT"
  caught_up 30 || fail "ddl the pipeline did not catch up"
  [ "$(restarts ddl)" = 0 ] || fail "ddl the pipeline restarted at a change of the schema"
  # 6 has the columns of 1 again, 9 another type, 12 another name: each is a version.
  want="$want 6:d:id,a,b 7:d:id,a 8:d:id,a,b 9:d:id,a,b 10:f:id,a,b 11:d:id,a,b 12:d:id,a,b 13:d:id,a,b,z"
  [ "$(versions evolved)" = "$want" ] || fail "ddl versions: $(versions evolved)"
  [ "$(qs "SELECT string_agg(table_name || ':' || (columns->1->>'type_oid'), ' ' ORDER BY version) FROM row_schemas
           WHERE table_name LIKE 'evolve%' AND version IN (8, 9, 11, 12)")" = "evolve:23 evolve:20 evolve:20 evolved:20" ] ||
    fail "ddl the versions do not record the type and the name"
  state_ok || fail "ddl state differs"
  [ "$(q "SELECT b FROM evolved WHERE id = 1") $(q "SELECT count(*) FROM evolved")" = " 8" ] ||
    fail "ddl the source is not as the check expects: $(q "SELECT id, a, b FROM evolved ORDER BY id" | tr '\n' ' ')"
  "$bin/verifier" events --wait 60 --keep >"$logs/events" 2>&1 || fail "ddl the events differ from the reference"
  "$bin/verifier" schemas >"$logs/schemas" 2>&1 || fail "ddl the record of the schemas is not right"
  first="$(grep '^events ' "$logs/events"); $(grep '^state ' "$logs/state")"
  # The kinds after which they do not (notes/v0.5-spec.md 3.7): the DDL changes rows and
  # no event says so. The pipeline goes on, every event is what the server decoded, and
  # the state rebuilt from the events is not the source's.
  q "ALTER TABLE evolved ADD COLUMN d int4 DEFAULT 7; UPDATE evolved SET a = 1 WHERE id = 2"
  caught_up 30 || fail "ddl the pipeline did not catch up after ADD COLUMN DEFAULT"
  rc=0
  state_ok || rc=$?
  [ "$rc" = 1 ] || fail "ddl state after ADD COLUMN DEFAULT: exit code $rc"
  # Every row but the one that was written afterwards.
  grep -q "^state .* missing=0 extra=0 different=$(($(q "SELECT count(*) FROM evolved") - 1))$" "$logs/state" ||
    fail "ddl state after ADD COLUMN DEFAULT: $(grep '^state ' "$logs/state")"
  q "ALTER TABLE evolved RENAME COLUMN b TO note; UPDATE evolved SET a = 2 WHERE id = 3"
  caught_up 30 || fail "ddl the pipeline did not catch up after RENAME COLUMN"
  alive || fail "ddl the pipeline ended"
  "$bin/verifier" events --wait 60 >"$logs/events" 2>&1 || fail "ddl the events differ from the reference after DDL that changes rows"
  "$bin/verifier" schemas >"$logs/schemas" 2>&1 || fail "ddl the record of the schemas is not right after DDL that changes rows"
  kill -TERM "$cp"
  wait "$cp" || fail "ddl the pipeline did not stop cleanly"
  pass "ddl: a crash at each of four points of the transaction that uses a schema first left one version each; 13 versions of one table through added, dropped and re-added columns, a wider type, two identities and a new name; $first"
  pass "ddl: after ADD COLUMN DEFAULT and RENAME COLUMN the events are still the server's ($(grep '^events ' "$logs/events" | sed 's/.*reference_events/reference_events/')); the rebuilt state differs, as the spec says"
}

cload() { # the seeded workload: reproducible (condition 9 of v0.4) and stored as it was written
  load="load --seed $LOAD_SEED --sessions $LOAD_SESSIONS --transactions $LOAD_TRANSACTIONS --big-rows $LOAD_BIG_ROWS --two-phase"
  settings="-c logical_decoding_work_mem=64kB -c max_prepared_transactions=20 -c deadlock_timeout=100ms"
  # First run, without a pipeline.
  # shellcheck disable=SC2086
  pg_start $settings
  # shellcheck disable=SC2086
  "$bin/producer" $load --sql-log "$logs/sql1" >"$logs/load1" 2>"$logs/load1.err" || fail "load first run failed"
  # Second run, in a new source, with the pipeline running.
  # shellcheck disable=SC2086
  pg_start $settings
  "$bin/verifier" reference start >"$logs/reference" 2>&1 || fail "load the reference slot was not created"
  consumer_start load
  sleep 2
  alive || fail "load consumer did not start"
  # shellcheck disable=SC2086
  "$bin/producer" $load --sql-log "$logs/sql2" --journal "$logs/journal" >"$logs/load2" 2>"$logs/load2.err" ||
    fail "load second run failed"
  diff -r "$logs/sql1" "$logs/sql2" >/dev/null || fail "load the two runs sent different SQL"
  [ "$(cat "$logs"/sql2/*.sql | wc -l)" -gt 1000 ] || fail "load the SQL log is nearly empty"
  result=$(cat "$logs/load2")
  case $result in *" unknown=0 "*) ;; *) fail "load an outcome is unknown without a fault: $result" ;; esac
  case $result in *" failed=0 "*) fail "load no transaction was ended by the server (no deadlock): $result" ;; esac
  caught_up 300 || fail "load the pipeline did not catch up"
  state_ok || fail "load state differs"
  [ "$(restarts load)" = 0 ] || fail "load the pipeline restarted"
  # What the workload is meant to make the server do.
  spilled=$(q "SELECT spill_txns FROM pg_stat_replication_slots WHERE slot_name='row_lab_slot'")
  [ "$spilled" -gt 0 ] || fail "load no transaction was spilled to disk by the server"
  toasted=$(q "SELECT count(*) FROM public.orders WHERE pg_column_size(note) > 2000")
  [ "$toasted" -gt 0 ] || fail "load no long value is left in the table"
  [ "$(q "SELECT count(*) FROM pg_prepared_xacts")" = 0 ] || fail "load a prepared transaction is left"
  [ "$(q "SELECT count(*) FROM public.load_other")" -gt 0 ] || fail "load nothing was written outside the publication"
  # Markers: every transaction recorded as committed is in the sink once, and no other.
  want=$(grep '"outcome":"committed"' "$logs/journal" | grep -vc '"marker":null' || :)
  got=$(qs "SELECT count(*) || ' ' || count(DISTINCT event->'after'->>'origin') FROM row_events
    WHERE event->>'op'='INSERT' AND event->'after'->>'customer'='marker'")
  [ "$got" = "$want $want" ] || fail "load $want transactions committed, the sink has markers: $got"
  # Every shape of event the other tables are there for (conditions 5 to 7 of v0.5).
  shapes=$(qs "SELECT count(*) FILTER (WHERE e.event ? 'unchanged') || ' not delivered, ' ||
      count(*) FILTER (WHERE e.event->>'op' = 'UPDATE' AND e.event->'key' <> 'null'
                       AND NOT e.event->'after' @> (e.event->'key')) || ' changed keys, ' ||
      count(*) FILTER (WHERE e.event->>'op' = 'TRUNCATE') || ' TRUNCATE, ' ||
      count(DISTINCT e.relation_oid) || ' tables, ' ||
      count(DISTINCT e.commit_lsn) FILTER (WHERE many.n >= 3) || ' transactions of three tables or more'
    FROM row_events e JOIN (SELECT commit_lsn, count(DISTINCT relation_oid) AS n FROM row_events GROUP BY 1) many USING (commit_lsn)")
  case " $shapes" in *" 0 "*) fail "load a shape of event did not occur: $shapes" ;; esac
  # Every change the server decoded, one by one, and what the generator recorded.
  "$bin/verifier" events --wait 120 >"$logs/events" 2>&1 || fail "load the events differ from the reference"
  "$bin/verifier" journal "$logs/journal" >"$logs/journal.out" 2>&1 || fail "load the events differ from the journal"
  "$bin/verifier" schemas "$logs/journal" >"$logs/schemas" 2>&1 || fail "load the record of the schemas is not right"
  # The load changed schemas, and each change is one version more than the tables have.
  ddl=$(sed -n 's/.* ddl=\([0-9]*\) .*/\1/p' "$logs/load2")
  [ "$ddl" -gt 10 ] || fail "load only $ddl DDL statements"
  [ "$(qs "SELECT count(*) - count(DISTINCT relation_oid) FROM row_schemas")" = "$(grep -c '"changed":true' "$logs/journal")" ] ||
    fail "load the versions are not one for each DDL that changed a schema"
  [ "$(q "SELECT count(*) FROM pg_replication_slots")" = 1 ] || fail "load the reference slot is left"
  kill -TERM "$cp"
  wait "$cp" || fail "load the pipeline did not stop cleanly"
  pass "load: two runs of seed $LOAD_SEED sent the same SQL; $result; $(events) events, state identical; $spilled transactions spilled to disk, $toasted long values"
  pass "load: $(grep '^events ' "$logs/events")"
  pass "load: $(grep '^journal ' "$logs/journal.out")"
  pass "load: $shapes; $(grep '^schemas ' "$logs/schemas")"
}

c8() { # refuses to start when the slot is ahead of the checkpoint
  "$bin/producer" create skipped 1 >/dev/null
  q "SELECT pg_replication_slot_advance('row_lab_slot', pg_current_wal_lsn())" >/dev/null
  rc=0
  "$bin/cdc" --once >"$logs/ahead" 2>&1 || rc=$?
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
    docker exec -i "$S" psql -Xq -U postgres -d row_sink >/dev/null 2>&1 &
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
  "$bin/cdc" --once >"$logs/lost2" 2>&1 || rc=$?
  [ "$rc" != 0 ] && grep -q "invalidated" "$logs/lost2" || fail "7 restart was not refused"
  pass "7 slot invalidation: running consumer exited with $rc, restart refused"
}

pg_start -c wal_sender_timeout=5s
consumer_start main
sleep 2
alive || fail "consumer did not start"
[ "$(q "SELECT usename FROM pg_stat_replication WHERE application_name='pg-row-cdc'")" = cdc_replicator ] ||
  fail "role: the pipeline is not connected as cdc_replicator"
for c in 4 msg 6 5; do
  if wants $c; then c$c; fi
done
if wants stop; then cstop; else
  kill -TERM "$cp"
  wait "$cp" || :
fi
for c in 3 9; do
  if wants $c; then c$c; fi
done
source_is_clean || fail "the source holds tables of the pipeline"
pass "separation: no row_events or row_checkpoint in the source"
# What was stored above, after crashes and restarts at every point (condition 3 of v0.5 in
# part): events of format 2 with numbers as numbers, each pointing to the one version of the
# table's schema, which says what the source's catalog says.
if [ "$(events)" -gt 0 ]; then
  [ "$(qs "SELECT count(*) || ' ' || min(version) || ' ' || min(schema_name || '.' || table_name) || ' ' || min(replica_identity::text) FROM row_schemas")" = "1 1 public.orders f" ] ||
    fail "schema: versions are $(qs "SELECT relation_oid, version, table_name, first_commit_lsn FROM row_schemas ORDER BY 1, 2" | tr '\n' ' ')"
  [ "$(qs "SELECT relation_oid FROM row_schemas")" = "$(q "SELECT 'public.orders'::regclass::oid")" ] ||
    fail "schema: the version is not of the source's table"
  [ "$(qs "SELECT string_agg((c->>'name') || ':' || (c->>'type') || ':' || (c->>'type_oid') || ':' || (c->>'type_mod'), ',' ORDER BY n)
           FROM row_schemas, jsonb_array_elements(columns) WITH ORDINALITY AS t(c, n)")" = \
    "$(q "SELECT string_agg(attname || ':' || typname || ':' || atttypid::int8 || ':' || atttypmod, ',' ORDER BY attnum)
          FROM pg_attribute a JOIN pg_type t ON t.oid = a.atttypid
          WHERE attrelid = 'public.orders'::regclass AND attnum > 0 AND NOT attisdropped")" ] ||
    fail "schema: the recorded columns are not the catalog's"
  odd=$(qs "SELECT count(*) FROM row_events e
            LEFT JOIN row_schemas s ON s.relation_oid = e.relation_oid AND s.version = e.schema_version
            WHERE s.version IS NULL OR e.xid IS NULL OR e.event->>'v' <> '2' OR e.event ? 'table'
               OR e.commit_time IS NULL OR e.commit_time NOT BETWEEN now() - interval '1 day' AND now() + interval '1 minute'
               OR e.event->'key' <> 'null'
               OR (e.event->'after' <> 'null' AND (jsonb_typeof(e.event#>'{after,id}') <> 'number'
                   OR jsonb_typeof(e.event#>'{after,total_cents}') <> 'number'
                   OR jsonb_typeof(e.event#>'{after,customer}') <> 'string'))
               OR (e.event->'before' <> 'null' AND jsonb_typeof(e.event#>'{before,id}') <> 'number')")
  [ "$odd" = 0 ] || fail "schema: $odd events are not of format 2, or lack their transaction, time or schema version"
  "$bin/verifier" schemas >"$logs/schemas" 2>&1 || fail "schema: the record of the schemas is not right"
  pass "schema: $(events) events of format 2, numbers as numbers, all pointing to one version that equals the catalog"
fi
# The role everything above ran with. It may read the published tables, which a snapshot
# needs; the server must refuse it every other table and every change, and it must own
# nothing: neither in this database nor among the objects shared by all databases.
denied() { # role sql
  if out=$(as "$1" "$2" 2>&1); then fail "role: $1 was allowed: $2"; fi
  case $out in *"permission denied"*) ;; *) fail "role: $1, $2: $out" ;; esac
}
[ "$(as cdc_replicator "SELECT current_user")" = cdc_replicator ] || fail "role: cannot log in"
as cdc_replicator "SELECT count(*) FROM public.orders" >/dev/null || fail "role: the pipeline's role cannot read a published table"
q "CREATE TABLE IF NOT EXISTS public.unpublished(x int)"
denied cdc_replicator "SELECT count(*) FROM public.unpublished"
denied cdc_replicator "INSERT INTO public.orders(customer,total_cents) VALUES ('x',1)"
denied cdc_replicator "UPDATE public.orders SET note='x'"
denied cdc_replicator "DELETE FROM public.orders"
denied cdc_replicator "CREATE TABLE public.mine(x int)"
denied cdc_verifier "INSERT INTO public.orders(customer,total_cents) VALUES ('x',1)"
denied cdc_verifier "CREATE TABLE public.mine(x int)"
as cdc_verifier "SELECT count(*) FROM public.orders" >/dev/null || fail "role: the verifier cannot read the table"
owned=$(q "SELECT (SELECT count(*) FROM pg_class WHERE relowner IN ('cdc_replicator'::regrole,'cdc_verifier'::regrole))
  + (SELECT count(*) FROM pg_shdepend WHERE refobjid IN ('cdc_replicator'::regrole,'cdc_verifier'::regrole) AND deptype='o')")
[ "$owned" = 0 ] || fail "role: the roles own $owned object(s)"
attrs=$(q "SELECT string_agg(rolname || ':' || rolsuper::int || rolcreatedb::int || rolcreaterole::int || rolbypassrls::int || rolreplication::int, ' ' ORDER BY rolname) FROM pg_roles WHERE rolname IN ('cdc_replicator','cdc_verifier')")
[ "$attrs" = "cdc_replicator:00001 cdc_verifier:00001" ] || fail "role: attributes are $attrs"
pass "role: the pipeline ran as cdc_replicator; it may read the published tables; the server refuses it another table, writing and creating objects; the roles own nothing"
for c in match one 8 7 hang quiet multi ddl load i7; do
  if wants $c; then c$c; fi
done
echo "ALL PASS: $ONLY"
