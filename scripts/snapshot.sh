#!/bin/sh
# The initial snapshot (notes/v0.7-spec.md): a pipeline that is started without a slot
# creates it, delivers the rows the tables have as READ events and then the changes.
# Completion conditions 3 (the rows of tables that existed: all replica identities, every
# type), 5 (a row's READ comes before its changes), 9 (nothing but the slot is written to
# the source) and 12 (the first change after a snapshot makes no new schema version).
#   rows   tables with rows of every kind, read and then changed
#   never  CDC_SNAPSHOT=never: the slot is created and no table is read
#   ddl    a table is rewritten between the snapshot and its first read: the snapshot is
#          taken again, and no row is lost
#   wait   a statement that rewrites a table waits for the locks of the first reader, and
#          the next reader would wait behind it for ever: the snapshot is taken again
#   load   the seeded workload before the slot, while the snapshot is taken, and afterwards
#   i7     what the first start writes to the source
#   crash  the pipeline ends at seven points of the first start (the slot created, after
#          SNAPSHOT_BEGIN, before and after a chunk is committed, between two tables,
#          before and after the last SNAPSHOT_END), the tables change, and it is started
#          again: tables that were done are not read again, the others are read under a
#          new snapshot (conditions 6, 7 and 10)
#   again  `cdc snapshot TABLE...` (condition 11): after DDL that changed rows without
#          events the tables are asked for again and the events give the rows again; only
#          those tables are read; what changed before the request, between it and the
#          snapshot, and after the snapshot; a table published later; a crash during it;
#          --all; a table that is dropped while its request is open; what is refused; a
#          sink that was set up before Step 6
# `load` is run again, up to three times, when the source server itself could not decode the
# WAL of the slot; each time is reported in a line that begins with NOTE.
# Uses its own throw-away containers on ports 55451 (source) and 55452 (sink); the lab is
# not touched. A failed run leaves its logs in target/snapshot-logs.
#   ONLY="rows load"   run only these parts
#   LOAD_SEED=1  LOAD_SESSIONS=4  LOAD_TRANSACTIONS=200  LOAD_BIG_ROWS=5000   the workload
#   ROWS=20000         rows of the largest table of `rows` and `i7`
#   SNAPSHOT_WAIT=300  seconds the snapshot of `load` may take
set -eu
C=pg-row-cdc-snapshot
ONLY=${ONLY:-"rows never ddl wait load i7 crash again"}
LOAD_SEED=${LOAD_SEED:-1}
LOAD_SESSIONS=${LOAD_SESSIONS:-4}
LOAD_TRANSACTIONS=${LOAD_TRANSACTIONS:-200}
LOAD_BIG_ROWS=${LOAD_BIG_ROWS:-5000}
ROWS=${ROWS:-20000}
SNAPSHOT_WAIT=${SNAPSHOT_WAIT:-300}
SOURCE_PORT=55451
SINK_PORT=55452
bin=./target/debug
# No slot: the pipeline creates it at its first start.
PAIR_SETUP="setup --no-slot"
. scripts/pair.sh
logs=$(mktemp -d)
pids=""

pass() { echo "PASS  $*"; }
fail() {
  echo "FAIL  $*"
  # What the servers said: a statement that failed, a process that ended.
  docker logs "$C" >"$logs/source.server" 2>&1 || :
  docker logs "$S" >"$logs/sink.server" 2>&1 || :
  rm -rf target/snapshot-logs
  cp -R "$logs" target/snapshot-logs 2>/dev/null && echo "logs kept in target/snapshot-logs"
  for f in "$logs"/*; do
    [ -f "$f" ] || continue
    case $f in */journal[0-9] | *.server) continue ;; esac
    echo "--- $f"
    grep -v "DEBUG\|sink: stored" "$f" | tail -n 6 | cut -c1-400
  done
  exit 1
}
cleanup() {
  for p in $pids; do kill -9 "$p" 2>/dev/null || :; done
  pair_stop
  rm -rf "$logs"
}
trap cleanup EXIT
# What the source server logs when it cannot decode the WAL of a slot (see cload).
UNDECODABLE="was terminated by signal|could not map filenumber"
wants() { case " $ONLY " in *" $1 "*) return 0 ;; esac; return 1; }

consumer_start() { # name [args]
  cname=$1
  shift
  "$bin/cdc" "$@" >"$logs/$cname" 2>&1 &
  cp=$!
  pids="$pids $cp"
}
consumer_stop() { # name
  kill -TERM "$cp"
  wait "$cp" || fail "$1: the pipeline did not stop cleanly"
}
alive() { kill -0 "$cp" 2>/dev/null; }
restarts() { grep -c restarting "$logs/$1" || :; }
said() { # name text seconds: the text appears in the log within that time
  for _ in $(seq 1 "$3"); do
    grep -q "$2" "$logs/$1" && return 0
    sleep 1
  done
  return 1
}
caught_up() { # seconds
  target=$(q "SELECT pg_current_wal_lsn()")
  for _ in $(seq 1 "$1"); do
    # The position alone does not say it: a first start records the slot's position before
    # it reads the tables, and a sink in use is already there when tables are asked for
    # again. In CI the record was looked at when two tables of seven were done.
    [ "$(qs "SELECT end_lsn >= '$target'::pg_lsn AND NOT EXISTS (SELECT FROM row_snapshots WHERE state IN ('pending', 'copying')) FROM row_checkpoint")" = t ] && return 0
    alive || return 1
    # A pipeline that starts again and again is not going to arrive.
    [ "$(restarts "$cname")" -lt 5 ] || return 1
    sleep 1
  done
  return 1
}
# check NAME COMMAND...: a comparison of the verifier, its output kept under that name.
check() {
  out=$1
  shift
  "$bin/verifier" "$@" >"$logs/$out.out" 2>&1
}
line() { grep "^$2 " "$logs/$1.out"; } # name word: the result line of a comparison
ops() { qs "SELECT count(*) FROM row_events WHERE event->>'op' = '$1'"; }
# Before the first start: no slot, and a sink without a position.
unstarted() {
  [ "$(q "SELECT count(*) FROM pg_replication_slots")" = 0 ] || fail "$1: the setup created a slot"
  # Compared by the server: PostgreSQL 19 writes this position as 0/00000000.
  [ "$(qs "SELECT end_lsn = '0/0' FROM row_checkpoint")" = t ] || fail "$1: the sink has a position before the first start"
}
# After a snapshot: one slot, which is the pipeline's, and every table recorded as done at
# the same position.
snapshot_done() {
  slots=$(q "SELECT string_agg(slot_name || ' ' || temporary::text, ',') FROM pg_replication_slots")
  [ "$slots" = "row_lab_slot false" ] || fail "$1: the slots of the source are: $slots"
  record=$(qs "SELECT count(*) || ' ' || count(*) FILTER (WHERE state = 'done') || ' ' || count(DISTINCT snapshot_lsn) FROM row_snapshots")
  [ "$record" = "$2 $2 1" ] || fail "$1: the record of snapshots (tables, done, positions) is: $record"
}

# The tables of the lab and some that are harder to read, with rows of every kind.
fill() {
  q "CREATE TYPE public.snap_enum AS ENUM ('a b', 'c');
   CREATE DOMAIN public.snap_dom AS numeric(8,3);
   -- Names that must be quoted, a column that is gone, one the server computes, types of
   -- the database's own, a domain over a domain.
   CREATE DOMAIN public.snap_dom2 AS public.snap_dom;
   CREATE TABLE public.\"Snap Odd\"(id int PRIMARY KEY, gone int, \"select\" text, a int,
     twice int GENERATED ALWAYS AS (a * 2) STORED, e public.snap_enum, d public.snap_dom2,
     es public.snap_enum[], \"Mixed Case\" timestamptz, x xml, r int4range, p point);
   INSERT INTO public.\"Snap Odd\"(id, gone, \"select\", a, e, d, es, \"Mixed Case\", x, r, p)
     SELECT g, g, 'old', g, 'c', 1.5, '{\"a b\",c}', now(), '<a/>', '[1,5)', '(1,2)'
     FROM generate_series(1, 300) g;
   ALTER TABLE public.\"Snap Odd\" DROP COLUMN gone;
   INSERT INTO public.\"Snap Odd\"(id, \"select\", a, e, d, es, \"Mixed Case\", x, r, p) VALUES
     (1001, E'tab\\there \\\\N \\\\. \\\\ back\\rcr\\nnl', NULL, 'a b', 12345.678, '{}', '2026-12-19 15:00:00+09', NULL, 'empty', NULL),
     (1002, '\\N', 7, NULL, NULL, NULL, 'infinity', '<b>&amp;</b>', NULL, '(-1.5,1e300)'),
     (1003, '', 0, 'c', -0.001, '{NULL,c}', '-infinity', NULL, '(,)', NULL);
   -- No way to identify a row: only inserts can be published.
   CREATE TABLE public.snap_nothing(x int, t text);
   ALTER TABLE public.snap_nothing REPLICA IDENTITY NOTHING;
   INSERT INTO public.snap_nothing SELECT g % 3, 'same' FROM generate_series(1, 50) g;
   CREATE TABLE public.snap_empty(id int PRIMARY KEY, t text);
   ALTER PUBLICATION row_lab_pub ADD TABLE public.\"Snap Odd\", public.snap_nothing, public.snap_empty;
   GRANT SELECT ON public.\"Snap Odd\", public.snap_nothing, public.snap_empty TO cdc_replicator, cdc_verifier"
  # The ends of each type's range, and what another representation would lose (as in verify.sh).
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
  # Rows that were updated and deleted before: the table has holes and old versions, and
  # values that are stored out of line.
  q "INSERT INTO orders(customer, total_cents, note)
     SELECT 'c' || g, g, CASE WHEN g % 100 = 0 THEN (SELECT string_agg(md5(i::text || g::text), '') FROM generate_series(1, 200) i) END
     FROM generate_series(1, $ROWS) g;
   DELETE FROM orders WHERE id % 7 = 0;
   UPDATE orders SET status = 'paid' WHERE id % 5 = 0;
   INSERT INTO order_items SELECT g, l, NULL, 'sku' || l, repeat(md5(g::text), 100)
     FROM generate_series(1, 200) g, generate_series(1, 3) l;
   INSERT INTO accounts SELECT 'a' || g, NULL, g FROM generate_series(1, 500) g"
}

crows() {
  pair_start || fail "rows: databases did not start"
  unstarted rows
  fill
  tables=7
  rows=$(q "SELECT (SELECT count(*) FROM orders) + (SELECT count(*) FROM type_lab) + (SELECT count(*) FROM order_items)
    + (SELECT count(*) FROM accounts) + (SELECT count(*) FROM \"Snap Odd\") + (SELECT count(*) FROM snap_nothing)")
  # Small chunks: the largest table is read in many.
  CDC_SNAPSHOT_CHUNK_BLOCKS=16 consumer_start rows
  said rows "snapshot done" 120 || fail "rows: the snapshot was not finished"
  caught_up 60 || fail "rows: the pipeline did not reach the stream"
  snapshot_done rows $tables
  [ "$(ops READ)" = "$rows" ] || fail "rows: $rows rows in the tables, $(ops READ) READ events"
  [ "$(ops SNAPSHOT_BEGIN) $(ops SNAPSHOT_END)" = "$tables $tables" ] || fail "rows: markers: $(ops SNAPSHOT_BEGIN) $(ops SNAPSHOT_END)"
  [ "$(qs "SELECT count(*) FROM row_events WHERE xid IS NOT NULL")" = 0 ] || fail "rows: an event of the stream although nothing changed"
  # Condition 3: the rows as they are, from the snapshot alone.
  check state state || fail "rows: the tables rebuilt from the snapshot differ from the source"
  check snapshot snapshot || fail "rows: the snapshot is not in order"
  check schemas schemas || fail "rows: the record of the schemas is not right"
  pass "rows: $rows rows of $tables tables read; $(line state state)"
  pass "rows: $(line snapshot snapshot)"

  # Every row once more, unchanged, through the stream: the server describes the table
  # and sends the values itself. What it sends must be what the snapshot read (the text of
  # every type), and the description must be the schema version the snapshot made
  # (condition 12). A table without an identity cannot be updated.
  q "UPDATE type_lab SET id = id; UPDATE \"Snap Odd\" SET id = id; UPDATE order_items SET line = line;
     UPDATE accounts SET code = code; UPDATE orders SET id = id WHERE id <= 500;
     INSERT INTO snap_nothing VALUES (9, 'new'); INSERT INTO snap_empty VALUES (1, 'first')"
  caught_up 60 || fail "rows: the pipeline did not catch up"
  [ "$(qs "SELECT count(*) FROM row_schemas")" = $tables ] ||
    fail "rows: a change after the snapshot made a new schema version: $(qs "SELECT string_agg(table_name || ' ' || version, ', ') FROM row_schemas WHERE version > 1")"
  # 'unchanged' names the values the server did not send again (stored out of line).
  pairs=$(qs "SELECT count(*) || ' ' || count(*) FILTER (WHERE (r.event->'after') - ARRAY(SELECT jsonb_array_elements_text(coalesce(u.event->'unchanged', '[]')))
        IS DISTINCT FROM u.event->'after' OR r.schema_version <> u.schema_version)
    FROM row_events r JOIN row_events u ON u.relation_oid = r.relation_oid AND u.event->>'op' = 'UPDATE'
      AND u.event->'after'->'id' IS NOT DISTINCT FROM r.event->'after'->'id'
      AND u.event->'after'->'order_id' IS NOT DISTINCT FROM r.event->'after'->'order_id'
      AND u.event->'after'->'line' IS NOT DISTINCT FROM r.event->'after'->'line'
      AND u.event->'after'->'code' IS NOT DISTINCT FROM r.event->'after'->'code'
    WHERE r.event->>'op' = 'READ'")
  updated=$(qs "SELECT count(*) FROM row_events WHERE event->>'op' = 'UPDATE'")
  [ "$pairs" = "$updated 0" ] || fail "rows: $updated rows sent again by the stream; pairs with their READ and pairs that differ: $pairs"
  pass "rows: $updated rows sent again by the stream are equal to their READ, value by value, in the same schema version; $tables tables, $tables schema versions"

  # Condition 5: what happens to a row comes after its READ.
  q "UPDATE orders SET status = 'x' WHERE id = 1; DELETE FROM orders WHERE id = 2;
     UPDATE order_items SET line = 9 WHERE order_id = 1 AND line = 1; DELETE FROM accounts WHERE code = 'a1';
     UPDATE type_lab SET t = 'changed' WHERE id = 3; INSERT INTO orders(customer, total_cents) VALUES ('after', 1);
     TRUNCATE snap_nothing"
  caught_up 60 || fail "rows: the pipeline did not catch up"
  order=$(qs "SELECT string_agg(event->>'op', ' ' ORDER BY commit_lsn, event_index) FROM row_events
    WHERE relation_oid = (SELECT DISTINCT relation_oid FROM row_schemas WHERE table_name = 'orders')
      AND coalesce(event->'after'->>'id', event->'before'->>'id') = '2'")
  [ "$order" = "READ UPDATE DELETE" ] || [ "$order" = "READ DELETE" ] || fail "rows: the events of one row are: $order"
  check state2 state || fail "rows: the tables rebuilt from the snapshot and the changes differ from the source"
  check snapshot2 snapshot || fail "rows: the snapshot is not in order after the changes"
  check schemas2 schemas || fail "rows: the record of the schemas is not right after the changes"
  [ "$(restarts rows)" = 0 ] || fail "rows: the pipeline restarted"
  consumer_stop rows

  # A second start reads nothing again.
  reads=$(ops READ)
  "$bin/cdc" --once >"$logs/again" 2>&1 || fail "rows: the second start failed"
  if grep -q "taking a snapshot\|replication slot created" "$logs/again"; then fail "rows: the second start took a snapshot again"; fi
  [ "$(ops READ)" = "$reads" ] || fail "rows: the second start read rows again"
  pass "rows: one row's events in order ($order); $(line state2 state)"
  pass "rows: $(line snapshot2 snapshot); a second start reads nothing"
}

cnever() {
  pair_start || fail "never: databases did not start"
  unstarted never
  q "INSERT INTO orders(customer, total_cents) VALUES ('before', 1)"
  CDC_SNAPSHOT=never consumer_start never
  said never "replication slot created" 60 || fail "never: the slot was not created"
  sleep 2
  q "INSERT INTO orders(customer, total_cents) VALUES ('after', 2)"
  caught_up 60 || fail "never: the pipeline did not catch up"
  got=$(qs "SELECT string_agg(event->>'op' || ' ' || (event->'after'->>'customer'), ',') FROM row_events")
  [ "$got" = "INSERT after" ] || fail "never: the events are: $got"
  [ "$(qs "SELECT count(*) FROM row_snapshots")" = 0 ] || fail "never: a snapshot is recorded"
  check snapshot snapshot || fail "never: the snapshot check does not hold without snapshots"
  consumer_stop never
  pass "never: CDC_SNAPSHOT=never created the slot and delivered what came after it, no row from before"
}

cddl() {
  pair_start || fail "ddl: databases did not start"
  unstarted ddl
  q "CREATE TABLE public.snap_t(id int PRIMARY KEY, v int);
     INSERT INTO public.snap_t SELECT g, g FROM generate_series(1, 1000) g;
     ALTER PUBLICATION row_lab_pub ADD TABLE public.snap_t;
     GRANT SELECT ON public.snap_t TO cdc_replicator, cdc_verifier"
  # The pipeline waits between making the snapshot and locking the tables (a setting for
  # this test), and a statement writes the table anew meanwhile: it commits after the
  # snapshot was made and before the table is read. That snapshot sees no row in the table.
  CDC_SNAPSHOT_TEST_PAUSE_MS=4000 consumer_start ddl
  said ddl "waiting before the tables are locked" 60 || fail "ddl: the pipeline did not make a snapshot"
  q "ALTER TABLE public.snap_t ALTER COLUMN v TYPE bigint"
  said ddl "snapshot done" 60 || fail "ddl: the snapshot was not finished"
  caught_up 60 || fail "ddl: the pipeline did not reach the stream"
  again=$(grep -c "another one is taken" "$logs/ddl" || :)
  [ "$again" = 1 ] || fail "ddl: the snapshot was taken again $again times, expected once"
  grep "another one is taken" "$logs/ddl" | grep -q "tables=snap_t " || fail "ddl: another table than snap_t is named as changed"
  [ "$(restarts ddl)" = 0 ] || fail "ddl: the pipeline restarted"
  snapshot_done ddl 5
  got=$(qs "SELECT count(*) FROM row_events e JOIN row_schemas s USING (relation_oid) WHERE s.table_name = 'snap_t' AND e.event->>'op' = 'READ'")
  [ "$got" = 1000 ] || fail "ddl: $got of 1000 rows of the rewritten table were read"
  type=$(qs "SELECT c->>'type' FROM row_schemas, jsonb_array_elements(columns) c WHERE table_name = 'snap_t' AND c->>'name' = 'v'")
  [ "$type" = int8 ] || fail "ddl: the column is recorded as $type, not as what it is after the ALTER TABLE"
  check state state || fail "ddl: the state differs"
  check snapshot snapshot || fail "ddl: the snapshot is not in order"
  check schemas schemas || fail "ddl: the record of the schemas is not right"
  consumer_stop ddl
  pass "ddl: a table rewritten after the snapshot was made and before it was read: the snapshot was taken again, 1000 of 1000 rows read with the new type; $(line state state)"
}

cwait() {
  pair_start || fail "wait: databases did not start"
  unstarted wait
  q "CREATE TABLE public.snap_t(id int PRIMARY KEY, v int);
     INSERT INTO public.snap_t SELECT g, g FROM generate_series(1, 1000) g;
     ALTER PUBLICATION row_lab_pub ADD TABLE public.snap_t;
     GRANT SELECT ON public.snap_t TO cdc_replicator, cdc_verifier"
  # The pipeline waits after its first reader has locked the tables (a setting for this
  # test). The statement then waits for that lock, and the lock of the next reader would
  # wait behind the statement: nobody would go on, and the server sees no deadlock.
  CDC_SNAPSHOT_WORKERS=4 CDC_SNAPSHOT_TEST_LOCK_PAUSE_MS=4000 consumer_start wait
  said wait "the first reader has its locks" 60 || fail "wait: the pipeline did not make a snapshot"
  q "ALTER TABLE public.snap_t ALTER COLUMN v TYPE bigint" >"$logs/wait.alter" 2>&1 &
  alter=$!
  said wait "snapshot done" 90 || fail "wait: the snapshot was not finished"
  wait "$alter" || fail "wait: the ALTER TABLE failed: $(cat "$logs/wait.alter")"
  caught_up 60 || fail "wait: the pipeline did not reach the stream"
  again=$(grep -c "a statement waits for the tables of the snapshot" "$logs/wait" || :)
  [ "$again" = 1 ] || fail "wait: the snapshot was given up for a waiting statement $again times, expected once"
  [ "$(grep -c "another one is taken" "$logs/wait" || :)" = 1 ] || fail "wait: more than one snapshot was taken again"
  [ "$(restarts wait)" = 0 ] || fail "wait: the pipeline restarted"
  snapshot_done wait 5
  got=$(qs "SELECT count(*) FROM row_events e JOIN row_schemas s USING (relation_oid) WHERE s.table_name = 'snap_t' AND e.event->>'op' = 'READ'")
  [ "$got" = 1000 ] || fail "wait: $got of 1000 rows of the rewritten table were read"
  type=$(qs "SELECT c->>'type' FROM row_schemas, jsonb_array_elements(columns) c WHERE table_name = 'snap_t' AND c->>'name' = 'v'")
  [ "$type" = int8 ] || fail "wait: the column is recorded as $type, not as what it is after the ALTER TABLE"
  check state state || fail "wait: the state differs"
  check snapshot snapshot || fail "wait: the snapshot is not in order"
  check schemas schemas || fail "wait: the record of the schemas is not right"
  consumer_stop wait
  pass "wait: an ALTER TABLE waited for the locks of the first reader of four: the snapshot was given up once and taken again, the statement went through, 1000 of 1000 rows read with the new type; $(line state state)"
}

cload() {
  load="load --seed $LOAD_SEED --sessions $LOAD_SESSIONS --transactions $LOAD_TRANSACTIONS --big-rows $LOAD_BIG_ROWS --two-phase"
  pair_start -c logical_decoding_work_mem=64kB -c max_prepared_transactions=20 -c deadlock_timeout=100ms ||
    fail "load: databases did not start"
  unstarted load
  # Run 1: before there is a slot. Nothing of it will ever be in the stream.
  # shellcheck disable=SC2086
  "$bin/producer" $load --run 1 --journal "$logs/journal1" >"$logs/load1" 2>"$logs/load1.err" || fail "load: run 1 failed"
  # Run 2: while the slot is created and the snapshot is taken. Each of its transactions is
  # either in the snapshot or in the stream.
  # shellcheck disable=SC2086
  "$bin/producer" $load --run 2 --pause-ms 20 --journal "$logs/journal2" >"$logs/load2" 2>"$logs/load2.err" &
  lp=$!
  pids="$pids $lp"
  # Later with each attempt (see the end of this script): the workload is the same every
  # time, and on a slow machine a start at the same moment met the same failure of the
  # server four times in a row.
  sleep $((1 + ${attempt:-1}))
  # Small chunks: the tables of the load are read in several, by several readers.
  RUST_LOG=info,cdc_engine=debug CDC_SNAPSHOT_CHUNK_BLOCKS=8 consumer_start load
  said load "snapshot done" "$SNAPSHOT_WAIT" || fail "load: the snapshot was not finished"
  most=$(grep "chunk stored" "$logs/load" | sed -n 's/.* table=\([^ ]*\) chunk=.*/\1/p' | sort | uniq -c | sort -rn | awk 'NR == 1 { print $1 }')
  [ "${most:-0}" -ge 4 ] || fail "load: no table was read in four chunks or more (${most:-0} at most)"
  wait "$lp" || fail "load: run 2 failed"
  caught_up 300 || {
    # PostgreSQL 17.12 has failed here to decode the WAL of a slot that was created under
    # this load: a bus error of the decoding process (the alpine image) or the error "could
    # not map filenumber ... to relation OID" (the Debian image); also through SQL and with
    # test_decoding, without the pipeline (notes/dev-log-v0.7.md, Step 3). Such a slot cannot
    # be read by anyone. That is not what this check is about.
    if docker logs "$C" 2>&1 | grep -Eq "$UNDECODABLE"; then return 75; fi
    fail "load: the pipeline did not catch up after run 2"
  }
  tables=$(qs "SELECT count(*) FROM row_snapshots")
  snapshot_done load "$tables"
  check state state || fail "load: after the snapshot and run 2 the state differs"
  # Run 3: after the snapshot, compared change by change with what the server decodes.
  check reference reference start || fail "load: the reference slot was not created"
  # shellcheck disable=SC2086
  "$bin/producer" $load --run 3 --journal "$logs/journal3" >"$logs/load3" 2>"$logs/load3.err" || fail "load: run 3 failed"
  for n in 1 2 3; do
    case $(cat "$logs/load$n") in *" unknown=0 "*) ;; *) fail "load: run $n has an unknown outcome without a fault: $(cat "$logs/load$n")" ;; esac
  done
  caught_up 300 || fail "load: the pipeline did not catch up after run 3"
  # The DDL of run 2 may change a table each of the five times a snapshot is made: the
  # first start then begins again, which is what it is meant to do (it did in CI). Nothing
  # else may make the pipeline start again.
  unmeant=$(grep restarting "$logs/load" | grep -vc "these tables were changed (DDL or TRUNCATE) each of the" || :)
  [ "$unmeant" = 0 ] || fail "load: the pipeline restarted: $(grep restarting "$logs/load" | grep -v "these tables were changed (DDL or TRUNCATE) each of the" | head -1 | cut -c1-300)"
  anew=$(restarts load)
  check state3 state || fail "load: the state differs"
  check snapshot snapshot || fail "load: the snapshot is not in order"
  check events events --wait 120 || fail "load: the events of run 3 differ from the reference"
  check journal12 journal --before-snapshot "$logs/journal1" "$logs/journal2" || fail "load: runs 1 and 2 differ from their journals"
  check journal3 journal "$logs/journal3" || fail "load: run 3 differs from its journal"
  check schemas schemas "$logs/journal3" || fail "load: the record of the schemas is not right"
  # Run 1 is in the snapshot only, and run 2 on both sides of it.
  streamed() { qs "SELECT count(DISTINCT event->'after'->>'origin') FROM row_events
    WHERE event->>'op' = 'INSERT' AND event->'after'->>'customer' = 'marker' AND event->'after'->>'origin' LIKE 'r$1.%'"; }
  committed() { grep '"outcome":"committed"' "$logs/journal$1" | grep -vc '"marker":null' || :; }
  [ "$(streamed 1)" = 0 ] || fail "load: $(streamed 1) transactions of run 1 are in the stream"
  [ "$(streamed 3)" = "$(committed 3)" ] || fail "load: run 3 committed $(committed 3) transactions, the stream has $(streamed 3)"
  in2=$(streamed 2)
  [ "$in2" -gt 0 ] && [ "$in2" -lt "$(committed 2)" ] ||
    fail "load: run 2 was not on both sides of the snapshot: $in2 of $(committed 2) transactions in the stream"
  [ "$(q "SELECT count(*) FROM pg_replication_slots")" = 1 ] || fail "load: a slot is left"
  consumer_stop load
  pass "load: run 1 before the slot ($(committed 1) transactions), run 2 during the snapshot ($in2 of $(committed 2) in the stream), run 3 after it ($(committed 3)); $(ops READ) READ events of $tables tables, up to $most chunks a table; the first start began again $anew time(s) for tables that DDL kept changing"
  pass "load: $(line state3 state)"
  pass "load: $(line snapshot snapshot)"
  pass "load: $(line journal12 journal)"
  pass "load: $(line journal3 journal)"
  pass "load: $(line events events)"
  pass "load: $(line schemas schemas)"
}

# The first start ends at one point; what the sink holds then, and what the next start does.
crash_once() { # name point committed: the sink transactions with events that were committed
  name=crash.$1
  pair_start || fail "$name: databases did not start"
  unstarted "$name"
  fill
  rc=0
  CDC_SNAPSHOT_CHUNK_BLOCKS=16 "$bin/cdc" --crash-at "$2" >"$logs/$name.1" 2>&1 || rc=$?
  [ "$rc" = 86 ] || fail "$name: the pipeline did not end at $2 (exit code $rc)"
  want=$(head -n "$3" "$logs/crash.seq" | awk -v t="$tables" '$1 == "B" { b++ } $1 == "E" { e++ } END { print e + 0, b - e, t - b }')
  record() { qs "SELECT count(*) FILTER (WHERE state = 'done') || ' ' || count(*) FILTER (WHERE state = 'copying')
    || ' ' || count(*) FILTER (WHERE state = 'pending') FROM row_snapshots"; }
  [ "$(record)" = "$want" ] || fail "$name: the record after the crash (done, copying, pending) is $(record), expected $want"
  # The temporary slot goes with its session; the slot of the pipeline stays.
  for _ in $(seq 1 15); do
    slots=$(q "SELECT string_agg(slot_name, ',' ORDER BY slot_name) FROM pg_replication_slots")
    [ "$slots" = row_lab_slot ] && break
    sleep 1
  done
  [ "$slots" = row_lab_slot ] || fail "$name: the slots after the crash are: $slots"
  finished=$(qs "SELECT coalesce(string_agg(table_name, ',' ORDER BY table_name), '') FROM row_snapshots WHERE state = 'done'")
  nfinished=${want%% *}
  # per WHAT: the events of each table that was done at the crash, counted.
  per() { qs "SELECT coalesce(string_agg(s.table_name || '=' || x.n, ',' ORDER BY s.table_name), '')
    FROM row_snapshots s, LATERAL (SELECT count(*) n FROM row_events e WHERE e.relation_oid = s.relation_oid AND $1) x
    WHERE s.table_name = ANY(string_to_array('$finished', ',')) AND x.n > 0"; }
  reads=$(per "e.event->>'op' = 'READ'")
  # Every table changes while no pipeline runs. For a table that was done this is in the
  # stream, for the others in the snapshot that is taken next.
  q "UPDATE orders SET status = 'crash' WHERE id IN (1, 3, 4); DELETE FROM orders WHERE id = 5;
     INSERT INTO orders(customer, total_cents) VALUES ('between', 1);
     DELETE FROM accounts WHERE code IN ('a2', 'a3'); DELETE FROM order_items WHERE order_id = 2;
     UPDATE type_lab SET t = 'between' WHERE id = 4; INSERT INTO snap_nothing VALUES (9, 'between');
     INSERT INTO snap_empty VALUES (1, 'between'); DELETE FROM \"Snap Odd\" WHERE id = 1001"
  changes=$(qs "SELECT coalesce(string_agg(v.t || '=' || v.n, ',' ORDER BY v.t), '')
    FROM (VALUES ('Snap Odd', 1), ('accounts', 2), ('order_items', 3), ('orders', 5), ('snap_empty', 1), ('snap_nothing', 1), ('type_lab', 1)) v(t, n)
    WHERE v.t = ANY(string_to_array('$finished', ','))")
  CDC_SNAPSHOT_CHUNK_BLOCKS=16 consumer_start "$name.2"
  caught_up 120 || fail "$name: the pipeline that was started again did not reach the stream"
  [ "$(record)" = "$tables 0 0" ] || fail "$name: the record after the next start (done, copying, pending) is $(record)"
  [ "$(q "SELECT string_agg(slot_name, ',') FROM pg_replication_slots")" = row_lab_slot ] || fail "$name: a slot is left"
  begun=$(grep -c "snapshot of a table begins" "$logs/$name.2" || :)
  [ "$begun" = $((tables - nfinished)) ] || fail "$name: $nfinished of $tables tables were done, and the next start read $begun"
  [ "$(per "e.event->>'op' = 'READ'")" = "$reads" ] || fail "$name: a table that was done was read again: $reads before, $(per "e.event->>'op' = 'READ'") after"
  [ "$(per "e.xid IS NOT NULL")" = "$changes" ] || fail "$name: the changes of the tables that were done ($changes) are in the stream as: $(per "e.xid IS NOT NULL")"
  streamed=$(qs "SELECT count(*) FROM row_events WHERE xid IS NOT NULL")
  check "$name.state" state || fail "$name: the state differs"
  # And what changes afterwards.
  q "UPDATE orders SET status = 'later' WHERE id = 1; INSERT INTO snap_empty VALUES (2, 'later'); DELETE FROM accounts WHERE code = 'a4'"
  caught_up 60 || fail "$name: the pipeline did not catch up"
  [ "$(qs "SELECT count(*) FROM row_events WHERE xid IS NOT NULL")" = $((streamed + 3)) ] || fail "$name: three changes after the snapshot are not three events"
  check "$name.state2" state || fail "$name: the state differs after later changes"
  check "$name.snapshot" snapshot || fail "$name: the snapshot is not in order"
  check "$name.schemas" schemas || fail "$name: the record of the schemas is not right"
  [ "$(restarts "$name.2")" = 0 ] || fail "$name: the pipeline restarted"
  consumer_stop "$name"
  pass "crash $1 ($2): the sink had $want tables done, copying, pending; the next start read $begun tables and none that was done; $streamed changes made meanwhile came from the stream, the others from the snapshot; $(line "$name.state2" state)"
  pass "crash $1: $(line "$name.snapshot" snapshot)"
}

ccrash() {
  # A first start that is not disturbed: the sink transactions with events, in their order.
  pair_start || fail "crash: databases did not start"
  unstarted crash
  fill
  RUST_LOG=info,cdc_engine=debug CDC_SNAPSHOT_CHUNK_BLOCKS=16 "$bin/cdc" --once >"$logs/crash.ref" 2>&1 || fail "crash: the first start failed"
  # B, C or E (a marker, a chunk with rows, a marker) and the table. One table at a time.
  awk '
    /snapshot of a table begins/ { for (i = 1; i <= NF; i++) if ($i ~ /^relation=/) t = substr($i, 10); print "B", t }
    /chunk stored/ { for (i = 1; i <= NF; i++) if ($i ~ /^rows=/ && substr($i, 6) + 0 > 0) print "C", t }
    /snapshot of a table is done/ { print "E", t }' "$logs/crash.ref" >"$logs/crash.seq"
  total=$(wc -l <"$logs/crash.seq" | tr -d ' ')
  tables=$(grep -c '^E' "$logs/crash.seq" || :)
  [ "$tables" = 7 ] || fail "crash: the undisturbed start read $tables tables, expected 7"
  # A table of three chunks or more that is not the last one: its second chunk and its end.
  at=$(awk -v total="$total" '
    $1 == "C" { n[$2]++; if (n[$2] == 2) second[$2] = NR }
    $1 == "E" && n[$2] >= 3 && NR < total && !found { print second[$2], NR; found = 1 }' "$logs/crash.seq")
  [ -n "$at" ] || fail "crash: no table of three chunks before the last table: $(tr '\n' ' ' <"$logs/crash.seq" | cut -c1-300)"
  chunk=${at% *}
  end=${at#* }
  crash_once slot after-slot 0
  crash_once begun after-sink:1 1
  crash_once chunk-open "mid-sink:$chunk" $((chunk - 1))
  crash_once chunk-stored "after-sink:$chunk" "$chunk"
  crash_once between "after-sink:$end" "$end"
  crash_once end-open "mid-sink:$total" $((total - 1))
  crash_once end-stored "after-sink:$total" "$total"
}

# The pipeline ended because another process opened the sink.
ended() { # name seconds
  for _ in $(seq 1 "$2"); do
    alive || break
    sleep 1
  done
  if alive; then return 1; fi
  wait "$cp" 2>/dev/null || :
  grep -q superseded "$logs/$1"
}
# ask NAME ARGS...: `cdc snapshot`; the tables it names, sorted, in one line.
ask() {
  out=$1
  shift
  "$bin/cdc" snapshot "$@" >"$logs/$out.out" 2>"$logs/$out" || return 1
  asked=$(sort "$logs/$out.out" | tr '\n' ' ' | sed 's/ $//')
}
# refused NAME TEXT ARGS...: `cdc snapshot` fails and says why.
refused() {
  out=$1
  text=$2
  shift 2
  if "$bin/cdc" snapshot "$@" >"$logs/$out.out" 2>"$logs/$out"; then fail "again: \`cdc snapshot $*\` was not refused"; fi
  grep -q "$text" "$logs/$out" || fail "again: \`cdc snapshot $*\` was refused with: $(tail -n 1 "$logs/$out" | cut -c1-300)"
}
# The record of snapshots: tables, done, positions.
recorded() { qs "SELECT count(*) || ' ' || count(*) FILTER (WHERE state = 'done') || ' ' || count(DISTINCT snapshot_lsn) FROM row_snapshots"; }
# reads_but TABLES: the READ events of every other table, counted.
reads_but() { qs "SELECT coalesce(string_agg(s.table_name || '=' || x.n, ',' ORDER BY s.table_name), '')
  FROM row_snapshots s, LATERAL (SELECT count(*) n FROM row_events e WHERE e.relation_oid = s.relation_oid AND e.event->>'op' = 'READ') x
  WHERE s.table_name <> ALL(string_to_array('$1', ','))"; }
# of TABLE WHAT: events of one table.
of() { qs "SELECT count(*) FROM row_events e WHERE e.relation_oid IN (SELECT relation_oid FROM row_schemas WHERE table_name = '$1') AND $2"; }

# A sink that was set up before tables could be asked for again gets the new record.
cold_sink() {
  docker exec -i "$S" psql -Xq -v ON_ERROR_STOP=1 -U postgres -d postgres -c "CREATE DATABASE old_sink" || fail "again: no database for the old sink"
  old() { docker exec -i "$S" psql -XAtq -v ON_ERROR_STOP=1 -U postgres -d old_sink "$@"; }
  # The table as Step 5 created it, with a table in each state.
  old -c "CREATE TABLE public.row_snapshots(
     relation_oid oid PRIMARY KEY, schema_name text NOT NULL, table_name text NOT NULL,
     state text NOT NULL CHECK (state IN ('pending', 'copying', 'done')),
     snapshot_lsn pg_lsn, chunks jsonb NOT NULL DEFAULT '[]', next_index bigint,
     CHECK ((state = 'pending') = (snapshot_lsn IS NULL)),
     CHECK ((state = 'pending') = (next_index IS NULL)));
   INSERT INTO public.row_snapshots VALUES (1, 'public', 'a', 'pending', NULL, '[]', NULL),
     (2, 'public', 'b', 'copying', '0/10', '[[0,0]]', 4294967300), (3, 'public', 'c', 'done', '0/10', '[]', 4294967400)" ||
    fail "again: the old record of snapshots was not created"
  for _ in 1 2; do
    old <sql/sink.sql >"$logs/old-sink" 2>&1 || fail "again: sql/sink.sql failed on a sink of Step 5: $(tail -n 2 "$logs/old-sink")"
  done
  checks=$(old -c "SELECT string_agg(conname, ',' ORDER BY conname) FROM pg_constraint WHERE conrelid = 'public.row_snapshots'::regclass AND contype = 'c'")
  [ "$checks" = "row_snapshots_made,row_snapshots_numbered,row_snapshots_state" ] || fail "again: the checks of the old sink are now: $checks"
  # What Step 6 writes, and what nobody may write.
  old -c "UPDATE public.row_snapshots SET state = 'pending', requested_lsn = '0/20' WHERE relation_oid = 3;
          UPDATE public.row_snapshots SET state = 'withdrawn' WHERE relation_oid = 1" ||
    fail "again: the old sink does not take a table that is asked for again"
  for bad in "state = 'gone'" "next_index = NULL" "state = 'done', snapshot_lsn = NULL, next_index = NULL"; do
    if old -c "UPDATE public.row_snapshots SET $bad WHERE relation_oid = 2" >/dev/null 2>&1; then fail "again: the old sink takes a record with $bad"; fi
  done
  [ "$(old -c "SELECT count(*) FROM public.row_snapshots")" = 3 ] || fail "again: the old sink lost its record"
  pass "again: sql/sink.sql, run twice on a sink as Step 5 created it, keeps the record of 3 tables and replaces its checks ($checks); a table asked for again and a withdrawn request are taken, three records that make no sense are not"
}

cagain() {
  pair_start || fail "again: databases did not start"
  unstarted again
  cold_sink
  fill
  tables=7
  # Before the first start there is nothing to ask for again.
  refused no-start "no pipeline has started on this sink yet" public.orders
  CDC_SNAPSHOT_CHUNK_BLOCKS=16 consumer_start again.1
  caught_up 120 || fail "again: the first start did not reach the stream"
  snapshot_done again $tables

  # What is refused, while a pipeline runs: none of it may take the sink from it.
  generation=$(qs "SELECT generation FROM row_checkpoint")
  q "CREATE TABLE public.snap_private(id int PRIMARY KEY)"
  refused no-table "cdc snapshot SCHEMA.TABLE"
  refused no-flag "cdc snapshot SCHEMA.TABLE" --every
  refused all-and "cdc snapshot SCHEMA.TABLE" --all public.orders
  refused unknown "public.nope is not a table of the publication" public.nope
  refused other-schema "other.orders is not a table of the publication" other.orders
  refused unpublished "public.snap_private is not a table of the publication" public.orders snap_private
  sleep 1
  alive || fail "again: the pipeline ended after requests that were refused"
  [ "$(qs "SELECT generation FROM row_checkpoint")" = "$generation" ] || fail "again: a request that was refused opened the sink"
  [ "$(recorded)" = "$tables $tables 1" ] || fail "again: a request that was refused changed the record: $(recorded)"
  pass "again: refused, with the pipeline left running: before the first start, no table, an unknown flag, --all with a table, a table that does not exist, one of another schema, one that is not published"

  # Condition 11. Two statements change rows without one event: the events no longer give
  # the tables.
  check reference reference start || fail "again: the reference slot was not created"
  q "ALTER TABLE orders ADD COLUMN extra int DEFAULT 7; ALTER TABLE accounts RENAME COLUMN balance TO amount"
  # Stored before the request: these stay.
  q "UPDATE orders SET status = 'a' WHERE id IN (1, 3); UPDATE accounts SET amount = 1 WHERE code = 'a5'"
  caught_up 60 || fail "again: the pipeline did not catch up after the DDL"
  if check state-ddl state; then fail "again: the state is right after ADD COLUMN with a default and RENAME COLUMN: $(line state-ddl state)"; fi
  broken=$(line state-ddl state)
  others=$(reads_but orders,accounts)
  ask ask1 public.orders accounts || fail "again: the request was refused: $(tail -n 1 "$logs/ask1" | cut -c1-300)"
  [ "$asked" = "public.accounts public.orders" ] || fail "again: asked for orders and accounts, the command names: $asked"
  at=$(qs "SELECT end_lsn FROM row_checkpoint")
  record=$(qs "SELECT string_agg(table_name || ' ' || state || ' ' || (requested_lsn = '$at')::text, ',' ORDER BY table_name) FROM row_snapshots WHERE state <> 'done'")
  [ "$record" = "accounts pending true,orders pending true" ] || fail "again: the record after the request is: $record"
  # After the request and before the snapshot: in the rows of the snapshot only. The
  # third table of the transaction was not asked for: its changes come from the stream.
  q "BEGIN; UPDATE orders SET status = 'b' WHERE id IN (1, 4); DELETE FROM orders WHERE id = 3;
     INSERT INTO orders(customer, total_cents) VALUES ('stopped', 1); DELETE FROM accounts WHERE code = 'a5';
     UPDATE order_items SET sku = 'b' WHERE order_id = 1; COMMIT"
  ended again.1 60 || fail "again: the pipeline that ran did not end as superseded"
  CDC_SNAPSHOT_TEST_PAUSE_MS=3000 CDC_SNAPSHOT_CHUNK_BLOCKS=16 consumer_start again.2
  said again.2 "waiting before the tables are locked" 60 || fail "again: the next start made no snapshot"
  # After the snapshot was made: from the stream.
  q "UPDATE orders SET status = 'c' WHERE id = 1; INSERT INTO accounts VALUES ('late', NULL, 5)"
  caught_up 120 || fail "again: the next start did not reach the stream"
  begun=$(grep -c "snapshot of a table begins" "$logs/again.2" || :)
  [ "$begun" = 2 ] || fail "again: two tables were asked for, $begun were read"
  if grep -q "another one is taken" "$logs/again.2"; then fail "again: the snapshot was taken more than once"; fi
  [ "$(reads_but orders,accounts)" = "$others" ] || fail "again: a table that was not asked for was read: $others before, $(reads_but orders,accounts) after"
  [ "$(recorded)" = "$tables $tables 2" ] || fail "again: the record (tables, done, positions) is: $(recorded)"
  [ "$(q "SELECT string_agg(slot_name, ',' ORDER BY slot_name) FROM pg_replication_slots")" = "row_lab_slot,verifier_reference" ] ||
    fail "again: the slots are: $(q "SELECT string_agg(slot_name, ',') FROM pg_replication_slots")"
  check state state || fail "again: the state differs after the tables were read again"
  check events events --wait 60 || fail "again: the events differ from the reference: $(line events events)"
  left=$(line events events | sed -n 's/.* before_snapshot=\([0-9]*\).*/\1/p')
  [ "$left" = 5 ] || fail "again: 5 changes were made between the request and the snapshot, the comparison counts $left"
  check snapshot snapshot || fail "again: the snapshot is not in order: $(line snapshot snapshot)"
  check schemas schemas || fail "again: the record of the schemas is not right"
  order=$(qs "SELECT string_agg(event->>'op' || coalesce(':' || (event->'after'->>'status'), ''), ' ' ORDER BY commit_lsn, event_index) FROM row_events
    WHERE relation_oid = (SELECT DISTINCT relation_oid FROM row_schemas WHERE table_name = 'orders')
      AND coalesce(event->'after'->>'id', event->'before'->>'id') = '1'")
  [ "$order" = "READ:created UPDATE:a READ:b UPDATE:c" ] || fail "again: the events of one row are: $order"
  [ "$(of order_items "e.xid IS NOT NULL")" = 3 ] || fail "again: the changes of a table that was not asked for: $(of order_items "e.xid IS NOT NULL") of 3 in the stream"
  [ "$(restarts again.2)" = 0 ] || fail "again: the pipeline restarted"
  pass "again: after ADD COLUMN with a default and RENAME COLUMN the events did not give the rows ($broken)"
  pass "again: \`cdc snapshot public.orders accounts\` ended the pipeline as superseded; the next start read 2 of $tables tables; $(line state state)"
  pass "again: one row's events ($order): the change before the request is kept, the one between request and snapshot is in the rows only, the one after the snapshot came from the stream; $(line events events)"
  pass "again: $(line snapshot snapshot)"

  # A table that is published later: its changes are delivered, its rows are not, and
  # the pipeline says so once.
  q "CREATE TABLE public.snap_late(id int PRIMARY KEY, v int);
     INSERT INTO public.snap_late SELECT g, g FROM generate_series(1, 100) g;
     ALTER PUBLICATION row_lab_pub ADD TABLE public.snap_late;
     GRANT SELECT ON public.snap_late TO cdc_replicator, cdc_verifier"
  q "INSERT INTO snap_late VALUES (101, 1)"
  q "INSERT INTO snap_late VALUES (102, 1)"
  caught_up 60 || fail "again: the pipeline did not catch up with the new table"
  warned=$(grep -c "no snapshot is recorded for this table" "$logs/again.2" || :)
  [ "$warned" = 1 ] || fail "again: the pipeline said $warned times that a table has no snapshot"
  if check state-late state; then fail "again: the state is right although the rows of a table published later were never read"; fi
  ask ask2 public.snap_late || fail "again: the request for the new table was refused: $(tail -n 1 "$logs/ask2" | cut -c1-300)"
  q "INSERT INTO snap_late VALUES (103, 1)"
  ended again.2 60 || fail "again: the pipeline did not end as superseded (new table)"
  CDC_SNAPSHOT_CHUNK_BLOCKS=16 consumer_start again.3
  caught_up 120 || fail "again: the start after the request for the new table did not reach the stream"
  tables=8
  [ "$(of snap_late "e.event->>'op' = 'READ'") $(of snap_late "e.xid IS NOT NULL")" = "103 2" ] ||
    fail "again: the new table has (READ, stream): $(of snap_late "e.event->>'op' = 'READ'") $(of snap_late "e.xid IS NOT NULL")"
  [ "$(recorded)" = "$tables $tables 3" ] || fail "again: the record (tables, done, positions) is: $(recorded)"
  check state-late2 state || fail "again: the state differs after the new table was read"
  check snapshot-late snapshot || fail "again: the snapshot is not in order (new table)"
  pass "again: a table published later: 2 changes delivered and one warning, the state wrong; after \`cdc snapshot public.snap_late\` 103 rows read; $(line state-late2 state)"

  # The pipeline ends while a table is read again, and the table changes meanwhile.
  ask ask3 orders || fail "again: the request before the crash was refused"
  q "UPDATE orders SET status = 'e' WHERE id = 1"
  ended again.3 60 || fail "again: the pipeline did not end as superseded (crash)"
  rc=0
  CDC_SNAPSHOT_CHUNK_BLOCKS=16 "$bin/cdc" --crash-at after-sink:2 >"$logs/again.crash" 2>&1 || rc=$?
  [ "$rc" = 86 ] || fail "again: the pipeline did not end at after-sink:2 (exit code $rc)"
  record=$(qs "SELECT string_agg(table_name || ' ' || state, ',') FROM row_snapshots WHERE state <> 'done'")
  [ "$record" = "orders copying" ] || fail "again: the record after the crash is: $record"
  q "DELETE FROM orders WHERE id = 4; UPDATE orders SET status = 'f' WHERE id = 1"
  CDC_SNAPSHOT_CHUNK_BLOCKS=16 consumer_start again.4
  caught_up 120 || fail "again: the start after the crash did not reach the stream"
  [ "$(grep -c "snapshot of a table begins" "$logs/again.4" || :)" = 1 ] || fail "again: the start after the crash did not read one table"
  [ "$(of orders "e.event->>'op' = 'SNAPSHOT_BEGIN'") $(of orders "e.event->>'op' = 'SNAPSHOT_END'")" = "4 3" ] ||
    fail "again: the markers of orders (begin, end): $(of orders "e.event->>'op' = 'SNAPSHOT_BEGIN'") $(of orders "e.event->>'op' = 'SNAPSHOT_END'")"
  check state-crash state || fail "again: the state differs after the crash"
  check snapshot-crash snapshot || fail "again: the snapshot is not in order after the crash"
  pass "again: the pipeline ended after the first chunk of a table that was asked for again; the next start read it from its beginning (4 SNAPSHOT_BEGIN, 3 SNAPSHOT_END in all); $(line state-crash state)"

  # Every table.
  ask ask4 --all || fail "again: the request for all tables was refused"
  [ "$(wc -l <"$logs/ask4.out" | tr -d ' ')" = $tables ] || fail "again: --all names: $asked"
  q "INSERT INTO snap_empty VALUES (50, 'all')"
  ended again.4 60 || fail "again: the pipeline did not end as superseded (--all)"
  CDC_SNAPSHOT_CHUNK_BLOCKS=16 consumer_start again.5
  caught_up 180 || fail "again: the start after --all did not reach the stream"
  [ "$(grep -c "snapshot of a table begins" "$logs/again.5" || :)" = $tables ] || fail "again: --all did not read $tables tables"
  [ "$(qs "SELECT count(*) || ' ' || count(*) FILTER (WHERE state = 'done') || ' ' || count(DISTINCT snapshot_lsn) FROM row_snapshots")" = "$tables $tables 1" ] ||
    fail "again: the record after --all is: $(recorded)"
  check state-all state || fail "again: the state differs after --all"
  check snapshot-all snapshot || fail "again: the snapshot is not in order after --all"
  pass "again: \`cdc snapshot --all\` named $tables tables and the next start read them; $(line state-all state)"

  # A table that is dropped while its request is open can never be read: the request is
  # withdrawn and the pipeline goes on.
  ask ask5 snap_late orders || fail "again: the request before the DROP TABLE was refused"
  q "DROP TABLE public.snap_late; INSERT INTO snap_empty VALUES (51, 'drop')"
  ended again.5 60 || fail "again: the pipeline did not end as superseded (drop)"
  consumer_start again.6
  said again.6 "the request is withdrawn" 60 || fail "again: the request for the dropped table was not withdrawn"
  caught_up 120 || fail "again: the pipeline did not go on after the table was dropped"
  record=$(qs "SELECT string_agg(table_name || ' ' || state, ',') FROM row_snapshots WHERE state <> 'done'")
  [ "$record" = "snap_late withdrawn" ] || fail "again: the record after the DROP TABLE is: $record"
  [ "$(grep -c "snapshot of a table begins" "$logs/again.6" || :)" = 1 ] || fail "again: the table asked for with the dropped one was not read"
  q "UPDATE orders SET status = 'g' WHERE id = 1; INSERT INTO snap_empty VALUES (52, 'after')"
  caught_up 60 || fail "again: the pipeline did not catch up after the withdrawal"
  [ "$(restarts again.6)" = 0 ] || fail "again: the pipeline restarted"
  check state-drop state || fail "again: the state differs after the table was dropped"
  check snapshot-drop snapshot || fail "again: the snapshot is not in order after the table was dropped"
  check schemas-drop schemas || fail "again: the record of the schemas is not right at the end"
  # A second start asks nobody and reads nothing.
  consumer_stop again
  reads=$(ops READ)
  "$bin/cdc" --once >"$logs/again.7" 2>&1 || fail "again: the last start failed"
  [ "$(ops READ)" = "$reads" ] || fail "again: a start without a request read rows"
  pass "again: a table dropped while its request was open: the request is withdrawn with a warning, the other table of the request is read and the pipeline goes on; $(line state-drop state)"
  pass "again: $(line snapshot-drop snapshot)"
}

ci7() { # condition 9: the first start writes nothing to the source but its slot
  # Nothing but the checkpointer writes WAL on its own, and it is not due during the run.
  pair_start -c autovacuum=off -c checkpoint_timeout=30min || fail "i7: databases did not start"
  unstarted i7
  fill
  q "CHECKPOINT"
  sleep 20
  # Every row and the definition of every object, and what has a transaction ID assigned.
  print() {
    docker exec "$C" pg_dump -U postgres -d row_lab --schema-only | grep -v '^\\\(un\)\{0,1\}restrict ' | md5sum | cut -d' ' -f1
    for t in orders type_lab order_items accounts '"Snap Odd"' snap_nothing snap_empty; do
      q "SELECT md5(coalesce(string_agg(md5(t::text), '' ORDER BY t::text), '')) || ' ' || count(*) || ' ' ||
           coalesce(max(age(xmin)), 0) - coalesce(min(age(xmin)), 0) FROM public.$t t"
    done
    q "SELECT string_agg(c.oid::text || ':' || c.relfilenode::text || ':' || c.xmin::text, ',' ORDER BY c.oid) FROM pg_class c" | md5sum | cut -d' ' -f1
    q "SELECT md5(string_agg(a.attrelid::text || a.attnum::text || a.xmin::text, ',' ORDER BY a.attrelid, a.attnum)) FROM pg_attribute a"
  }
  print >"$logs/print.before"
  xid0=$(q "SELECT pg_snapshot_xmax(pg_current_snapshot())")
  # Where the next record goes, not how far the WAL is written: that can be in the middle
  # of a record of the statements above, and the rest of it would be counted here.
  wal0=$(q "SELECT pg_current_wal_insert_lsn()")
  CDC_SNAPSHOT_CHUNK_BLOCKS=16 "$bin/cdc" --once >"$logs/i7" 2>&1 || fail "i7: the first start failed"
  grep -q "snapshot done" "$logs/i7" || fail "i7: no snapshot was taken"
  wal1=$(q "SELECT pg_current_wal_insert_lsn()")
  wal=$(q "SELECT '$wal1'::pg_lsn - '$wal0'")
  xid1=$(q "SELECT pg_snapshot_xmax(pg_current_snapshot())")
  print >"$logs/print.after"
  snapshot_done i7 7
  cmp -s "$logs/print.before" "$logs/print.after" || fail "i7: the source is not what it was: $(diff "$logs/print.before" "$logs/print.after" | head -n 4)"
  [ "$xid1" = "$xid0" ] || fail "i7: the first start used transaction IDs of the source: $xid0 before, $xid1 after"
  left=$(q "SELECT count(*) FROM pg_stat_activity WHERE usename = 'cdc_replicator'")
  [ "$left" = 0 ] || fail "i7: $left sessions of the pipeline are left on the source"
  [ "$(q "SELECT count(*) FROM pg_prepared_xacts")" = 0 ] || fail "i7: a prepared transaction is left"
  check state state || fail "i7: the state differs"
  # A slot's creation logs the transactions that are running, twice here; a few hundred bytes.
  # What was written, by kind of record, should it be more.
  docker exec -u postgres "$C" sh -c "pg_waldump -p \"\$PGDATA/pg_wal\" -s $wal0 -e $wal1 2>&1" >"$logs/i7.wal" || :
  written=$(cut -c1-300 "$logs/i7.wal" |
    sed -n 's/^rmgr: \([A-Za-z0-9]*\) .* desc: \([A-Z_+0-9]*\).*/\1:\2/p' | sort | uniq -c | awk '{ printf "%s x%s ", $2, $1 }')
  [ "$wal" -lt 4096 ] || fail "i7: the first start made the source write $wal bytes of WAL: $written"
  pass "i7: tables and catalog of the source are the same before and after the first start; no transaction ID was used; $wal bytes of WAL (two slots created: $written); $(ops READ) rows read; no session left"
}

for c in rows never ddl wait i7 crash again; do
  if wants $c; then c$c; fi
done
# `load` again, with a fresh source, when the source server itself ended.
if wants load; then
  for attempt in 1 2 3 4; do
    rc=0
    cload || rc=$?
    [ "$rc" = 0 ] && break
    [ "$rc" = 75 ] && [ "$attempt" -lt 4 ] || fail "load: the source server could not decode the WAL of its slot, $attempt times"
    echo "NOTE  load: the source server could not decode the WAL of its slot (attempt $attempt): $(docker logs "$C" 2>&1 | grep -m1 -Eo "($UNDECODABLE).*" | cut -c1-120); the part is run again"
    kill -9 "$cp" 2>/dev/null || :
    wait "$cp" 2>/dev/null || :
    pair_stop
  done
fi
echo "ALL PASS: $ONLY"
