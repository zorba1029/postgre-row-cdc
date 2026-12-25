#!/bin/sh
# Shows that the verifier finds what it is there to find: events are damaged on purpose and
# each damage must be reported (completion condition 7 of notes/v0.4-spec.md, 10 of
# notes/v0.5-spec.md, 13 of notes/v0.7-spec.md, 11 of notes/v0.8-spec.md).
# Uses its own throw-away containers on ports 55438 (source) and 55448 (sink); the lab is not touched.
set -eu
C=pg-row-cdc-vcheck
SOURCE_PORT=55438
SINK_PORT=55448
bin=./target/debug
. scripts/pair.sh
out=$(mktemp)
dir=$(mktemp -d)

pass() { echo "PASS  $*"; }
fail() {
  echo "FAIL  $*"
  cat "$out"
  exit 1
}
pp=""
cleanup() {
  [ -z "$pp" ] || kill -9 "$pp" 2>/dev/null || :
  pair_stop
  rm -rf "$out" "$dir"
}
trap cleanup EXIT

pair_start -c max_prepared_transactions=20 -c deadlock_timeout=100ms 2>/dev/null

# Rows that end in every way: untouched, updated, deleted, with NULL and with a value large
# enough to be stored out of line (random, so that compression does not keep it in line).
q "INSERT INTO orders(customer,total_cents) SELECT 'plain', g FROM generate_series(1,40) g;
INSERT INTO orders(customer,total_cents,note)
  SELECT 'big', g, (SELECT string_agg(md5(random()::text), '') FROM generate_series(1,200) WHERE g > 0)
  FROM generate_series(1,5) g;
UPDATE orders SET status='paid' WHERE id % 3 = 0;
UPDATE orders SET note='it''s \"quoted\", with a comma' WHERE id % 7 = 0;
BEGIN; UPDATE orders SET total_cents = total_cents + 1 WHERE id % 5 = 0; DELETE FROM orders WHERE id % 10 = 0; COMMIT;
BEGIN; DELETE FROM orders WHERE id = 1; ROLLBACK;"
"$bin/cdc" --once 2>/dev/null

# expect CODE FIELD=VALUE... : runs the comparison and checks its exit code and its counts.
# compare: the comparison and its arguments; its result line starts with the first word.
compare=state
expect() {
  want=$1
  shift
  rc=0
  # shellcheck disable=SC2086
  "$bin/verifier" $compare >"$out" 2>&1 || rc=$?
  [ "$rc" = "$want" ] || fail "$label: exit code $rc, expected $want"
  for field in "$@"; do
    grep -q "^${compare%% *} \(.* \)\{0,1\}$field\( \|$\)" "$out" || fail "$label: expected $field"
  done
}
# number FIELD: the value of a field of the last result.
number() { sed -n "s/^${compare%% *} \(.* \)\{0,1\}$1=\([0-9]*\).*/\2/p" "$out"; }
damage() { # label, SQL that changes row_events or row_schemas
  label=$1
  qs "CREATE TABLE keep AS TABLE row_events; CREATE TABLE keep_schemas AS TABLE row_schemas; $2" >/dev/null
}
restore() {
  qs "TRUNCATE row_events, row_schemas; INSERT INTO row_events TABLE keep; INSERT INTO row_schemas TABLE keep_schemas;
      DROP TABLE keep, keep_schemas"
}
# The last event of a row that still exists / that was deleted.
last="SELECT DISTINCT ON (coalesce(event#>>'{after,id}', event#>>'{before,id}')) commit_lsn, event_index, event
      FROM row_events ORDER BY coalesce(event#>>'{after,id}', event#>>'{before,id}'), commit_lsn DESC, event_index DESC"

label="undamaged"
expect 0 missing=0 extra=0 different=0
[ "$(q "SELECT count(*) FROM orders")" = "$(sed -n 's/^state .* rebuilt_rows=\([0-9]*\) .*/\1/p' "$out")" ] ||
  fail "undamaged: rebuilt row count"
pass "undamaged events: $(grep '^state ' "$out")"

damage "changed value" "UPDATE row_events e SET event = jsonb_set(e.event, '{after,status}', '\"tampered\"')
  FROM (SELECT * FROM ($last) l WHERE event->>'op' <> 'DELETE' LIMIT 1) t
  WHERE (e.commit_lsn, e.event_index) = (t.commit_lsn, t.event_index)"
expect 1 missing=0 extra=0 different=1
restore
pass "a changed value in the last event of a row is reported as different"

damage "removed DELETE" "DELETE FROM row_events e
  USING (SELECT * FROM ($last) l WHERE event->>'op' = 'DELETE' LIMIT 1) t
  WHERE (e.commit_lsn, e.event_index) = (t.commit_lsn, t.event_index)"
expect 1 missing=0 extra=1 different=0
restore
pass "a removed DELETE is reported as an extra row"

damage "removed INSERT" "DELETE FROM row_events e
  USING (SELECT * FROM ($last) l WHERE event->>'op' = 'INSERT' LIMIT 1) t
  WHERE (e.commit_lsn, e.event_index) = (t.commit_lsn, t.event_index)"
expect 1 missing=1 extra=0 different=0
restore
pass "a removed INSERT is reported as a missing row"

damage "removed UPDATE" "DELETE FROM row_events e
  USING (SELECT * FROM ($last) l WHERE event->>'op' = 'UPDATE' LIMIT 1) t
  WHERE (e.commit_lsn, e.event_index) = (t.commit_lsn, t.event_index)"
expect 1 missing=0 extra=0 different=1
restore
pass "a removed UPDATE is reported as different"

label="restored"
expect 0 missing=0 extra=0 different=0

label="unreachable database"
rc=0
VERIFIER_SINK_URL=postgresql://postgres:local_only@127.0.0.1:1/row_lab "$bin/verifier" state >"$out" 2>&1 || rc=$?
[ "$rc" = 2 ] || fail "unreachable database: exit code $rc, expected 2"
pass "a comparison that cannot be made ends with code 2, not with a verdict"

# The other two comparisons, on a workload of the load generator. The reference slot is
# created before it; the pipeline has stopped, so the comparisons go up to where the sink is.
label="reference"
"$bin/verifier" reference start >"$out" 2>&1 || fail "the reference slot was not created"
# Changes with a known shape, for the damages below: a row whose long value an UPDATE leaves
# alone (the server then does not send it), and tables that are emptied.
q "INSERT INTO accounts(code,balance) VALUES ('gone1',1),('gone2',2);
INSERT INTO order_items(order_id,line,sku,memo)
  SELECT 1, 1, 'a', string_agg(md5(random()::text), '') FROM generate_series(1,200);
UPDATE order_items SET sku='b' WHERE order_id=1;
TRUNCATE accounts, type_lab RESTART IDENTITY;"
"$bin/producer" load --seed 3 --sessions 3 --transactions 80 --big-rows 300 --two-phase \
  --journal "$dir/journal" >"$out" 2>&1 || fail "the load failed"
"$bin/cdc" --once 2>/dev/null
# Events of one transaction with at least two of them, in order.
tx="SELECT commit_lsn, event_index, xid FROM row_events WHERE xid = (
      SELECT xid FROM row_events WHERE event->'after'->>'origin' IS NOT NULL
      GROUP BY xid HAVING count(*) >= 3 ORDER BY xid LIMIT 1) ORDER BY event_index"

# An event made up for a damage: the columns it is inserted into, the schema version it
# points to (the table has one), and the event itself with a marker, if one is given.
into="commit_lsn, event_index, xid, relation_oid, schema_version, event"
version="(SELECT relation_oid FROM row_schemas WHERE table_name = 'orders'), (SELECT version FROM row_schemas WHERE table_name = 'orders')"
# of TABLE: the condition that an event e is of that table.
of() { echo "e.relation_oid = (SELECT relation_oid FROM row_schemas WHERE table_name = '$1' LIMIT 1)"; }
# The UPDATE above, which has the key and not the long value.
partial="SELECT commit_lsn, event_index FROM row_events e
         WHERE $(of order_items) AND event->>'op' = 'UPDATE' AND event#>>'{key,order_id}' = '1'"
event() { echo "'{\"v\":2,\"op\":\"INSERT\",\"key\":null,\"before\":null,\"after\":{\"id\":1,\"origin\":${1:+\"}${1:-null}${1:+\"}}}'"; }
# One event of the load that has a new row.
with_row="SELECT commit_lsn, event_index FROM row_events
          WHERE event->'after'->>'origin' IS NOT NULL ORDER BY commit_lsn, event_index LIMIT 1"

compare="events --wait 0 --keep"
label="undamaged events"
expect 0 missing=0 extra=0 different=0 misordered=0
[ "$(number reference_events)" -gt 100 ] || fail "undamaged events: the reference is nearly empty"
[ "$(number reference_events)" = "$(number sink_events)" ] || fail "undamaged events: counts differ"
pass "undamaged events: $(grep '^events ' "$out")"

damage "removed event" "DELETE FROM row_events e USING (SELECT * FROM ($tx) t OFFSET 1 LIMIT 1) t
  WHERE (e.commit_lsn, e.event_index) = (t.commit_lsn, t.event_index)"
expect 1 extra=0 misordered=0
# Every later event of the transaction moves up one place: the last place is missing.
[ "$(number missing)" = 1 ] || fail "removed event: missing=$(number missing)"
restore
pass "a removed event is reported as missing"

damage "changed value" "UPDATE row_events e SET event = jsonb_set(e.event, '{after,status}', '\"tampered\"')
  FROM (SELECT * FROM ($tx) t LIMIT 1) t WHERE (e.commit_lsn, e.event_index) = (t.commit_lsn, t.event_index)"
expect 1 missing=0 extra=0 different=1 misordered=0
restore
pass "a changed value is reported as different"

# The value is the same and its type is not: a number stored as a text.
damage "changed type" "UPDATE row_events e
  SET event = jsonb_set(e.event, '{after,total_cents}', to_jsonb(e.event#>>'{after,total_cents}'))
  FROM ($with_row) t WHERE (e.commit_lsn, e.event_index) = (t.commit_lsn, t.event_index)"
[ "$(qs "SELECT count(*) FROM row_events e, keep k WHERE (e.commit_lsn, e.event_index) = (k.commit_lsn, k.event_index)
         AND jsonb_typeof(e.event#>'{after,total_cents}') = 'string'
         AND e.event#>>'{after,total_cents}' = k.event#>>'{after,total_cents}'")" = 1 ] ||
  fail "changed type: the damage was not made"
expect 1 missing=0 extra=0 different=1 misordered=0
restore
pass "a number stored as a text of the same digits is reported as different"

# The event points to a schema version that is not recorded: nobody can say what it is of.
damage "unrecorded schema version" "UPDATE row_events e SET schema_version = 99
  FROM ($with_row) t WHERE (e.commit_lsn, e.event_index) = (t.commit_lsn, t.event_index)"
expect 1 extra=0 misordered=0
[ "$(number missing)" -ge 1 ] || fail "unrecorded schema version: missing=$(number missing)"
restore
pass "an event that points to a schema version that is not recorded is reported"

# The key of the row before the change: without it nobody can say which row was changed.
damage "removed key" "UPDATE row_events e SET event = jsonb_set(e.event, '{key}', 'null')
  FROM ($partial) t WHERE (e.commit_lsn, e.event_index) = (t.commit_lsn, t.event_index)"
[ "$(qs "SELECT count(*) FROM row_events e, keep k WHERE (e.commit_lsn, e.event_index) = (k.commit_lsn, k.event_index)
         AND e.event->'key' = 'null' AND k.event->'key' <> 'null'")" = 1 ] || fail "removed key: the damage was not made"
expect 1 missing=0 extra=0 different=1 misordered=0
restore
pass "an event without the key of its row is reported as different"

# The server did not send the value; an event that has one made it up.
damage "filled value" "UPDATE row_events e
  SET event = jsonb_set(e.event - 'unchanged', '{after,memo}', '\"made up\"')
  FROM ($partial) t WHERE (e.commit_lsn, e.event_index) = (t.commit_lsn, t.event_index) AND e.event ? 'unchanged'"
[ "$(qs "SELECT count(*) FROM row_events e, keep k WHERE (e.commit_lsn, e.event_index) = (k.commit_lsn, k.event_index)
         AND NOT e.event ? 'unchanged' AND k.event->'unchanged' = '[\"memo\"]'")" = 1 ] || fail "filled value: the damage was not made"
expect 1 missing=0 extra=0 different=1 misordered=0
restore
pass "a value in the place of one that was not delivered is reported as different"

damage "removed TRUNCATE" "DELETE FROM row_events e WHERE $(of type_lab) AND event->>'op' = 'TRUNCATE'"
[ "$(qs "SELECT (SELECT count(*) FROM keep) - (SELECT count(*) FROM row_events)")" = 1 ] || fail "removed TRUNCATE: the damage was not made"
expect 1 missing=1 extra=0 different=0 misordered=0
restore
pass "a removed TRUNCATE is reported as missing"

damage "changed option of TRUNCATE" "UPDATE row_events e SET event = jsonb_set(e.event, '{cascade}', 'true')
  WHERE $(of accounts) AND event->>'op' = 'TRUNCATE'"
expect 1 missing=0 extra=0 different=1 misordered=0
restore
pass "a TRUNCATE with another option is reported as different"

damage "changed old value" "UPDATE row_events e SET event = jsonb_set(e.event, '{before,customer}', '\"tampered\"')
  FROM (SELECT commit_lsn, event_index FROM row_events
        WHERE event->>'op' = 'DELETE' AND event->'before'->>'origin' IS NOT NULL LIMIT 1) t
  WHERE (e.commit_lsn, e.event_index) = (t.commit_lsn, t.event_index)"
expect 1 missing=0 extra=0 different=1 misordered=0
restore
pass "a changed value in the old row is reported as different"

damage "exchanged places" "WITH two AS (SELECT * FROM ($tx) t LIMIT 2),
  moved AS (UPDATE row_events e SET event_index = -1 - e.event_index FROM two
            WHERE (e.commit_lsn, e.event_index) = (two.commit_lsn, two.event_index) RETURNING e.commit_lsn)
  SELECT count(*) FROM moved;
  UPDATE row_events e SET event_index = s.new FROM (
    SELECT commit_lsn, event_index, -1 - (first_value(event_index) OVER w + last_value(event_index) OVER w - event_index) AS new
    FROM row_events WHERE event_index < 0
    WINDOW w AS (PARTITION BY commit_lsn ORDER BY event_index ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)) s
  WHERE (e.commit_lsn, e.event_index) = (s.commit_lsn, s.event_index)"
expect 1 missing=0 extra=0 different=2 misordered=0
restore
pass "two events that exchanged places are reported as different"

damage "added event" "INSERT INTO row_events($into)
  SELECT commit_lsn, max(event_index) + 1, xid, $version, $(event)
  FROM ($tx) t GROUP BY commit_lsn, xid"
expect 1 missing=0 extra=1 different=0 misordered=0
restore
pass "an event the server did not decode is reported as extra"

damage "added transaction" "INSERT INTO row_events($into)
  SELECT max(commit_lsn) + 1, 0, 4000000000, $version, $(event)
  FROM row_events"
expect 1 missing=0 extra=1 different=0 misordered=0
restore
pass "a transaction the server did not decode is reported as extra"

damage "moved transaction" "UPDATE row_events SET commit_lsn = (SELECT max(commit_lsn) + 1 FROM row_events)
  WHERE xid = (SELECT xid FROM ($tx) t LIMIT 1)"
expect 1 missing=0 extra=0 different=0
[ "$(number misordered)" -gt 0 ] || fail "moved transaction: misordered=0"
restore
pass "a transaction at another place in the order of commits is reported as misordered"

label="restored events"
compare="events --wait 0"
expect 0 missing=0 extra=0 different=0 misordered=0
[ "$(q "SELECT count(*) FROM pg_replication_slots WHERE slot_name LIKE 'verifier%'")" = 0 ] ||
  fail "the reference slot is left after the comparison"
"$bin/verifier" events >"$out" 2>&1 && fail "a comparison without a reference slot gave a verdict"
pass "the reference slot is dropped after the comparison; without it there is no verdict"

# The final state once more, now of every table of the load.
compare=state
label="undamaged state of the load"
expect 0 missing=0 extra=0 different=0
[ "$(number tables)" -ge 8 ] || fail "undamaged state of the load: tables=$(number tables)"
pass "undamaged state of the load: $(grep '^state ' "$out")"

damage "removed TRUNCATE" "DELETE FROM row_events e WHERE $(of accounts) AND event->>'op' = 'TRUNCATE'"
expect 1 missing=0 extra=2 different=0
restore
pass "a removed TRUNCATE is reported as the rows that are still there"

# The long value is in the INSERT only; the UPDATE after it says the value did not change.
damage "removed source of a value" "DELETE FROM row_events e
  WHERE $(of order_items) AND event->>'op' = 'INSERT' AND event#>>'{after,order_id}' = '1'"
expect 1 missing=0 extra=0 different=1
restore
pass "a row whose value was not delivered and is in no earlier event is reported as different"

damage "filled value" "UPDATE row_events e
  SET event = jsonb_set(e.event - 'unchanged', '{after,memo}', '\"made up\"')
  FROM ($partial) t WHERE (e.commit_lsn, e.event_index) = (t.commit_lsn, t.event_index)"
expect 1 missing=0 extra=0 different=1
restore
pass "a made-up value in the last event of a row is reported as different"

# The record of the schemas.
compare="schemas $dir/journal"
label="undamaged schemas"
expect 0 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0
# The load changed schemas, so there are more versions than tables.
[ "$(number tables)" -ge 8 ] && [ "$(number versions)" -gt "$(number tables)" ] ||
  fail "undamaged schemas: tables=$(number tables) versions=$(number versions)"
pass "undamaged schemas: $(grep '^schemas ' "$out")"

damage "removed schema version" "DELETE FROM row_schemas WHERE table_name = 'order_items'"
expect 1 repeated=0 gaps=0 stray=0 stale=0
[ "$(number unrecorded)" -ge 2 ] || fail "removed schema version: unrecorded=$(number unrecorded)"
restore
pass "events whose schema version is not recorded are reported"

# What a restart would do if the schema the source sends again were taken for a new one.
damage "repeated schema version" "INSERT INTO row_schemas
  SELECT relation_oid, version + 1, schema_name, table_name, replica_identity, columns, first_commit_lsn
  FROM row_schemas WHERE table_name = 'orders'"
expect 1 repeated=1 gaps=0 unrecorded=0 stray=0 stale=0
restore
pass "a schema version equal to the one before it is reported as repeated"

damage "skipped version number" "UPDATE row_schemas SET version = 3 WHERE table_name = 'accounts';
  UPDATE row_events e SET schema_version = 3 WHERE $(of accounts)"
expect 1 repeated=0 gaps=1 unrecorded=0 stray=0 stale=0
restore
pass "version numbers with a gap are reported"

damage "column outside the version" "UPDATE row_events e SET event = jsonb_set(e.event, '{after,ghost}', '1')
  FROM ($with_row) t WHERE (e.commit_lsn, e.event_index) = (t.commit_lsn, t.event_index)"
expect 1 repeated=0 gaps=0 unrecorded=0 stray=1 stale=0
restore
pass "an event with a column its schema version does not have is reported as stray"

damage "column missing from an event" "UPDATE row_events e SET event = e.event #- '{after,status}'
  FROM ($with_row) t WHERE (e.commit_lsn, e.event_index) = (t.commit_lsn, t.event_index)"
expect 1 repeated=0 gaps=0 unrecorded=0 stray=1 stale=0
restore
pass "an event without a column of its schema version is reported as stray"

damage "another schema than the catalog's" "UPDATE row_schemas SET replica_identity = 'f' WHERE table_name = 'accounts'"
expect 1 repeated=0 gaps=0 unrecorded=0 stray=0 stale=1
restore
pass "a newest schema version that is not what the catalog says is reported as stale"

# A version that is not the newest of its table, recorded with another identity than the
# DDL of the load gave the table then. Nothing but the journal says what it was.
changed="SELECT relation_oid, version FROM row_schemas s
         WHERE table_name LIKE 'load_r%' AND version > 1
           AND version < (SELECT max(version) FROM row_schemas m WHERE m.relation_oid = s.relation_oid)
         ORDER BY relation_oid, version LIMIT 1"
[ -n "$(qs "$changed")" ] || fail "schemas: the load left no table with three versions"
damage "another schema than the DDL made" "UPDATE row_schemas s SET replica_identity = 'i'
  FROM ($changed) t WHERE (s.relation_oid, s.version) = (t.relation_oid, t.version)"
expect 1 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=1
restore
pass "a schema version that is not what the DDL of the journal made is reported"

compare=schemas
label="schemas without the journal"
damage "another schema than the DDL made" "UPDATE row_schemas s SET replica_identity = 'i'
  FROM ($changed) t WHERE (s.relation_oid, s.version) = (t.relation_oid, t.version)"
expect 0 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
restore
pass "without the journal that damage is not seen: the journal is what the check adds"

compare="schemas $dir/journal"
label="restored schemas"
expect 0 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0

compare="journal $dir/journal"
label="undamaged journal"
expect 0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0
[ "$(number committed)" -gt 50 ] && [ "$(number rolled_back)" -gt 5 ] || fail "undamaged journal: too few transactions"
pass "undamaged journal: $(grep '^journal ' "$out")"
committed=$(grep '"outcome":"committed"' "$dir/journal" | grep -v '"marker":null' | sed -n '5s/.*"marker":"\([^"]*\)".*/\1/p')
rolled=$(grep '"outcome":"rolled_back"' "$dir/journal" | sed -n '2s/.*"marker":"\([^"]*\)".*/\1/p')
undone=$(grep '"outcome":"committed"' "$dir/journal" | grep '"undone":true' |
  sed -n '1s/.*"marker":"\([^"]*\)".*{"kind":"[a-z_]*","n":\([0-9]*\),"rows":[0-9]*,"undone":true}.*/\1.n\2/p')
[ -n "$committed" ] && [ -n "$rolled" ] && [ -n "$undone" ] || fail "journal: no transaction to damage ($committed/$rolled/$undone)"

damage "removed transaction" "DELETE FROM row_events WHERE xid =
  (SELECT xid FROM row_events WHERE event->'after'->>'origin' = '$committed')"
expect 1 missing=1 duplicated=0 rolled_back_present=0 undone_present=0 unrecorded=0
restore
pass "a committed transaction that is not in the sink is reported as missing"

damage "transaction twice" "INSERT INTO row_events($into) SELECT max(commit_lsn) + 1, 0, 4000000000, $version, $(event "$committed") FROM row_events"
expect 1 missing=0 duplicated=1 rolled_back_present=0
restore
pass "a committed transaction that is in the sink twice is reported as duplicated"

damage "rolled back marker" "INSERT INTO row_events($into) SELECT max(commit_lsn) + 1, 0, 4000000000, $version, $(event "$rolled") FROM row_events"
expect 1 missing=0 duplicated=0 rolled_back_present=1 undone_present=0 unrecorded=0
restore
pass "an event of a transaction that was rolled back is reported"

damage "rolled back statement" "INSERT INTO row_events($into) SELECT max(commit_lsn) + 1, 0, 4000000000, $version, $(event "$undone") FROM row_events"
expect 1 missing=0 duplicated=0 rolled_back_present=0 undone_present=1 unrecorded=0
restore
pass "an event of a statement whose savepoint was rolled back is reported"

damage "removed row of a statement" "DELETE FROM row_events e USING (
  SELECT commit_lsn, event_index FROM row_events WHERE event->'after'->>'origin' ~ '\.n[0-9]+$' LIMIT 1) t
  WHERE (e.commit_lsn, e.event_index) = (t.commit_lsn, t.event_index)"
expect 1 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=1 unrecorded=0
restore
pass "a statement with fewer rows in the sink than it wrote is reported"

damage "unknown transaction" "INSERT INTO row_events($into) SELECT max(commit_lsn) + 1, 0, 4000000000, $version, $(event "r1.s0.t999999") FROM row_events"
expect 1 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 unrecorded=1
restore
pass "a transaction of the load that the journal does not know is reported as unrecorded"

label="restored journal"
expect 0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0

# A reference slot that is left behind is named by `cdc setup`, and can be dropped by hand.
"$bin/verifier" reference start >"$out" 2>&1 || fail "the reference slot was not created again"
"$bin/cdc" setup source >"$out" 2>&1 || fail "setup failed with a reference slot present"
grep -q "a slot of the verifier is left" "$out" || fail "setup did not name the slot that was left"
"$bin/verifier" reference stop >"$out" 2>&1 || fail "the reference slot was not dropped"
[ "$(q "SELECT count(*) FROM pg_replication_slots WHERE slot_name LIKE 'verifier%'")" = 0 ] ||
  fail "the reference slot is still there"
pass "cdc setup names a reference slot that was left; verifier reference stop drops it"

# --- The snapshots (completion condition 13 of notes/v0.7-spec.md) ------------------------
# A source without a slot: the first start reads the tables, the second delivers changes.
PAIR_SETUP="setup --no-slot"
pair_start 2>/dev/null
PAIR_SETUP=
q "INSERT INTO orders(customer,total_cents) SELECT 'snap', g FROM generate_series(1,30) g;
INSERT INTO accounts(code,balance) SELECT 'a' || g, g FROM generate_series(1,30) g;
INSERT INTO order_items(order_id,line,sku) SELECT g, 1, 's' FROM generate_series(1,30) g"
"$bin/cdc" --once 2>/dev/null
q "UPDATE accounts SET balance = balance + 1 WHERE code IN ('a1', 'a2'); DELETE FROM order_items WHERE order_id = 3"
"$bin/cdc" --once 2>/dev/null

sdamage() { # label, SQL that changes row_events or row_snapshots
  label=$1
  qs "CREATE TABLE keep AS TABLE row_events; CREATE TABLE keep_snapshots AS TABLE row_snapshots; $2" >/dev/null
}
srestore() {
  qs "TRUNCATE row_events, row_snapshots; INSERT INTO row_events TABLE keep; INSERT INTO row_snapshots TABLE keep_snapshots;
      DROP TABLE keep, keep_snapshots"
}
# only KIND...: the snapshots are not in order: these kinds are counted and no other.
only() {
  expect 1
  for kind in unpaired mismatch stray repeated early gaps; do
    n=$(number "$kind")
    case " $* " in
    *" $kind "*) [ "${n:-0}" -gt 0 ] || fail "$label: $kind=${n:-none}" ;;
    *) [ "$n" = 0 ] || fail "$label: $kind=$n was not expected" ;;
    esac
  done
}
# The READ of one row of accounts, and of another.
read_of() { echo "SELECT commit_lsn, event_index FROM row_events e WHERE $(of accounts) AND event->>'op' = 'READ' AND event#>>'{after,code}' = '$1'"; }

compare=snapshot
label="undamaged snapshots"
expect 0 tables=4 done=4 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
[ "$(number reads)" -ge 90 ] || fail "undamaged snapshots: $(number reads) rows were read"
pass "undamaged snapshots: $(grep '^snapshot ' "$out")"
compare=state
expect 0 missing=0 extra=0 different=0
pass "undamaged state after a snapshot: $(grep '^state ' "$out")"

sdamage "a READ removed" "DELETE FROM row_events WHERE (commit_lsn, event_index) IN ($(read_of a7))"
compare=snapshot
only gaps
compare=state
expect 1 missing=1 extra=0 different=0
srestore
pass "a row that the snapshot does not have is reported: a number is missing among its events (gaps), and the row in the state (missing=1)"

sdamage "a row twice" "UPDATE row_events SET event = (SELECT event FROM row_events WHERE (commit_lsn, event_index) IN ($(read_of a7)))
  WHERE (commit_lsn, event_index) IN ($(read_of a8))"
compare=snapshot
only repeated
srestore
pass "a row that the snapshot delivered twice is reported as repeated"

sdamage "a marker removed" "DELETE FROM row_events e WHERE $(of accounts) AND event->>'op' = 'SNAPSHOT_END'"
expect 1
[ "$(number mismatch)" -gt 0 ] || fail "$label: mismatch=$(number mismatch)"
srestore
pass "a snapshot without its SNAPSHOT_END is reported: the record says done and the events do not (mismatch)"

sdamage "an end without a beginning" "DELETE FROM row_events e WHERE $(of accounts) AND event->>'op' = 'SNAPSHOT_BEGIN'"
expect 1
[ "$(number unpaired)" -gt 0 ] || fail "$label: unpaired=$(number unpaired)"
srestore
pass "a snapshot without its SNAPSHOT_BEGIN is reported as unpaired"

sdamage "a change before the snapshot" "INSERT INTO row_events(commit_lsn, event_index, xid, relation_oid, schema_version, event)
  SELECT s.snapshot_lsn - 16, 0, 1, e.relation_oid, e.schema_version, jsonb_set(e.event, '{op}', '\"INSERT\"')
  FROM row_events e JOIN row_snapshots s USING (relation_oid) WHERE (e.commit_lsn, e.event_index) IN ($(read_of a7))"
only early
srestore
pass "a change of a table that committed before its snapshot is reported as early"

sdamage "a READ of a transaction" "UPDATE row_events SET xid = 5 WHERE (commit_lsn, event_index) IN ($(read_of a7))"
only stray
srestore
pass "a READ that names a source transaction is reported as stray"

sdamage "a READ after the end" "UPDATE row_events SET event_index = (SELECT max(event_index) + 1 FROM row_events WHERE event_index >= 4294967296)
  WHERE (commit_lsn, event_index) IN ($(read_of a7))"
expect 1
[ "$(number stray)" -gt 0 ] || fail "$label: stray=$(number stray)"
srestore
pass "a READ that is not between the markers of its table is reported as stray"

sdamage "the record says copying" "UPDATE row_snapshots SET state = 'copying' WHERE table_name = 'accounts'"
only mismatch
srestore
pass "a record that says a table is still being read, when its snapshot has an end, is reported as mismatch"

sdamage "the record names another position" "UPDATE row_snapshots SET snapshot_lsn = snapshot_lsn + 64 WHERE table_name = 'accounts'"
expect 1
[ "$(number mismatch)" -gt 0 ] || fail "$label: mismatch=$(number mismatch)"
srestore
pass "a record with another position than the snapshot's events is reported as mismatch"

label="restored snapshots"
expect 0 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0

# --- The comparison while the source is written to (condition 11 of notes/v0.8-spec.md) ---
# A pipeline runs, and one transaction of the source stays prepared: every snapshot of the
# verifier has it as running, older transactions before it and newer ones after it.
PAIR_SETUP="setup --no-slot"
pair_start -c max_prepared_transactions=5 2>/dev/null
PAIR_SETUP=
q "INSERT INTO orders(customer,total_cents) SELECT 'read', g FROM generate_series(1,20) g"
CDC_IDLE_SECS=1 "$bin/cdc" >"$dir/pipeline" 2>&1 &
pp=$!
for _ in $(seq 1 60); do
  grep -q "snapshot done" "$dir/pipeline" && break
  sleep 1
done
grep -q "snapshot done" "$dir/pipeline" || fail "online: the pipeline did not finish its snapshot"
q "INSERT INTO orders(customer,total_cents) VALUES ('older', 1)"
q "BEGIN; INSERT INTO orders(customer,total_cents) VALUES ('held', 2); PREPARE TRANSACTION 'held'"
q "INSERT INTO orders(customer,total_cents) VALUES ('newer', 3)"
compare="state --online --wait 30"
# The event that inserted the order of that customer.
inserted() { echo "event->>'op' = 'INSERT' AND event#>>'{after,customer}' = '$1'"; }

label="undamaged, online"
expect 0 missing=0 extra=0 different=0 source_rows=22
grep -q "^boundary .* running=1 " "$out" || fail "$label: the prepared transaction is not running at the boundary: $(grep '^boundary ' "$out")"
pass "undamaged, with a transaction running at the boundary: $(grep '^boundary ' "$out") $(grep '^state ' "$out")"

damage "removed event of a newer transaction" "DELETE FROM row_events WHERE $(inserted newer)"
expect 1 missing=1 extra=0 different=0
restore
pass "online: a removed INSERT of a transaction that began after the one that is running is reported as missing"

damage "removed event of an older transaction" "DELETE FROM row_events WHERE $(inserted older)"
expect 1 missing=1 extra=0 different=0
restore
pass "online: a removed INSERT of a transaction that ended before the one that is running is reported as missing"

damage "removed READ" "DELETE FROM row_events WHERE (commit_lsn, event_index) IN (
  SELECT commit_lsn, event_index FROM row_events WHERE event->>'op' = 'READ' AND event#>>'{after,customer}' = 'read' LIMIT 1)"
expect 1 missing=1 extra=0 different=0
restore
pass "online: a removed READ is reported as missing"

damage "changed value" "UPDATE row_events SET event = jsonb_set(event, '{after,status}', '\"tampered\"')
  WHERE $(inserted older)"
expect 1 missing=0 extra=0 different=1
restore
pass "online: a changed value is reported as different"

damage "added event" "INSERT INTO row_events(commit_lsn, event_index, xid, relation_oid, schema_version, event)
  SELECT commit_lsn, event_index + 1, xid, relation_oid, schema_version, jsonb_set(jsonb_set(event, '{after,id}', '999999'), '{key}', 'null')
  FROM row_events WHERE $(inserted newer)"
expect 1 missing=0 extra=1 different=0
restore
pass "online: an added event of a transaction the snapshot saw is reported as extra"

# The transaction that was running commits after the snapshot of a comparison was made:
# its row is not in the tables that were read, and its event is not counted. The pipeline
# is held meanwhile and another transaction commits before the snapshot, so that the
# comparison waits for the sink.
label="a transaction that commits after the snapshot"
kill -STOP "$pp"
q "INSERT INTO orders(customer,total_cents) VALUES ('waited-for', 5)"
rc=0
# shellcheck disable=SC2086
"$bin/verifier" $compare >"$out" 2>&1 &
vp=$!
for _ in $(seq 1 30); do
  grep -q "the source is copied; waiting for the sink" "$out" && break
  sleep 1
done
grep -q "the source is copied; waiting for the sink" "$out" || fail "$label: the comparison did not come to wait for the sink"
q "COMMIT PREPARED 'held'"
kill -CONT "$pp"
wait "$vp" || rc=$?
[ "$rc" = 0 ] || fail "$label: exit code $rc"
grep -q "^boundary .* running=1 .* events_after=1$" "$out" || fail "$label: the boundary is: $(grep '^boundary ' "$out")"
grep -q "^state .* source_rows=23 .* missing=0 extra=0 different=0$" "$out" || fail "$label: $(grep '^state ' "$out")"
pass "online: the event of a transaction that committed after the snapshot is left out: $(grep '^boundary ' "$out")"

# The next comparison saw it; without its event the row is missing.
label="undamaged, afterwards"
expect 0 missing=0 extra=0 different=0 source_rows=24
grep -q "^boundary .* running=0 .* events_after=0$" "$out" || fail "$label: the boundary is: $(grep '^boundary ' "$out")"
damage "removed event of the transaction that was running" "DELETE FROM row_events WHERE $(inserted held)"
expect 1 missing=1 extra=0 different=0
restore
pass "online: once the transaction is seen, its removed INSERT is reported as missing"

# A table the pipeline is asked to read again cannot be compared until that is done.
label="a table asked for again"
qs "UPDATE row_snapshots SET state = 'pending' WHERE table_name = 'orders'" >/dev/null
expect 2
grep -q "compare when its snapshot is done" "$out" || fail "$label: refused without saying why"
qs "UPDATE row_snapshots SET state = 'done' WHERE table_name = 'orders'" >/dev/null
label="without a pipeline"
kill -TERM "$pp"
wait "$pp" 2>/dev/null || :
pp=""
q "INSERT INTO orders(customer,total_cents) VALUES ('late', 4)"
compare="state --online --wait 2"
expect 2
grep -q "has not come that far within 2 s" "$out" || fail "$label: ended without saying that the sink did not come"
pass "online: a table that is asked for again, and a sink that does not come, end with code 2, not with a verdict"
echo "ALL PASS"
