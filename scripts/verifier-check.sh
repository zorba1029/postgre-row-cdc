#!/bin/sh
# Shows that the verifier finds what it is there to find: events are damaged on purpose and
# each damage must be reported (completion condition 7 of notes/v0.4-spec.md).
# Uses its own throw-away containers on ports 55438 (source) and 55448 (sink); the lab is not touched.
set -eu
C=pg-row-cdc-vcheck
SOURCE_PORT=55438
SINK_PORT=55448
bin=./target/debug
. scripts/pair.sh
out=$(mktemp)

pass() { echo "PASS  $*"; }
fail() {
  echo "FAIL  $*"
  cat "$out"
  exit 1
}
cleanup() {
  pair_stop
  rm -f "$out"
}
trap cleanup EXIT

pair_start 2>/dev/null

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
expect() {
  want=$1
  shift
  rc=0
  "$bin/verifier" state >"$out" 2>&1 || rc=$?
  [ "$rc" = "$want" ] || fail "$label: exit code $rc, expected $want"
  for field in "$@"; do
    grep -q "^state .* $field\( \|$\)" "$out" || fail "$label: expected $field"
  done
}
damage() { # label, SQL that changes row_events
  label=$1
  qs "CREATE TABLE keep AS TABLE row_events; $2"
}
restore() { qs "TRUNCATE row_events; INSERT INTO row_events TABLE keep; DROP TABLE keep"; }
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
echo "ALL PASS"
