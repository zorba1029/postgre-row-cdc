#!/bin/sh
# Replay after an injected crash, a rollback, and duplicates, on the lab databases.
# SOURCE_PORT and SINK_PORT select another lab than the default one of compose.yaml.
set -eu
# Another lab is another Compose project (see the Makefile).
if [ -n "${SOURCE_PORT:-}${SINK_PORT:-}" ]; then
  export COMPOSE_PROJECT_NAME="postgres-row-cdc-${SOURCE_PORT:-}-${SINK_PORT:-}"
fi
export CDC_SOURCE_URL=postgresql://cdc_replicator:local_only@127.0.0.1:${SOURCE_PORT:-55432}/row_lab
export CDC_SOURCE_ADMIN_URL=postgresql://postgres:local_only@127.0.0.1:${SOURCE_PORT:-55432}/row_lab
export CDC_SINK_URL=postgresql://postgres:local_only@127.0.0.1:${SINK_PORT:-55436}/row_sink
app=./target/debug/cdc
sql() { docker compose exec -T source psql -XAtq -v ON_ERROR_STOP=1 -U postgres -d row_lab -c "$1"; }
sink() { docker compose exec -T sink psql -XAtq -v ON_ERROR_STOP=1 -U postgres -d row_sink -c "$1"; }
$app setup
$app --once
id=$(./target/debug/producer create "서울" 1200)
other=$(sql "INSERT INTO orders(customer,total_cents) VALUES ('direct',300) RETURNING id")
sql "BEGIN; UPDATE orders SET status='paid' WHERE id=$id; DELETE FROM orders WHERE id=$id; COMMIT;
BEGIN; DELETE FROM orders WHERE id=$other; ROLLBACK;"
rc=0
$app --once --crash-at after-sink || rc=$?
test "$rc" = 86
$app --once
$app --once
ops=$(sink "SELECT string_agg(event->>'op',',' ORDER BY commit_lsn,event_index)
FROM row_events WHERE coalesce(event#>>'{after,id}',event#>>'{before,id}') IN ('$id','$other')")
echo "$ops"
test "$ops" = INSERT,INSERT,UPDATE,DELETE
test "$(sink "SELECT count(*) FROM row_events u JOIN row_events d USING(commit_lsn)
WHERE u.event#>>'{before,id}'='$id' AND u.event#>>'{before,status}'='created'
AND u.event#>>'{after,status}'='paid' AND d.event#>>'{before,status}'='paid'
AND d.event_index=u.event_index+1 AND d.event->>'op'='DELETE'")" = 1
test "$(sql "SELECT confirmed_flush_lsn FROM pg_replication_slots WHERE slot_name='row_lab_slot'")" = \
  "$(sink "SELECT end_lsn FROM row_checkpoint WHERE slot_name='row_lab_slot'")"
echo PASS
