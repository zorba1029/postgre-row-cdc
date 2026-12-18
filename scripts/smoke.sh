#!/bin/sh
set -eu
unset DATABASE_URL
app=./target/debug/consumer
run="$app --mode ${MODE:-streaming}"
sql() { docker compose exec -T db psql -XAtq -v ON_ERROR_STOP=1 -U postgres -d row_lab -c "$1"; }
$app setup
$run --once
id=$(./target/debug/producer create "서울" 1200)
other=$(sql "INSERT INTO orders(customer,total_cents) VALUES ('direct',300) RETURNING id")
sql "BEGIN; UPDATE orders SET status='paid' WHERE id=$id; DELETE FROM orders WHERE id=$id; COMMIT;
BEGIN; DELETE FROM orders WHERE id=$other; ROLLBACK;"
rc=0
$run --once --crash-at after-sink || rc=$?
test "$rc" = 86
$run --once
$run --once
ops=$(sql "SELECT string_agg(event->>'op',',' ORDER BY commit_lsn,event_index)
FROM row_events WHERE coalesce(event#>>'{after,id}',event#>>'{before,id}') IN ('$id','$other')")
echo "$ops"
test "$ops" = INSERT,INSERT,UPDATE,DELETE
test "$(sql "SELECT count(*) FROM row_events u JOIN row_events d USING(commit_lsn)
WHERE u.event#>>'{before,id}'='$id' AND u.event#>>'{before,status}'='created'
AND u.event#>>'{after,status}'='paid' AND d.event#>>'{before,status}'='paid'
AND d.event_index=u.event_index+1 AND d.event->>'op'='DELETE'")" = 1
test "$(sql "SELECT confirmed_flush_lsn >= end_lsn FROM pg_replication_slots JOIN row_checkpoint USING(slot_name)")" = t
echo PASS
