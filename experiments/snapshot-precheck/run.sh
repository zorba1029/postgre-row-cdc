#!/bin/sh
# What PostgreSQL does with a slot's exported snapshot, asked before Phase 7 was built
# (notes/v0.7-spec.md, section 8). One throw-away server, no port on the host.
#   PG_VERSION=17 sh experiments/snapshot-precheck/run.sh [basic boundary relation ddl types chunks wal]
set -u
here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$here/../.." && pwd)
version=${PG_VERSION:-17}
parts=${*:-basic boundary relation ddl types chunks wal}
C=pg-row-cdc-snapshot-precheck
T=$(mktemp -d)
failed=0
# The settings the pipeline gives its replication connection (crates/source-postgres).
OPTIONS="-c datestyle=ISO -c intervalstyle=postgres -c extra_float_digits=3 -c timezone=UTC -c bytea_output=hex"

finish() {
  docker rm -f "$C" >/dev/null 2>&1
  rm -rf "$T"
}
trap finish EXIT
trap 'exit 1' INT TERM

P() { docker exec -i "$C" psql -U postgres -X -q -At "$@"; }
# Several statements, each in its own transaction (`-c` would run them as one).
PS() { printf '%s\n' "$1" | P; }
AS() { role=$1; shift; docker exec -i "$C" psql -U "$role" -d postgres -X -q -At "$@"; }
want() { [ "$1" = "$2" ] || { echo "FAIL  $3: got '$1', expected '$2'"; failed=1; }; }

# slot NAME TEMPORARY|"" HOLD_SECONDS: creates a slot on a replication connection that then
# stays idle for HOLD_SECONDS. Sets S (consistent point), SNAP (snapshot name), WAITED (ms).
slot() {
  out="$T/slot.$1"
  : > "$out"
  ( printf "CREATE_REPLICATION_SLOT %s %s LOGICAL pgoutput (SNAPSHOT 'export');\n" "$1" "$2"
    sleep "$3" ) |
    docker exec -i "$C" psql "dbname=postgres user=rep replication=database" -X -At > "$out" 2>&1 &
  n=0
  while ! grep -q '|' "$out"; do
    sleep 0.1
    n=$((n + 1))
    [ "$n" -gt 600 ] && { echo "FAIL  slot $1 was not created in 60 s: $(cat "$out")"; exit 1; }
  done
  S=$(cut -d'|' -f2 "$out")
  SNAP=$(cut -d'|' -f3 "$out")
  WAITED=$((n * 100))
}
# A transaction that reads under the snapshot SNAP.
under() { printf "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;\nSET TRANSACTION SNAPSHOT '%s';\n" "$SNAP"; }

docker rm -f "$C" >/dev/null 2>&1
docker run -d --name "$C" -e POSTGRES_PASSWORD=pw "postgres:$version-alpine" \
  -c wal_level=logical -c max_prepared_transactions=20 -c max_replication_slots=20 >/dev/null || exit 1
n=0
until docker exec "$C" psql -U postgres -X -q -c "SELECT 1" >/dev/null 2>&1 &&
  docker exec "$C" psql -U postgres -X -At -c "SELECT pg_postmaster_start_time() < now() - interval '1 second'" 2>/dev/null | grep -q t; do
  sleep 0.5
  n=$((n + 1))
  [ "$n" -gt 120 ] && { echo "FAIL  the server did not start"; exit 1; }
done
sleep 2
echo "server: $(P -c 'SHOW server_version')"
PS "CREATE ROLE rep LOGIN REPLICATION PASSWORD 'pw'; CREATE ROLE reader LOGIN PASSWORD 'pw';"

for part in $parts; do
  case $part in
  basic)
    PS "CREATE TABLE t(id int primary key, v text); INSERT INTO t SELECT g,'a' FROM generate_series(1,5) g;
          GRANT SELECT ON t TO reader; CREATE PUBLICATION p FOR TABLE t;"
    slot s "" 6
    want "$(AS rep -c 'SELECT count(*) FROM t' 2>&1 | grep -c 'permission denied')" 1 "the replication role reads no table"
    P -c "INSERT INTO t VALUES (6,'after'); UPDATE t SET v='changed' WHERE id=1;"
    seen=$( (under; echo "SELECT count(*) || ' ' || max(v) FROM t; COMMIT;") | AS reader 2>&1 | tr '\n' ' ')
    want "$seen" "5 a " "another role reads under the snapshot"
    (under; echo "SELECT pg_sleep(7); SELECT count(*) || ' ' || max(v) FROM t; COMMIT;") | AS reader > "$T/held" 2>&1 &
    sleep 7
    late=$( (under; echo "SELECT 'imported';") | AS reader 2>&1 | grep -E "ERROR|imported" | head -1)
    want "$(echo "$late" | grep -c ERROR)" 1 "the snapshot cannot be imported after the connection that made it ended"
    wait
    want "$(tr -d '\n' < "$T/held")" "5 a" "a transaction that imported it keeps reading under it"
    first=$(P -c "SELECT lsn FROM pg_logical_slot_peek_binary_changes('s',NULL,NULL,'proto_version','1','publication_names','p') LIMIT 1")
    slot tmp1 TEMPORARY 2
    during=$(P -c "SELECT count(*) FROM pg_replication_slots WHERE slot_name='tmp1' AND temporary")
    sleep 3
    after=$(P -c "SELECT count(*) FROM pg_replication_slots WHERE slot_name='tmp1'")
    want "$during$after" 10 "a temporary slot is gone with its connection"
    echo "RESULT basic slot=$(cut -d'|' -f2 "$T/slot.s") first_change=$first temporary_slot=$S holder_kept_it=yes; importing after the exporter ended: $late"
    P -c "SELECT pg_drop_replication_slot('s')"
    ;;
  boundary)
    PS "CREATE TABLE b(id int primary key, v int not null); INSERT INTO b SELECT g, 0 FROM generate_series(1,1000) g;
          GRANT SELECT ON b TO reader; CREATE PUBLICATION bp FOR TABLE b;
          SELECT pg_create_logical_replication_slot('main_out','pgoutput');
          SELECT pg_create_logical_replication_slot('main_txt','test_decoding');" >/dev/null
    docker exec -i "$C" sh -c 'cat > /tmp/a.sql' <<'EOF'
\set id random(1, 3000)
\set r random(1, 100)
BEGIN;
INSERT INTO b VALUES (:id, :r) ON CONFLICT (id) DO UPDATE SET v = b.v + 1;
DELETE FROM b WHERE id = (:id * 7) % 3000 + 1 AND :r <= 30;
COMMIT;
EOF
    docker exec -i "$C" sh -c 'cat > /tmp/p.sql' <<'EOF'
\set id random(1, 3000)
\set g random(1, 2000000000)
BEGIN;
UPDATE b SET v = v + 1000 WHERE id = :id;
PREPARE TRANSACTION 'g:g';
COMMIT PREPARED 'g:g';
EOF
    docker exec "$C" pgbench -U postgres -n -c 6 -T "${LOAD_SECS:-25}" -f /tmp/a.sql@9 -f /tmp/p.sql@1 postgres > "$T/pgbench" 2>&1 &
    load=$!
    sleep 2
    : > "$T/snaps"
    k=0
    while [ "$k" -lt "${SNAPSHOTS:-10}" ]; do
      k=$((k + 1))
      slot "b$k" TEMPORARY 3
      (under; echo "COPY b TO STDOUT; COMMIT;") | AS reader > "$T/snap$k.tsv" || { echo "FAIL  copy $k"; failed=1; }
      echo "$k $S" >> "$T/snaps"
      sleep 1.5
    done
    wait "$load"
    grep -E "^(tps|number of transactions actually|number of failed)" "$T/pgbench" | tr '\n' ';'
    echo
    P -c "COPY b TO STDOUT" > "$T/final.tsv"
    P -F'|' -c "SELECT xid, encode(substring(data from 2 for 8),'hex')
                FROM pg_logical_slot_peek_binary_changes('main_out',NULL,NULL,'proto_version','1','publication_names','bp')
                WHERE get_byte(data,0)=66" > "$T/begins"
    P -F'|' -c "SELECT xid, lsn, data FROM pg_logical_slot_peek_changes('main_txt',NULL,NULL)" > "$T/changes"
    python3 "$here/check.py" boundary "$T" || failed=1
    PS "SELECT pg_drop_replication_slot('main_out'); SELECT pg_drop_replication_slot('main_txt')" >/dev/null
    ;;
  relation)
    P < "$root/sql/source.sql" >/dev/null 2>&1
    PS "CREATE TABLE public.odd(a int PRIMARY KEY, gone int, b text, g int GENERATED ALWAYS AS (a * 2) STORED, c varchar(7), d numeric(9,3));
          ALTER TABLE public.odd DROP COLUMN gone;
          CREATE TABLE public.nokey(x int, y timestamptz); ALTER TABLE public.nokey REPLICA IDENTITY NOTHING;
          CREATE SCHEMA other; CREATE TABLE other.thing(k uuid PRIMARY KEY, m public.mood, n public.cents);
          ALTER PUBLICATION row_lab_pub ADD TABLE public.odd, public.nokey, other.thing;
          SELECT pg_create_logical_replication_slot('rel_out','pgoutput');" >/dev/null
    PS "INSERT INTO orders(customer,total_cents) VALUES ('a',1);
          INSERT INTO type_lab(id) VALUES (100);
          INSERT INTO order_items VALUES (1,1,NULL,'sku',NULL);
          INSERT INTO accounts VALUES ('c',NULL,1);
          INSERT INTO odd(a,b) VALUES (1,'x'); INSERT INTO nokey VALUES (1,now());
          INSERT INTO other.thing VALUES ('00000000-0000-0000-0000-000000000000','ok',1);"
    P -c "SELECT encode(data,'hex') FROM pg_logical_slot_peek_binary_changes('rel_out',NULL,NULL,'proto_version','1','publication_names','row_lab_pub')
          WHERE get_byte(data,0) IN (82,89)" > "$T/rel.hex"
    # What the pipeline would ask the catalog. Read as the replication role.
    AS rep -F'|' -c "
      SELECT c.oid, n.nspname, c.relname, c.relreplident, a.attname, a.atttypid, a.atttypmod,
             CASE c.relreplident WHEN 'f' THEN true WHEN 'n' THEN false
                  ELSE coalesce(a.attnum = ANY (i.indkey::int2[]), false) END
      FROM pg_publication_tables p
      JOIN pg_namespace n ON n.nspname = p.schemaname
      JOIN pg_class c ON c.relnamespace = n.oid AND c.relname = p.tablename
      JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped AND a.attgenerated = ''
      LEFT JOIN pg_index i ON i.indrelid = c.oid AND
           CASE c.relreplident WHEN 'd' THEN i.indisprimary WHEN 'i' THEN i.indisreplident ELSE false END
      WHERE p.pubname = 'row_lab_pub'
      ORDER BY c.oid, a.attnum" > "$T/rel.cat"
    AS rep -F'|' -c "
      SELECT t.oid, n.nspname, b.typname
      FROM pg_type t
      JOIN pg_type b ON b.oid = CASE WHEN t.typtype = 'd' THEN t.typbasetype ELSE t.oid END
      JOIN pg_namespace n ON n.oid = b.typnamespace
      WHERE t.oid >= 16384" > "$T/type.cat"
    python3 "$here/check.py" relation "$T" || failed=1
    P -c "SELECT pg_drop_replication_slot('rel_out')" >/dev/null
    ;;
  ddl)
    PS "CREATE TABLE rw1(id int primary key, v int); INSERT INTO rw1 SELECT g, g FROM generate_series(1,100) g;
          CREATE TABLE rw2 AS TABLE rw1; CREATE TABLE rw3 AS TABLE rw1; CREATE TABLE rw4 AS TABLE rw1;
          GRANT SELECT ON rw1, rw2, rw3, rw4 TO reader;"
    # Nothing holds the table between the snapshot and the first read of it.
    slot d1 TEMPORARY 2
    (under; echo "SELECT pg_sleep(3); SELECT count(*) FROM rw1; SELECT count(*) FROM rw3;
                  SELECT count(*) FROM information_schema.columns WHERE table_name='rw4' AND column_name='extra';
                  SELECT string_agg(DISTINCT coalesce(extra::text,'null'), ',') FROM rw4; COMMIT;") | AS reader > "$T/unheld" 2>&1 &
    sleep 1
    PS "ALTER TABLE rw1 ALTER COLUMN v TYPE bigint; TRUNCATE rw3; ALTER TABLE rw4 ADD COLUMN extra int DEFAULT 7;"
    wait
    unheld=$(tr '\n' ' ' < "$T/unheld")
    echo "RESULT ddl without a lock: after a rewrite, a TRUNCATE, an added column with a default the snapshot reads [rows rows has_column values] = [ $unheld]"
    # The catalog read by a query is the catalog of the snapshot (no column yet); the rows are
    # read with the table's definition of now (the column, with its default).
    want "$unheld" " 0 0 0 7 " "a rewrite or TRUNCATE after the snapshot empties the table for it"
    # ACCESS SHARE taken before the snapshot exists, and by the reader before the first is released.
    (echo "BEGIN; LOCK TABLE rw2 IN ACCESS SHARE MODE; SELECT pg_sleep(4); COMMIT;") | AS reader >/dev/null 2>&1 &
    sleep 1
    slot d2 TEMPORARY 2
    (under; echo "LOCK TABLE rw2 IN ACCESS SHARE MODE; SELECT pg_sleep(5); SELECT count(*) FROM rw2; COMMIT;") | AS reader > "$T/held2" 2>&1 &
    sleep 1
    refused=$(P -c "SET lock_timeout='2s'; ALTER TABLE rw2 ALTER COLUMN v TYPE bigint;" 2>&1 | grep -c "lock timeout")
    wait
    held=$(tr -d '\n ' < "$T/held2")
    echo "RESULT ddl with ACCESS SHARE held from before the snapshot: ALTER TABLE refused by lock_timeout=$refused, the snapshot reads rows=$held"
    want "$refused $held" "1 100" "a lock from before the snapshot keeps DDL away"
    ;;
  types)
    P < "$root/sql/source.sql" >/dev/null 2>&1
    P -c "SELECT pg_create_logical_replication_slot('type_out','pgoutput')" >/dev/null
    P <<'EOF'
INSERT INTO type_lab VALUES
 (1, 'm', true, -32768, -2147483648, -9223372036854775808, 0.1, '-0', 1.50, 1234567890.12, '', 'abc', 'ab',
  '00000000-0000-0000-0000-000000000000', '2026-12-19', '23:59:59.999999', '2026-12-19 15:00:00.123456',
  '2026-12-19 15:00:00+09', '1 year 2 mons 3 days 04:05:06.789', '\x00ff', '{"a": 1,  "a": 2}', 'null',
  '{1,NULL,3}', 'ok', 5, '10.0.0.1'),
 (2, 'm', false, 32767, 2147483647, 9223372036854775807, 'NaN', 1e308, 'NaN', -0.01, 'null', '', '   ',
  'ffffffff-ffff-ffff-ffff-ffffffffffff', 'infinity', '24:00:00', 'infinity', '-infinity', '-1 day', '\x',
  'null', '{"k": null}', '{}', 'sad', 9223372036854775807, '::1'),
 (3, NULL, NULL, NULL, NULL, NULL, '-Infinity', 5e-324, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL,
  NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL),
 (4, 'm', true, 0, 0, 0, 16777216, 1.7976931348623157e308, 1e-20, 0, E'tab\there\nline \\ back \r\b\f\v end', '0123456789',
  'xyz', NULL, '0044-03-15 BC', '00:00:00', '0001-01-01 00:00:00 BC', '1970-01-01 00:00:00+00', '178000000 years',
  '\xdeadbeef', '"text"', '"null"', '{{1,2},{3,4}}', 'happy', 0, '192.168.0.0/16'),
 (5, E'\\N', false, 1, 1, 1, 1.5, 0.30000000000000004, 0.000, 1e9, E'\\N', E'\\.', 'é한', NULL, '2026-01-02', '01:02:03',
  '2026-01-02 03:04:05', '2026-01-02 03:04:05.5-11:30', '00:00:00', '\x5c6e', '{"t": "a\tb"}', '{"u": "\u00e9"}',
  '{-1}', 'ok', 1, '2001:db8::/32');
EOF
    docker exec -i -e PGOPTIONS="$OPTIONS" "$C" psql -U postgres -X -q -At -c "
      SELECT encode(data,'hex') FROM pg_logical_slot_peek_binary_changes('type_out',NULL,NULL,'proto_version','1','publication_names','row_lab_pub')
      WHERE get_byte(data,0)=73" > "$T/type.hex"
    docker exec -i -e PGOPTIONS="$OPTIONS" "$C" psql -U postgres -X -q -At -c "COPY (SELECT * FROM type_lab WHERE id < 100 ORDER BY id) TO STDOUT" > "$T/type.copy"
    python3 "$here/check.py" types "$T" || failed=1
    # The same under the server's own settings, to see that the settings matter.
    PS "ALTER DATABASE postgres SET datestyle='German'; ALTER DATABASE postgres SET extra_float_digits=0; ALTER DATABASE postgres SET bytea_output='escape'"
    P -c "COPY (SELECT * FROM type_lab WHERE id < 100 ORDER BY id) TO STDOUT" > "$T/type.copy"
    echo "with other session settings for COPY (the check must fail):"
    python3 "$here/check.py" types "$T" | tail -1
    PS "ALTER DATABASE postgres RESET ALL; SELECT pg_drop_replication_slot('type_out')" >/dev/null
    ;;
  chunks)
    rows=${CHUNK_ROWS:-2000000}
    PS "CREATE TABLE big AS SELECT g AS id, repeat('x', 100) AS pad FROM generate_series(1, $rows) g;
          DELETE FROM big WHERE id < $rows / 2 AND id % 3 = 0; VACUUM ANALYZE big;"
    plan=$(P -c "EXPLAIN (COSTS OFF) SELECT * FROM big WHERE ctid >= '(0,0)' AND ctid < '(1000,0)'" | tr '\n' ' ')
    generic=$(P -c "PREPARE q(tid,tid) AS SELECT count(*) FROM big WHERE ctid >= \$1 AND ctid < \$2;
                    SET plan_cache_mode=force_generic_plan; EXPLAIN (COSTS OFF) EXECUTE q('(0,0)','(10,0)')" | tr '\n' ' ')
    echo "RESULT chunks plan: $plan"
    echo "RESULT chunks plan with parameters: $generic"
    echo "$plan$generic" | grep -c "Tid Range Scan.*Tid Range Scan" | { read -r n; want "$n" 1 "a block range is read by a TID range scan"; }
    P <<'EOF'
DO $$
DECLARE
  pages bigint := pg_relation_size('big') / current_setting('block_size')::int;
  step int := 2000;
  a bigint := 0; n bigint; total bigint := 0; lo bigint; hi bigint := 0; chunks int := 0;
  t0 timestamptz; whole numeric; parts numeric; query numeric;
BEGIN
  t0 := clock_timestamp();
  COPY big TO '/dev/null';
  whole := extract(epoch FROM clock_timestamp() - t0) * 1000;
  t0 := clock_timestamp();
  COPY (SELECT * FROM big) TO '/dev/null';
  query := extract(epoch FROM clock_timestamp() - t0) * 1000;
  t0 := clock_timestamp();
  WHILE a < pages LOOP
    EXECUTE format('COPY (SELECT * FROM big WHERE ctid >= ''(%s,0)'' AND ctid < ''(%s,0)'') TO ''/dev/null''', a, a + step);
    GET DIAGNOSTICS n = ROW_COUNT;
    total := total + n; chunks := chunks + 1;
    lo := least(coalesce(lo, n), n); hi := greatest(hi, n);
    a := a + step;
  END LOOP;
  parts := extract(epoch FROM clock_timestamp() - t0) * 1000;
  RAISE NOTICE 'RESULT chunks pages=% chunks=% of % blocks, rows=% (table has %), rows per chunk % to %, COPY of the table % ms, of a query for all rows % ms, of the chunks % ms',
    pages, chunks, step, total, (SELECT count(*) FROM big), lo, hi, round(whole), round(query), round(parts);
END $$;
EOF
    ;;
  wal)
    PS "CREATE TABLE w(x int); CHECKPOINT;"
    sleep 1
    before=$(P -c "SELECT pg_current_wal_insert_lsn()")
    slot w1 TEMPORARY 1
    idle=$WAITED
    bytes=$(P -c "SELECT pg_current_wal_insert_lsn() - '$before'::pg_lsn")
    sleep 2
    (echo "BEGIN; INSERT INTO w VALUES (1); SELECT pg_sleep(4); COMMIT;") | P >/dev/null 2>&1 &
    sleep 1
    slot w2 TEMPORARY 1
    open=$WAITED
    wait
    P -c "BEGIN; INSERT INTO w VALUES (2); PREPARE TRANSACTION 'held';"
    ( sleep 3; P -c "COMMIT PREPARED 'held'" ) &
    slot w3 TEMPORARY 1
    prepared=$WAITED
    wait
    echo "RESULT wal slot creation on an idle server wrote $bytes bytes of WAL and took $idle ms; it waited $open ms for a transaction that was open for 3 more s, $prepared ms for a prepared one committed after 3 s"
    [ "$open" -ge 2000 ] && [ "$prepared" -ge 2000 ] || { echo "FAIL  wal: the slot did not wait for the open transactions"; failed=1; }
    ;;
  *)
    echo "unknown part: $part"
    exit 2
    ;;
  esac
  sleep 2
done
if [ "$failed" = 0 ]; then
  echo "ALL PASS: PostgreSQL $version: $parts"
else
  echo "FAIL: PostgreSQL $version"
  exit 1
fi
