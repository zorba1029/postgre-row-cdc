#!/bin/sh
# What the security review relies on (notes/security-review.md), as checks:
#   secrets  passwords in no output: every command of the pipeline, the verifier and the
#            producer with RUST_LOG=trace, when they work and when they fail (a wrong password,
#            a connection string that cannot be read, a settings file with an error)
#   names    tables and columns whose names hold quotes, a statement, line breaks and dots:
#            snapshot, stream, `cdc snapshot` and the comparisons, into both sinks
#   roles    the pipeline's role of notes/operations.md may do what it needs and no more, on
#            the source and on the sink
#   admin    the HTTP pages: an address others can reach is refused, and slow, large and many
#            requests neither stop the pipeline nor make it grow
# Uses its own throw-away containers on ports 55681 (source), 55682 (sink), 55683 (the HTTP
# pages) and 55685-55687 (broker); the lab is not touched. Needs python3 and curl.
#   ONLY="secrets names"   run only these parts
# A failed run leaves its logs in target/security-logs.
set -eu
C=pg-row-cdc-security
K=$C-broker
KAFKA_PORT=55685
SOURCE_PORT=55681
SINK_PORT=55682
ADMIN=127.0.0.1:55683
ONLY=${ONLY:-"secrets admin names roles"}
bin=${BIN:-./target/debug}
PAIR_SETUP="setup --no-slot"
. scripts/pair.sh
. scripts/broker.sh
logs=$(mktemp -d)
pids=""

pass() { echo "PASS  $*"; }
fail() {
  echo "FAIL  $*"
  rm -rf target/security-logs
  cp -R "$logs" target/security-logs 2>/dev/null && echo "logs kept in target/security-logs"
  exit 1
}
cleanup() {
  for p in $pids; do kill -9 "$p" 2>/dev/null || :; done
  pair_stop
  broker_stop
  rm -rf "$logs"
}
trap cleanup EXIT
wants() { case " $ONLY " in *" $1 "*) return 0 ;; esac; return 1; }
last() { tail -n 2 "$1" | cut -c1-400; }
drop_slot() { q "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots" >/dev/null; }

part_secrets() {
  mkdir "$logs/secrets"
  out=$logs/secrets
  # One password for each place, so that a finding says where it came from.
  q "ALTER ROLE cdc_replicator PASSWORD 'geheim-quelle'; ALTER ROLE cdc_verifier PASSWORD 'geheim-pruefer';
     ALTER ROLE postgres PASSWORD 'geheim-verwalter'"
  qs "ALTER ROLE postgres PASSWORD 'geheim-senke'"
  src=postgresql://cdc_replicator:geheim-quelle@127.0.0.1:$SOURCE_PORT/row_lab
  snk=postgresql://postgres:geheim-senke@127.0.0.1:$SINK_PORT/row_sink
  # try NAME ok|no COMMAND...: with everything logged; it must work or fail as said.
  try() {
    name=$1 want=$2
    shift 2
    got=ok
    env RUST_LOG=trace CDC_SOURCE_URL="$src" CDC_SINK_URL="$snk" CDC_CONNECT_SECS=2 \
      CDC_SOURCE_ADMIN_URL="postgresql://postgres:geheim-verwalter@127.0.0.1:$SOURCE_PORT/row_lab" \
      VERIFIER_SOURCE_URL="postgresql://cdc_verifier:geheim-pruefer@127.0.0.1:$SOURCE_PORT/row_lab" \
      VERIFIER_SINK_URL="$snk" VERIFIER_WORK_URL="postgresql://postgres:geheim-senke@127.0.0.1:$SINK_PORT/row_verify" \
      "$@" >"$out/$name" 2>&1 || got=no
    [ "$got" = "$want" ] || fail "secrets: $name: expected $want: $(last "$out/$name")"
  }
  q "INSERT INTO orders(customer, total_cents) VALUES ('a', 1)"
  try start ok "$bin/cdc" --once
  try setup-source ok "$bin/cdc" setup source
  try setup-sink ok "$bin/cdc" setup sink
  try load ok "$bin/producer" create someone 5
  try stream ok "$bin/cdc" --once
  try config ok "$bin/cdc" config
  try status no "$bin/cdc" status
  try status-json no "$bin/cdc" status --json
  try inspect ok "$bin/cdc" inspect
  try ask ok "$bin/cdc" snapshot public.orders
  try again ok "$bin/cdc" --once
  try state ok "$bin/verifier" state
  # Passwords from files, one of which others can read.
  echo geheim-quelle >"$logs/pw.source"
  echo geheim-senke >"$logs/pw.sink"
  chmod 600 "$logs/pw.source"
  chmod 644 "$logs/pw.sink"
  try files ok env CDC_SOURCE_URL="postgresql://cdc_replicator@127.0.0.1:$SOURCE_PORT/row_lab" \
    CDC_SINK_URL="postgresql://postgres@127.0.0.1:$SINK_PORT/row_sink" \
    CDC_SOURCE_PASSWORD_FILE="$logs/pw.source" CDC_SINK_PASSWORD_FILE="$logs/pw.sink" "$bin/cdc" --once
  # What fails: refused by the server, not reachable, not readable.
  n=0
  for bad in "postgresql://cdc_replicator:geheim-falsch@127.0.0.1:$SOURCE_PORT/row_lab" \
    "postgresql://cdc_replicator:geheim-falsch@127.0.0.1:x/row_lab" \
    "postgresql://cdc_replicator:geheim-falsch@127.0.0.1:$SOURCE_PORT/row_lab?other=1" \
    "postgresql://cdc_replicator:geheim%zzfalsch@127.0.0.1:$SOURCE_PORT/row_lab" \
    "postgresql://cdc_replicator:geheim-falsch@127.0.0.1:$SOURCE_PORT/row_lab?sslmode=prefer" \
    "postgresql://cdc_replicator@127.0.0.1:$SOURCE_PORT/row_lab?password=geheim-falsch" \
    "host=127.0.0.1 port=$SOURCE_PORT user=cdc_replicator password='geheim-falsch' dbname=row_lab" \
    "geheim-falsch"; do
    n=$((n + 1))
    try "source$n" no env CDC_SOURCE_URL="$bad" "$bin/cdc" --once
    try "sink$n" no env CDC_SINK_URL="$bad" "$bin/cdc" --once
    try "config$n" ok env CDC_SOURCE_URL="$bad" CDC_SINK_URL="$bad" "$bin/cdc" config
    try "verifier$n" no env VERIFIER_SOURCE_URL="$bad" "$bin/verifier" state
    try "producer$n" no env CDC_SOURCE_ADMIN_URL="$bad" "$bin/producer" create someone 5
  done
  # A settings file that cannot be read, and the settings of the Kafka client.
  printf '[sink.kafka.client]\n"sasl.password" = "geheim-datei\n' >"$logs/bad.toml"
  try file no "$bin/cdc" --config "$logs/bad.toml" config
  printf '[sink.kafka.client]\n"sasl.password" = "geheim,datei"\n' >"$logs/comma.toml"
  try file-comma no "$bin/cdc" --config "$logs/comma.toml" config
  printf '[sink.kafka.client]\n"sasl.password" = "geheim-datei"\n' >"$logs/good.toml"
  try file-config ok "$bin/cdc" --config "$logs/good.toml" config
  kafka=kafka://127.0.0.1:1/x
  sasl="security.protocol=SASL_PLAINTEXT,sasl.mechanism=SCRAM-SHA-256,sasl.username=u,sasl.password=geheim-kafka"
  try kafka-client no env CDC_SINK_URL=$kafka CDC_KAFKA_CLIENT="$sasl,debug=all" "$bin/cdc" setup sink
  try kafka-wrong no env CDC_SINK_URL=$kafka CDC_KAFKA_CLIENT="$sasl,no.such=1" "$bin/cdc" setup sink
  try kafka-comma no env CDC_SINK_URL=$kafka CDC_KAFKA_CLIENT="$sasl,geheim-rest" "$bin/cdc" setup sink
  try kafka-verifier no env VERIFIER_KAFKA_URL=$kafka VERIFIER_KAFKA_CLIENT="$sasl,geheim-rest" "$bin/verifier" kafka
  # As it is, and as a debug line would show bytes.
  bytes="103, 101, 104, 101, 105, 109"
  found=$(grep -rlE "geheim|$bytes" "$out" || :)
  [ -z "$found" ] || fail "secrets: a password is in the output of: $(echo "$found" | sed 's/.*\///' | tr '\n' ' '): $(grep -rhE -m1 "geheim|$bytes" "$out" | head -n 1 | cut -c1-300)"
  # The search finds what it is meant to find, and the logs are the detailed ones.
  grep -q geheim "$logs/good.toml" || fail "secrets: the search finds nothing at all"
  grep -q "DEBUG\|TRACE" "$out/stream" || fail "secrets: the commands logged no details"
  pass "secrets: $(find "$out" -type f | wc -l | tr -d ' ') runs with RUST_LOG=trace, $(cat "$out"/* | wc -l | tr -d ' ') lines: no password in any"
  q "ALTER ROLE cdc_replicator PASSWORD 'local_only'; ALTER ROLE cdc_verifier PASSWORD 'local_only'; ALTER ROLE postgres PASSWORD 'local_only'"
  qs "ALTER ROLE postgres PASSWORD 'local_only'"
}

part_names() {
  # What the source calls its tables and columns is data to the pipeline. `gone` is what a
  # name that is put into SQL as it is would drop.
  # shellcheck disable=SC2016
  cat >"$logs/names.sql" <<'EOF'
CREATE TABLE gone(id int PRIMARY KEY);
CREATE SCHEMA "od""d; DROP TABLE gone; --";
CREATE TABLE "od""d; DROP TABLE gone; --"."t.a'b\c
"" $1 %s {} 표"(
  "id"" int); DROP TABLE gone; --" int PRIMARY KEY, "select" text, "a'b" text, "line
break" text, "tab	\N\." text, "dollar$$" numeric);
CREATE TABLE public."UPPER case"("ID" int, "V[1]:x" text);
ALTER TABLE public."UPPER case" REPLICA IDENTITY FULL;
ALTER PUBLICATION row_lab_pub ADD TABLE "od""d; DROP TABLE gone; --"."t.a'b\c
"" $1 %s {} 표", public."UPPER case";
GRANT USAGE ON SCHEMA "od""d; DROP TABLE gone; --" TO cdc_replicator, cdc_verifier;
GRANT SELECT ON ALL TABLES IN SCHEMA "od""d; DROP TABLE gone; --" TO cdc_replicator, cdc_verifier;
GRANT SELECT ON public."UPPER case" TO cdc_replicator, cdc_verifier;
INSERT INTO "od""d; DROP TABLE gone; --"."t.a'b\c
"" $1 %s {} 표" SELECT n, 'x''"\', NULL, E'a\nb\t\\N', '\.', n / 3.0 FROM generate_series(1, 50) n;
INSERT INTO public."UPPER case" SELECT n, 'v' FROM generate_series(1, 50) n;
EOF
  cat >"$logs/changes.sql" <<'EOF'
UPDATE "od""d; DROP TABLE gone; --"."t.a'b\c
"" $1 %s {} 표" SET "a'b" = '"; DROP TABLE gone; --' WHERE "id"" int); DROP TABLE gone; --" < 10;
UPDATE "od""d; DROP TABLE gone; --"."t.a'b\c
"" $1 %s {} 표" SET "id"" int); DROP TABLE gone; --" = -1 WHERE "id"" int); DROP TABLE gone; --" = 11;
DELETE FROM public."UPPER case" WHERE "ID" > 40;
ALTER TABLE "od""d; DROP TABLE gone; --"."t.a'b\c
"" $1 %s {} 표" RENAME COLUMN "select" TO "from ""x""";
INSERT INTO "od""d; DROP TABLE gone; --"."t.a'b\c
"" $1 %s {} 표" VALUES (100, 'new', 'new', NULL, NULL, 'NaN');
EOF
  sql() { docker exec -i "$C" psql -XAtq -v ON_ERROR_STOP=1 -U postgres -d row_lab <"$1"; }
  run() { # name command...
    name=$1
    shift
    "$@" >"$logs/$name" 2>"$logs/$name.err" || fail "names: $name: $(last "$logs/$name.err") $(last "$logs/$name")"
  }
  # comparisons NAME: of what the sink, or the copy of the Kafka sink, holds.
  comparisons() {
    run "$1.events" "$bin/verifier" events --wait "$2"
    run "$1.snapshot" "$bin/verifier" snapshot
    run "$1.schemas" "$bin/verifier" schemas
    grep -q "^events .* reference_events=21 .*missing=0 extra=0 different=0" "$logs/$1.events" || fail "names: $(cat "$logs/$1.events")"
  }
  sql "$logs/names.sql"
  drop_slot
  sink_pg=$CDC_SINK_URL
  for to in postgres native debezium; do
    unset CDC_KAFKA_FORMAT CDC_KAFKA_KEYS
    if [ "$to" = postgres ]; then
      qs "DROP DATABASE IF EXISTS row_names"
      qs "CREATE DATABASE row_names"
      export CDC_SINK_URL=${sink_pg%/*}/row_names VERIFIER_SINK_URL=${sink_pg%/*}/row_names
      wait=30
    else
      qs "DROP DATABASE IF EXISTS row_copy"
      qs "CREATE DATABASE row_copy"
      export CDC_SINK_URL=kafka://$KAFKA_BROKERS/$to VERIFIER_KAFKA_URL=kafka://$KAFKA_BROKERS/$to
      export VERIFIER_SINK_URL=${sink_pg%/*}/row_copy CDC_KAFKA_FORMAT=$to
      wait=0
    fi
    run "$to.setup" "$bin/cdc" setup sink
    run "$to.start" "$bin/cdc" --once
    run "$to.reference" "$bin/verifier" reference start
    sql "$logs/changes.sql"
    run "$to.stream" "$bin/cdc" --once
    [ "$to" = postgres ] || run "$to.kafka" "$bin/verifier" kafka
    comparisons "$to" "$wait"
    # Renamed: the events alone no longer give the table (notes/v0.5-spec.md 3.7), so it is
    # read again. Its schema has no dot: that is where the command separates the names.
    # shellcheck disable=SC2016
    run "$to.ask" "$bin/cdc" snapshot 'od"d; DROP TABLE gone; --.t.a'"'"'b\c
" $1 %s {} 표' 'public.UPPER case'
    run "$to.again" "$bin/cdc" --once
    [ "$to" = postgres ] || run "$to.kafka2" "$bin/verifier" kafka
    run "$to.state" "$bin/verifier" state
    run "$to.status" "$bin/cdc" config
    [ "$(q "SELECT count(*) FROM pg_class WHERE relname = 'gone' AND relkind = 'r'")" = 1 ] || fail "names: a name was run as a statement"
    pass "names: $to: $(grep '^state ' "$logs/$to.state")"
    # The next sink sees the tables as they were.
    drop_slot
    q 'DROP PUBLICATION row_lab_pub; DROP SCHEMA "od""d; DROP TABLE gone; --" CASCADE; DROP TABLE "UPPER case"; DROP TABLE gone;
       CREATE PUBLICATION row_lab_pub FOR TABLE orders, order_items, accounts, type_lab'
    sql "$logs/names.sql"
  done
  unset CDC_KAFKA_FORMAT VERIFIER_KAFKA_URL
  export CDC_SINK_URL=$sink_pg VERIFIER_SINK_URL=$sink_pg
  pass "names: a schema, tables and columns with quotes, statements, line breaks, tabs and dots went through the snapshot, the stream and \`cdc snapshot\` of all three; no name was run"
}

part_roles() {
  # refused ROLE WHAT SQL
  refused() {
    if as "$1" "$3" >"$logs/refused" 2>&1; then fail "roles: $1 may $2"; fi
    grep -qE "permission denied|must be|not permitted|Only roles" "$logs/refused" || fail "roles: $1, $2: refused for another reason: $(last "$logs/refused")"
  }
  q "CREATE TABLE IF NOT EXISTS private(id int); INSERT INTO private VALUES (1)"
  for role in cdc_replicator cdc_verifier; do
    as "$role" "SELECT count(*) FROM orders" >/dev/null || fail "roles: $role cannot read a published table"
    refused "$role" "write" "INSERT INTO orders(customer, total_cents) VALUES ('x', 1)"
    refused "$role" "change rows" "UPDATE orders SET total_cents = 0"
    refused "$role" "delete" "DELETE FROM orders"
    refused "$role" "truncate" "TRUNCATE orders"
    refused "$role" "create a table" "CREATE TABLE mine(id int)"
    refused "$role" "change a table" "ALTER TABLE orders ADD COLUMN x int"
    refused "$role" "change the publication" "ALTER PUBLICATION row_lab_pub SET TABLE private"
    refused "$role" "read a table that is not published" "SELECT * FROM private"
    refused "$role" "read passwords" "SELECT * FROM pg_authid"
    refused "$role" "read a file" "SELECT pg_read_file('postgresql.conf')"
    refused "$role" "run a program" "COPY (SELECT 1) TO PROGRAM 'true'"
    refused "$role" "make a role" "CREATE ROLE other"
    refused "$role" "end an administrator's connection" "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE usename = 'postgres' AND pid <> pg_backend_pid()
      UNION ALL SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE backend_type = 'walwriter'"
  done
  [ "$(q "SELECT rolsuper OR rolcreatedb OR rolcreaterole OR rolbypassrls FROM pg_roles WHERE rolname = 'cdc_replicator'")" = f ] || fail "roles: cdc_replicator has more than LOGIN and REPLICATION"
  # The sink's role of notes/operations.md: it owns one database and nothing else.
  qs "CREATE ROLE cdc_sink LOGIN PASSWORD 'local_only'"
  qs "CREATE DATABASE cdc_owned OWNER cdc_sink"
  drop_slot
  own=postgresql://cdc_sink:local_only@127.0.0.1:$SINK_PORT/cdc_owned
  CDC_SINK_URL=$own "$bin/cdc" setup sink >"$logs/roles.setup" 2>&1 || fail "roles: setup sink: $(last "$logs/roles.setup")"
  CDC_SINK_URL=$own "$bin/cdc" --once >"$logs/roles.start" 2>&1 || fail "roles: the first start: $(last "$logs/roles.start")"
  q "INSERT INTO orders(customer, total_cents) VALUES ('roles', 1)"
  CDC_SINK_URL=$own "$bin/cdc" --once >"$logs/roles.stream" 2>&1 || fail "roles: the second start: $(last "$logs/roles.stream")"
  CDC_SINK_URL=$own "$bin/cdc" snapshot --all >"$logs/roles.ask" 2>&1 || fail "roles: the request for snapshots: $(last "$logs/roles.ask")"
  CDC_SINK_URL=$own "$bin/cdc" --once >"$logs/roles.again" 2>&1 || fail "roles: the start after the request: $(last "$logs/roles.again")"
  VERIFIER_SINK_URL=$own "$bin/verifier" state >"$logs/roles.state" 2>&1 || fail "roles: state: $(last "$logs/roles.state")"
  drop_slot
  pass "roles: LOGIN, REPLICATION and SELECT on the published tables are enough for the source, one database for the sink; 13 other things are refused to each role of the source; $(grep '^state ' "$logs/roles.state")"
}

part_admin() {
  if CDC_ADMIN_LISTEN=0.0.0.0:55683 "$bin/cdc" --once >"$logs/admin.remote" 2>&1; then fail "admin: an address others can reach was opened"; fi
  grep -q "admin.allow_remote" "$logs/admin.remote" || fail "admin: refused for another reason: $(last "$logs/admin.remote")"
  CDC_ADMIN_ALLOW_REMOTE=1 CDC_ADMIN_LISTEN=0.0.0.0:55683 "$bin/cdc" --once >"$logs/admin.allowed" 2>&1 || fail "admin: allowed, and not opened: $(last "$logs/admin.allowed")"
  CDC_ADMIN_LISTEN=$ADMIN "$bin/cdc" >"$logs/admin" 2>&1 &
  cp=$!
  pids="$pids $cp"
  for _ in $(seq 1 60); do
    [ "$(curl -s "http://$ADMIN/health" || :)" = streaming ] && break
    sleep 1
  done
  python3 - "$ADMIN" "$cp" >"$logs/admin.out" 2>&1 <<'EOF' || fail "admin: $(last "$logs/admin.out")"
import socket, subprocess, sys, time
host, port = sys.argv[1].split(":")
def connect():
    s = socket.create_connection((host, int(port)), 5); s.settimeout(20); return s
def ask(data):
    s = connect()
    try:
        s.sendall(data); return s.recv(200)
    except (ConnectionResetError, BrokenPipeError):
        return b""
def rss(): return int(subprocess.check_output(["ps", "-o", "rss=", "-p", sys.argv[2]]))
good = b"GET /health HTTP/1.1\r\nHost: x\r\n\r\n"
assert ask(good).startswith(b"HTTP/1.1 200"), "no answer at first"
before = rss()
# A head without an end, a body without an end.
assert not ask(b"GET / HTTP/1.1\r\nX: " + b"a" * 1000000).startswith(b"HTTP/1.1 200"), "a head of 1 MB was taken"
big = ask(b"POST /status HTTP/1.1\r\nHost: x\r\nContent-Length: 100000000000\r\n\r\n" + b"a" * 100000)
assert not big.startswith(b"HTTP/1.1 200"), big
# 300 clients that send a little and then nothing: 32 are waited for, 10 s at most.
slow = [connect() for _ in range(300)]
for s in slow:
    try: s.sendall(b"GET /metrics HTTP/1.1\r\n")
    except OSError: pass
time.sleep(1)
began, turned = time.time(), 0
for s in slow:
    s.settimeout(0.01)
    try: turned += s.recv(1) == b""
    except socket.timeout: pass
    except OSError: turned += 1
assert turned == 268, f"{turned} of 300 were turned away"
time.sleep(11)
assert ask(good).startswith(b"HTTP/1.1 200"), "no answer after the slow clients"
grown = rss() - before
assert grown < 20000, f"grew by {grown} kB"
print(f"{turned} of 300 slow clients turned away, the others given up after 10 s; grew by {grown} kB")
EOF
  q "INSERT INTO orders(customer, total_cents) VALUES ('admin', 1)"
  for _ in $(seq 1 20); do
    curl -s "http://$ADMIN/metrics" | grep -q "^cdc_rows_committed_total 1$" && break
    sleep 1
  done
  curl -s "http://$ADMIN/metrics" | grep -q "^cdc_rows_committed_total 1$" || fail "admin: the pipeline no longer delivers"
  kill -TERM "$cp"
  wait "$cp" || fail "admin: the pipeline did not stop cleanly"
  if grep -q restarting "$logs/admin"; then fail "admin: the pipeline restarted"; fi
  pass "admin: 0.0.0.0 is refused unless it is allowed; $(cat "$logs/admin.out"); a head of 1 MB and a body of 100 GB are not read; the pipeline went on"
}

[ -n "${BIN:-}" ] || cargo build --locked --workspace --bins
if wants names; then broker_start || fail "the broker did not start"; fi
pair_start >"$logs/setup" 2>&1 || fail "databases did not start: $(last "$logs/setup")"
# `admin` needs the slot of the setup; the two parts after it drop it.
for part in secrets admin names roles; do
  if wants "$part"; then "part_$part"; fi
done
echo "ALL PASS: $ONLY"
