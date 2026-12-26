#!/bin/sh
# Precheck Q5 of Phase 9 (notes/v0.9-spec.md 3.8 and 8): can Debezium's PostgreSQL connector be
# run for the comparison, and what has to be known before it is measured.
#
# One PostgreSQL source, one Kafka broker (the image and settings of scripts/broker.sh, with a
# listener for the Docker network), one Kafka Connect worker in distributed mode with the
# Debezium PostgreSQL connector (pgoutput, JSON without schemas). The worker runs twice: as it
# comes (`alo`, at least once) and with exactly-once source support (`eos`).
#
#   sh run.sh                         every part
#   ONLY="basic eos-kill" sh run.sh   some parts: basic snapshot kill idle eos-basic eos-snapshot eos-kill
#   KEEP=1 sh run.sh                  leave the containers running
#   sh run.sh down                    remove the containers and the network
#
# Settings: DEBEZIUM_IMAGE, KAFKA_IMAGE, PG_VERSION, HEAP_OPTS (the worker's heap, for example
# "-Xms256M -Xmx1G"; the image's default is -Xms256M -Xmx2G), ROWS (the table of the snapshot),
# LOAD_CLIENTS, LOAD_EACH, LOAD_RATE (the load of the kill parts: transactions a client,
# transactions a second), KILL_AFTER (seconds of load before the worker is killed).
# Needs docker, curl, python3. Ports 55571 (PostgreSQL), 55572 (Kafka), 55573 (Connect's REST).
# Numbers are for seeing that things work, not measurements.
set -eu

here=$(cd "$(dirname "$0")" && pwd)
out=${OUT:-$here/out}
DEBEZIUM_IMAGE=${DEBEZIUM_IMAGE:-quay.io/debezium/connect:3.8.0.Final}
KAFKA_IMAGE=${KAFKA_IMAGE:-apache/kafka:4.4.0}
PG_IMAGE=postgres:${PG_VERSION:-17}-alpine
ROWS=${ROWS:-1000000}
LOAD_CLIENTS=${LOAD_CLIENTS:-4}
LOAD_EACH=${LOAD_EACH:-15000}
LOAD_RATE=${LOAD_RATE:-3000}
KILL_AFTER=${KILL_AFTER:-8}
ONLY=${ONLY:-basic snapshot kill idle eos-basic eos-snapshot eos-kill}

N=pg-row-cdc-q5-net
PG=pg-row-cdc-q5-pg
K=pg-row-cdc-q5-kafka
W=pg-row-cdc-q5-connect
REST=http://127.0.0.1:55573
failed=0

q() { docker exec -i "$PG" psql -XAtq -v ON_ERROR_STOP=1 -U postgres -d row_lab -c "$1"; }
# kafka TOOL ARGS: a tool of the broker's distribution, in the broker's container.
kafka() {
  tool=$1
  shift
  docker exec -i "$K" "/opt/kafka/bin/kafka-$tool.sh" --bootstrap-server localhost:9092 "$@"
}
py() { python3 -I "$here/q5.py" "$@"; }
# The clock of the containers (they share it), in milliseconds.
vm_now() { q "SELECT (extract(epoch FROM clock_timestamp()) * 1000)::bigint"; }
result() { echo "RESULT $*"; }
fail() {
  echo "FAIL  $*"
  failed=1
}

down() {
  docker rm -f "$W" "$K" "$PG" >/dev/null 2>&1 || :
  docker network rm "$N" >/dev/null 2>&1 || :
}

up() {
  down
  docker network create "$N" >/dev/null
  docker run -d --name "$PG" --network "$N" -p 127.0.0.1:55571:5432 -e POSTGRES_PASSWORD=local_only \
    -e POSTGRES_DB=row_lab "$PG_IMAGE" postgres -c wal_level=logical >/dev/null
  # scripts/broker.sh, with the listener NET for the containers of the network.
  docker run -d --name "$K" --network "$N" -p 127.0.0.1:55572:55572 \
    -e KAFKA_NODE_ID=1 -e KAFKA_PROCESS_ROLES=broker,controller \
    -e KAFKA_LISTENERS=DIRECT://:55572,NET://:9092,CONTROLLER://:9093 \
    -e "KAFKA_ADVERTISED_LISTENERS=DIRECT://127.0.0.1:55572,NET://$K:9092" \
    -e KAFKA_INTER_BROKER_LISTENER_NAME=NET \
    -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
    -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,DIRECT:PLAINTEXT,NET:PLAINTEXT \
    -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093 \
    -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 \
    -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1 \
    -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 \
    -e KAFKA_AUTO_CREATE_TOPICS_ENABLE=false \
    "$KAFKA_IMAGE" >/dev/null
  for _ in $(seq 1 60); do
    if docker exec "$PG" psql -XAtq -U postgres -d row_lab -c "SELECT 1" >/dev/null 2>&1; then
      sleep 1
      docker exec "$PG" psql -XAtq -U postgres -d row_lab -c "SELECT 1" >/dev/null 2>&1 && break
    fi
    sleep 1
  done
  for _ in $(seq 1 90); do
    kafka topics --list >/dev/null 2>&1 && break
    sleep 1
  done
  q "CREATE SCHEMA q5"
  q "CREATE TABLE q5.small (id int PRIMARY KEY, name text NOT NULL, amount numeric(10,2), big bigint,
       flag boolean, at timestamptz, day date, doc jsonb)"
  q "CREATE TABLE q5.big (id bigint PRIMARY KEY, customer text NOT NULL, cents int NOT NULL, note text)"
  q "INSERT INTO q5.big SELECT g, 'customer-' || g % 1000, g % 100000, repeat('x', 40)
       FROM generate_series(1, $ROWS) g"
  q "VACUUM ANALYZE q5.big"
  result "versions postgres=$(q 'SHOW server_version') kafka_image=$KAFKA_IMAGE debezium_image=$DEBEZIUM_IMAGE" \
    "connect=$(docker run --rm --entrypoint sh "$DEBEZIUM_IMAGE" -c \
      'ls /kafka/libs | sed -n "s/^connect-runtime-\(.*\)\.jar$/\1/p"') rows=$(q 'SELECT count(*) FROM q5.big')"
}

# worker_start MODE: a fresh container of the worker. Its group and its three topics are those of
# the mode, so what was registered in that mode starts again.
worker_start() {
  mode=$1
  docker rm -f "$W" >/dev/null 2>&1 || :
  eos=
  [ "$mode" = eos ] && eos="-e CONNECT_EXACTLY_ONCE_SOURCE_SUPPORT=enabled"
  # shellcheck disable=SC2086
  docker run -d --name "$W" --network "$N" -p 127.0.0.1:55573:8083 \
    -e "BOOTSTRAP_SERVERS=$K:9092" -e "GROUP_ID=q5_$mode" \
    -e "CONFIG_STORAGE_TOPIC=q5_${mode}_configs" -e "OFFSET_STORAGE_TOPIC=q5_${mode}_offsets" \
    -e "STATUS_STORAGE_TOPIC=q5_${mode}_status" \
    -e CONNECT_CONFIG_STORAGE_REPLICATION_FACTOR=1 -e CONNECT_OFFSET_STORAGE_REPLICATION_FACTOR=1 \
    -e CONNECT_STATUS_STORAGE_REPLICATION_FACTOR=1 \
    $eos ${HEAP_OPTS:+-e "HEAP_OPTS=$HEAP_OPTS"} "$DEBEZIUM_IMAGE" >/dev/null
  rest_wait
  result "worker mode=$mode start_to_rest_ms=$(($(vm_now) - $(started_ms)))" \
    "java=\"$(docker exec "$W" sh -c 'tr "\0" " " </proc/1/cmdline' | grep -o -e '-Xm[sx][0-9A-Za-z]*' | paste -sd' ' -)\""
}

started_ms() { py iso-ms "$(docker inspect -f '{{.State.StartedAt}}' "$W")"; }
finished_ms() { py iso-ms "$(docker inspect -f '{{.State.FinishedAt}}' "$W")"; }

rest_wait() {
  for _ in $(seq 1 600); do
    curl -fsS -m 2 "$REST/connectors" >/dev/null 2>&1 && return 0
    sleep 0.2
  done
  fail "the worker's REST interface did not answer"
  docker logs --tail 40 "$W" >&2
  return 1
}

# register NAME TABLE [SETTING=VALUE...]: prints the HTTP status; the answer is in $out/NAME.post.
register() {
  case $1 in eos_*) set -- "$@" exactly.once.support=required ;; esac
  py config "$here/connector.json" "$@" >"$out/$1.json"
  curl -sS -m 30 -o "$out/$1.post" -w '%{http_code}' -X POST -H 'Content-Type: application/json' \
    --data-binary "@$out/$1.json" "$REST/connectors"
}

running_wait() {
  for _ in $(seq 1 120); do
    state=$(curl -fsS -m 5 "$REST/connectors/$1/status" 2>/dev/null | python3 -I -c '
import json, sys
doc = json.load(sys.stdin)
print(doc["connector"]["state"], *[t["state"] for t in doc["tasks"]])' 2>/dev/null || :)
    case $state in
    "RUNNING RUNNING") return 0 ;;
    *FAILED*) break ;;
    esac
    sleep 0.5
  done
  fail "the connector $1 is not running: $state"
  curl -sS -m 5 "$REST/connectors/$1/status" >&2 || :
  return 1
}

# forget NAME: the connector, and the slot and publication it made in the source.
forget() {
  curl -sS -m 30 -o /dev/null -X DELETE "$REST/connectors/$1" || :
  for _ in $(seq 1 30); do
    [ "$(q "SELECT count(*) FROM pg_replication_slots WHERE slot_name = '${1}_slot' AND active")" = 0 ] && break
    sleep 1
  done
  q "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = '${1}_slot'" >/dev/null
  q "DROP PUBLICATION IF EXISTS ${1}_pub"
}

end_offset() { kafka get-offsets --topic "$1" 2>/dev/null | awk -F: '{ s += $3 } END { print s + 0 }'; }

# dump TOPIC FILE [ARGS]: the committed records with time, offset, key and value.
dump() {
  topic=$1
  file=$2
  shift 2
  kafka console-consumer --topic "$topic" --isolation-level read_committed --timeout-ms 10000 \
    --formatter-property print.key=true --formatter-property print.timestamp=true \
    --formatter-property print.offset=true "$@" >"$file" 2>"$file.err" || :
}

# settled TOPIC AT_LEAST: waits until the topic has that many offsets and has not grown for 10 s.
settled() {
  last=-1
  same=0
  for _ in $(seq 1 600); do
    now=$(end_offset "$1")
    if [ "$now" = "$last" ] && [ "$now" -ge "$2" ]; then
      same=$((same + 1))
      [ "$same" -ge 5 ] && return 0
    else
      same=0
    fi
    last=$now
    sleep 1
  done
  fail "the topic $1 stayed at $last offsets, expected $2 or more"
  return 1
}

cpu_usec() { docker exec "$W" awk '/^usage_usec/ { print $2 }' /sys/fs/cgroup/cpu.stat; }
memory() {
  echo "memory_now=\"$(docker stats --no-stream --format '{{.MemUsage}}' "$W")\"" \
    "memory_peak_mb=$(($(docker exec "$W" cat /sys/fs/cgroup/memory.peak) / 1048576))"
}

# --- the parts -------------------------------------------------------------------------

# One record of each kind, without schemas; the size of the same records with the defaults; and
# what a worker without exactly-once support says to a connector that requires it.
basic() {
  mode=$1
  name=${mode}_small
  topic=$name.q5.small
  q "TRUNCATE q5.small"
  code=$(register "$name" q5.small)
  [ "$code" = 201 ] || fail "registering $name: HTTP $code $(cat "$out/$name.post")"
  running_wait "$name" || return 1
  q "INSERT INTO q5.small VALUES (1, 'first', 12.50, 9007199254740993, true,
       '2026-12-25 10:00:00+00', '2026-12-25', '{\"a\": 1}')"
  q "UPDATE q5.small SET name = 'second', amount = NULL WHERE id = 1"
  q "DELETE FROM q5.small WHERE id = 1"
  settled "$topic" 4 || return 1
  dump "$topic" "$out/$topic.records" --from-beginning
  py show "$out/$topic.records"
  result "basic mode=$mode topic_records=$(wc -l <"$out/$topic.records" | tr -d ' ') $(py sizes "$out/$topic.records")"

  # The defaults of the image: JsonConverter with schemas.enable=true.
  code=$(register "${name}_dflt" q5.small key.converter= key.converter.schemas.enable= \
    value.converter= value.converter.schemas.enable=)
  [ "$code" = 201 ] || fail "registering ${name}_dflt: HTTP $code"
  running_wait "${name}_dflt"
  q "INSERT INTO q5.small VALUES (2, 'first', 12.50, 9007199254740993, true,
       '2026-12-25 10:00:00+00', '2026-12-25', '{\"a\": 1}')"
  settled "${name}_dflt.q5.small" 1 || return 1
  dump "${name}_dflt.q5.small" "$out/${name}_dflt.records" --from-beginning
  result "basic mode=$mode converters=default $(py sizes "$out/${name}_dflt.records")"
  cut -f 3,4 "$out/${name}_dflt.records" | cut -c 1-400 | sed 's/^/  default (first 400 bytes) /'

  if [ "$mode" = alo ]; then
    code=$(register "${name}_eos" q5.small exactly.once.support=required)
    result "basic mode=alo exactly.once.support=required http=$code" \
      "answer=\"$(cut -c 1-300 "$out/${name}_eos.post")\""
    [ "$code" = 201 ] && forget "${name}_eos"
  fi
  forget "$name"
  forget "${name}_dflt"
}

# The table of $ROWS rows is there before the connector: the time until its rows are in the topic.
snapshot() {
  mode=$1
  name=${mode}_big
  topic=$name.q5.big
  worker_start "$mode"
  cpu=$(cpu_usec)
  posted=$(vm_now)
  code=$(register "$name" q5.big)
  [ "$code" = 201 ] || fail "registering $name: HTTP $code $(cat "$out/$name.post")"
  settled "$topic" "$ROWS" || return 1
  end=$(end_offset "$topic")
  dump "$topic" "$out/$topic.tail" --partition 0 --offset $((end - 50))
  dump "$topic" "$out/$topic.head" --partition 0 --offset 0 --max-messages 1
  last=$(py last-time "$out/$topic.tail")
  first=$(py last-time "$out/$topic.head")
  result "snapshot mode=$mode rows=$ROWS end_offset=$end post_to_first_record_ms=$((first - posted))" \
    "post_to_last_record_ms=$((last - posted)) container_start_to_first_record_ms=$((first - $(started_ms)))" \
    "cpu_ms=$((($(cpu_usec) - cpu) / 1000)) $(memory)"
  docker logs "$W" 2>&1 | grep -e 'Finished exporting' -e 'Snapshot ended' -e 'Snapshot completed' |
    cut -c 1-260 | sed 's/^/  log /'
  cut -f 3,4 "$out/$topic.head" | sed 's/^/  first record /'
  forget "$name"
}

# A load of transactions that insert, update and delete one row each; the worker is killed in
# the middle and started again; then every record of the topic is counted.
killed() {
  mode=$1
  name=${mode}_load
  table=q5.load_$mode
  topic=$name.$table
  transactions=$((LOAD_CLIENTS * LOAD_EACH))
  worker_start "$mode"
  q "DROP TABLE IF EXISTS $table" 2>/dev/null
  q "CREATE TABLE $table (id bigserial PRIMARY KEY, note text NOT NULL)"
  code=$(register "$name" "$table")
  [ "$code" = 201 ] || fail "registering $name: HTTP $code $(cat "$out/$name.post")"
  running_wait "$name" || return 1
  # A position must be stored before the load: without one the connector starts with a snapshot.
  q "INSERT INTO $table (note) VALUES ('seed')"
  waited=$(vm_now)
  for _ in $(seq 1 150); do
    curl -fsS -m 5 "$REST/connectors/$name/offsets" 2>/dev/null | grep -q '"lsn' && break
    sleep 1
  done
  result "kill mode=$mode first_position_stored_after_ms=$(($(vm_now) - waited))" \
    "offsets=$(curl -fsS -m 5 "$REST/connectors/$name/offsets" | cut -c 1-300)"
  printf '%s\n' "INSERT INTO $table (note) VALUES ('new') RETURNING id \\gset" \
    "UPDATE $table SET note = 'changed' WHERE id = :id;" \
    "DELETE FROM $table WHERE id = :id;" |
    docker exec -i "$PG" sh -c 'cat >/tmp/q5-load.sql'
  docker exec "$PG" pgbench -n -U postgres -f /tmp/q5-load.sql -c "$LOAD_CLIENTS" -t "$LOAD_EACH" \
    -R "$LOAD_RATE" row_lab >"$out/$name.pgbench" 2>&1 &
  load=$!
  sleep "$KILL_AFTER"
  before=$(end_offset "$topic")
  docker kill "$W" >/dev/null
  dead=$(finished_ms)
  docker start "$W" >/dev/null
  alive=$(started_ms)
  wait "$load" || fail "the load ended with an error: $(tail -n 3 "$out/$name.pgbench")"
  rest_wait
  running_wait "$name" || return 1
  settled "$topic" $((4 * transactions + 1)) || return 1
  dump "$topic" "$out/$topic.records" --from-beginning
  result "kill mode=$mode offsets_at_kill=$before end_offset=$(end_offset "$topic")" \
    "$(py count "$out/$topic.records" "$transactions" "$dead" "$alive")" \
    "$(grep -o 'tps = [0-9.]*' "$out/$name.pgbench" | head -n 1 | tr -d ' ')"
  if [ "$mode" = eos ]; then
    # The batches of the partition as the broker's log has them: whether they belong to a
    # transaction, and the markers that end one. Offsets that are neither a committed record nor
    # a marker are records of a transaction that was aborted.
    docker exec -i "$K" sh -c '
      data=$(dirname "$(find / -xdev -name meta.properties -not -path "/proc/*" 2>/dev/null | head -n 1)")
      /opt/kafka/bin/kafka-dump-log.sh --files "$(find "$data/$1-0" -name "*.log" | sort | paste -sd, -)"' \
      sh "$topic" >"$out/$topic.log" 2>&1 || :
    control=$(grep -c 'isControl: true' "$out/$topic.log")
    result "kill mode=eos batches=$(grep -c 'baseOffset' "$out/$topic.log")" \
      "transactional=$(grep -c 'isTransactional: true' "$out/$topic.log")" \
      "control=$control records_not_committed=$(($(end_offset "$topic") - control - $(wc -l <"$out/$topic.records")))"
  fi
  forget "$name"
}

# The worker with one connector and nothing to do.
idle() {
  mode=$1
  name=${mode}_idle
  worker_start "$mode"
  code=$(register "$name" q5.small)
  [ "$code" = 201 ] || fail "registering $name: HTTP $code"
  running_wait "$name" || return 1
  sleep 30
  cpu=$(cpu_usec)
  sleep 30
  result "idle mode=$mode cpu_ms_in_30s=$((($(cpu_usec) - cpu) / 1000))" \
    "cpu_now=$(docker stats --no-stream --format '{{.CPUPerc}}' "$W") $(memory)"
  forget "$name"
}

if [ "${1:-}" = down ]; then
  down
  exit 0
fi
mkdir -p "$out"
[ -f "$out/.gitignore" ] || echo '*' >"$out/.gitignore"
[ -n "${KEEP:-}" ] || trap down EXIT
trap 'exit 1' INT TERM
up
started=
for part in $ONLY; do
  echo "--- $part"
  case $part in
  basic)
    [ "$started" = alo ] || worker_start alo
    started=alo
    basic alo || :
    ;;
  idle) idle alo || : ;;
  eos-basic)
    [ "$started" = eos ] || worker_start eos
    started=eos
    basic eos || :
    ;;
  snapshot) snapshot alo || : ;;
  kill) killed alo || : ;;
  eos-snapshot) snapshot eos || : ;;
  eos-kill) killed eos || : ;;
  *) fail "unknown part $part" ;;
  esac
  case $part in snapshot | kill | idle | eos-snapshot | eos-kill) started= ;; esac
done
if [ "$failed" = 0 ]; then
  echo "RESULT ALL PARTS RAN"
else
  echo "RESULT SOME PARTS FAILED"
  exit 1
fi
