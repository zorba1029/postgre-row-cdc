#!/bin/sh
# Q1 and Q2 of notes/v1.0-spec.md: what Debezium 3.8 writes, with the settings the spec fixes
# (3.1), for a column of every kind of type, every replica identity, a changed key, a TOAST
# value that was not sent, TRUNCATE, and a snapshot. It prints nothing to be judged: the
# records are left in target/v10-precheck/records, one line each:
# partition, offset, headers, key, value, separated by tabs. records.txt here is a run of it,
# with the long text shortened to <10k>. About a minute.
# Needs docker, curl. Ports 55661 (PostgreSQL), 55663 (Connect). KEEP=1 leaves the containers.
set -eu
here=$(cd "$(dirname "$0")" && pwd)
out=$here/../../../target/v10-precheck
N=pg-row-cdc-v10-net
PG=pg-row-cdc-v10-pg
K=pg-row-cdc-v10-kafka
W=pg-row-cdc-v10-connect
REST=http://127.0.0.1:55663
mkdir -p "$out"
rm -f "$out"/*

down() {
  docker rm -f -v "$W" "$K" "$PG" >/dev/null 2>&1 || :
  docker network rm "$N" >/dev/null 2>&1 || :
}
ended() {
  docker logs "$W" >"$out/connect.log" 2>&1 || :
  [ -n "${KEEP:-}" ] || down
}
down
trap ended EXIT
q() { docker exec -i "$PG" psql -XAtq -v ON_ERROR_STOP=1 -U postgres -d row_lab; }
kafka() {
  tool=$1
  shift
  docker exec "$K" "/opt/kafka/bin/kafka-$tool.sh" --bootstrap-server localhost:9092 "$@"
}
wait_for() {
  what=$1
  shift
  for _ in $(seq 1 120); do
    "$@" >/dev/null 2>&1 && return 0
    sleep 1
  done
  echo "FAIL  $what" >&2
  exit 1
}

docker network create "$N" >/dev/null
docker run -d --name "$PG" --network "$N" -p 127.0.0.1:55661:5432 -e POSTGRES_PASSWORD=local_only \
  -e POSTGRES_DB=row_lab "postgres:${PG_VERSION:-17}-alpine" postgres -c wal_level=logical >/dev/null
docker run -d --name "$K" --network "$N" \
  -e KAFKA_NODE_ID=1 -e KAFKA_PROCESS_ROLES=broker,controller \
  -e KAFKA_LISTENERS=NET://:9092,CONTROLLER://:9093 -e "KAFKA_ADVERTISED_LISTENERS=NET://$K:9092" \
  -e KAFKA_INTER_BROKER_LISTENER_NAME=NET -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
  -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,NET:PLAINTEXT \
  -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093 -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 \
  -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1 -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 \
  apache/kafka:4.4.0 >/dev/null
# Over TCP: the server that runs the init scripts listens on its socket only.
wait_for "the source did not start" docker exec "$PG" psql -h 127.0.0.1 -U postgres -d row_lab -c "SELECT 1"
wait_for "the broker did not start" kafka topics --list
docker run -d --name "$W" --network "$N" -p 127.0.0.1:55663:8083 -e "BOOTSTRAP_SERVERS=$K:9092" \
  -e GROUP_ID=v10 -e CONFIG_STORAGE_TOPIC=v10_configs -e OFFSET_STORAGE_TOPIC=v10_offsets \
  -e STATUS_STORAGE_TOPIC=v10_status -e CONNECT_CONFIG_STORAGE_REPLICATION_FACTOR=1 \
  -e CONNECT_OFFSET_STORAGE_REPLICATION_FACTOR=1 -e CONNECT_STATUS_STORAGE_REPLICATION_FACTOR=1 \
  -e "HEAP_OPTS=-Xms256M -Xmx1G" quay.io/debezium/connect:3.8.0.Final >/dev/null

q <"$here/before.sql"
wait_for "the worker did not answer" curl -fsS -m 2 "$REST/connectors"
sed "s/@PG@/$PG/" "$here/connector.json" >"$out/connector.json"
curl -fsS -m 30 -X POST -H 'Content-Type: application/json' --data-binary "@$out/connector.json" \
  "$REST/connectors" >/dev/null
slot_read() { [ "$(echo "SELECT count(*) FROM pg_replication_slots WHERE active" | q)" = 1 ]; }
wait_for "the connector does not stream" slot_read
q <"$here/after.sql"
# The TRUNCATE is the last change of by_full: its record is the topic's tenth.
all_there() { kafka get-offsets --topic v10.public.by_full | grep -q ':10$'; }
wait_for "the last change did not arrive" all_there
curl -fsS "$REST/connectors/v10/status" >"$out/status.json"
for topic in $(kafka topics --list | grep '^v10\.'); do
  # At the same time: each waits out its timeout at the end of its topic.
  kafka console-consumer --topic "$topic" --from-beginning --timeout-ms 5000 \
    --formatter-property print.partition=true --formatter-property print.offset=true \
    --formatter-property print.headers=true --formatter-property print.key=true \
    --formatter-property null.literal=NULL </dev/null 2>/dev/null >"$out/$topic" &
done
wait
cat "$out"/v10.* >"$out/records"
echo "records=$(wc -l <"$out/records" | tr -d ' ') in $out"
