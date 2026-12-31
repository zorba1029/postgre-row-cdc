#!/bin/sh
# Condition 3 of notes/v1.0-spec.md: Debezium and pg-row-cdc read one source, each through a
# slot of its own, and their records are compared one by one (records.py). The tables and
# changes are those of experiments/v10-precheck/q1-debezium-records and records-*.sql here.
# About a minute. Needs docker, curl, python3, and `make build` before. Ports 55671-55673.
#   KEEP=1  leaves the containers. The records stay in target/debezium-records.
set -eu
cd "$(dirname "$0")/../.."
here=experiments/debezium-compare
asked=experiments/v10-precheck/q1-debezium-records
out=target/debezium-records
bin=${BIN:-target/debug}
N=pg-row-cdc-rec-net
PG=pg-row-cdc-rec-pg
K=pg-row-cdc-rec-kafka
W=pg-row-cdc-rec-connect
REST=http://127.0.0.1:55673
export CDC_SOURCE_URL=postgresql://postgres:local_only@127.0.0.1:55671/row_lab
export CDC_SINK_URL=kafka://127.0.0.1:55672/rec
export CDC_KAFKA_FORMAT=debezium CDC_SLOT=rec CDC_PUBLICATION=v10
# Debezium reads the primary key from the catalog where the identity names no columns.
export CDC_KAFKA_KEYS=public.by_full=id,public.by_nothing=id
mkdir -p "$out"
rm -f "${out:?}"/*

cp=""
down() {
  docker rm -f -v "$W" "$K" "$PG" >/dev/null 2>&1 || :
  docker network rm "$N" >/dev/null 2>&1 || :
}
ended() {
  [ -z "$cp" ] || kill "$cp" 2>/dev/null || :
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
  until=$(($(date +%s) + 60))
  while [ "$(date +%s)" -lt "$until" ]; do
    "$@" >/dev/null 2>&1 && return 0
    sleep 1
  done
  echo "FAIL  $what" >&2
  exit 1
}

docker network create "$N" >/dev/null
docker run -d --name "$PG" --network "$N" -p 127.0.0.1:55671:5432 -e POSTGRES_PASSWORD=local_only \
  -e POSTGRES_DB=row_lab "postgres:${PG_VERSION:-17}-alpine" postgres -c wal_level=logical >/dev/null
docker run -d --name "$K" --network "$N" -p 127.0.0.1:55672:55672 \
  -e KAFKA_NODE_ID=1 -e KAFKA_PROCESS_ROLES=broker,controller \
  -e KAFKA_LISTENERS=NET://:9092,HOST://:55672,CONTROLLER://:9093 \
  -e "KAFKA_ADVERTISED_LISTENERS=NET://$K:9092,HOST://127.0.0.1:55672" \
  -e KAFKA_INTER_BROKER_LISTENER_NAME=NET -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
  -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,NET:PLAINTEXT,HOST:PLAINTEXT \
  -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093 -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 \
  -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1 -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 \
  apache/kafka:4.4.0 >/dev/null
wait_for "the source did not start" docker exec "$PG" psql -h 127.0.0.1 -U postgres -d row_lab -c "SELECT 1"
wait_for "the broker did not start" kafka topics --list
docker run -d --name "$W" --network "$N" -p 127.0.0.1:55673:8083 -e "BOOTSTRAP_SERVERS=$K:9092" \
  -e GROUP_ID=rec -e CONFIG_STORAGE_TOPIC=rec_configs -e OFFSET_STORAGE_TOPIC=rec_offsets \
  -e STATUS_STORAGE_TOPIC=rec_status -e CONNECT_CONFIG_STORAGE_REPLICATION_FACTOR=1 \
  -e CONNECT_OFFSET_STORAGE_REPLICATION_FACTOR=1 -e CONNECT_STATUS_STORAGE_REPLICATION_FACTOR=1 \
  -e "HEAP_OPTS=-Xms256M -Xmx1G" quay.io/debezium/connect:3.8.0.Final >/dev/null

cat "$asked/before.sql" "$here/records-before.sql" | q
"$bin/cdc" setup sink >"$out/cdc.setup" 2>&1 || {
  echo "FAIL  the sink was not set up: $(tail -1 "$out/cdc.setup")" >&2
  exit 1
}
"$bin/cdc" >"$out/cdc.log" 2>&1 &
cp=$!
wait_for "the worker did not answer" curl -fsS -m 2 "$REST/connectors"
sed "s/@PG@/$PG/" "$asked/connector.json" >"$out/connector.json"
curl -fsS -m 30 -X POST -H 'Content-Type: application/json' --data-binary "@$out/connector.json" \
  "$REST/connectors" >/dev/null
streaming() { [ "$(echo "SELECT count(*) FROM pg_replication_slots WHERE active AND NOT temporary" | q)" = 2 ]; }
wait_for "the two do not stream" streaming
# The slot is active before the snapshot is read, and TRUNCATE would empty it.
read_all() { docker logs "$W" 2>&1 | grep -q "Starting streaming"; }
wait_for "the snapshot of Debezium did not end" read_all
grep -q "snapshot done" "$out/cdc.log" || {
  echo "FAIL  pg-row-cdc streams without a snapshot" >&2
  exit 1
}
cat "$asked/after.sql" "$here/records-after.sql" | q
# The last change is the row 99 of `more`.
of_debezium() { kafka get-offsets --topic v10.public.more | grep -q ':8$'; }
of_ours() { "$bin/cdc" inspect --last 3 2>/dev/null | grep -q '"after":{"id":99,'; }
wait_for "the last change of Debezium did not arrive" of_debezium
wait_for "the last change of pg-row-cdc did not arrive" of_ours
readers=""
for topic in $(kafka topics --list | grep -E '^(v10|rec)\.public\.'); do
  case $topic in
  v10.*) file=dbz.${topic#v10.public.} ;;
  *) file=cdc.${topic#rec.public.} ;;
  esac
  kafka console-consumer --topic "$topic" --from-beginning --timeout-ms 5000 --isolation-level read_committed \
    --formatter-property print.partition=true --formatter-property print.offset=true \
    --formatter-property print.headers=true --formatter-property print.key=true \
    --formatter-property null.literal=NULL </dev/null 2>/dev/null >"$out/$file" &
  readers="$readers $!"
done
# shellcheck disable=SC2086
wait $readers
python3 "$here/records.py" "$out"
