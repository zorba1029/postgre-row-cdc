#!/bin/sh
# The comparison with Debezium of Phase 9 (notes/v0.9-spec.md 3.8): `cdc` with its Kafka sink and
# Debezium's PostgreSQL connector on Kafka Connect, measured the same way from outside.
#
# Four subjects, one at a time, each on fresh containers (a PostgreSQL source, one Kafka broker):
#   cdc        target/release/cdc, Kafka sink, default settings; runs on the host
#   dbz        Debezium, at least once, its defaults (but pgoutput, JSON without schemas)
#   dbz-tuned  Debezium, at least once, larger batches and a shorter poll interval (TUNED below)
#   dbz-eos    Debezium, exactly once (Kafka Connect's transactions of a source)
# Measures:
#   latency    LAT_N single-row INSERTs, LAT_GAP_MS apart: from the source's answer until a
#              consumer of committed records is given the record
#   idle       CPU of the subject, the source and the broker over IDLE_SECS with nothing to do
#   start      the subject stopped, one row written: from its start until the record is readable
#   small      SMALL_TX single-row transactions written while the subject is stopped: from its
#              start until the last record is readable
#   big        one transaction of BIG_ROWS rows, likewise
#   snapshot   a table of SNAP_ROWS rows that is there before the first start: from that start
#              until the last record of the snapshot is readable
#   kill       a load of KILL_TX times INSERT, UPDATE, DELETE of a row; the subject is killed
#              when half of it is written and started again when the load has ended: from that
#              start until every record is readable, and the records per key and operation
#
#   sh run.sh                                 everything (about an hour with the default sizes)
#   ONLY="cdc dbz small big" sh run.sh        some subjects, some measures
#   sh run.sh down                            remove the containers and the network
#
# Sizes: LAT_N (200) LAT_GAP_MS (50) IDLE_SECS (30) SMALL_TX (50000) BIG_ROWS (500000)
# SNAP_ROWS (10000000) KILL_TX (60000) KILL_CLIENTS (4) KILL_RATE (0: as fast as the source
# takes it; otherwise transactions a second).
# Settings: HEAP_OPTS (the worker's heap, for example "-Xms256M -Xmx1G"; the image's default is
# -Xms256M -Xmx2G), TUNED (settings of the connector for dbz-tuned, NAME=VALUE separated by
# spaces), DBZ_SETTINGS (more of them for every Debezium subject), DEBEZIUM_IMAGE, KAFKA_IMAGE,
# PG_VERSION, QUIET_SECS (3; how long a topic is watched for more records than expected),
# LIMIT_SECS (3600; how long a measure may take), BUILD=0 (do not build the binaries),
# KEEP=1 (leave the containers of the last run).
# Needs docker, curl, python3, perl, cargo. Ports 55641 (PostgreSQL), 55642 (Kafka), 55643
# (Connect's REST interface). Logs in target/debezium-compare-logs.
#
# Every time is this machine's clock: the consumer (src/main.rs) runs on the host for every
# subject and reads the topic through the same listener.
set -eu

here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$here/../.." && pwd)
logs=$root/target/debezium-compare-logs
bin=$root/target/release
probe=$here/target/release/dbz-probe

DEBEZIUM_IMAGE=${DEBEZIUM_IMAGE:-quay.io/debezium/connect:3.8.0.Final}
KAFKA_IMAGE=${KAFKA_IMAGE:-apache/kafka:4.4.0}
PG_IMAGE=postgres:${PG_VERSION:-17}-alpine
LAT_N=${LAT_N:-200}
LAT_GAP_MS=${LAT_GAP_MS:-50}
IDLE_SECS=${IDLE_SECS:-30}
SMALL_TX=${SMALL_TX:-50000}
BIG_ROWS=${BIG_ROWS:-500000}
SNAP_ROWS=${SNAP_ROWS:-10000000}
KILL_TX=${KILL_TX:-60000}
KILL_CLIENTS=${KILL_CLIENTS:-4}
KILL_RATE=${KILL_RATE:-0}
QUIET_SECS=${QUIET_SECS:-3}
LIMIT_SECS=${LIMIT_SECS:-3600}
# debezium.io gives no numbers for throughput (README.md): these are this script's choice.
TUNED=${TUNED:-max.batch.size=8192 max.queue.size=32768 poll.interval.ms=50 producer.override.batch.size=262144 producer.override.linger.ms=10 producer.override.compression.type=lz4}
DBZ_SETTINGS=${DBZ_SETTINGS:-}
ONLY=${ONLY:-cdc dbz dbz-tuned dbz-eos latency idle start small big snapshot kill}

N=pg-row-cdc-dbz-net
PG=pg-row-cdc-dbz-pg
K=pg-row-cdc-dbz-kafka
W=pg-row-cdc-dbz-connect
PG_PORT=55641
KAFKA_PORT=55642
REST=http://127.0.0.1:55643
BROKERS=127.0.0.1:$KAFKA_PORT
PREFIX=cmp
TOPIC=$PREFIX.public.items
SLOT=cmp_slot
PUBLICATION=cmp_pub
CONNECTOR=cmp

# `cdc` as the comparison runs it: everything else is its default.
export CDC_CONFIG=
export CDC_SOURCE_URL=postgresql://cdc_replicator:local_only@127.0.0.1:$PG_PORT/row_lab
export CDC_SINK_URL=kafka://$BROKERS/$PREFIX
export CDC_SLOT=$SLOT
export CDC_PUBLICATION=$PUBLICATION
export CDC_SNAPSHOT=initial
# The consumer writes the rows of the latency sample itself.
export SOURCE_URL=postgresql://postgres:local_only@127.0.0.1:$PG_PORT/row_lab

failed=0
cp=""
wp=""
lp=""
subject=""
kind=""
run=""
max=0

q() { docker exec -i "$PG" psql -XAtq -v ON_ERROR_STOP=1 -U postgres -d row_lab -c "$1"; }
# kafka TOOL ARGS: a tool of the broker's distribution, in the broker's container.
kafka() {
  tool=$1
  shift
  docker exec -i "$K" "/opt/kafka/bin/kafka-$tool.sh" --bootstrap-server localhost:9092 "$@"
}
now() { perl -MTime::HiRes=time -e 'printf "%.3f\n", time'; }
calc() { awk "BEGIN { printf \"$1\", $2 }"; }
result() { echo "RESULT $*"; }
fail() {
  echo "FAIL  $*"
  failed=1
}
chosen() {
  case " $ONLY " in *" $1 "*) return 0 ;; esac
  return 1
}
# field NAME FILE: the value of NAME=value in the last line of the file that has it.
field() { sed -n "s/^\(.* \)\{0,1\}$1=\([^ ]*\).*/\2/p" "$2" | tail -n 1; }

down() {
  if [ -n "$cp" ]; then
    kill -9 "$cp" 2>/dev/null || :
    # The braces: the shell says that the process was killed.
    { wait "$cp" || :; } 2>/dev/null
  fi
  [ -z "$wp" ] || kill -9 "$wp" 2>/dev/null || :
  [ -z "$lp" ] || kill -9 "$lp" 2>/dev/null || :
  cp=""
  wp=""
  lp=""
  docker rm -f -v "$W" "$K" "$PG" >/dev/null 2>&1 || :
  docker network rm "$N" >/dev/null 2>&1 || :
}

# up: a fresh source and a fresh broker. The table, the role and the publication are the same
# for every subject, and so is the table's topic, which is there before the subject starts.
up() {
  down
  docker network create "$N" >/dev/null
  docker run -d --name "$PG" --network "$N" -p "127.0.0.1:$PG_PORT:5432" -e POSTGRES_PASSWORD=local_only \
    -e POSTGRES_DB=row_lab "$PG_IMAGE" postgres -c wal_level=logical >/dev/null
  # scripts/broker.sh, with the listener NET for the containers of the network.
  docker run -d --name "$K" --network "$N" -p "127.0.0.1:$KAFKA_PORT:$KAFKA_PORT" \
    -e KAFKA_NODE_ID=1 -e KAFKA_PROCESS_ROLES=broker,controller \
    -e "KAFKA_LISTENERS=DIRECT://:$KAFKA_PORT,NET://:9092,CONTROLLER://:9093" \
    -e "KAFKA_ADVERTISED_LISTENERS=DIRECT://127.0.0.1:$KAFKA_PORT,NET://$K:9092" \
    -e KAFKA_INTER_BROKER_LISTENER_NAME=NET \
    -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
    -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,DIRECT:PLAINTEXT,NET:PLAINTEXT \
    -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093 \
    -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 \
    -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1 \
    -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 \
    -e KAFKA_AUTO_CREATE_TOPICS_ENABLE=false \
    "$KAFKA_IMAGE" >/dev/null
  ok=""
  for _ in $(seq 1 60); do
    if docker exec "$PG" psql -XAtq -U postgres -d row_lab -c "SELECT 1" >/dev/null 2>&1; then
      sleep 1
      docker exec "$PG" psql -XAtq -U postgres -d row_lab -c "SELECT 1" >/dev/null 2>&1 && ok=1 && break
    fi
    sleep 1
  done
  [ -n "$ok" ] || return 1
  ok=""
  for _ in $(seq 1 90); do
    kafka topics --list >/dev/null 2>&1 && ok=1 && break
    sleep 1
  done
  [ -n "$ok" ] || return 1
  q "CREATE ROLE cdc_replicator LOGIN REPLICATION PASSWORD 'local_only';
     CREATE TABLE public.items (id bigint GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
       customer text NOT NULL, cents int NOT NULL, note text);
     GRANT SELECT ON public.items TO cdc_replicator;
     CREATE PUBLICATION $PUBLICATION FOR TABLE public.items"
  kafka topics --create --topic "$TOPIC" --partitions 1 --replication-factor 1 >/dev/null
}

# --- the subjects ------------------------------------------------------------------------

# subject_first: the first start, on a source without a slot. t0 is the time just before it;
# for Debezium posted is the time just before the connector is registered.
subject_first() {
  if [ "$kind" = cdc ]; then
    "$bin/cdc" setup sink >"$logs/$run.setup.log" 2>&1 || {
      fail "$run: cdc setup sink: $(tail -n 1 "$logs/$run.setup.log")"
      return 1
    }
    t0=$(now)
    "$bin/cdc" >>"$logs/$run.cdc.log" 2>&1 &
    cp=$!
    posted=$t0
    return 0
  fi
  eos=
  [ "$subject" = dbz-eos ] && eos="-e CONNECT_EXACTLY_ONCE_SOURCE_SUPPORT=enabled"
  t0=$(now)
  # shellcheck disable=SC2086
  docker run -d --name "$W" --network "$N" -p 127.0.0.1:55643:8083 \
    -e "BOOTSTRAP_SERVERS=$K:9092" -e GROUP_ID=cmp_connect \
    -e CONFIG_STORAGE_TOPIC=cmp_connect_configs -e OFFSET_STORAGE_TOPIC=cmp_connect_offsets \
    -e STATUS_STORAGE_TOPIC=cmp_connect_status \
    -e CONNECT_CONFIG_STORAGE_REPLICATION_FACTOR=1 -e CONNECT_OFFSET_STORAGE_REPLICATION_FACTOR=1 \
    -e CONNECT_STATUS_STORAGE_REPLICATION_FACTOR=1 \
    $eos ${HEAP_OPTS:+-e "HEAP_OPTS=$HEAP_OPTS"} "$DEBEZIUM_IMAGE" >/dev/null
  rest_wait || return 1
  set -- "database.hostname=$PG" "slot.name=$SLOT" "publication.name=$PUBLICATION" "topic.prefix=$PREFIX"
  # shellcheck disable=SC2086
  [ "$subject" = dbz-tuned ] && set -- "$@" $TUNED
  [ "$subject" = dbz-eos ] && set -- "$@" exactly.once.support=required
  # shellcheck disable=SC2086
  python3 -I "$here/config.py" "$here/connector.json" "$CONNECTOR" "$@" $DBZ_SETTINGS >"$logs/$run.connector.json"
  posted=$(now)
  code=$(curl -sS -m 30 -o "$logs/$run.post" -w '%{http_code}' -X POST -H 'Content-Type: application/json' \
    --data-binary "@$logs/$run.connector.json" "$REST/connectors")
  [ "$code" = 201 ] || {
    fail "$run: registering the connector: HTTP $code $(cut -c 1-400 "$logs/$run.post")"
    return 1
  }
}

# subject_start: a start after the first one. t0 is the time just before it.
subject_start() {
  t0=$(now)
  if [ "$kind" = cdc ]; then
    "$bin/cdc" >>"$logs/$run.cdc.log" 2>&1 &
    cp=$!
  else
    docker start "$W" >/dev/null
  fi
}

# subject_stop: the subject is asked to end and has ended.
subject_stop() {
  if [ "$kind" = cdc ]; then
    kill -TERM "$cp" 2>/dev/null || :
    wait "$cp" 2>/dev/null || :
    cp=""
  else
    docker stop -t 120 "$W" >/dev/null
  fi
}

subject_kill() {
  if [ "$kind" = cdc ]; then
    kill -9 "$cp" 2>/dev/null || :
    # The braces: the shell says that the process was killed.
    { wait "$cp" || :; } 2>/dev/null
    cp=""
  else
    docker kill "$W" >/dev/null
  fi
}

subject_alive() {
  if [ "$kind" = cdc ]; then
    kill -0 "$cp" 2>/dev/null
  else
    [ "$(docker inspect -f '{{.State.Running}}' "$W" 2>/dev/null)" = true ]
  fi
}

# subject_cpu_ms: CPU time of the subject so far.
subject_cpu_ms() {
  if [ "$kind" = cdc ]; then
    ps -o time= -p "$cp" | awk -F: '{s = 0; for (i = 1; i <= NF; i++) s = s * 60 + $i; printf "%d", s * 1000}'
  else
    container_cpu_ms "$W"
  fi
}
container_cpu_ms() { docker exec "$1" cat /sys/fs/cgroup/cpu.stat | awk '/^usage_usec/ { printf "%d", $2 / 1000 }'; }

# memory: the most memory of the subject since its last start. Not the same quantity for the
# two: the resident set of one process, sampled five times a second, and the peak of the
# container's cgroup (the JVM, and the page cache counted to the container).
memory() {
  if [ "$kind" = cdc ]; then
    echo "peak_rss_mb=$((max / 1024))"
  else
    echo "cgroup_memory_peak_mb=$(($(docker exec "$W" cat /sys/fs/cgroup/memory.peak) / 1048576))"
  fi
}

rest_wait() {
  for _ in $(seq 1 600); do
    curl -fsS -m 2 "$REST/connectors" >/dev/null 2>&1 && return 0
    sleep 0.2
  done
  fail "$run: the worker's REST interface did not answer"
  return 1
}

# position_stored: Debezium at least once stores its position every offset.flush.interval.ms.
# Before the first one is stored a start takes the snapshot again.
position_stored() {
  [ "$kind" = dbz ] || return 0
  for _ in $(seq 1 180); do
    curl -fsS -m 5 "$REST/connectors/$CONNECTOR/offsets" 2>/dev/null | grep -q '"lsn' && return 0
    sleep 1
  done
  fail "$run: the connector stored no position"
  return 1
}

# conditions: what the subject runs with, read from it where it says so itself.
conditions() {
  if [ "$kind" = cdc ]; then
    result "conditions subject=cdc runs=host binary=target/release/cdc" \
      "commit=$(git -C "$root" rev-parse --short HEAD)$(git -C "$root" diff --quiet HEAD -- crates apps Cargo.toml Cargo.lock || echo +changes)" \
      "$("$bin/cdc" config | awk -F'\t' '$1 ~ /^(sink.kafka.(partitions|replication|txn_timeout_ms|queue_kbytes)|pipeline.batch_rows|pipeline.batch_age_ms|snapshot.mode|snapshot.chunk_blocks|snapshot.workers)$/ { printf "%s=%s ", $1, $2 }')" \
      "value=\"JSON, no schema in the record (a topic of schema versions)\" tombstones=no" \
      "kafka_transactions=\"one per commit of the pipeline: up to pipeline.batch_rows rows or pipeline.batch_age_ms, whole source transactions only; the position is a record of that transaction\"" \
      "source_role=cdc_replicator slot=$SLOT publication=$PUBLICATION"
    return 0
  fi
  tombstones=yes
  case " $TUNED $DBZ_SETTINGS " in *tombstones.on.delete=false*) tombstones="see the settings" ;; esac
  case $subject in
  dbz-eos) how="one per poll batch (up to max.batch.size records), with the position; not per source transaction" ;;
  *) how="none; the position is stored every offset.flush.interval.ms" ;;
  esac
  result "conditions subject=$subject runs=container image=$DEBEZIUM_IMAGE mode=distributed workers=1 tasks=1" \
    "java=\"$(docker exec "$W" sh -c 'tr "\0" " " </proc/1/cmdline' | grep -o -e '-Xm[sx][0-9A-Za-z]*' -e '-XX:[+-]*Use[A-Za-z0-9]*GC' -e '-XX:MaxGCPauseMillis=[0-9]*' | paste -sd' ' -)\"" \
    "$(docker exec "$W" sh -c 'grep -h -e "^offset.flush" -e "^exactly.once" -e "^connector.client.config.override.policy" /kafka/config/connect-distributed.properties' | paste -sd' ' -)" \
    "$(curl -fsS -m 10 "$REST/connectors/$CONNECTOR/config" | python3 -I -c '
import json, sys
doc = json.load(sys.stdin)
doc.pop("database.password", None)
print(" ".join(f"{k}={v}" for k, v in sorted(doc.items())))')" \
    "defaults_not_set=\"max.batch.size=2048 max.queue.size=8192 poll.interval.ms=500 snapshot.fetch.size=10240 snapshot.max.threads=1 tombstones.on.delete=true snapshot.mode=initial (documentation of Debezium 3.8); producer: linger.ms=5 batch.size=16384 compression.type=none acks=all (Kafka 4)\"" \
    "value=\"JSON, schemas.enable=false\" tombstones=$tombstones" \
    "kafka_transactions=\"$how\""
}

# --- measuring ---------------------------------------------------------------------------

# watch N: a consumer that counts N row records beyond what the topic has now. Returns when
# it has read the topic to its end.
watch() {
  max=0
  : >"$logs/$run.count"
  "$probe" count "$BROKERS" "$TOPIC" "$1" "$QUIET_SECS" "$LIMIT_SECS" >"$logs/$run.count" 2>"$logs/$run.count.err" &
  wp=$!
  for _ in $(seq 1 3000); do
    grep -q '^ready' "$logs/$run.count" && return 0
    kill -0 "$wp" 2>/dev/null || break
    sleep 0.2
  done
  fail "$run: the consumer did not reach the end of the topic: $(tail -n 2 "$logs/$run.count.err")"
  return 1
}

# reached: waits for the consumer of watch (or of tally). Sets first, last and extra.
reached() {
  i=0
  while kill -0 "$wp" 2>/dev/null; do
    i=$((i + 1))
    if [ "$kind" = cdc ]; then
      rss=$(ps -o rss= -p "$cp" 2>/dev/null | tr -d ' ' || :)
      if [ -z "$rss" ]; then
        kill -9 "$wp" 2>/dev/null || :
        fail "$run: the pipeline ended: $(tail -n 1 "$logs/$run.cdc.log")"
        return 1
      fi
      [ "$rss" -le "$max" ] || max=$rss
    elif [ $((i % 25)) = 0 ] && ! subject_alive; then
      kill -9 "$wp" 2>/dev/null || :
      fail "$run: the worker's container ended"
      return 1
    fi
    sleep 0.2
  done
  wait "$wp" || {
    wp=""
    fail "$run: the records did not come: $(tail -n 1 "$logs/$run.count") $(tail -n 2 "$logs/$run.count.err")"
    return 1
  }
  wp=""
  first=$(field first "$logs/$run.count")
  last=$(field last "$logs/$run.count")
  extra=$(field extra "$logs/$run.count")
}

# began NAME: fresh containers and the subject's first start on an empty table, then one row.
began() {
  run=$subject-$1
  rm -f "$logs/$run".*
  up || {
    fail "$run: the containers did not start"
    return 1
  }
  watch 1 || return 1
  subject_first || return 1
  q "INSERT INTO items(customer, cents, note) VALUES ('seed', 0, repeat('x', 40))"
  reached || return 1
  position_stored || return 1
  [ -n "$said" ] || conditions
  said=1
  result "subject=$subject measure=first-start group=$1 seconds_to_first_record=$(calc %.2f "$last - $t0")" \
    "note=\"an empty table, one row written right after the start; not a measure of its own\""
}

# ended: the logs of the containers, which go with them.
ended() {
  [ "$kind" = cdc ] || docker logs "$W" >"$logs/$run.connect.log" 2>&1 || :
  docker logs "$PG" >"$logs/$run.postgres.log" 2>&1 || :
  [ -n "${KEEP:-}" ] || down
}

# backlog MEASURE ROWS: the subject is started on ROWS rows it has not read.
backlog() {
  watch "$2" || return 1
  subject_start
  reached || return 1
  secs=$(calc %.2f "$last - $t0")
  after=""
  [ -z "$start_secs" ] || after="rows_per_s_after_start=$(calc %d "($secs > $start_secs) ? $2 / ($secs - $start_secs) : 0")"
  result "subject=$subject measure=$1 rows=$2 seconds=$secs rows_per_s=$(calc %d "$2 / $secs")" \
    "seconds_to_first_record=$(calc %.2f "$first - $t0") $after $(memory) more_records=$extra"
  [ "$extra" = 0 ] || fail "$run: $extra records more than the $2 rows of $1"
  subject_stop
}

# The measures of a subject that streams: one life of the containers.
stream() {
  began stream || return 1
  if chosen latency; then
    "$probe" latency "$BROKERS" "$TOPIC" "$LAT_N" "$LAT_GAP_MS" >"$logs/$run.latency" 2>"$logs/$run.latency.err" || {
      fail "$run: latency: $(tail -n 2 "$logs/$run.latency.err")"
      return 1
    }
    # shellcheck disable=SC2046
    set -- $(awk '$1 == "ack" { print $2, $3, $4 }' "$logs/$run.latency") $(awk '$1 == "sent" { print $2, $3, $4 }' "$logs/$run.latency")
    result "subject=$subject measure=latency n=$LAT_N gap_ms=$LAT_GAP_MS p50_ms=$1 p95_ms=$2 max_ms=$3" \
      "from_sending_p50_ms=$4 from_sending_p95_ms=$5 from_sending_max_ms=$6"
  fi
  if chosen idle; then
    sleep 5
    c0=$(subject_cpu_ms)
    s0=$(container_cpu_ms "$PG")
    b0=$(container_cpu_ms "$K")
    w0=$(q "SELECT pg_current_wal_lsn()")
    sleep "$IDLE_SECS"
    result "subject=$subject measure=idle seconds=$IDLE_SECS subject_cpu_ms=$(($(subject_cpu_ms) - c0))" \
      "source_cpu_ms=$(($(container_cpu_ms "$PG") - s0)) broker_cpu_ms=$(($(container_cpu_ms "$K") - b0))" \
      "source_wal_bytes=$(q "SELECT pg_current_wal_lsn() - '$w0'")"
  fi
  subject_stop
  start_secs=""
  if chosen start; then
    q "INSERT INTO items(customer, cents, note) VALUES ('start', 0, repeat('x', 40))"
    watch 1 || return 1
    subject_start
    reached || return 1
    start_secs=$(calc %.2f "$last - $t0")
    result "subject=$subject measure=start seconds=$start_secs $(memory) more_records=$extra"
    subject_stop
  fi
  if chosen small; then
    q "DO \$\$ BEGIN FOR i IN 1..$SMALL_TX LOOP
         INSERT INTO items(customer, cents, note) VALUES ('small-' || i % 1000, i % 100000, repeat('x', 40)); COMMIT;
       END LOOP; END \$\$"
    backlog small "$SMALL_TX" || return 1
  fi
  if chosen big; then
    q "INSERT INTO items(customer, cents, note)
         SELECT 'big-' || g % 1000, g % 100000, repeat('x', 40) FROM generate_series(1, $BIG_ROWS) g"
    backlog big "$BIG_ROWS" || return 1
  fi
}

# The first start on a table that has its rows already.
snapshot() {
  run=$subject-snapshot
  rm -f "$logs/$run".*
  up || {
    fail "$run: the containers did not start"
    return 1
  }
  q "INSERT INTO items(id, customer, cents, note)
       SELECT g, 'customer-' || g % 1000, g % 100000, repeat('x', 40) FROM generate_series(1, $SNAP_ROWS) g"
  q "VACUUM ANALYZE items"
  bytes=$(q "SELECT pg_table_size('items')")
  watch "$SNAP_ROWS" || return 1
  subject_first || return 1
  reached || return 1
  [ -n "$said" ] || conditions
  said=1
  secs=$(calc %.2f "$last - $t0")
  # Debezium's start is the container's; the connector is registered when the worker answers.
  registered=""
  [ "$kind" = cdc ] || registered="seconds_from_registering=$(calc %.2f "$last - $posted")"
  result "subject=$subject measure=snapshot rows=$SNAP_ROWS table_bytes=$bytes seconds=$secs" \
    "rows_per_s=$(calc %d "$SNAP_ROWS / $secs") seconds_to_first_record=$(calc %.2f "$first - $t0")" \
    "$registered $(memory) more_records=$extra"
  [ "$extra" = 0 ] || fail "$run: $extra records more than the $SNAP_ROWS rows of the snapshot"
}

# The subject is killed in the middle of a load and started again when the load has ended.
killed() {
  began kill || return 1
  each=$((KILL_TX / KILL_CLIENTS))
  transactions=$((each * KILL_CLIENTS))
  per=3
  [ "$kind" = cdc ] || case " $TUNED $DBZ_SETTINGS " in *tombstones.on.delete=false*) ;; *) per=4 ;; esac
  expected=$((per * transactions + 1))
  printf '%s\n' "INSERT INTO items(customer, cents, note) VALUES ('kill', 0, repeat('x', 40)) RETURNING id \\gset" \
    "UPDATE items SET cents = 1 WHERE id = :id;" \
    "DELETE FROM items WHERE id = :id;" |
    docker exec -i "$PG" sh -c 'cat >/tmp/load.sql'
  rate=""
  [ "$KILL_RATE" = 0 ] || rate="-R $KILL_RATE"
  l0=$(now)
  # shellcheck disable=SC2086
  docker exec "$PG" pgbench -n -U postgres -f /tmp/load.sql -c "$KILL_CLIENTS" -t "$each" $rate row_lab \
    >"$logs/$run.pgbench" 2>&1 &
  lp=$!
  while kill -0 "$lp" 2>/dev/null; do
    [ "$(q "SELECT last_value FROM items_id_seq")" -lt $((transactions / 2)) ] || break
    sleep 0.2
  done
  subject_kill
  k0=$(now)
  wait "$lp" || {
    lp=""
    fail "$run: the load ended with an error: $(tail -n 3 "$logs/$run.pgbench")"
    return 1
  }
  lp=""
  # The consumer reads what is there, then the subject starts.
  : >"$logs/$run.count"
  "$probe" tally "$BROKERS" "$TOPIC" "$expected" 10 "$LIMIT_SECS" >"$logs/$run.count" 2>"$logs/$run.count.err" &
  wp=$!
  for _ in $(seq 1 3000); do
    grep -q '^ready' "$logs/$run.count" && break
    kill -0 "$wp" 2>/dev/null || break
    sleep 0.2
  done
  before=$(field records "$logs/$run.count")
  max=0
  subject_start
  reached || return 1
  complete=$(field complete "$logs/$run.count")
  # Not every expected record came (the consumer gave up a minute after the last one).
  caught=none
  [ "$complete" = none ] || caught=$(calc %.2f "$complete - $t0")
  result "subject=$subject measure=kill transactions=$transactions records_per_transaction=$per" \
    "killed_after_s=$(calc %.1f "$k0 - $l0") records_readable_before_restart=$before" \
    "catch_up_seconds=$caught $(tail -n 1 "$logs/$run.count" | sed 's/^complete=[^ ]* //')" \
    "$(memory) $(grep -o 'tps = [0-9.]*' "$logs/$run.pgbench" | head -n 1 | sed 's/tps = /load_tps=/')"
  [ "$complete" != none ] || fail "$run: $(field missing "$logs/$run.count") of the expected records did not come"
}

if [ "${1:-}" = down ]; then
  down
  exit 0
fi
for tool in docker curl python3 perl; do
  command -v "$tool" >/dev/null || {
    echo "FAIL  $tool is needed"
    exit 1
  }
done
mkdir -p "$logs"
if [ "${BUILD:-1}" != 0 ]; then
  (cd "$root" && cargo build --release --locked --bin cdc) >"$logs/build.log" 2>&1 &&
    (cd "$here" && cargo build --release --locked) >>"$logs/build.log" 2>&1 || {
    echo "FAIL  the build failed: $(tail -n 5 "$logs/build.log")"
    exit 1
  }
fi
trap '[ -n "${KEEP:-}" ] || down' EXIT
trap 'exit 1' INT TERM

subjects=""
for s in cdc dbz dbz-tuned dbz-eos; do
  chosen "$s" && subjects="$subjects $s"
done
[ -n "$subjects" ] || subjects="cdc dbz dbz-tuned dbz-eos"
measures=""
for m in latency idle start small big snapshot kill; do
  chosen "$m" && measures="$measures $m"
done
[ -n "$measures" ] || ONLY="$ONLY latency idle start small big snapshot kill"

result "conditions subject=all postgres_image=$PG_IMAGE kafka_image=$KAFKA_IMAGE brokers=1" \
  "topic=$TOPIC partitions=1 replication=1 topic_created=\"by the script, before the subject\"" \
  "table=\"items(id bigint identity primary key, customer text, cents int, note text), replica identity DEFAULT, about 60 bytes a row\"" \
  "publication=\"FOR TABLE public.items, made by the script; one slot\" source_role=cdc_replicator" \
  "consumer=\"on the host, isolation.level=read_committed, fetch.wait.max.ms=5; every time is the host's clock\"" \
  "docker=\"$(docker info --format '{{.OperatingSystem}}, {{.NCPU}} CPUs, {{.MemTotal}} bytes')\"" \
  "host=\"$(uname -sm), $(getconf _NPROCESSORS_ONLN) CPUs\"" \
  "not_equal=\"cdc runs on the host and reaches the source and the broker through the published ports; Debezium runs in a container of their network. Memory is the resident set of the process for cdc and the peak of the container's cgroup for Debezium.\"" \
  "sizes=\"LAT_N=$LAT_N LAT_GAP_MS=$LAT_GAP_MS IDLE_SECS=$IDLE_SECS SMALL_TX=$SMALL_TX BIG_ROWS=$BIG_ROWS SNAP_ROWS=$SNAP_ROWS KILL_TX=$KILL_TX KILL_CLIENTS=$KILL_CLIENTS KILL_RATE=$KILL_RATE\""

for subject in $subjects; do
  case $subject in cdc) kind=cdc ;; dbz-eos) kind=eos ;; *) kind=dbz ;; esac
  said=""
  echo "--- $subject"
  if chosen latency || chosen idle || chosen start || chosen small || chosen big; then
    stream || :
    ended
  fi
  if chosen snapshot; then
    snapshot || :
    ended
  fi
  if chosen kill; then
    killed || :
    ended
  fi
done
if [ "$failed" = 0 ]; then
  echo "RESULT ALL PARTS RAN"
else
  echo "RESULT SOME PARTS FAILED"
  exit 1
fi
