#!/bin/sh
# Precheck Q3 of Phase 9 (notes/v0.9-spec.md 3.6 and 8): how "disk full" is made, and ended
# again, for throw-away containers of PostgreSQL and of Kafka, and what the servers do then.
#
#   sh experiments/v09-precheck/q3-disk/run.sh            every part
#   ONLY="wal kafka" sh experiments/v09-precheck/q3-disk/run.sh
#
# Parts: methods data wal one slot kafka
#   methods  which ways of limiting a container's filesystem this runtime has
#   data     PostgreSQL, the data directory full (pg_wal on another filesystem), a reader on a slot
#   wal      PostgreSQL, pg_wal full (the data directory on another filesystem)
#   one      PostgreSQL, one filesystem for both and no slot (what a sink is)
#   slot     PostgreSQL, a slot nobody reads, with and without max_slot_wal_keep_size
#   kafka    a broker whose log directory is full while a transactional producer writes
# From the environment: PG_VERSION (17), KAFKA_IMAGE (apache/kafka:4.4.0), LOOP=1 (methods also
# tries a loop-mounted file: needs a privileged container and the network for one package),
# KEEP=1 (leave the containers of the last part for a look).
#
# It creates only containers and volumes whose names begin with pg-row-cdc-q3- and uses the
# host ports 55561-55566. Every filesystem it fills is a tmpfs of at most 400 MB (memory of
# the runtime's VM), never the disk of the host or of the VM.
#
# How a disk is made full here (the method the result recommends):
#   --tmpfs /disk:size=300m          the data directory lives in a tmpfs of a fixed size
#   a wrapper as PID 1               a tmpfs is emptied when its container stops, and both servers
#                                    exit when they cannot write: the wrapper keeps the container
#                                    (and so the data) and starts the server again when told to
#   fill C MOUNT LEAVE_MB            a file of zeros takes all but LEAVE_MB of the filesystem
#   free C MOUNT                     that file is truncated: space is there again
#   again C                          the wrapper starts the server again
# Result lines begin with RESULT; the lines above them are the evidence.
set -u

P=pg-row-cdc-q3
PG_IMAGE=postgres:${PG_VERSION:-17}-alpine
KAFKA_IMAGE=${KAFKA_IMAGE:-apache/kafka:4.4.0}
ONLY=${ONLY:-methods data wal one slot kafka}
KAFKA_PORT=55565
NAMES="$P-m $P-pg-data $P-pg-wal $P-pg-one $P-pg-slot $P-kafka"

cleanup() {
  for name in $NAMES; do docker rm -f "$name" >/dev/null 2>&1 || :; done
  docker volume rm "$P-vt" >/dev/null 2>&1 || :
}
[ "${KEEP:-0}" = 1 ] || trap cleanup EXIT
trap 'exit 1' INT TERM
cleanup

# The wrapper: PID 1 of the container. It runs the server; when the server has exited it waits
# for a line in the FIFO /tmp/again and runs it once more. `docker stop` does not end it
# (PID 1 without a handler ignores SIGTERM): remove the container with `docker rm -f`.
WRAP='mkfifo /tmp/again
while :; do
  "$@"
  echo "q3: the server exited with code $?"
  read -r _ </tmp/again
done'

again() { docker exec -u 0 "$1" sh -c 'echo go >/tmp/again'; }
# fill CONTAINER MOUNT LEAVE_MB
fill() {
  docker exec -u 0 "$1" sh -c '
    free=$(df -m "$1" | awk "NR==2{print \$4}")
    dd if=/dev/zero of="$1/filler" bs=1M count=$((free - $2)) 2>/dev/null
    df -m "$1" | awk "NR==2{print \"filled: \" \$3 \" MB used, \" \$4 \" MB free of \" \$2 \" in '"'"'$1'"'"'\"}"' sh "$2" "$3"
}
free() { docker exec -u 0 "$1" sh -c ': >"$1/filler"' sh "$2"; }
used() { docker exec "$1" df -m "$2" | awk 'NR==2{print $3 "/" $2 "MB"}'; }
running() { [ "$(docker inspect -f '{{.State.Running}}' "$1" 2>/dev/null)" = true ]; }
want() { case " $ONLY " in *" $1 "*) return 0 ;; esac; return 1; }
# since CONTAINER LINE: the container's output from that line on.
lines() { docker logs "$1" 2>&1 | wc -l | tr -d ' '; }
since() { docker logs "$1" 2>&1 | sed -n "$2,\$p"; }

# ---------------------------------------------------------------------------- PostgreSQL
# pg_start NAME PORT WRAPPED(yes|no) DISK_MB WAL_MB [server settings...]
# WAL_MB 0: pg_wal inside the data directory, one filesystem. Otherwise pg_wal is /wal/pg_wal,
# a second tmpfs. The data directory is /disk/pgdata, so that the filler is not inside it.
pg_start() {
  C=$1
  port=$2
  wrapped=$3
  mounts="--tmpfs /disk:size=${4}m"
  [ "$5" = 0 ] || mounts="$mounts --tmpfs /wal:size=${5}m -e POSTGRES_INITDB_WALDIR=/wal/pg_wal"
  shift 5
  docker rm -f "$C" >/dev/null 2>&1 || :
  if [ "$wrapped" = yes ]; then
    # shellcheck disable=SC2086
    docker run -d --name "$C" -p "127.0.0.1:$port:5432" $mounts -e POSTGRES_PASSWORD=local_only \
      -e POSTGRES_DB=row_lab -e PGDATA=/disk/pgdata --entrypoint sh "$PG_IMAGE" -c "$WRAP" sh \
      docker-entrypoint.sh postgres -c wal_level=logical "$@" >/dev/null
  else
    # shellcheck disable=SC2086
    docker run -d --name "$C" -p "127.0.0.1:$port:5432" $mounts -e POSTGRES_PASSWORD=local_only \
      -e POSTGRES_DB=row_lab -e PGDATA=/disk/pgdata "$PG_IMAGE" postgres -c wal_level=logical "$@" >/dev/null
  fi
  pg_wait 60 || { echo "FAIL  $C did not start"; exit 1; }
  sleep 1
  pg_wait 60
  sql "CREATE TABLE t (id bigserial PRIMARY KEY, pad text)"
  sql "CREATE PUBLICATION p FOR TABLE t"
}
sql() { docker exec -i "$C" psql -XAtq -v ON_ERROR_STOP=1 -U postgres -d row_lab -c "$1"; }
# try SQL: runs it; the error with its SQLSTATE is left in $err (one line), empty if none.
try() {
  err=$(docker exec -i "$C" psql -XAtq -v ON_ERROR_STOP=1 -v VERBOSITY=verbose -U postgres -d row_lab -c "$1" 2>&1 >/dev/null |
    grep -E 'ERROR|PANIC|FATAL|WARNING|error|server closed' | head -n 1)
  [ -z "$err" ]
}
pg_wait() {
  for _ in $(seq 1 "$1"); do
    docker exec "$C" pg_isready -q -U postgres -d row_lab 2>/dev/null && return 0
    sleep 1
  done
  return 1
}
# pg_state: up | starting | server-exited (the container is there) | container-exited
pg_state() {
  running "$C" || { echo container-exited; return; }
  docker exec "$C" pg_isready -q -U postgres -d row_lab 2>/dev/null && { echo up; return; }
  if docker exec "$C" pidof postgres >/dev/null 2>&1; then echo starting; else echo server-exited; fi
}
# settle: the state once the server is no longer starting.
settle() {
  for _ in $(seq 1 30); do
    st=$(pg_state)
    [ "$st" = starting ] || break
    sleep 1
  done
  echo "$st"
}
# load ROWS TIMES: transactions of ROWS rows until one fails. $rows: what was committed.
load() {
  err=
  for _ in $(seq 1 "$2"); do
    try "INSERT INTO t (pad) SELECT md5(g::text) || md5((g + 1)::text) FROM generate_series(1, $1) g" || break
    rows=$((rows + $1))
  done
}
# wal TIMES: 10 MB of WAL and one row a time, until one fails. $rows as above.
wal() {
  err=
  for _ in $(seq 1 "$1"); do
    try "INSERT INTO t (pad) VALUES ('marker')" || break
    rows=$((rows + 1))
    try "SELECT count(*) FROM (SELECT pg_logical_emit_message(true, 'q3', repeat('x', 1000000)) FROM generate_series(1, 10)) m" || break
  done
}
pg_log() { since "$C" "$1" | grep -E "$2" | grep -v STATEMENT | head -n "${3:-3}" | cut -c1-260 | sed 's/^/    log: /'; }
started() { sql "SELECT pg_postmaster_start_time()" 2>/dev/null; }

part_data() {
  echo "== data: the data directory full, pg_wal elsewhere, a reader on a slot"
  pg_start "$P-pg-data" 55561 yes 200 400 -c max_wal_size=64MB -c min_wal_size=32MB
  sql "SELECT pg_create_logical_replication_slot('s', 'pgoutput')" >/dev/null
  docker exec -d "$C" sh -c 'pg_recvlogical -U postgres -d row_lab --slot s --start -o proto_version=1 -o publication_names=p -f - >/dev/null 2>/tmp/reader.err'
  rows=0
  load 20000 1
  sleep 1
  before=$(started)
  echo "reader before: $(sql "SELECT 'pid=' || pid || ' state=' || state FROM pg_stat_replication")"
  fill "$C" /disk 8
  from=$(lines "$C")
  load 20000 20
  client=$err
  echo "client: $client"
  state=$(settle)
  # The walsender fails when it next stores a snapshot of its decoding, which it does at a
  # record of the running transactions (the server writes one every 15 s while WAL is written).
  reader=
  for _ in $(seq 1 30); do
    reader=$(docker exec "$C" sh -c 'grep -m1 "No space" /tmp/reader.err' | cut -c1-200)
    [ -z "$reader" ] || break
    try "DELETE FROM t WHERE id = (SELECT min(id) FROM t)" && rows=$((rows - 1))
    sleep 1
  done
  echo "reader: $reader"
  echo "walsenders now: $(sql "SELECT count(*) FROM pg_stat_replication")  used: $(used "$C" /disk)"
  pg_log "$from" 'ERROR|PANIC|FATAL' 4
  echo "RESULT part=data step=full client_sqlstate=$(echo "$client" | sed -n 's/^[A-Z]*:  \([0-9A-Z]*\):.*/\1/p') server=$state postmaster_restarted=$([ "$(started)" = "$before" ] && echo no || echo yes) walsender=$([ -n "$reader" ] && echo ended-with-error || echo no-error-seen)"
  # A checkpoint while the filesystem is full.
  from=$(lines "$C")
  try "CHECKPOINT" && err=none
  echo "checkpoint: $err"
  pg_log "$from" 'PANIC|terminated by|reinitializing|ready to accept|shutting down|exited' 6
  panic=$(since "$C" "$from" | grep -c PANIC)
  state=$(settle)
  echo "RESULT part=data step=checkpoint panics=$panic server_after=$state postmaster_restarted=$([ "$(started)" = "$before" ] && echo no || echo yes)"
  # Space again.
  free "$C" /disk
  [ "$state" = server-exited ] && { again "$C"; pg_wait 30; }
  load 20000 1
  after=$err
  sleep 7
  echo "RESULT part=data step=freed insert_after=$([ -z "$after" ] && echo ok || echo "$after") rows=$(sql "SELECT count(*) FROM t") rows_committed=$rows postmaster_restarted=$([ "$(started)" = "$before" ] && echo no || echo yes) walsender_streaming=$(sql "SELECT count(*) FROM pg_stat_replication WHERE state = 'streaming'")"
}

part_wal() {
  echo "== wal: pg_wal full, the data directory elsewhere; first without the wrapper"
  pg_start "$P-pg-wal" 55562 no 300 200
  sql "SELECT pg_create_logical_replication_slot('s', 'pgoutput')" >/dev/null
  rows=0
  fill "$C" /wal 40
  load 50000 30
  echo "client: $err"
  sleep 3
  docker logs "$C" 2>&1 | grep -E 'PANIC|FATAL:  could not|shutting down|startup process' | grep -v STATEMENT | head -n 5 | cut -c1-200 | sed 's/^/    log: /'
  echo "RESULT part=wal step=plain client_sqlstate=$(echo "$err" | sed -n 's/^[A-Z]*:  \([0-9A-Z]*\):.*/\1/p') severity=$(echo "$err" | cut -d: -f1) server=$(pg_state) exit_code=$(docker inspect -f '{{.State.ExitCode}}' "$C") data=lost-with-the-tmpfs"

  echo "== wal: the same with the wrapper"
  pg_start "$P-pg-wal" 55562 yes 300 200
  sql "SELECT pg_create_logical_replication_slot('s', 'pgoutput')" >/dev/null
  rows=0
  fill "$C" /wal 40
  load 50000 30
  echo "client: $err"
  state=$(settle)
  echo "RESULT part=wal step=full severity=$(echo "$err" | cut -d: -f1) server=$state rows_committed=$rows"
  from=$(lines "$C")
  again "$C"
  sleep 4
  pg_log "$from" 'FATAL:  could not|shutting down|exited' 3
  echo "RESULT part=wal step=start-while-full server=$(settle)"
  free "$C" /wal
  from=$(lines "$C")
  again "$C"
  pg_wait 30
  pg_log "$from" 'recovery|redo|ready to accept' 5
  load 50000 1
  echo "RESULT part=wal step=freed server=$(pg_state) rows=$(sql "SELECT count(*) FROM t") rows_committed=$rows insert_after=$([ -z "$err" ] && echo ok || echo "$err") slot=$(sql "SELECT wal_status FROM pg_replication_slots")"
}

# one NAME [server settings...]: one filesystem of 300 MB, 150 of them taken by the filler.
one() {
  name=$1
  shift
  pg_start "$P-pg-one" 55563 yes 300 0 "$@"
  rows=0
  fill "$C" /disk 150
  from=$(lines "$C")
  load 20000 100
  first=$err
  echo "client: $first"
  state=$(settle)
  pg_log "$from" 'PANIC|ERROR|FATAL:  could not|shutting down|exited' 4
  echo "RESULT part=one run=$name step=full first_error=$(echo "$first" | cut -d: -f1) sqlstate=$(echo "$first" | sed -n 's/^[A-Z]*:  \([0-9A-Z]*\):.*/\1/p') what=$(echo "$first" | sed -n 's/.*file "\([a-z_]*\)\/.*/\1/p') server=$state rows_committed=$rows"
  if [ "$state" = up ]; then
    # What a client that tries again sees, and a checkpoint.
    load 20000 3
    echo "client again: $err"
    from=$(lines "$C")
    try "CHECKPOINT" && err=none
    echo "checkpoint: $err"
    pg_log "$from" 'PANIC|shutting down|exited|ready to accept' 4
    state=$(settle)
    echo "RESULT part=one run=$name step=checkpoint panics=$(since "$C" "$from" | grep -c PANIC) server_after=$state"
  fi
  free "$C" /disk
  [ "$state" = server-exited ] && again "$C"
  pg_wait 30
  load 20000 1
  echo "RESULT part=one run=$name step=freed server=$(pg_state) rows=$(sql "SELECT count(*) FROM t") rows_committed=$rows insert_after=$([ -z "$err" ] && echo ok || echo "$err")"
}
part_one() {
  echo "== one: data and WAL in one filesystem, no slot, the default max_wal_size (1 GB)"
  one default
  echo "== one: the same with max_wal_size=32MB (the WAL stays smaller than what is free)"
  one small -c max_wal_size=32MB -c min_wal_size=32MB
}

part_slot() {
  echo "== slot: a slot nobody reads, max_slot_wal_keep_size=48MB, one filesystem of 300 MB"
  pg_start "$P-pg-slot" 55564 yes 300 0 -c max_wal_size=48MB -c min_wal_size=32MB -c max_slot_wal_keep_size=48MB
  sql "SELECT pg_create_logical_replication_slot('s', 'pgoutput')" >/dev/null
  rows=0
  seen=
  most=0
  for _ in $(seq 1 16); do
    wal 1
    [ -z "$err" ] || break
    sql "CHECKPOINT"
    status=$(sql "SELECT wal_status FROM pg_replication_slots")
    case " $seen " in *" $status "*) ;; *) seen="$seen $status" ;; esac
    mb=$(docker exec "$C" df -m /disk | awk 'NR==2{print $3}')
    [ "$mb" -le "$most" ] || most=$mb
  done
  echo "wal_status seen:$seen; written about $((rows * 10)) MB of WAL; error: ${err:-none}"
  pg_log 1 'invalidat|exceeds max_slot_wal_keep_size|exceeded' 3
  docker exec "$C" sh -c 'pg_recvlogical -U postgres -d row_lab --slot s --start -o proto_version=1 -o publication_names=p -f - >/dev/null 2>/tmp/reader.err & sleep 2; kill $!'
  docker exec "$C" sh -c 'head -n 1 /tmp/reader.err' | cut -c1-300 | sed 's/^/    reader: /'
  echo "RESULT part=slot run=keep wal_status=$(sql "SELECT wal_status FROM pg_replication_slots") statuses=$(echo $seen | tr ' ' ',') wal_written_mb=$((rows * 10)) disk_used_max_mb=$most disk_mb=300 server=$(pg_state) writes_failed=$([ -z "$err" ] && echo no || echo yes)"

  echo "== slot: the same without max_slot_wal_keep_size; 180 MB taken by the filler"
  pg_start "$P-pg-slot" 55564 yes 300 0 -c max_wal_size=48MB -c min_wal_size=32MB
  sql "SELECT pg_create_logical_replication_slot('s', 'pgoutput')" >/dev/null
  rows=0
  fill "$C" /disk 120
  from=$(lines "$C")
  wal 40
  echo "client: $err"
  state=$(settle)
  pg_log "$from" 'PANIC|FATAL:  could not|shutting down|exited' 5
  echo "RESULT part=slot run=nokeep step=full severity=$(echo "$err" | cut -d: -f1) sqlstate=$(echo "$err" | sed -n 's/^[A-Z]*:  \([0-9A-Z]*\):.*/\1/p') server=$state wal_written_mb=$((rows * 10)) used=$(used "$C" /disk)"
  free "$C" /disk
  [ "$state" = server-exited ] && again "$C"
  pg_wait 30
  wal 1
  echo "RESULT part=slot run=nokeep step=freed server=$(pg_state) rows=$(sql "SELECT count(*) FROM t") rows_committed=$rows slot=$(sql "SELECT wal_status FROM pg_replication_slots") kept_wal_mb=$(sql "SELECT (pg_current_wal_lsn() - restart_lsn) / 1048576 FROM pg_replication_slots")"
}

# ---------------------------------------------------------------------------- Kafka
K=$P-kafka
kafka() {
  tool=$1
  shift
  docker exec -i "$K" "/opt/kafka/bin/kafka-$tool.sh" --bootstrap-server "localhost:$KAFKA_PORT" "$@"
}
# broker_run WRAPPED: one broker as scripts/broker.sh starts it (without the second
# listener), its log directory /disk/kafka in a tmpfs of 300 MB.
broker_run() {
  wrapped=$1
  docker rm -f "$K" >/dev/null 2>&1 || :
  set -- -d --name "$K" -p "127.0.0.1:$KAFKA_PORT:$KAFKA_PORT" --tmpfs /disk:size=300m,uid=1000,gid=1000 \
    -e KAFKA_NODE_ID=1 -e KAFKA_PROCESS_ROLES=broker,controller \
    -e "KAFKA_LISTENERS=DIRECT://:$KAFKA_PORT,CONTROLLER://:9093" \
    -e "KAFKA_ADVERTISED_LISTENERS=DIRECT://127.0.0.1:$KAFKA_PORT" \
    -e KAFKA_INTER_BROKER_LISTENER_NAME=DIRECT \
    -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
    -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,DIRECT:PLAINTEXT \
    -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093 \
    -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 \
    -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1 \
    -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 \
    -e KAFKA_AUTO_CREATE_TOPICS_ENABLE=false \
    -e KAFKA_LOG_DIRS=/disk/kafka
  if [ "$wrapped" = yes ]; then
    docker run "$@" --entrypoint sh "$KAFKA_IMAGE" -c "$WRAP" sh /__cacert_entrypoint.sh /etc/kafka/docker/run >/dev/null
  else
    docker run "$@" "$KAFKA_IMAGE" >/dev/null
  fi
  broker_wait || { echo "FAIL  the broker did not start"; exit 1; }
  kafka topics --create --topic t --partitions 1 --replication-factor 1 >/dev/null
}
broker_wait() {
  for _ in $(seq 1 90); do
    kafka topics --list >/dev/null 2>&1 && return 0
    sleep 1
  done
  return 1
}
# produce RECORDS: one transaction of that many records of 1000 bytes; 0 when it committed.
produce() {
  kafka producer-perf-test --topic t --num-records "$1" --record-size 1000 --throughput -1 \
    --transactional-id q3 --transaction-duration-ms 600000 --command-property acks=all \
    --command-property transaction.timeout.ms=15000 --command-property delivery.timeout.ms=12000 \
    --command-property request.timeout.ms=5000 --command-property max.block.ms=10000 >"$out" 2>&1
}
# committed: the number of records a consumer of committed records is given.
committed() {
  kafka console-consumer --topic t --from-beginning --isolation-level read_committed --timeout-ms 8000 2>/dev/null | wc -l | tr -d ' '
}
broker_state() {
  running "$K" || { echo container-exited; return; }
  if docker exec "$K" sh -c 'ps -o args | grep -q "[k]afka.Kafka"'; then echo up; else echo server-exited; fi
}
# fill_broker: transactions of 2000 records until one fails. $txns: how many committed.
fill_broker() {
  txns=0
  for _ in $(seq 1 40); do
    produce 2000 || break
    txns=$((txns + 1))
  done
}
part_kafka() {
  out=$(mktemp)
  echo "== kafka: the log directory full; first without the wrapper"
  broker_run no
  fill "$K" /disk 15
  fill_broker
  sleep 3
  echo "RESULT part=kafka step=plain transactions_before_failure=$txns server=$(broker_state) exit_code=$(docker inspect -f '{{.State.ExitCode}}' "$K") data=lost-with-the-tmpfs"

  echo "== kafka: the same with the wrapper"
  broker_run yes
  produce 20000 || { echo "FAIL  the first transaction"; cat "$out"; exit 1; }
  echo "before: committed=$(committed) used=$(used "$K" /disk)"
  fill "$K" /disk 15
  from=$(lines "$K")
  fill_broker
  echo "producer:"
  grep -E 'Exception|ERROR' "$out" | cut -c1-330 | sort | uniq -c | sort -rn | head -n 4 | sed 's/^/    /'
  sleep 3
  since "$K" "$from" | grep -E 'ERROR|No space left|log directory has failed|exited' | head -n 6 | cut -c1-220 | sed 's/^/    log: /'
  echo "RESULT part=kafka step=full transactions_committed_while_filling=$txns server=$(broker_state) used=$(used "$K" /disk) producer_error=$(grep -o -E '[A-Za-z.]*(Exception|Error)' "$out" | sort | uniq -c | sort -rn | awk '{printf "%s%s", sep, $2; sep=","}')"
  from=$(lines "$K")
  again "$K"
  sleep 15
  since "$K" "$from" | grep -E 'ERROR|No space left|exited' | head -n 4 | cut -c1-220 | sed 's/^/    log: /'
  echo "RESULT part=kafka step=start-while-full server=$(broker_state)"
  free "$K" /disk
  from=$(lines "$K")
  again "$K"
  broker_wait
  since "$K" "$from" | grep -E 'Recovering [0-9]+ logs|ERROR' | head -n 3 | cut -c1-220 | sed 's/^/    log: /'
  # The same transactional id again: it ends what the failed producer left open.
  after=ok
  produce 2000 || after=failed
  count=$(committed)
  echo "RESULT part=kafka step=freed server=$(broker_state) produce_after=$after committed=$count expected=$((20000 + 2000 * txns + 2000)) end_offset=$(kafka get-offsets --topic t 2>/dev/null)"
  rm -f "$out"
}

# ---------------------------------------------------------------------------- methods
part_methods() {
  M=$P-m
  echo "== methods: $(docker info --format '{{.OperatingSystem}}, storage driver {{.Driver}}, {{.DriverStatus}}')"
  # --tmpfs: is the size enforced, and does the content outlive a stop?
  docker run -d --name "$M" --tmpfs /disk:size=50m "$PG_IMAGE" sleep 600 >/dev/null
  wrote=$(docker exec "$M" sh -c 'echo kept >/disk/kept; dd if=/dev/zero of=/disk/f bs=1M count=100 2>&1 | grep -c "No space"')
  docker stop -t 1 "$M" >/dev/null
  docker start "$M" >/dev/null
  kept=$(docker exec "$M" sh -c '[ -e /disk/kept ] && echo yes || echo no')
  docker rm -f "$M" >/dev/null
  echo "RESULT part=methods method=tmpfs works=yes enospc=$([ "$wrote" = 1 ] && echo yes || echo no) content_after_stop_start=$kept privileged=no"
  # A named volume of type tmpfs.
  docker volume create --driver local --opt type=tmpfs --opt device=tmpfs --opt o=size=50m "$P-vt" >/dev/null
  docker run -d --name "$M" -v "$P-vt:/disk" "$PG_IMAGE" sleep 600 >/dev/null
  wrote=$(docker exec "$M" sh -c 'echo kept >/disk/kept; dd if=/dev/zero of=/disk/f bs=1M count=100 2>&1 | grep -c "No space"')
  docker stop -t 1 "$M" >/dev/null
  docker start "$M" >/dev/null
  kept=$(docker exec "$M" sh -c '[ -e /disk/kept ] && echo yes || echo no')
  docker rm -f "$M" >/dev/null
  docker volume rm "$P-vt" >/dev/null
  echo "RESULT part=methods method=volume-tmpfs works=yes enospc=$([ "$wrote" = 1 ] && echo yes || echo no) content_after_stop_start=$kept privileged=no"
  # --storage-opt size=
  refused=$(docker run --rm --name "$M" --storage-opt size=200m "$PG_IMAGE" true 2>&1 | head -n 1)
  echo "    $refused"
  echo "RESULT part=methods method=storage-opt works=$([ -z "$refused" ] && echo yes || echo no)"
  # A file with ext4 in it, attached to a loop device, as a volume. The loop device belongs to
  # the whole VM of the runtime, so this is tried only when asked for.
  if [ "${LOOP:-0}" = 1 ]; then
    docker volume create "$P-img" >/dev/null
    dev=$(docker run --rm --privileged --name "$M" -v "$P-img:/img" "$PG_IMAGE" sh -c '
      apk add --no-cache e2fsprogs >/dev/null 2>&1 && truncate -s 100M /img/disk.img &&
      mke2fs -q -t ext4 -m 0 -F /img/disk.img && dev=$(losetup -f) && losetup "$dev" /img/disk.img && echo "$dev"')
    if [ -n "$dev" ]; then
      docker volume create --driver local --opt type=ext4 --opt "device=$dev" "$P-loop" >/dev/null
      docker run -d --name "$M" -v "$P-loop:/disk" "$PG_IMAGE" sleep 600 >/dev/null
      wrote=$(docker exec "$M" sh -c 'echo kept >/disk/kept; dd if=/dev/zero of=/disk/f bs=1M count=200 2>&1 | grep -c "No space"')
      docker stop -t 1 "$M" >/dev/null
      docker start "$M" >/dev/null
      kept=$(docker exec "$M" sh -c '[ -e /disk/kept ] && echo yes || echo no')
      docker rm -f "$M" >/dev/null
      docker volume rm "$P-loop" >/dev/null
      docker run --rm --privileged --name "$M" "$PG_IMAGE" losetup -d "$dev"
      echo "RESULT part=methods method=loop works=yes enospc=$([ "$wrote" = 1 ] && echo yes || echo no) content_after_stop_start=$kept privileged=yes needs=mke2fs,a-loop-device-of-the-vm"
    else
      echo "RESULT part=methods method=loop works=no"
    fi
    docker volume rm "$P-img" >/dev/null
  fi
}

for part in $ONLY; do
  case $part in
  methods | data | wal | one | slot | kafka) "part_$part" ;;
  *) echo "unknown part: $part" >&2; exit 2 ;;
  esac
done
