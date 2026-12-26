#!/bin/sh
# Completion condition 9 of notes/v0.9-spec.md (3.6): a server of the pipeline has no disk
# space left. What the server does then, what the pipeline does, and that nothing is missing
# or twice in the sink once an operator has made space.
#   slot      nobody reads the slot and the source has max_slot_wal_keep_size: `cdc status`
#             warns, the slot is invalidated, and the start check refuses the run
#   wal       the same without that limit: the WAL fills the source's disk
#   sink      a PostgreSQL sink whose data and WAL are on one filesystem
#   sinkdata  a PostgreSQL sink whose WAL is on another filesystem: only the data is full
#   sinkwal   the same, and the filesystem of the WAL is full: the server ends
#   broker    a Kafka broker whose log directory is full
#
# How a disk is made full (experiments/v09-precheck/q3-disk): the server's data is in a tmpfs
# of a fixed size; a file of zeros takes all of it but a few MB, the load takes the rest,
# and truncating that file is the operator making space. A tmpfs is emptied when its
# container stops and these servers end when they cannot write, so the first process of the
# container is a shell that starts the server again when it is told to.
#
# Uses its own throw-away containers on ports 55611 (source), 55612 (sink, or the server that
# holds the verifier's copy) and 55615 (broker); the lab is not touched. About 6 minutes.
# Every filesystem it fills is a tmpfs of at most 400 MB (memory of the container runtime),
# never a disk of the host.
#   ONLY="wal sink"   parts to run (default: all)
#   ROWS=5000         rows of one transaction of the load (about 300 bytes a row)
#   KEEP_LOGS=        not empty: the logs are kept also when the run passes
#   BIN=              a directory with the binaries to use; nothing is built then
# A failed run leaves its logs in target/disk-full-logs.
set -eu
C=pg-row-cdc-disk
K=$C-broker
SOURCE_PORT=55611
SINK_PORT=55612
KAFKA_PORT=55615
ONLY=${ONLY:-"slot wal sink sinkdata sinkwal broker"}
ROWS=${ROWS:-5000}
bin=${BIN:-./target/debug}
. scripts/pair.sh
. scripts/broker.sh
pg_sink=$CDC_SINK_URL
logs=$(mktemp -d)
pids=""
part=start
export RUST_LOG=${RUST_LOG:-info,cdc_engine=debug}

pass() { echo "PASS  $*"; }
keep() {
  for name in "$C" "$S" "$K"; do docker logs "$name" >"$logs/$name.out" 2>&1 || :; done
  rm -rf target/disk-full-logs
  cp -R "$logs" target/disk-full-logs 2>/dev/null || :
}
fail() {
  echo "FAIL  $*"
  keep
  echo "logs kept in target/disk-full-logs"
  for f in "$logs/$part.main" "$logs/write.err" "$logs/state" "$logs/kafka" "$logs/status"; do
    [ -e "$f" ] || continue
    echo "--- $f"
    grep -v DEBUG "$f" | tail -n 6 | cut -c1-400
  done
  exit 1
}
servers_stop() { docker rm -f -v "$C" "$S" "$K" >/dev/null 2>&1 || :; }
cleanup() {
  for p in $pids; do kill -9 "$p" 2>/dev/null || :; done
  if [ -n "${KEEP_LOGS:-}" ] && [ ! -d target/disk-full-logs ]; then keep; fi
  servers_stop
  rm -rf "$logs"
}
trap cleanup EXIT
wants() { case " $ONLY " in *" $1 "*) return 0 ;; esac; return 1; }

# The first process of a container whose server may end: it runs the server, and when the
# server has ended it waits for a line in /tmp/again and runs it once more. It has no handler
# for SIGTERM, so such a container is removed with `docker rm -f`.
WRAP='mkfifo /tmp/again
while :; do
  "$@"
  echo "disk-full: the server exited with code $?"
  read -r _ </tmp/again
done'
exits() { docker logs "$1" 2>&1 | grep -c "disk-full: the server exited" || :; }
# is_down CONTAINER: its server has ended and was not started again.
is_down() { [ "$(exits "$1")" -gt "$(cat "$logs/again.$1" 2>/dev/null || echo 0)" ]; }
# again CONTAINER: the server is started again.
again() {
  exits "$1" >"$logs/again.$1"
  docker exec -u 0 "$1" sh -c 'echo go >/tmp/again'
}
# fill CONTAINER MOUNT LEAVE_MB: a file of zeros takes all but LEAVE_MB of the filesystem.
fill() {
  docker exec -u 0 "$1" sh -c '
    free=$(df -m "$1" | awk "NR==2{print \$4}")
    dd if=/dev/zero of="$1/filler" bs=1M count=$((free - $2)) 2>/dev/null
    df -m "$1" | awk "NR==2{print \"filled: \" \$3 \" MB used, \" \$4 \" MB free of \" \$2}"' sh "$2" "$3" >>"$logs/$part.disk"
}
# make_space CONTAINER MOUNT: what an operator does.
make_space() { docker exec -u 0 "$1" sh -c ': >"$1/filler"' sh "$2"; }
free_mb() { docker exec "$1" df -m "$2" | awk 'NR==2{print $4}'; }

# pg_plain NAME PORT DATABASE [server settings...]
pg_plain() {
  d_name=$1
  d_port=$2
  d_db=$3
  shift 3
  pg_run "$d_name" -p "127.0.0.1:$d_port:5432" -e POSTGRES_PASSWORD=local_only -e POSTGRES_DB="$d_db" \
    "$PG_IMAGE" postgres "$@"
}
# pg_disk NAME PORT DATABASE DISK_MB WAL_MB [server settings...]: the data directory in a
# tmpfs of DISK_MB (in a directory of it, so that the file of zeros is not inside); pg_wal
# in a second tmpfs of WAL_MB, or with the data if that is 0.
pg_disk() {
  d_name=$1
  d_port=$2
  d_db=$3
  d_mounts="--tmpfs /disk:size=${4}m"
  [ "$5" = 0 ] || d_mounts="$d_mounts --tmpfs /wal:size=${5}m -e POSTGRES_INITDB_WALDIR=/wal/pg_wal"
  shift 5
  # shellcheck disable=SC2086
  docker run -d --name "$d_name" -p "127.0.0.1:$d_port:5432" $d_mounts -e POSTGRES_PASSWORD=local_only \
    -e POSTGRES_DB="$d_db" -e PGDATA=/disk/pgdata --entrypoint sh "$PG_IMAGE" -c "$WRAP" sh \
    docker-entrypoint.sh postgres "$@" >/dev/null
}
# broker_disk DISK_MB: the broker of scripts/broker.sh with its log directory in a tmpfs.
broker_disk() {
  docker run -d --name "$K" -p "127.0.0.1:$KAFKA_PORT:$KAFKA_PORT" \
    --tmpfs "/disk:size=${1}m,uid=1000,gid=1000" -e KAFKA_LOG_DIRS=/disk/kafka \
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
    --entrypoint sh "$KAFKA_IMAGE" -c "$WRAP" sh /__cacert_entrypoint.sh /etc/kafka/docker/run >/dev/null
}

# begin PART: no server of an earlier part is left.
begin() {
  part=$1
  for p in $pids; do kill -9 "$p" 2>/dev/null || :; done
  pids=""
  servers_stop
  rm -f "$logs"/again.* "$logs/write.err"
  export CDC_SINK_URL=$pg_sink
}
# ready: source and sink answer; then `cdc setup`.
ready() {
  pg_wait "$C" row_lab || fail "$part: the source did not start"
  pg_wait "$S" row_sink || fail "$part: the sink did not start"
  docker exec -i "$S" psql -Xq -v ON_ERROR_STOP=1 -U postgres -d row_sink <sql/sink-instance.sql
  "$bin/cdc" setup >"$logs/$part.setup" 2>&1 || fail "$part: setup failed: $(tail -n 1 "$logs/$part.setup" | cut -c1-300)"
}
consumer_start() {
  "$bin/cdc" "$@" >>"$logs/$part.main" 2>&1 &
  cp=$!
  pids="$pids $cp"
}
consumer_stop() {
  kill -TERM "$cp"
  wait "$cp" || fail "$part: the pipeline did not stop cleanly"
}
alive() { kill -0 "$cp" 2>/dev/null; }
last() { grep -v DEBUG "$logs/$part.main" | tail -n 1 | cut -c1-300; }
restarts() { grep -c restarting "$logs/$part.main" || :; }
# Why the pipeline started again, shortened; for the result lines.
reasons() {
  grep restarting "$logs/$part.main" | sed -E 's/.*error=//; s/ attempt=.*//; s/[0-9]+/N/g' | cut -c1-150 | sort | uniq -c |
    sort -rn | head -n 3 | awk '{ $1 = $1 "x"; print }' | paste -sd';' -
}
position() {
  case $CDC_SINK_URL in
  kafka:*) "$bin/verifier" kafka position 2>/dev/null | sed -n 's/.* lsn=\([^ ]*\) .*/\1/p' ;;
  *) qs "SELECT end_lsn FROM row_checkpoint" 2>/dev/null || : ;;
  esac
}
# stored: the sink has everything the source has written.
stored() {
  at=$(position)
  [ -n "$at" ] && [ "$(q "SELECT '$at'::pg_lsn >= pg_current_wal_lsn()" 2>/dev/null)" = t ]
}
# reached LABEL SECONDS: the pipeline runs and the sink gets everything the source has written.
reached() {
  for _ in $(seq 1 "$2"); do
    alive || fail "$1: the pipeline ended: $(last)"
    stored && return 0
    sleep 1
  done
  fail "$1: the sink did not get everything within $2 s (it is at ${at:-an unknown position})"
}
# write: one transaction of ROWS rows on the source.
write() {
  q "INSERT INTO orders(customer,total_cents,note) SELECT 'disk', g, repeat(md5(g::text), 8)
     FROM generate_series(1,$ROWS) g" 2>>"$logs/write.err"
}
# warned BYTES: `cdc status` ends with code 1 and says that the sink is that far behind.
warned() {
  rc=0
  "$bin/cdc" status --max-lag-bytes "$1" >"$logs/status" 2>"$logs/status.err" || rc=$?
  [ "$rc" = 1 ] && grep -q "bytes of WAL behind the source" "$logs/status"
}
# The WAL the source keeps for the slot, in MB. (The size of pg_wal says little: the server
# keeps segments it has no use for, up to min_wal_size, to write to them again.)
kept_mb() {
  q "SELECT ((pg_current_wal_lsn() - restart_lsn) / 1048576)::int FROM pg_replication_slots WHERE slot_name = 'row_lab_slot'"
}
# compared: the pipeline is stopped and the table rebuilt from the sink equals the source.
compared() {
  consumer_stop
  case $CDC_SINK_URL in
  kafka:*)
    rc=0
    "$bin/verifier" kafka >"$logs/kafka" 2>"$logs/kafka.err" || rc=$?
    [ "$rc" = 0 ] || fail "$part: the verifier reports the Kafka sink (exit code $rc): $(grep '^kafka ' "$logs/kafka" || tail -n 1 "$logs/kafka.err")"
    ;;
  esac
  "$bin/verifier" state >"$logs/state" 2>&1 || fail "$part: the state differs: $(grep '^state ' "$logs/state" || tail -n 1 "$logs/state" | cut -c1-300)"
}
# until_full LABEL CONTAINER MOUNT: transactions on the source, each after the sink has the
# one before, until the pipeline gives up a call to its sink. $n: how many were written.
until_full() {
  n=0
  r0=$(restarts)
  while [ "$n" -lt 400 ]; do
    write || fail "$1: the source refused a transaction: $(tail -n 1 "$logs/write.err" | cut -c1-200)"
    n=$((n + 1))
    for _ in $(seq 1 60); do
      alive || fail "$1: the pipeline ended when the disk of its sink was full: $(last)"
      [ "$(restarts)" -gt "$r0" ] && return 0
      stored && break
      sleep 1
    done
  done
  fail "$1: the disk of $2 did not fill ($(free_mb "$2" "$3") MB free after $n transactions)"
}
# behind: the most WAL the source was seen to keep for the pipeline, in MB.
behind() {
  grep -o 'behind_bytes=[0-9]*' "$logs/$part.main" | cut -d= -f2 | sort -n | tail -n 1 | awk '{ printf "%d", $1 / 1048576 }'
}

[ -n "${BIN:-}" ] || cargo build --locked --workspace --bins
rm -rf target/disk-full-logs

if wants slot; then
  begin slot
  pg_plain "$C" "$SOURCE_PORT" row_lab -c wal_level=logical -c max_slot_wal_keep_size=32MB -c max_wal_size=32MB
  pg_plain "$S" "$SINK_PORT" row_sink
  ready
  consumer_start
  write || fail "slot: the source refused a transaction"
  reached slot 120
  consumer_stop
  n=0
  seen=""
  lost=""
  while [ "$n" -lt 200 ]; do
    write || fail "slot: the source refused a transaction: $(tail -n 1 "$logs/write.err" | cut -c1-200)"
    n=$((n + 1))
    if [ -z "$seen" ] && warned 8000000; then seen=$n; fi
    q "CHECKPOINT"
    if [ "$(q "SELECT wal_status FROM pg_replication_slots WHERE slot_name = 'row_lab_slot'")" = lost ]; then
      lost=$n
      break
    fi
  done
  [ -n "$lost" ] || fail "slot: the slot was not invalidated after $n transactions"
  [ -n "$seen" ] || fail "slot: \`cdc status --max-lag-bytes\` did not say that the sink was behind before the slot was invalidated"
  [ "$seen" -lt "$lost" ] || fail "slot: \`cdc status\` warned at transaction $seen, the slot was invalidated at $lost"
  rc=0
  "$bin/cdc" status >"$logs/status" 2>"$logs/status.err" || rc=$?
  [ "$rc" = 1 ] || fail "slot: \`cdc status\` ended with code $rc for an invalidated slot"
  grep -q "was invalidated" "$logs/status" || fail "slot: \`cdc status\` does not say that the slot was invalidated"
  rc=0
  "$bin/cdc" --once >"$logs/slot.refused" 2>&1 || rc=$?
  [ "$rc" != 0 ] || fail "slot: the pipeline ran on an invalidated slot"
  grep -q invalidated "$logs/slot.refused" || fail "slot: the pipeline does not say that the slot was invalidated: $(tail -n 1 "$logs/slot.refused" | cut -c1-300)"
  pass "slot: nobody read the slot; \`cdc status --max-lag-bytes 8000000\` warned after $seen transactions, the server invalidated the slot (max_slot_wal_keep_size=32MB) after $lost, and the pipeline refuses to run (exit code $rc)"
fi

if wants wal; then
  begin wal
  pg_disk "$C" "$SOURCE_PORT" row_lab 400 0 -c wal_level=logical -c max_wal_size=48MB
  pg_plain "$S" "$SINK_PORT" row_sink
  ready
  consumer_start
  write || fail "wal: the source refused a transaction"
  reached wal 120
  consumer_stop
  fill "$C" /disk 100
  n=0
  seen=""
  refused=""
  while [ "$n" -lt 400 ]; do
    if ! write; then
      refused=$(grep -v '^$' "$logs/write.err" | head -n 1 | cut -c1-160)
      break
    fi
    n=$((n + 1))
    if [ -z "$seen" ] && warned 16000000; then seen=$n; fi
  done
  [ -n "$refused" ] || fail "wal: the disk of the source did not fill ($(free_mb "$C" /disk) MB free after $n transactions)"
  [ -n "$seen" ] || fail "wal: \`cdc status --max-lag-bytes\` did not say that the sink was behind before the disk was full"
  sleep 5
  if is_down "$C"; then state="the server ended"; else state="the server did not end"; fi
  left=$(free_mb "$C" /disk)
  rc=0
  "$bin/cdc" status >"$logs/status" 2>"$logs/status.err" || rc=$?
  status_code=$rc
  # A pipeline that is started now cannot help, and must not end for good.
  consumer_start
  sleep 20
  alive || fail "wal: the pipeline ended while the source had no space: $(last)"
  tried=$(restarts)
  make_space "$C" /disk
  started=""
  if is_down "$C"; then
    again "$C"
    started=" and the server was started again"
  fi
  pg_wait "$C" row_lab || fail "wal: the source did not come back after space was made"
  kept=$(kept_mb)
  reached wal 600
  # The slot moves when the pipeline has reported its position and the server has written
  # down which transactions run (it does so at a checkpoint).
  for _ in $(seq 1 60); do
    alive || fail "wal: the pipeline ended: $(last)"
    q "CHECKPOINT"
    after=$(kept_mb)
    [ "$after" -lt 8 ] && break
    sleep 2
  done
  [ "$after" -lt 8 ] || fail "wal: the source still keeps $after MB of WAL for the slot after the pipeline stored everything ($kept MB before)"
  compared
  pass "wal: nobody read the slot; \`cdc status --max-lag-bytes 16000000\` warned after $seen transactions; after $n the source's disk was full ($left MB free): $refused; $state (\`cdc status\` then: exit code $status_code); a pipeline started then tried $tried times and did not end; after space was made$started it stored everything, and the WAL the source keeps for the slot went from $kept MB to $after MB"
  pass "$(grep '^state ' "$logs/state")"
fi

# sink_full PART DISK_MB WAL_MB MOUNT LEAVE_MB [server settings...]: a PostgreSQL sink of
# which the filesystem MOUNT gets full.
sink_full() {
  begin "$1"
  f_disk=$2
  f_wal=$3
  f_mount=$4
  f_leave=$5
  shift 5
  pg_plain "$C" "$SOURCE_PORT" row_lab -c wal_level=logical -c wal_sender_timeout=10s
  pg_disk "$S" "$SINK_PORT" row_sink "$f_disk" "$f_wal" -c max_wal_size=48MB "$@"
  ready
  consumer_start
  write || fail "$part: the source refused a transaction"
  reached "$part" 120
  fill "$S" "$f_mount" "$f_leave"
  until_full "$part" "$S" "$f_mount"
  sleep 15
  alive || fail "$part: the pipeline ended when the disk of its sink was full: $(last)"
  if is_down "$S"; then state="the sink's server ended"; else state="the sink's server did not end"; fi
  left=$(free_mb "$S" "$f_mount")
  write || fail "$part: the source refused a transaction"
  write || fail "$part: the source refused a transaction"
  sleep 10
  alive || fail "$part: the pipeline ended when the disk of its sink was full: $(last)"
  tried=$(restarts)
  said=$(reasons)
  make_space "$S" "$f_mount"
  started=""
  if is_down "$S"; then
    again "$S"
    started=" and the server was started again"
  fi
  pg_wait "$S" row_sink || fail "$part: the sink did not come back after space was made"
  reached "$part" 600
  kept=$(behind)
  compared
  pass "$part: after $n transactions the sink's $f_mount was full ($left MB free); $state; the pipeline started again $tried times and did not end: $said; the source kept up to ${kept:-0} MB of WAL for it; after space was made$started it stored everything"
  pass "$(grep '^state ' "$logs/state")"
}
if wants sink; then sink_full sink 400 0 /disk 60; fi
if wants sinkdata; then
  sink_full sinkdata 400 200 /disk 40
  grep -q "No space left on device" "$logs/sinkdata.main" ||
    fail "sinkdata: the pipeline's log does not show that the sink's server reported a full disk (53100)"
  [ "$state" = "the sink's server did not end" ] || fail "sinkdata: $state"
  pass "sinkdata: the sink's server reported the full disk to the pipeline (SQLSTATE 53100) and went on"
fi
if wants sinkwal; then
  # wal_keep_size: the server keeps its WAL, so that this filesystem is the one that fills.
  # The data has room: the verifier's work database is in this server too.
  sink_full sinkwal 1000 200 /wal 48 -c wal_keep_size=2GB
  [ "$state" = "the sink's server ended" ] || fail "sinkwal: the filesystem of the WAL was full and $state"
  [ -n "$started" ] || fail "sinkwal: the sink's server came back without being started"
  pass "sinkwal: the sink's server ended when it could not write its WAL; the pipeline tried again until the server was started"
fi

if wants broker; then
  begin broker
  pg_plain "$C" "$SOURCE_PORT" row_lab -c wal_level=logical -c wal_sender_timeout=10s
  pg_plain "$S" "$SINK_PORT" row_sink
  broker_disk 300
  broker_wait || fail "broker: the broker did not start"
  export CDC_SINK_URL=kafka://$KAFKA_BROKERS/disk
  export VERIFIER_KAFKA_URL=$CDC_SINK_URL
  ready
  consumer_start
  write || fail "broker: the source refused a transaction"
  reached broker 120
  fill "$K" /disk 30
  until_full broker "$K" /disk
  sleep 15
  alive || fail "broker: the pipeline ended when the broker's disk was full: $(last)"
  if is_down "$K"; then state="the broker ended"; else state="the broker did not end"; fi
  left=$(free_mb "$K" /disk)
  write || fail "broker: the source refused a transaction"
  sleep 10
  alive || fail "broker: the pipeline ended when the broker's disk was full: $(last)"
  tried=$(restarts)
  said=$(reasons)
  make_space "$K" /disk
  started=""
  if is_down "$K"; then
    again "$K"
    started=" and the broker was started again"
  fi
  broker_wait || fail "broker: the broker did not come back after space was made"
  reached broker 600
  kept=$(behind)
  compared
  pass "broker: after $n transactions the broker's disk was full ($left MB free); $state; the pipeline started again $tried times and did not end: $said; the source kept up to ${kept:-0} MB of WAL for it; after space was made$started it stored everything"
  pass "$(grep '^kafka ' "$logs/kafka")"
  pass "$(grep '^state ' "$logs/state")"
fi
echo "ALL PASS: $ONLY"
