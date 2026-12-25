#!/bin/sh
# Measures the initial snapshot with release binaries (notes/v0.7-spec.md, completion
# conditions 8 and 14): how long the rows of one large table take with 1, 2, 4 and 8 readers
# and with chunks of several sizes, how long the server takes for the COPY alone, how much
# WAL the source keeps for the slot while the snapshot is taken under a writer, and the
# memory of the pipeline, also while the sink does not answer.
# Uses its own throw-away containers on ports 55453 (source) and 55454 (sink); the lab is not
# touched.
#   ROWS=2000000        rows of the table
#   WORKERS="1 2 4 8"   readers of the runs of the part `workers`
#   CHUNKS="64 512 4096"  chunk sizes (blocks) of the parts `read` and `chunks` (4 readers)
#   BLOCKS=512          chunk size of the other parts
#   FREEZE_SECS=20      how long the sink is paused in the part `frozen`
#   RSS_LIMIT_MB=300    the bound of the part `frozen`
#   ONLY="copy workers" run only these parts (copy read workers chunks wal frozen)
# `read` reads without a sink (crates/source-postgres/examples/snapshot_read.rs): what the
# readers do when nothing stores the rows.
# The time of a snapshot is read from the pipeline's log: from `snapshot taken` (the readers
# have the snapshot and the locks) to `snapshot done` (the last row is stored).
set -eu
C=pg-row-cdc-snapbench
ROWS=${ROWS:-2000000}
WORKERS=${WORKERS:-"1 2 4 8"}
CHUNKS=${CHUNKS:-"64 512 4096"}
BLOCKS=${BLOCKS:-512}
FREEZE_SECS=${FREEZE_SECS:-20}
RSS_LIMIT_MB=${RSS_LIMIT_MB:-300}
ONLY=${ONLY:-"copy read workers chunks wal frozen"}
SOURCE_PORT=55453
SINK_PORT=55454
bin=./target/release
PAIR_SETUP="setup --no-slot"
. scripts/pair.sh
logs=$(mktemp -d)
cp=""
writer=""

out() { printf 'RESULT\t%s\t%s\n' "$1" "$2"; }
die() {
  echo "FAIL  $*"
  [ ! -f "$logs/cdc" ] || grep -v DEBUG "$logs/cdc" | tail -n 8 | cut -c1-400
  exit 1
}
cleanup() {
  [ -z "$cp" ] || kill -9 "$cp" 2>/dev/null || :
  [ -z "$writer" ] || kill -9 "$writer" 2>/dev/null || :
  docker unpause "$S" >/dev/null 2>&1 || :
  pair_stop
  rm -rf "$logs"
}
trap cleanup EXIT
wants() { case " $ONLY " in *" $1 "*) return 0 ;; esac; return 1; }

# A fresh pair, and the table: a key, two numbers, a text of about 60 characters, a time.
fill() {
  pair_start >/dev/null 2>&1 || die "databases did not start"
  q "CREATE TABLE public.snap_big(id bigint PRIMARY KEY, a int NOT NULL, b float8, c text, d timestamptz);
     INSERT INTO public.snap_big
       SELECT g, g % 1000, g / 7.0, repeat(md5(g::text), 2), '2026-01-01'::timestamptz + g * interval '1 second'
       FROM generate_series(1, $ROWS) g;
     ALTER PUBLICATION row_lab_pub ADD TABLE public.snap_big;
     GRANT SELECT ON public.snap_big TO cdc_replicator, cdc_verifier"
  q "VACUUM ANALYZE public.snap_big"
}
# Seconds between the first lines of the log that contain $1 and $2.
between() {
  awk -v a="$1" -v b="$2" '
    function secs(t,  p) { split(t, p, ":"); return p[1] * 3600 + p[2] * 60 + p[3] }
    !s && index($0, a) { s = secs($2); have = 1 }
    have && !e && index($0, b) { e = secs($2); print (e < s ? e + 86400 - s : e - s); exit }' "$logs/cdc"
}
# snapshot WORKERS BLOCKS NAME [seconds the sink is paused]: a first start to the end of
# the snapshot.
snapshot() {
  CDC_SNAPSHOT_WORKERS=$1 CDC_SNAPSHOT_CHUNK_BLOCKS=$2 "$bin/cdc" >"$logs/cdc" 2>&1 &
  shift 2
  cp=$!
  max=0
  paused=""
  i=0
  until grep -q "snapshot done" "$logs/cdc"; do
    kill -0 "$cp" 2>/dev/null || die "$1: the pipeline ended"
    rss=$(ps -o rss= -p "$cp" 2>/dev/null | tr -d ' ' || :)
    [ -n "$rss" ] && [ "$rss" -gt "$max" ] && max=$rss
    if [ -n "${2:-}" ] && [ -z "$paused" ] && [ "$(qs "SELECT count(*) > $ROWS / 4 FROM row_events")" = t ]; then
      docker pause "$S" >/dev/null
      paused=$i
    fi
    if [ -n "$paused" ] && [ "$paused" != done ] && [ $((i - paused)) -ge $(($2 * 5)) ]; then
      docker unpause "$S" >/dev/null
      paused=done
    fi
    i=$((i + 1))
    [ $i -lt 9000 ] || die "$1: timed out"
    sleep 0.2
  done
  [ "$(grep -c restarting "$logs/cdc" || :)" = 0 ] || die "$1: the pipeline restarted"
  reads=$(qs "SELECT count(*) FROM row_events e WHERE e.event->>'op' = 'READ' AND e.relation_oid = (SELECT relation_oid FROM row_schemas WHERE table_name = 'snap_big' LIMIT 1)")
  [ "$reads" = "$ROWS" ] || die "$1: $reads of $ROWS rows were read"
  secs=$(between "snapshot taken" "snapshot done")
  out "$1: seconds" "$secs"
  out "$1: rows/s" "$(echo "$ROWS $secs" | awk '{ printf "%d", $1 / $2 }')"
  out "$1: peak RSS MB" "$((max / 1024))"
  peak=$max
}
stop() {
  kill -TERM "$cp" 2>/dev/null || :
  wait "$cp" 2>/dev/null || :
  cp=""
}

out "rows" "$ROWS"
if wants copy; then
  fill
  out "table: blocks" "$(q "SELECT pg_relation_size('public.snap_big') / 8192")"
  for _ in 1 2; do
    ms=$(docker exec -i "$C" psql -XAtq -U postgres -d row_lab -c '\timing on' -c "COPY public.snap_big TO '/dev/null'" | sed -n 's/^Time: \([0-9.]*\) ms.*/\1/p')
    out "COPY of the table to /dev/null in the server: seconds" "$(echo "$ms" | awk '{ printf "%.2f", $1 / 1000 }')"
  done
fi
if wants read; then
  fill
  for b in $CHUNKS; do
    for w in $WORKERS; do
      got=$("$bin/examples/snapshot_read" "$CDC_SOURCE_URL" "$w" "$b") || die "read: $w readers, $b blocks"
      [ "${got% *}" = "$ROWS" ] || die "read: ${got% *} of $ROWS rows with $w readers and chunks of $b blocks"
      out "read without a sink, $w reader(s), chunks of $b blocks: seconds" "${got#* }"
    done
  done
fi
if wants workers; then
  for w in $WORKERS; do
    fill
    snapshot "$w" "$BLOCKS" "$w reader(s), chunks of $BLOCKS blocks"
    stop
  done
fi
if wants chunks; then
  for b in $CHUNKS; do
    fill
    snapshot 4 "$b" "4 readers, chunks of $b blocks"
    stop
  done
fi
if wants wal; then
  fill
  # A writer: one row every 5 ms, each in its own transaction.
  docker exec -i "$C" psql -XAtq -U postgres -d row_lab -c \
    "DO \$\$ BEGIN LOOP INSERT INTO orders(customer, total_cents) VALUES ('w', 1); COMMIT; PERFORM pg_sleep(0.005); END LOOP; END \$\$" >/dev/null 2>&1 &
  writer=$!
  sleep 1
  snapshot 4 "$BLOCKS" "4 readers with a writer (one row each 5 ms)"
  out "4 readers with a writer: WAL the slot kept at the end of the snapshot, bytes" \
    "$(q "SELECT pg_current_wal_lsn() - restart_lsn FROM pg_replication_slots WHERE slot_name = 'row_lab_slot'")"
  docker exec -i "$C" psql -XAtq -U postgres -d row_lab -c \
    "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE query LIKE 'DO %' AND pid <> pg_backend_pid()" >/dev/null
  wait "$writer" 2>/dev/null || :
  writer=""
  stop
fi
if wants frozen; then
  fill
  snapshot 4 "$BLOCKS" "4 readers, the sink paused for $FREEZE_SECS s" "$FREEZE_SECS"
  stop
  [ "$peak" -lt $((RSS_LIMIT_MB * 1024)) ] || die "frozen: peak RSS $((peak / 1024)) MB, the bound is $RSS_LIMIT_MB MB"
  echo "PASS  frozen: $ROWS rows with the sink paused for $FREEZE_SECS s: peak RSS $((peak / 1024)) MB, below $RSS_LIMIT_MB MB; no restart"
fi
echo DONE
