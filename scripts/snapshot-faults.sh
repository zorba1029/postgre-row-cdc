#!/bin/sh
# Faults while the initial snapshot is taken (notes/v0.7-spec.md 3.10, completion conditions
# 4 and 10 for the PostgreSQL sink). Two tables of many chunks are read one after the other
# while a writer changes them; the fault comes when the first is done and the second is
# being read. Afterwards the first must not have been read again, the second must have been
# read under another snapshot, and the comparisons of the verifier must find nothing.
#   reader  a reading connection is ended by the server
#   source  the source is restarted
#   down    the sink cannot be reached for a while
#   two     a second pipeline is started; the first must end as superseded
#   net     the connections to source and sink are slow, then reset
#   long    a transaction is open when the pipeline starts: creating the slot waits, is
#           given up and tried again until the transaction ends; the same for the
#           temporary slot of the snapshot when the slot of the pipeline is there already
# The pipeline reaches source and sink through a Toxiproxy container, and the sink through
# a limit of RATE kB/s, so that the snapshot takes long enough on any machine. Each part
# has its own throw-away containers on ports 55511 (source), 55512 (sink), 55513 and 55514
# (the two proxies), 55515 (Toxiproxy's API); the lab is not touched. A failed run leaves its
# logs in target/snapshot-faults-logs.
#   ONLY="reader two"   run only these parts
#   BIG=20000           rows of each of the two tables
#   RATE=400            kB/s the pipeline may send to the sink while the snapshot is taken
#   LONG=60             seconds the transaction of `long` is open
#   KEEP_LOGS=1         keep the logs of a run that passed, too
set -eu
C=pg-row-cdc-snapshot-faults
SOURCE_PORT=55511
SINK_PORT=55512
PROXY_SOURCE_PORT=55513
PROXY_SINK_PORT=55514
API_PORT=55515
ONLY=${ONLY:-"reader source down two net long"}
BIG=${BIG:-20000}
RATE=${RATE:-400}
LONG=${LONG:-60}
bin=./target/debug
PAIR_SETUP="setup --no-slot"
. scripts/pair.sh
logs=$(mktemp -d)
pids=""
export RUST_LOG=${RUST_LOG:-info,cdc_engine=debug}

pass() { echo "PASS  $*"; }
fail() {
  echo "FAIL  $*"
  docker logs "$C" >"$logs/source.server" 2>&1 || :
  docker logs "$S" >"$logs/sink.server" 2>&1 || :
  rm -rf target/snapshot-faults-logs
  cp -R "$logs" target/snapshot-faults-logs 2>/dev/null && echo "logs kept in target/snapshot-faults-logs"
  for f in "$logs"/*; do
    [ -f "$f" ] || continue
    case $f in *.server) continue ;; esac
    echo "--- $f"
    grep -v "DEBUG\|sink: stored" "$f" | tail -n 8 | cut -c1-400
  done
  exit 1
}
cleanup() {
  for p in $pids; do kill -9 "$p" 2>/dev/null || :; done
  proxy_stop
  pair_stop
  if [ -n "${KEEP_LOGS:-}" ]; then rm -rf target/snapshot-faults-logs && cp -R "$logs" target/snapshot-faults-logs; fi
  rm -rf "$logs"
}
trap cleanup EXIT
wants() { case " $ONLY " in *" $1 "*) return 0 ;; esac; return 1; }

# pipeline NAME [settings]: through the proxies; its log is $logs/NAME.
pipeline() {
  cname=$1
  shift
  env CDC_SOURCE_URL="$PROXY_SOURCE_URL" CDC_SINK_URL="$PROXY_SINK_URL" CDC_SNAPSHOT_CHUNK_BLOCKS=16 "$@" \
    "$bin/cdc" >"$logs/$cname" 2>&1 &
  cp=$!
  pids="$pids $cp"
}
alive() { kill -0 "$cp" 2>/dev/null; }
restarts() { grep -c restarting "$logs/$cname" || :; }
# noticed PART N SECONDS: the pipeline restarts within that time.
noticed() {
  for _ in $(seq 1 "$3"); do
    [ "$(restarts)" -gt "$2" ] && return 0
    alive || fail "$1: the pipeline ended: $(tail -n 1 "$logs/$cname" | cut -c1-300)"
    sleep 1
  done
  return 1
}
caught_up() { # part seconds
  target=$(q "SELECT pg_current_wal_lsn()")
  for _ in $(seq 1 "$2"); do
    [ "$(qs "SELECT end_lsn >= '$target'::pg_lsn FROM row_checkpoint")" = t ] && return 0
    alive || fail "$1: the pipeline ended: $(tail -n 1 "$logs/$cname" | cut -c1-300)"
    sleep 1
  done
  fail "$1: the pipeline did not catch up in $2 s ($(restarts) restarts)"
}
check() { # name command...
  out=$1
  shift
  "$bin/verifier" "$@" >"$logs/$out.out" 2>&1
}
line() { grep "^$2 " "$logs/$1.out"; }
# of TABLE OP: the events of one table with that operation.
of() { qs "SELECT count(*) FROM row_events e JOIN row_snapshots s USING (relation_oid) WHERE s.table_name = '$1' AND e.event->>'op' = '$2'"; }
state_of() { qs "SELECT state FROM row_snapshots WHERE table_name = '$1'"; }

# The writer: changes both tables until told to stop. Its statements fail while the source
# is away.
writer() {
  while [ ! -e "$logs/stop" ]; do
    q "UPDATE snap_a SET v = v + 1 WHERE id = 1 + (random() * ($BIG - 1))::int;
       UPDATE snap_b SET v = v + 1 WHERE id = 1 + (random() * ($BIG - 1))::int;
       DELETE FROM snap_a WHERE id = 1 + (random() * ($BIG - 1))::int;
       DELETE FROM snap_b WHERE id = 1 + (random() * ($BIG - 1))::int;
       INSERT INTO snap_a(id, pad) VALUES ($BIG + nextval('snap_ids'), 'new');
       INSERT INTO snap_b(id, pad) VALUES ($BIG + nextval('snap_ids'), 'new');
       INSERT INTO orders(customer, total_cents) VALUES ('writer', 1)" >/dev/null 2>&1 || :
    sleep 0.2
  done
}

# begin PART [RATE]: fresh servers and proxies, the tables, the writer.
begin() {
  rm -f "$logs/stop"
  pair_start -c wal_sender_timeout=10s >"$logs/pair" 2>&1 || fail "$1: databases did not start"
  proxy_start || fail "$1: the proxies did not start"
  q "CREATE SEQUENCE public.snap_ids;
     CREATE TABLE public.snap_a(id int PRIMARY KEY, v int NOT NULL DEFAULT 0, pad text);
     CREATE TABLE public.snap_b(id int PRIMARY KEY, v int NOT NULL DEFAULT 0, pad text);
     INSERT INTO public.snap_a SELECT g, 0, repeat(md5(g::text), 3) FROM generate_series(1, $BIG) g;
     INSERT INTO public.snap_b SELECT g, 0, repeat(md5(g::text), 3) FROM generate_series(1, $BIG) g;
     ALTER PUBLICATION row_lab_pub ADD TABLE public.snap_a, public.snap_b;
     GRANT SELECT ON public.snap_a, public.snap_b TO cdc_replicator, cdc_verifier;
     INSERT INTO orders(customer, total_cents) SELECT 'c' || g, g FROM generate_series(1, 200) g;
     INSERT INTO accounts SELECT 'a' || g, NULL, g FROM generate_series(1, 100) g"
  toxic sink slow bandwidth upstream "{\"rate\":${2:-$RATE}}"
  writer &
  wp=$!
  pids="$pids $wp"
}

# midway PART: one of the two tables is done and the other is being read. Sets `first` and
# `second`, and what was read of the first.
midway() {
  for _ in $(seq 1 240); do
    a=$(state_of snap_a)
    b=$(state_of snap_b)
    case "$a $b" in
    "done copying") first=snap_a second=snap_b ;;
    "copying done") first=snap_b second=snap_a ;;
    "done done") fail "$1: the snapshot was finished before the fault; BIG or RATE do not fit this machine" ;;
    *) first="" ;;
    esac
    if [ -n "$first" ] && [ "$(of "$second" READ)" -ge 2000 ]; then
      reads=$(of "$first" READ)
      return 0
    fi
    alive || fail "$1: the pipeline ended: $(tail -n 1 "$logs/$cname" | cut -c1-300)"
    sleep 0.5
  done
  fail "$1: the second table was not reached in 120 s (snap_a: $(state_of snap_a), snap_b: $(state_of snap_b))"
}

# finish PART AGAIN: the pipeline reaches the stream; then the checks. AGAIN: the least
# number of times the second table must have been begun.
finish() {
  for _ in $(seq 1 300); do
    [ "$(qs "SELECT count(*) FILTER (WHERE state <> 'done') FROM row_snapshots")" = 0 ] && break
    alive || fail "$1: the pipeline ended: $(tail -n 1 "$logs/$cname" | cut -c1-300)"
    sleep 1
  done
  [ "$(qs "SELECT count(*) || ' ' || count(*) FILTER (WHERE state = 'done') FROM row_snapshots")" = "6 6" ] ||
    fail "$1: the snapshot was not finished: $(qs "SELECT string_agg(table_name || ' ' || state, ', ') FROM row_snapshots")"
  heal sink slow
  touch "$logs/stop"
  wait "$wp" 2>/dev/null || :
  caught_up "$1" 180
  for _ in $(seq 1 15); do
    slots=$(q "SELECT string_agg(slot_name, ',' ORDER BY slot_name) FROM pg_replication_slots")
    [ "$slots" = row_lab_slot ] && break
    sleep 1
  done
  [ "$slots" = row_lab_slot ] || fail "$1: the slots of the source are: $slots"
  if [ -n "${first:-}" ]; then
    [ "$(of "$first" SNAPSHOT_BEGIN) $(of "$first" READ)" = "1 $reads" ] ||
      fail "$1: $first was done before the fault with $reads rows read; now it has $(of "$first" SNAPSHOT_BEGIN) SNAPSHOT_BEGIN and $(of "$first" READ) READ"
    begun=$(of "$second" SNAPSHOT_BEGIN)
    [ "$begun" -ge "$2" ] || fail "$1: $second was begun $begun times, expected $2 or more"
    rows=$(q "SELECT count(*) FROM public.$second")
    again="$first was not read again ($reads rows); $second was begun $begun times and has $(of "$second" READ) READ events for $rows rows"
  fi
  check "$1.state" state || fail "$1: the state differs"
  check "$1.snapshot" snapshot || fail "$1: the snapshot is not in order"
  check "$1.schemas" schemas || fail "$1: the record of the schemas is not right"
  left=$(q "SELECT count(*) FROM pg_stat_activity WHERE application_name LIKE 'pg-row-cdc-snapshot%'")
  [ "$left" = 0 ] || fail "$1: $left reading sessions are left on the source"
  kill -TERM "$cp"
  wait "$cp" || fail "$1: the pipeline did not stop cleanly"
}

creader() {
  begin reader
  pipeline reader
  midway reader
  n=$(restarts)
  ended=$(q "SELECT count(*) FILTER (WHERE pg_terminate_backend(pid)) FROM (SELECT pid FROM pg_stat_activity
    WHERE application_name = 'pg-row-cdc-snapshot' ORDER BY backend_start DESC LIMIT 1) one")
  [ "$ended" = 1 ] || fail "reader: $ended reading sessions were ended instead of one"
  noticed reader "$n" 60 || fail "reader: the end of a reading connection was not noticed"
  finish reader 2
  pass "reader: a reading connection ended by the server: $(restarts) restarts; $again; $(line reader.state state)"
  pass "reader: $(line reader.snapshot snapshot)"
}

csource() {
  begin source
  pipeline source
  midway source
  n=$(restarts)
  docker restart -t 5 "$C" >/dev/null
  pg_wait "$C" row_lab || fail "source: the source did not come back"
  noticed source "$n" 60 || fail "source: the restart was not noticed"
  finish source 2
  pass "source: the source restarted: $(restarts) restarts; $again; $(line source.state state)"
  pass "source: $(line source.snapshot snapshot)"
}

cdown() {
  begin down
  pipeline down
  midway down
  n=$(restarts)
  api POST /proxies/sink '{"enabled":false}'
  sleep 20
  alive || fail "down: the pipeline ended while the sink was away"
  [ "$(restarts)" -gt "$n" ] || fail "down: the pipeline did not notice that the sink was away"
  api POST /proxies/sink '{"enabled":true}'
  finish down 2
  pass "down: sink unreachable for 20 s: $(restarts) restarts; $again; $(line down.state state)"
  pass "down: $(line down.snapshot snapshot)"
}

ctwo() {
  begin two
  pipeline two.first
  one=$cp
  midway two
  pipeline two.second
  rc=0
  for _ in $(seq 1 90); do
    kill -0 "$one" 2>/dev/null || break
    sleep 1
  done
  if kill -0 "$one" 2>/dev/null; then fail "two: the first pipeline went on beside the second"; fi
  wait "$one" || rc=$?
  grep -q superseded "$logs/two.first" || fail "two: the first pipeline ended without saying that it was superseded (exit code $rc)"
  [ "$rc" = 1 ] || fail "two: the first pipeline ended with exit code $rc"
  finish two 2
  pass "two: a second pipeline during the snapshot: the first ended as superseded (exit code 1); $again; $(line two.state state)"
  pass "two: $(line two.snapshot snapshot)"
}

cnet() {
  # Half the rate: the second table must still be read when the second connection is reset.
  begin net $((RATE / 2))
  pipeline net
  midway net
  times=1
  for side in source sink; do
    toxic "$side" late-up latency upstream '{"latency":300,"jitter":100}'
    toxic "$side" late-down latency downstream '{"latency":300,"jitter":100}'
    sleep 4
    heal "$side" late-up
    heal "$side" late-down
    alive || fail "net: the pipeline ended while the $side was slow"
    [ "$(state_of "$second")" = copying ] || fail "net: $second was read before the connection to the $side was reset; RATE does not fit this machine"
    n=$(restarts)
    toxic "$side" reset reset_peer downstream '{"timeout":0}'
    noticed net "$n" 60 || fail "net: a reset connection to the $side was not noticed"
    heal "$side" reset
    # The table is begun again before the next fault.
    times=$((times + 1))
    for _ in $(seq 1 120); do
      [ "$(of "$second" SNAPSHOT_BEGIN)" -ge "$times" ] && break
      alive || fail "net: the pipeline ended: $(tail -n 1 "$logs/net" | cut -c1-300)"
      sleep 0.5
    done
  done
  finish net 3
  pass "net: source and sink 300 ms late, then reset: $(restarts) restarts; $again; $(line net.state state)"
  pass "net: $(line net.snapshot snapshot)"
}

# long_once NAME WHAT MESSAGE: a transaction that has written is open when the pipeline
# starts, so that a slot cannot be created before it ends.
long_once() {
  begin "$1"
  first=""
  if [ "$2" = snapshot ]; then
    # The slot of the pipeline is there already: it is the temporary slot that waits.
    rc=0
    CDC_SNAPSHOT_CHUNK_BLOCKS=16 "$bin/cdc" --crash-at after-slot >"$logs/$1.slot" 2>&1 || rc=$?
    [ "$rc" = 86 ] || fail "$1: the pipeline did not end after it created the slot (exit code $rc)"
  fi
  echo "BEGIN; INSERT INTO orders(customer, total_cents) VALUES ('open-at-start', 1); SELECT pg_sleep($LONG); COMMIT;" |
    docker exec -i "$C" psql -Xq -U postgres -d row_lab >/dev/null 2>&1 &
  pids="$pids $!"
  sleep 2
  pipeline "$1" CDC_SNAPSHOT_START_SECS=5
  most=0
  for _ in $(seq 1 "$LONG"); do
    alive || fail "$1: the pipeline ended while a transaction was open: $(tail -n 1 "$logs/$1" | cut -c1-300)"
    n=$(q "SELECT count(*) FROM pg_replication_slots")
    [ "$n" -le "$most" ] || most=$n
    sleep 1
  done
  tries=$(grep -c "$3 took longer than 5 s" "$logs/$1" || :)
  [ "$tries" -ge 2 ] || fail "$1: $3 was given up $tries times while a transaction was open for $LONG s, expected 2 or more"
  # A creation that was given up must not go on in the server: at most the slot of the
  # pipeline and the one being created.
  [ "$most" -le 2 ] || fail "$1: $most slots at a time while the pipeline waited"
  finish "$1" 0
  [ "$(qs "SELECT count(*) FROM row_events WHERE event->'after'->>'customer' = 'open-at-start'")" = 1 ] ||
    fail "$1: the row of the transaction that was open is not in the sink once"
  pass "$1: a transaction open for $LONG s: $3 was given up $tries times and tried again, $most slots at most meanwhile; $(line "$1.state" state)"
  pass "$1: $(line "$1.snapshot" snapshot)"
}

clong() {
  long_once long slot "creating the replication slot"
  long_once long.snapshot snapshot "starting the snapshot"
}

for c in reader source down two net long; do
  if wants $c; then c$c; fi
done
echo "ALL PASS: $ONLY"
