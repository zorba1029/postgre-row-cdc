#!/bin/sh
# What happens to the pipeline when its source fails over to a standby, and when a second
# pipeline is to take over from the first (notes/v0.8-spec.md 3.7; the report is
# notes/failover-report.md). Nothing of the pipeline is changed: the prebuilt binaries are
# used as they are, and what the experiment does by hand is called a manual step.
#
#   PG_VERSION=17 sh experiments/failover/run.sh [parts]
#
# Parts about the source failing over (a primary A, its physical standby B, a sink):
#   slot     how the pipeline's slot becomes a failover slot without changing cdc, when the
#            standby's copy of it can be used, and a promotion before that          (17+)
#   clean    the primary is stopped with the pipeline caught up; standby promoted     (17+)
#   crash    the primary is killed under load, with synchronized_standby_slots        (17+)
#   async    the same without synchronized_standby_slots, ASYNC_ROUNDS times          (17+)
#   diverge  without synchronized_standby_slots the pipeline stores a transaction the
#            standby never received; what the start check does then, what going on
#            and what a new snapshot make of it                                       (17+)
#   held     the same attempt with synchronized_standby_slots                         (17+)
#   resnap   no slot on the promoted server: what cdc refuses, the manual steps to a
#            new snapshot of every table, rows deleted in between, and a new sink     (15+)
#   spare    a logical slot made on the standby beforehand (16+; 15 refuses it)       (15+)
# Parts about a second pipeline for the same source and sink (one server, no standby):
#   two      a second pipeline is started while the first runs
#   takeover the first is killed (kill -9) and a second started at once, TAKEOVER_RUNS times
#   cut      the first loses its network to the source (Toxiproxy) and a second is started
#            at once, with wal_sender_timeout of CUT_TIMEOUTS seconds, CUT_RUNS times each
# Without arguments: every part the version has.
#
# Uses the binaries of BIN (default target/failover-bin) and throw-away containers named
# pg-row-cdc-failover-* on the ports 55541-55545 of 127.0.0.1; they are removed at the end.
# Logs: target/failover-logs/pg<version>/. Needs docker, curl, python3.
#   ASYNC_ROUNDS=3  TAKEOVER_RUNS=5  CUT_RUNS=3  CUT_TIMEOUTS="60 10"
#   LOAD_SEED=1 LOAD_SESSIONS=4 LOAD_TRANSACTIONS=150 LOAD_BIG_ROWS=3000   the workload
set -u
here=$(cd "$(dirname "$0")" && pwd)
cd "$here/../.." || exit 1
bin=${BIN:-./target/failover-bin}
logs=target/failover-logs/pg${PG_VERSION:-17}
mkdir -p "$logs"
. "$here/lib.sh"
py="python3 $here/tools.py"
if at_least 17; then
  parts=${*:-slot clean crash async diverge held resnap spare two takeover cut}
else
  parts=${*:-resnap spare}
fi
failed=0
part=start
pgv=$version
extra=""

finish() {
  for p in $pids $extra; do kill -9 "$p" 2>/dev/null; done
  lab_stop
}
trap finish EXIT
trap 'exit 1' INT TERM

r() { echo "RESULT pg=$pgv part=$part $*"; }
pass() { echo "PASS  $part: $*"; }
fail() {
  echo "FAIL  $part: $*"
  failed=1
}
# timed SECONDS COMMAND...: the command, killed when it takes longer.
timed() {
  limit=$1
  shift
  "$@" &
  tp=$!
  (sleep "$limit" && kill -9 "$tp" 2>/dev/null) >/dev/null 2>&1 &
  wp=$!
  wait "$tp"
  trc=$?
  kill "$wp" 2>/dev/null
  wait "$wp" 2>/dev/null
  return $trc
}
# What a log of cdc said last that matters: its error, or that it began to stream.
last_word() {
  grep -v DEBUG "$1" | grep "ERROR\|consumer ready\|a snapshot is asked for" | tail -n 1 | cut -c25- | cut -c1-420
}
# start_check STEP: `cdc --once` (it ends when it has caught up, or with its refusal).
start_check() {
  timed 180 "$bin/cdc" --once >"$logs/$part.$1.cdc" 2>&1
  code=$?
  r "step=$1 command=\"cdc --once\" exit=$code said=\"$(last_word "$logs/$part.$1.cdc")\""
}
# status STEP: `cdc status`, the lines about the source, the slot and the sink.
status() {
  "$bin/cdc" status >"$logs/$part.$1.status" 2>&1
  code=$?
  grep "^source \|^slot \|^sink \|^attention \|ERROR" "$logs/$part.$1.status" | cut -c1-420 | while read -r l; do
    r "step=$1 status: $l"
  done
  r "step=$1 command=\"cdc status\" exit=$code"
}
# ask STEP: `cdc snapshot --all`.
ask() {
  "$bin/cdc" snapshot --all >"$logs/$part.$1.ask" 2>&1
  code=$?
  r "step=$1 command=\"cdc snapshot --all\" exit=$code said=\"$(last_word "$logs/$part.$1.ask")\""
}
rel() { # A B: where the position A is, seen from B
  qs "SELECT CASE WHEN '$1'::pg_lsn < '$2'::pg_lsn THEN 'before' WHEN '$1'::pg_lsn = '$2'::pg_lsn THEN 'equal' ELSE 'after' END"
}
# observe: the promoted server and the sink. Sets pos (the sink's position), switch (where
# the new timeline begins) and ahead (whether the sink is beyond it).
observe() {
  pos=$(sink_position)
  switch=$(qb "SELECT pg_read_file('pg_wal/00000002.history')" | grep "^1" | tail -n 1 | awk '{print $2}')
  slot=$(qb "SELECT confirmed_flush_lsn FROM pg_replication_slots WHERE slot_name='$SLOT'")
  r "promoted: $(identity "$B")"
  r "promoted: slot $(slot_line "$B")"
  ahead=$(rel "$pos" "$switch")
  if [ -n "$slot" ]; then
    r "promoted: timeline_2_begins_at=$switch sink_position=$pos slot_is=$(rel "$slot" "$pos")_the_sink_position sink_position_is=${ahead}_the_switch"
  else
    r "promoted: timeline_2_begins_at=$switch sink_position=$pos slot_is=absent sink_position_is=${ahead}_the_switch"
  fi
}
# manual_timeline: MANUAL STEP of an operator, not something cdc does: the sink's record of
# its source is set to the new timeline.
manual_timeline() {
  qs "UPDATE row_checkpoint SET timeline = 2"
  r "manual step: UPDATE row_checkpoint SET timeline = 2 (in the sink, by hand)"
}
marker_rows() { # CONTAINER-or-sink CUSTOMER
  case $1 in
  sink) qs "SELECT count(*) FROM row_events WHERE event->'after'->>'customer' = '$2'" ;;
  *) sql "$1" row_lab "SELECT count(*) FROM orders WHERE customer = '$2'" ;;
  esac
}
# prepared SSS: a primary with a failover slot made by SQL before `cdc setup`, a standby, the
# pipeline running (name p1), one load delivered and the standby's copy of the slot usable.
prepared() {
  lab_start || return 1
  pgv=$(qa "SHOW server_version")
  qa "SELECT pg_create_logical_replication_slot('$SLOT', 'pgoutput', false, false, true)" >/dev/null || return 1
  "$bin/cdc" setup >"$logs/$part.setup" 2>&1 || return 1
  standby_start || return 1
  standby_slots "$1"
  r "synchronized_standby_slots=$(qa "SHOW synchronized_standby_slots")"
  cdc_start "$part.p1"
  load 1 >"$logs/$part.load1" 2>"$logs/$part.load1.err" || return 1
  caught_up "$A" 90 || return 1
  slot_synced 90 || return 1
}
# go_on: after the manual step, the pipeline on the promoted server with a load, then the
# sink against the source. Sets matched.
go_on() {
  cdc_start "$part.p2"
  LOAD_TRANSACTIONS=40 load 9 >"$logs/$part.load9" 2>"$logs/$part.load9.err"
  r "after promotion: $(cat "$logs/$part.load9")"
  caught=yes
  caught_up "$B" 90 || caught=no
  sleep 2
  restarts=$(grep -c restarting "$logs/$part.p2")
  cdc_stop
  matched=no
  line=$(state "$part.state") && matched=yes
  r "after promotion: pipeline caught_up=$caught restarts=$restarts; verifier: $line"
}
# refused_then_manual: the checkpoint that ends the recovery is made now (the promoted
# server makes it by itself, some time later), then the start check and the request.
refusals() {
  qb "CHECKPOINT"
  r "after CHECKPOINT: $(identity "$B")"
  start_check refused
  status refused
  ask refused
}

# ---------------------------------------------------------------------------------------
part_slot() {
  # 1. Made by SQL with failover => true before `cdc setup`.
  lab_start || return 1
  pgv=$(qa "SHOW server_version")
  qa "SELECT pg_create_logical_replication_slot('$SLOT', 'pgoutput', false, false, true)" >/dev/null
  "$bin/cdc" setup >"$logs/slot.setup1" 2>&1
  code=$?
  r "how=sql_before_setup command=\"cdc setup\" exit=$code said=\"$(grep "the slot" "$logs/slot.setup1" | cut -c25-)\""
  r "how=sql_before_setup primary: $(slot_line "$A")"
  [ "$code" = 0 ] || { fail "cdc setup does not take a slot that exists"; return 1; }
  standby_start || return 1
  sleep 3
  r "how=sql_before_setup standby, base backup taken after the slot was made: $(slot_line "$B")"
  r "standby log: $(docker logs "$B" 2>&1 | grep -A1 "could not synchronize" | tail -n 2 | cut -d' ' -f4- | tr '\n' ' ')"
  t0=$($py now)
  cdc_start slot.p1
  load 1 >"$logs/slot.load1" 2>"$logs/slot.load1.err"
  ready=$($py until "$t0" "$B" row_lab 120 "SELECT NOT temporary FROM pg_replication_slots WHERE slot_name='$SLOT'")
  r "how=sql_before_setup standby, after the pipeline moved the slot (${ready} s after its start): $(slot_line "$B")"
  cdc_stop
  [ "$ready" != never ] || { fail "the standby's copy never became usable"; return 1; }

  # 2. Made by cdc at its first start (replication command), then altered.
  lab_start || return 1
  "$bin/cdc" setup source --no-slot >"$logs/slot.setup2" 2>&1 && "$bin/cdc" setup sink >>"$logs/slot.setup2" 2>&1 || return 1
  cdc_start slot.p2
  said slot.p2 "consumer ready mode=streaming" 60 || { fail "the first start did not reach the stream"; return 1; }
  r "how=first_start_of_cdc primary: $(slot_line "$A")"
  t0=$($py now)
  out=$(repl "$A" "ALTER_REPLICATION_SLOT $SLOT (FAILOVER true)" 2>&1)
  code=$?
  r "how=alter_while_pipeline_runs exit=$code after_s=$(since "$($py now)" "$t0") (given up after 8 s) said=\"$(echo "$out" | head -n 1)\" primary: $(slot_line "$A")"
  cdc_stop
  out=$(repl "$A" "ALTER_REPLICATION_SLOT $SLOT (FAILOVER true)" 2>&1)
  r "how=alter_while_pipeline_stopped said=\"$(echo "$out" | head -n 1)\" primary: $(slot_line "$A")"
  [ "$(qa "SELECT failover FROM pg_replication_slots WHERE slot_name='$SLOT'")" = t ] || { fail "the slot is not a failover slot"; return 1; }
  r "SQL functions with replication_slot in their name: $(qa "SELECT string_agg(proname, ' ' ORDER BY proname) FROM (SELECT DISTINCT proname FROM pg_proc WHERE proname LIKE '%replication_slot%') f")"

  # 3. Made by plain `cdc setup`, altered, and the primary lost before the standby's copy
  # is usable.
  lab_start || return 1
  "$bin/cdc" setup >"$logs/slot.setup3" 2>&1 || return 1
  r "how=plain_setup primary: $(slot_line "$A")"
  repl "$A" "ALTER_REPLICATION_SLOT $SLOT (FAILOVER true)" || return 1
  qa "INSERT INTO orders(customer, total_cents) VALUES ('before the standby', 1)"
  standby_start || return 1
  sleep 5
  r "how=plain_setup_then_alter standby before promotion: $(slot_line "$B")"
  docker kill "$A" >/dev/null
  promote
  r "how=plain_setup_then_alter promoted: $(slot_line "$B")"
  start_check no_slot
  [ "$(slot_line "$B")" = absent ] || { fail "expected the unfinished copy of the slot to be gone"; return 1; }
  pass "a slot made by SQL with failover => true is taken by cdc setup; a slot cdc made is altered by replication command while no pipeline runs; a copy that is not sync-ready is gone after promotion"
}

# failover SSS HOW: the common course of clean and crash.
failover() {
  prepared "$1" || { fail "the preparation failed"; return 1; }
  r "before: primary $(slot_line "$A")"
  r "before: standby $(slot_line "$B")"
  case $2 in
  clean)
    docker stop "$A" >/dev/null
    cdc_kill
    ;;
  crash)
    LOAD_TRANSACTIONS=2000 load 2 >"$logs/$part.load2" 2>"$logs/$part.load2.err" &
    lp=$!
    extra="$extra $lp"
    sleep 4
    docker kill "$A" >/dev/null
    cdc_kill
    # The load would try to connect again for minutes.
    { kill -9 "$lp"; wait "$lp"; } 2>/dev/null
    r "the primary was killed 4 s into a load of 8000 transactions"
    ;;
  esac
  promote
  observe
  status at_once
  refusals
  manual_timeline
  go_on
}
part_clean() {
  failover on clean || return 1
  [ "$ahead" != after ] && [ "$matched" = yes ] || { fail "expected a sink that is not beyond the switch, and equal tables"; return 1; }
  pass "the copy of the slot was usable, the sink was not beyond the promoted server's WAL, and with the timeline set by hand the pipeline went on and the tables are equal"
}
part_crash() {
  failover on crash || return 1
  [ "$ahead" != after ] && [ "$matched" = yes ] || { fail "expected a sink that is not beyond the switch, and equal tables"; return 1; }
  pass "killed under load with synchronized_standby_slots: the sink was not beyond the promoted server's WAL, and the tables are equal after going on"
}
part_async() {
  n=0
  beyond=0
  wrong=0
  while [ "$n" -lt "${ASYNC_ROUNDS:-3}" ]; do
    n=$((n + 1))
    r "round=$n"
    failover off crash || return 1
    [ "$ahead" = after ] && beyond=$((beyond + 1))
    # Whether the tables are equal must follow from where the sink was.
    if [ "$ahead" = after ] && [ "$matched" = yes ]; then wrong=$((wrong + 1)); fi
    if [ "$ahead" != after ] && [ "$matched" = no ]; then wrong=$((wrong + 1)); fi
  done
  r "rounds=$n sink_beyond_the_switch=$beyond outcome_not_as_the_positions_say=$wrong"
  [ "$wrong" = 0 ] || { fail "tables equal with a sink beyond the switch, or different with one that was not"; return 1; }
  pass "killed under load without synchronized_standby_slots, $n rounds: the sink was beyond the promoted server's WAL in $beyond; the tables were equal exactly when it was not"
}

# lost_on_standby SSS: the standby is cut off from the primary, 20000 rows are committed on the primary, the
# pipeline is given 10 s, then the primary is killed and the standby promoted.
lost_on_standby() {
  prepared "$1" || { fail "the preparation failed"; return 1; }
  standby_cut || { fail "the standby could not be cut off"; return 1; }
  qa "INSERT INTO orders(customer, total_cents) SELECT 'only on the old primary', g FROM generate_series(1, 20000) g"
  r "committed on the primary while the standby is cut off: rows=$(marker_rows "$A" 'only on the old primary')"
  for _ in $(seq 1 10); do
    [ "$(marker_rows sink 'only on the old primary')" = 20000 ] && break
    sleep 1
  done
  r "10 s later at most: sink_rows=$(marker_rows sink 'only on the old primary') sink_position=$(sink_position) primary_wal_end=$(qa "SELECT pg_current_wal_lsn()") primary: $(slot_line "$A")"
  cdc_kill
  docker kill "$A" >/dev/null
  promote
  promoted_at=$($py now)
  observe
  r "rows 'only on the old primary': sink=$(marker_rows sink 'only on the old primary') promoted_server=$(marker_rows "$B" 'only on the old primary')"
}
part_diverge() {
  lost_on_standby off || return 1
  [ "$(marker_rows sink 'only on the old primary')" = 20000 ] && [ "$(marker_rows "$B" 'only on the old primary')" = 0 ] ||
    { fail "expected the rows in the sink and not on the promoted server"; return 1; }
  # At once: the promoted server's WAL ends before the sink's position.
  status at_once
  start_check at_once
  short=$code
  # The promoted server is written to: one row below the sink's position, then enough to
  # pass it.
  qb "INSERT INTO orders(customer, total_cents) VALUES ('after the promotion', 1)"
  r "committed on the promoted server: 1 row 'after the promotion' at $(qb "SELECT pg_current_wal_lsn()"), the sink's position is $pos"
  # (Into another table: the promoted server gives new orders the ids of the rows it never had.)
  qb "INSERT INTO order_items(order_id, line, sku) SELECT -g, 1, 'later on the new timeline' FROM generate_series(1, 40000) g"
  r "committed on the promoted server: 40000 rows of order_items 'later on the new timeline', its WAL ends at $(qb "SELECT pg_current_wal_lsn()") now: $(rel "$(qb "SELECT pg_current_wal_lsn()")" "$pos")_the_sink_position"
  r "promoted, $(since "$($py now)" "$promoted_at") s after the promotion: $(identity "$B")"
  window=$(qb "SELECT timeline_id FROM pg_control_checkpoint()")
  start_check wal_passed
  accepted=$code
  if [ "$accepted" != 0 ]; then
    # The checkpoint was faster than this script: the same by hand.
    manual_timeline
    start_check wal_passed_timeline_set
  fi
  skipped=$(marker_rows sink 'after the promotion')
  r "rows in the sink: 'after the promotion'=$skipped of 1, 'later on the new timeline'=$(qs "SELECT count(*) FROM row_events WHERE event->'after'->>'sku' = 'later on the new timeline'") of 40000, 'only on the old primary'=$(marker_rows sink 'only on the old primary') of 0"
  line=$(state diverge.state1)
  ok1=$?
  r "verifier after going on: $line"
  # How long the control file names the old timeline.
  flip=$($py until "$promoted_at" "$B" row_lab 400 "SELECT timeline_id = 2 FROM pg_control_checkpoint()")
  r "the promoted server's control file names timeline 2 from ${flip} s after the promotion (checkpoint_timeout=$(qb "SHOW checkpoint_timeout"), checkpoint_completion_target=$(qb "SHOW checkpoint_completion_target"))"
  if [ "$accepted" = 0 ]; then
    start_check refused
    status refused
    ask refused
    manual_timeline
  fi
  # Does a new snapshot of every table repair the sink?
  ask asked
  start_check snapshot
  line=$(state diverge.state2)
  ok2=$?
  r "verifier after the snapshot of every table: $line"
  $py consumer "$S" "$B" row_lab orders >"$logs/diverge.consumer"
  sed "s/^RESULT /RESULT pg=$pgv part=$part after the snapshot: /" "$logs/diverge.consumer"
  r "keys in the sink: greatest commit_lsn of the old timeline=$(qs "SELECT max(commit_lsn) FROM row_events WHERE event->'after'->>'customer' = 'only on the old primary'") commit_lsn of the snapshot=$(qs "SELECT max(commit_lsn) FROM row_events WHERE event->>'op' = 'SNAPSHOT_BEGIN'")"
  [ "$short" != 0 ] || { fail "expected cdc to refuse a source whose WAL ends before the sink's position"; return 1; }
  # The binaries the report was written with started here (its 3.4); since then the
  # timeline is read from the WAL the server writes, not from its last checkpoint.
  [ "$accepted" != 0 ] || { fail "cdc started on the promoted server once its WAL had passed the sink's position (the control file named timeline $window then): the defect of notes/failover-report.md 3.4"; return 1; }
  [ "$skipped" = 0 ] && [ "$ok1" != 0 ] || { fail "expected the row committed below the sink's position to be skipped, and tables that differ"; return 1; }
  [ "$ok2" = 0 ] || { fail "the tables differ after the snapshot"; return 1; }
  grep -q "consumer=plain .* extra=19999 .* different=0" "$logs/diverge.consumer" && grep -q "consumer=reset .* extra=0 missing=0 different=0" "$logs/diverge.consumer" ||
    { fail "expected a consumer that ignores SNAPSHOT_BEGIN to keep the 19999 rows whose ids the promoted server has not used"; return 1; }
  pass "the sink held 20000 rows the promoted server never had. cdc refused while the server's WAL ended before the sink's position, and refused for the timeline once the WAL had passed it, while the control file still named timeline $window (it named timeline 2 from $flip s after the promotion). With the timeline set by hand, as an operator who went on regardless would, one committed row was skipped and the tables differed. A snapshot of every table made the verifier's comparison equal; a consumer that ignores SNAPSHOT_BEGIN keeps 19999 of the 20000 rows (the promoted server used the id of one again)"
}
part_held() {
  lost_on_standby on || return 1
  [ "$(marker_rows sink 'only on the old primary')" = 0 ] || { fail "the pipeline was sent what the standby did not have"; return 1; }
  [ "$ahead" != after ] || { fail "the sink is beyond the promoted server's WAL"; return 1; }
  refusals
  manual_timeline
  go_on
  [ "$matched" = yes ] || { fail "the tables differ"; return 1; }
  pass "with synchronized_standby_slots the pipeline was sent nothing the standby did not have: the sink stayed within the promoted server's WAL, and the tables are equal after going on"
}

part_resnap() {
  lab_start || return 1
  pgv=$(qa "SHOW server_version")
  "$bin/cdc" setup >"$logs/resnap.setup" 2>&1 || return 1
  standby_start || return 1
  cdc_start resnap.p1
  load 1 >"$logs/resnap.load1" 2>"$logs/resnap.load1.err" || return 1
  caught_up "$A" 90 || return 1
  cdc_kill
  # What the pipeline never stores: rows the sink has are deleted and changed, one is added.
  gone=$(qa "DELETE FROM orders WHERE id IN (SELECT id FROM orders ORDER BY id LIMIT 5) RETURNING id" | tr '\n' ',')
  qa "UPDATE orders SET status = 'changed in between' WHERE id = (SELECT max(id) FROM orders)"
  qa "INSERT INTO orders(customer, total_cents) VALUES ('added in between', 1)"
  r "after the pipeline ended, on the old primary: deleted orders $gone 1 row updated, 1 inserted"
  end=$(qa "SELECT pg_current_wal_lsn()")
  for _ in $(seq 1 30); do
    [ "$(qb "SELECT pg_last_wal_replay_lsn() >= '$end'::pg_lsn")" = t ] && break
    sleep 1
  done
  docker kill "$A" >/dev/null
  promote
  qb "CHECKPOINT"
  observe
  r "promoted: logical_slots=$(qb "SELECT count(*) FROM pg_replication_slots WHERE slot_type='logical'")"
  start_check refused
  status refused
  ask refused
  manual_timeline
  ask timeline_set
  start_check timeline_set
  # MANUAL STEP: a new slot on the promoted server.
  qb "SELECT pg_create_logical_replication_slot('$SLOT', 'pgoutput')" >/dev/null
  r "manual step: pg_create_logical_replication_slot('$SLOT', 'pgoutput') on the promoted server: $(slot_line "$B")"
  ask slot_made
  start_check slot_made
  # MANUAL STEP: the sink's position is set to the new slot's.
  at=$(qb "SELECT confirmed_flush_lsn FROM pg_replication_slots WHERE slot_name='$SLOT'")
  qs "UPDATE row_checkpoint SET end_lsn = '$at'"
  r "manual step: UPDATE row_checkpoint SET end_lsn = '$at' (the new slot's position; in the sink, by hand)"
  start_check position_set
  snapped=$code
  line=$(state resnap.state1)
  ok1=$?
  r "verifier state: $line"
  r "verifier snapshot: $("$bin/verifier" snapshot 2>/dev/null | grep "^snapshot " | tail -n 1)"
  $py consumer "$S" "$B" row_lab orders >"$logs/resnap.consumer"
  sed "s/^RESULT /RESULT pg=$pgv part=$part /" "$logs/resnap.consumer"
  go_on
  # The other way: a sink that holds nothing, and a first start.
  qb "SELECT pg_drop_replication_slot('$SLOT')" >/dev/null
  sql "$S" row_sink "CREATE DATABASE row_sink2"
  export CDC_SINK_URL=postgresql://postgres:$PW@127.0.0.1:$S_PORT/row_sink2
  export VERIFIER_SINK_URL=$CDC_SINK_URL
  "$bin/cdc" setup sink >"$logs/resnap.setup2" 2>&1
  r "new sink: command=\"cdc setup sink\" exit=$? said=\"$(grep "sink initialised\|ERROR" "$logs/resnap.setup2" | cut -c25-)\""
  start_check new_sink
  new=$code
  "$bin/verifier" state >"$logs/resnap.state3.out" 2>&1
  ok3=$?
  r "new sink: verifier state: $(grep "^state " "$logs/resnap.state3.out")"
  export CDC_SINK_URL=postgresql://postgres:$PW@127.0.0.1:$S_PORT/row_sink
  export VERIFIER_SINK_URL=$CDC_SINK_URL
  [ "$snapped" = 0 ] && [ "$ok1" = 0 ] && [ "$matched" = yes ] || { fail "the sink does not give the tables after the manual steps and the snapshot"; return 1; }
  grep -q "consumer=plain .* extra=5 " "$logs/resnap.consumer" && grep -q "consumer=reset .* extra=0 missing=0 different=0" "$logs/resnap.consumer" ||
    { fail "expected the consumer that ignores SNAPSHOT_BEGIN to keep the 5 deleted rows, and the other to be right"; return 1; }
  [ "$new" = 0 ] && [ "$ok3" = 0 ] || { fail "the new sink does not give the tables"; return 1; }
  pass "cdc and cdc snapshot refuse the promoted server; after three manual steps (timeline, a new slot, the sink's position) a snapshot of every table gives the tables to the verifier and to a consumer that empties a table at SNAPSHOT_BEGIN, and a consumer that does not keeps the 5 deleted rows; a new sink with a first start gives the tables too"
}

part_spare() {
  lab_start || return 1
  pgv=$(qa "SHOW server_version")
  "$bin/cdc" setup >"$logs/spare.setup" 2>&1 || return 1
  standby_start || return 1
  # Can the pipeline read from the standby itself?
  use_source "$B_PORT"
  start_check on_standby
  status on_standby
  use_source "$A_PORT"
  # A logical slot on the standby, with the pipeline's name. It waits for a record of the
  # running transactions, which the primary writes when asked (16) or with its checkpoints.
  (
    sleep 2
    qa "SELECT pg_log_standby_snapshot()" >/dev/null 2>&1 || qa "CHECKPOINT"
  ) &
  out=$(qb "SELECT pg_create_logical_replication_slot('$SLOT', 'pgoutput')" 2>&1 | head -n 1)
  wait
  r "on the standby: pg_create_logical_replication_slot said=\"$out\""
  if ! at_least 16; then
    case $out in
    *"logical decoding cannot be used while in recovery"*)
      pass "PostgreSQL $version makes no logical slot on a standby: after a promotion there is none"
      return 0
      ;;
    esac
    fail "expected the standby to refuse a logical slot"
    return 1
  fi
  r "standby: $(slot_line "$B")"
  cdc_start spare.p1
  load 1 >"$logs/spare.load1" 2>"$logs/spare.load1.err" || return 1
  caught_up "$A" 90 || return 1
  end=$(qa "SELECT pg_current_wal_lsn()")
  for _ in $(seq 1 30); do
    [ "$(qb "SELECT pg_last_wal_replay_lsn() >= '$end'::pg_lsn")" = t ] && break
    sleep 1
  done
  r "after a load through the primary: standby $(slot_line "$B") wal_kept_for_it_bytes=$(qb "SELECT pg_last_wal_replay_lsn() - restart_lsn FROM pg_replication_slots WHERE slot_name='$SLOT'") sink_position=$(sink_position)"
  docker kill "$A" >/dev/null
  cdc_kill
  promote
  observe
  refusals
  manual_timeline
  go_on
  [ "$matched" = yes ] || { fail "the tables differ"; return 1; }
  pass "cdc cannot read from a standby; a logical slot made on the standby beforehand is there after the promotion, behind the sink, and with the timeline set by hand the pipeline went on from the sink's position and the tables are equal"
}

# --- a second pipeline ----------------------------------------------------------------------
writer_start() {
  "$bin/producer" demo 20 >"$logs/$part.writer" 2>&1 &
  writer=$!
  extra="$extra $writer"
}
since() { awk "BEGIN { if (\"$1\" == \"never\") print \"never\"; else printf \"%.2f\", $1 - $2 }"; }
walsender() { qa "SELECT active_pid FROM pg_replication_slots WHERE slot_name='$SLOT'"; }
# The time at which the slot is no longer held by the server process W, in the file F.
watch_slot() { # W SECONDS F
  $py until 0 "$A" row_lab "$2" "SELECT active_pid IS DISTINCT FROM $1 FROM pg_replication_slots WHERE slot_name='$SLOT'" >"$3" &
  watcher=$!
}
first_stored() { # NAME T0 SECONDS: when that pipeline stored its first event
  for _ in $(seq 1 "$3"); do
    grep -q "sink: stored .*inserted=[1-9]" "$logs/$1" && break
    sleep 1
  done
  $py logtime "$2" "$logs/$1" "sink: stored .*inserted=[1-9]"
}
part_two() {
  lab_start || return 1
  pgv=$(qa "SHOW server_version")
  "$bin/cdc" setup >"$logs/two.setup" 2>&1 || return 1
  writer_start
  cdc_start two.p1
  p1=$cp
  said two.p1 "consumer ready" 30 || return 1
  sleep 3
  gen=$(qs "SELECT generation FROM row_checkpoint")
  t0=$($py now)
  cdc_start two.p2
  wait "$cp"
  code=$?
  took=$(since "$($py now)" "$t0")
  r "second pipeline: exit=$code after_s=$took said=\"$(last_word "$logs/two.p2")\""
  first=no
  kill -0 "$p1" 2>/dev/null && first=yes
  r "first pipeline: running=$first restarts=$(grep -c restarting "$logs/two.p1") superseded=$(grep -c superseded "$logs/two.p1") generation_before=$gen generation_after=$(qs "SELECT generation FROM row_checkpoint")"
  kill -TERM "$p1" "$writer" 2>/dev/null
  wait "$p1" 2>/dev/null
  [ "$first" = yes ] && [ "$code" != 0 ] || { fail "expected the second pipeline to end and the first to go on"; return 1; }
  pass "a second pipeline ended with exit code $code after $took s and left the first and the sink as they were"
}
part_takeover() {
  lab_start || return 1
  pgv=$(qa "SHOW server_version")
  "$bin/cdc" setup >"$logs/takeover.setup" 2>&1 || return 1
  writer_start
  n=0
  frees=""
  readys=""
  firsts=""
  while [ "$n" -lt "${TAKEOVER_RUNS:-5}" ]; do
    n=$((n + 1))
    cdc_start "takeover.$n.p1"
    p1=$cp
    said "takeover.$n.p1" "consumer ready" 30 || return 1
    sleep 3
    watch_slot "$(walsender)" 90 "$logs/takeover.$n.free"
    sleep 1
    t0=$($py now)
    { kill -9 "$p1"; wait "$p1"; } 2>/dev/null
    cdc_start "takeover.$n.p2"
    wait "$watcher"
    free=$(since "$(cat "$logs/takeover.$n.free")" "$t0")
    first=$(first_stored "takeover.$n.p2" "$t0" 90)
    ready=$($py logtime "$t0" "$logs/takeover.$n.p2" "consumer ready")
    r "run=$n slot_free_s=$free second_streams_s=$ready second_stored_first_event_s=$first second_restarts=$(grep -c restarting "$logs/takeover.$n.p2")"
    frees="$frees $free"
    readys="$readys $ready"
    firsts="$firsts $first"
    cdc_stop
    wait "$p1" 2>/dev/null
  done
  kill "$writer" 2>/dev/null
  # shellcheck disable=SC2086
  r "runs=$n median_slot_free_s=$($py median $frees) median_second_streams_s=$($py median $readys) median_second_stored_first_event_s=$($py median $firsts)"
  case "$firsts" in *never*) fail "a second pipeline did not store an event"; return 1 ;; esac
  pass "after kill -9 of the first pipeline a second one, started at once, stored events in every run"
}
part_cut() {
  for wst in ${CUT_TIMEOUTS:-60 10}; do
    lab_start -c "wal_sender_timeout=${wst}s" || return 1
    pgv=$(qa "SHOW server_version")
    "$bin/cdc" setup >"$logs/cut.setup" 2>&1 || return 1
    writer_start
    n=0
    frees=""
    firsts=""
    while [ "$n" -lt "${CUT_RUNS:-3}" ]; do
      n=$((n + 1))
      name=cut.$wst.$n
      proxy_start || return 1
      cdc_start "$name.p1" "CDC_SOURCE_URL=postgresql://cdc_replicator:$PW@127.0.0.1:$PROXY_PORT/row_lab"
      p1=$cp
      said "$name.p1" "consumer ready" 30 || return 1
      sleep 3
      watch_slot "$(walsender)" $((wst + 90)) "$logs/$name.free"
      sleep 1
      t0=$($py now)
      proxy_cut
      # The second pipeline, started again whenever it ends, as a service manager would.
      : >"$logs/$name.p2"
      : >"$logs/$name.exits"
      (
        k=0
        while :; do
          k=$((k + 1))
          "$bin/cdc" >>"$logs/$name.p2" 2>&1 &
          echo $! >"$logs/$name.pid"
          wait $!
          echo "attempt=$k exit=$? at_s=$(since "$($py now)" "$t0")" >>"$logs/$name.exits"
          sleep 1
        done
      ) &
      loop=$!
      extra="$extra $loop"
      wait "$watcher"
      free=$(since "$(cat "$logs/$name.free")" "$t0")
      first=$(first_stored "$name.p2" "$t0" $((wst + 120)))
      kill "$loop" 2>/dev/null
      wait "$loop" 2>/dev/null
      # The first pipeline: what it noticed, and whether it ended by itself.
      for _ in $(seq 1 45); do
        kill -0 "$p1" 2>/dev/null || break
        sleep 1
      done
      if kill -0 "$p1" 2>/dev/null; then
        ended="no"
        { kill -9 "$p1"; wait "$p1"; } 2>/dev/null
      else
        wait "$p1"
        ended="exit=$?"
      fi
      r "wal_sender_timeout=${wst}s run=$n slot_free_s=$free second_stored_first_event_s=$first second_ended_before=\"$(tr '\n' ';' <"$logs/$name.exits")\""
      r "wal_sender_timeout=${wst}s run=$n first pipeline: lost_the_stream_s=$($py logtime "$t0" "$logs/$name.p1" "restarting") restarts=$(grep -c restarting "$logs/$name.p1") superseded_s=$($py logtime "$t0" "$logs/$name.p1" "superseded") ended_by_itself=$ended last_said=\"$(grep "restarting\|ERROR" "$logs/$name.p1" | tail -n 1 | cut -c25-200)\""
      frees="$frees $free"
      firsts="$firsts $first"
      kill -TERM "$(cat "$logs/$name.pid")" 2>/dev/null
      sleep 2
      docker rm -f "$P" >/dev/null 2>&1
    done
    kill "$writer" 2>/dev/null
    # shellcheck disable=SC2086
    r "wal_sender_timeout=${wst}s runs=$n median_slot_free_s=$($py median $frees) median_second_stored_first_event_s=$($py median $firsts)"
    case "$firsts" in *never*) fail "a second pipeline did not store an event (wal_sender_timeout=${wst}s)"; return 1 ;; esac
  done
  pass "with the first pipeline cut off from the source the slot stayed in use until the server's wal_sender_timeout; a second pipeline that was started again each time it ended took over after that"
}

for part in $parts; do
  case $part in
  slot | clean | crash | async | diverge | held)
    at_least 17 || { echo "SKIP  $part: PostgreSQL $version has no slot synchronisation"; continue; }
    ;;
  resnap | spare | two | takeover | cut) ;;
  *)
    echo "unknown part: $part"
    exit 2
    ;;
  esac
  echo "--- $part (PostgreSQL $version)"
  "part_$part"
  for p in $pids $extra; do kill -9 "$p" 2>/dev/null; done
  wait 2>/dev/null
  pids=""
  extra=""
done
if [ "$failed" = 0 ]; then
  echo "ALL PASS: PostgreSQL $pgv: $parts"
else
  echo "FAIL: PostgreSQL $pgv: $parts"
  exit 1
fi
