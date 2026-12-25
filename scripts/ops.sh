#!/bin/sh
# What an operator of the pipeline uses (notes/v0.8-spec.md): the configuration file, a slot
# and a publication with names of their own, the numbers a running pipeline shows, the
# state `cdc status` reports, and a quiet pipeline that learns it was superseded.
#   config   where a setting comes from: environment, file, default; what is refused
#   names    a first start with a snapshot under load, a killed pipeline and a restart, all
#            with a slot and a publication that are not the lab's, then the verifier's six
#            comparisons; a sink in use is refused to a pipeline with another slot's name
#   metrics  /metrics, /status and /health of a running pipeline: the sums equal what the
#            sink holds, the lag grows while the sink is stopped and is 0 again afterwards;
#            the line of statistics; the log as JSON
#   status   `cdc status` and its exit code: before the sink is set up, before the first
#            start, running, stopped and behind, a snapshot that waits, a schema version
#            made after a snapshot, a slot that is gone, a source that cannot be reached
#   idle     tables are asked for again while the source is quiet: the pipeline that runs
#            ends within the time of its idle check, and without the check it does not
#   kafka    what `names` does, into a Kafka sink with topics of three partitions, read by
#            `verifier kafka`; `cdc status` of a Kafka sink
#   online   `verifier state --online` again and again while a load with DDL, TRUNCATE and
#            prepared transactions runs and the pipeline is killed and started again: no
#            comparison may differ. Into PostgreSQL, then into Kafka (`--kafka`)
#   tls      both servers take encrypted connections only: the first start, a load and the
#            verifier's comparisons with sslmode=verify-full and passwords from files; a
#            certificate of another authority, a host the certificate does not name and an
#            unencrypted connection end the pipeline without a retry; no password in any log
#   ktls     a broker that takes TLS with a password (SASL/SCRAM) only: the settings of the
#            client reach every client of the sink and the verifier's; another authority,
#            a wrong password and no encryption are refused
# Uses its own throw-away containers on ports 55531 (source) and 55532 (sink), the address
# 127.0.0.1:55533 for the pipeline's HTTP pages and a broker on 55534-55536; the lab is
# not touched. A failed run leaves its logs in target/ops-logs. Needs curl, python3 and
# openssl.
# `names`, `kafka` and `online` are run again (a line NOTE) when the source server itself could not
# decode the WAL of the slot, as `load` of scripts/snapshot.sh is.
#   ONLY="names status"   run only these parts
#   LOAD_SEED=1  LOAD_SESSIONS=4  LOAD_TRANSACTIONS=150  LOAD_BIG_ROWS=3000   the workload
#   ONLINE_TRANSACTIONS=300  ONLINE_PAUSE_MS=150   of `online`: the run that is compared in
set -eu
C=pg-row-cdc-ops
K=$C-broker
KAFKA_PORT=55534
UNDECODABLE="was terminated by signal|could not map filenumber"
ONLY=${ONLY:-"config names metrics status idle kafka online tls ktls"}
LOAD_SEED=${LOAD_SEED:-1}
LOAD_SESSIONS=${LOAD_SESSIONS:-4}
LOAD_TRANSACTIONS=${LOAD_TRANSACTIONS:-150}
LOAD_BIG_ROWS=${LOAD_BIG_ROWS:-3000}
ONLINE_TRANSACTIONS=${ONLINE_TRANSACTIONS:-300}
ONLINE_PAUSE_MS=${ONLINE_PAUSE_MS:-150}
SOURCE_PORT=55531
SINK_PORT=55532
ADMIN=127.0.0.1:55533
OPS_SLOT=ops_slot
OPS_PUB=ops_pub
bin=./target/debug
# The source as `cdc setup source` makes it, without a slot; the sink is set up by the
# parts, with the names they use.
PAIR_SETUP="setup source --no-slot"
. scripts/pair.sh
. scripts/broker.sh
logs=$(mktemp -d)
pids=""

pass() { echo "PASS  $*"; }
fail() {
  echo "FAIL  $*"
  docker logs "$C" >"$logs/source.server" 2>&1 || :
  docker logs "$S" >"$logs/sink.server" 2>&1 || :
  rm -rf target/ops-logs
  cp -R "$logs" target/ops-logs 2>/dev/null && echo "logs kept in target/ops-logs"
  for f in "$logs"/*; do
    [ -f "$f" ] || continue
    case $f in */journal[0-9] | *.server) continue ;; esac
    echo "--- $f"
    grep -v "DEBUG\|sink: stored" "$f" | tail -n 6 | cut -c1-400
  done
  exit 1
}
cleanup() {
  for p in $pids; do kill -9 "$p" 2>/dev/null || :; done
  docker unpause "$S" >/dev/null 2>&1 || :
  pair_stop
  broker_stop
  rm -rf "$logs"
}
trap cleanup EXIT
wants() { case " $ONLY " in *" $1 "*) return 0 ;; esac; return 1; }

# The settings of every part: a file names the slot, the publication and the address; the
# URLs come from the environment (scripts/pair.sh).
conf=$logs/cdc.toml
cat >"$conf" <<EOF
# Written by scripts/ops.sh.
[source]
slot = "$OPS_SLOT"
publication = "$OPS_PUB"

[pipeline]
stats_secs = 3

[snapshot]
chunk_blocks = 8

[admin]
listen = "$ADMIN"
EOF
export CDC_CONFIG="$conf"
export VERIFIER_PUBLICATION=$OPS_PUB VERIFIER_SLOT=$OPS_SLOT

consumer_start() { # name [args]
  cname=$1
  shift
  "$bin/cdc" "$@" >"$logs/$cname" 2>&1 &
  cp=$!
  pids="$pids $cp"
}
consumer_stop() { # name
  kill -TERM "$cp"
  wait "$cp" || fail "$1: the pipeline did not stop cleanly"
}
alive() { kill -0 "$cp" 2>/dev/null; }
restarts() { grep -c restarting "$logs/$1" || :; }
said() { # name text seconds: the text appears in the log within that time
  for _ in $(seq 1 "$3"); do
    grep -q "$2" "$logs/$1" && return 0
    sleep 1
  done
  return 1
}
caught_up() { # seconds
  target=$(q "SELECT pg_current_wal_lsn()")
  for _ in $(seq 1 "$1"); do
    [ "$(qs "SELECT end_lsn >= '$target'::pg_lsn AND NOT EXISTS (SELECT FROM row_snapshots WHERE state IN ('pending', 'copying')) FROM row_checkpoint")" = t ] && return 0
    alive || return 1
    [ "$(restarts "$cname")" -lt 5 ] || return 1
    sleep 1
  done
  return 1
}
check() { # name command...: a comparison of the verifier, its output kept under that name
  out=$1
  shift
  "$bin/verifier" "$@" >"$logs/$out.out" 2>&1
}
line() { grep "^$2 " "$logs/$1.out"; }
ops() { qs "SELECT count(*) FROM row_events WHERE event->>'op' = '$1'"; }
# page PATH: a page of the running pipeline. metric NAME: one number of /metrics.
page() { curl -fsS --max-time 5 "http://$ADMIN$1"; }
metric() { page /metrics | awk -v name="$1" '$1 == name { print $2 }'; }
# status NAME [args]: `cdc status`, its lines kept under that name; prints the exit code.
status() {
  sname=$1
  shift
  src=0
  "$bin/cdc" status "$@" >"$logs/$sname.status" 2>"$logs/$sname.status.err" || src=$?
  echo "$src"
}
has() { grep -q "$2" "$logs/$1.status"; } # name text

# A source as an operator would prepare it: the tables, a publication and the two roles,
# under names that are not the lab's. `cdc setup source` makes the lab's, and the
# publication is renamed; the names of the settings file are not given to it.
ops_pair() {
  # The part `kafka` names another sink.
  export CDC_SINK_URL="$VERIFIER_SINK_URL"
  export CDC_CONFIG=''
  pair_start "$@" || return 1
  export CDC_CONFIG="$conf"
  q "ALTER PUBLICATION row_lab_pub RENAME TO $OPS_PUB"
}
# ops_start NAME [server settings...]: such a source with a few rows, a sink set up for
# it, and a pipeline that has taken its first snapshot.
ops_start() {
  oname=$1
  shift
  ops_pair "$@" || fail "$oname: databases did not start"
  q "INSERT INTO orders(customer, total_cents) SELECT 'before-' || n, n FROM generate_series(1, 300) n;
     INSERT INTO accounts(code, balance) SELECT 'a' || n, n FROM generate_series(1, 50) n"
  "$bin/cdc" setup sink >"$logs/$oname.setup" 2>&1 || fail "$oname: the sink was not set up"
  consumer_start "$oname"
  said "$oname" "snapshot done" 60 || fail "$oname: the first start did not finish its snapshot"
  # A pipeline that does not advance while the source is quiet (part `idle`) does not reach
  # the end of the WAL when the server writes a record of its own after the snapshot: the
  # rows above are in the snapshot, and the stream has begun.
  if [ "${CDC_IDLE_SECS:-10}" -gt 60 ]; then
    said "$oname" "consumer ready mode=streaming" 60 || fail "$oname: the stream did not begin after the snapshot"
  else
    caught_up 60 || fail "$oname: the pipeline did not catch up after its snapshot"
  fi
}

part_config() {
  cfg() { "$bin/cdc" "$@" config 2>"$logs/config.err"; }
  value() { awk -F'\t' -v path="$1" '$1 == path { print $2 "|" $3 }'; }
  # The file, the environment over the file, the default.
  [ "$(cfg | value source.slot)" = "$OPS_SLOT|file" ] || fail "config: the slot's name does not come from the file: $(cfg | value source.slot)"
  [ "$(env CDC_SLOT=from_env "$bin/cdc" config | value source.slot)" = "from_env|env CDC_SLOT" ] || fail "config: the environment does not come before the file"
  [ "$(cfg | value pipeline.batch_rows)" = "1000|default" ] || fail "config: the default is not shown"
  [ "$(env CDC_CONFIG= "$bin/cdc" config | value source.slot)" = "row_lab_slot|default" ] || fail "config: without a file the lab's names are not the defaults"
  # --config comes before CDC_CONFIG.
  printf '[source]\nslot = "by_flag"\n' >"$logs/flag.toml"
  [ "$(cfg --config "$logs/flag.toml" | value source.slot)" = "by_flag|file" ] || fail "config: --config does not come before CDC_CONFIG"
  # A password is not printed.
  shown=$(env CDC_SOURCE_URL=postgresql://u:hunter2@h/d "$bin/cdc" config)
  case $shown in *hunter2*) fail "config: a password is printed" ;; esac
  case $shown in *"postgresql://u:***@h/d"*) ;; *) fail "config: the URL is not shown without its password" ;; esac
  # What is refused, before anything is opened.
  refused() { # what, text of the error, command...
    what=$1 text=$2
    shift 2
    if "$@" >"$logs/config.out" 2>"$logs/config.err"; then fail "config: $what is accepted"; fi
    grep -q "$text" "$logs/config.err" || fail "config: $what is refused without saying why: $(head -c 300 "$logs/config.err")"
  }
  printf '[pipeline]\nbatch_row = 5\n' >"$logs/bad.toml"
  refused "a key that is not a setting" "pipeline.batch_row is not a setting" "$bin/cdc" --config "$logs/bad.toml" config
  refused "a file that does not exist" "cannot be read" "$bin/cdc" --config "$logs/none.toml" config
  printf '[source\n' >"$logs/broken.toml"
  refused "a file that is not TOML" "cannot be read" "$bin/cdc" --config "$logs/broken.toml" config
  refused "a slot's name with capitals" "lower-case letters" env CDC_SLOT=Shop "$bin/cdc" config
  refused "a slot's name of 41 bytes" "at most 40 bytes" env CDC_SLOT=a123456789b123456789c123456789d123456789e "$bin/cdc" config
  refused "a publication's name with a quote" "lower-case letters" env "CDC_PUBLICATION=p\"x" "$bin/cdc" config
  refused "a number that is none" "pipeline.batch_rows of .*bad2.toml=many cannot be read" sh -c "printf '[pipeline]\nbatch_rows = \"many\"\n' >'$logs/bad2.toml'; CDC_SOURCE_URL=postgresql://u@127.0.0.1:1/d '$bin/cdc' --config '$logs/bad2.toml' --once"
  refused "a log format that is none" "text or json" env CDC_LOG_FORMAT=xml "$bin/cdc" config
  pass "config: a setting comes from the environment, then the file, then the default; --config before CDC_CONFIG; a password is not printed; 8 wrong settings are refused before anything is opened"
}

part_names() {
  load="load --seed $LOAD_SEED --sessions $LOAD_SESSIONS --transactions $LOAD_TRANSACTIONS --big-rows $LOAD_BIG_ROWS --two-phase"
  ops_pair -c logical_decoding_work_mem=64kB -c max_prepared_transactions=20 -c deadlock_timeout=100ms ||
    fail "names: databases did not start"
  # `cdc setup source` is for the lab's publication only.
  if "$bin/cdc" setup source >"$logs/names.refused" 2>&1; then fail "names: \`cdc setup source\` ran with another publication"; fi
  grep -q "is prepared by hand" "$logs/names.refused" || fail "names: \`cdc setup source\` was refused without saying why"
  "$bin/cdc" setup sink >"$logs/names.setup" 2>&1 || fail "names: the sink was not set up"
  [ "$(qs "SELECT string_agg(slot_name, ',') FROM row_checkpoint")" = "$OPS_SLOT" ] || fail "names: the sink is not initialised for $OPS_SLOT"
  # Run 1 before the slot, run 2 while the snapshot is taken.
  # shellcheck disable=SC2086
  CDC_PUBLICATION=$OPS_PUB "$bin/producer" $load --run 1 --journal "$logs/journal1" >"$logs/load1" 2>"$logs/load1.err" || fail "names: run 1 failed"
  # shellcheck disable=SC2086
  CDC_PUBLICATION=$OPS_PUB "$bin/producer" $load --run 2 --pause-ms 20 --journal "$logs/journal2" >"$logs/load2" 2>"$logs/load2.err" &
  lp=$!
  pids="$pids $lp"
  sleep 2
  consumer_start names
  said names "snapshot done" 300 || fail "names: the snapshot was not finished"
  wait "$lp" || fail "names: run 2 failed"
  caught_up 300 || {
    if docker logs "$C" 2>&1 | grep -Eq "$UNDECODABLE"; then return 75; fi
    fail "names: the pipeline did not catch up after run 2"
  }
  tables=$(qs "SELECT count(*) FROM row_snapshots")
  # The sums of the pipeline against the sink, before anything is delivered twice.
  streamed=$(qs "SELECT count(*) FROM row_events WHERE event_index < 4294967296")
  [ "$(metric cdc_rows_committed_total)" = "$streamed" ] || fail "names: cdc_rows_committed_total is $(metric cdc_rows_committed_total), the sink holds $streamed events of the stream"
  reads=$(page /metrics | awk '/^cdc_snapshot_rows_total\{/ { sum += $2 } END { print sum + 0 }')
  [ "$reads" = "$(ops READ)" ] || fail "names: cdc_snapshot_rows_total adds up to $reads, the sink holds $(ops READ) READ events"
  [ "$(metric cdc_snapshot_tables_done_total)" = "$tables" ] || fail "names: cdc_snapshot_tables_done_total is not $tables"
  # Run 3: the pipeline is killed in it and started again.
  check reference reference start || fail "names: the reference slot was not created"
  # shellcheck disable=SC2086
  CDC_PUBLICATION=$OPS_PUB "$bin/producer" $load --run 3 --pause-ms 5 --journal "$logs/journal3" >"$logs/load3" 2>"$logs/load3.err" &
  lp=$!
  pids="$pids $lp"
  sleep 3
  kill -9 "$cp"
  wait "$cp" 2>/dev/null || :
  consumer_start names2
  wait "$lp" || fail "names: run 3 failed"
  caught_up 300 || fail "names: the pipeline did not catch up after run 3"
  [ "$(restarts names2)" = 0 ] || fail "names: the pipeline restarted: $(grep restarting "$logs/names2" | head -1 | cut -c1-300)"
  slots=$(q "SELECT string_agg(slot_name, ',' ORDER BY slot_name) FROM pg_replication_slots")
  [ "$slots" = "$OPS_SLOT,verifier_reference" ] || fail "names: the slots of the source are: $slots"
  check state state || fail "names: the state differs: $(line state state)"
  check snapshot snapshot || fail "names: the snapshot is not in order"
  check events events --wait 120 || fail "names: the events of run 3 differ from the reference: $(line events events)"
  check journal12 journal --before-snapshot "$logs/journal1" "$logs/journal2" || fail "names: runs 1 and 2 differ from their journals"
  check journal3 journal "$logs/journal3" || fail "names: run 3 differs from its journal"
  check schemas schemas "$logs/journal3" || fail "names: the record of the schemas is not right"
  consumer_stop names2
  # A sink belongs to one slot: with another name the sink in use is not a new sink.
  before=$(qs "SELECT count(*) || ' ' || (SELECT end_lsn || ' ' || generation FROM row_checkpoint) FROM row_events")
  for cmd in "--once" "setup sink" "status" "snapshot --all"; do
    # shellcheck disable=SC2086
    if CDC_SLOT=other_slot "$bin/cdc" $cmd >"$logs/names.other" 2>&1; then fail "names: \`cdc $cmd\` ran on the sink of another slot"; fi
    grep -q "a sink belongs to one slot" "$logs/names.other" || fail "names: \`cdc $cmd\` on the sink of another slot failed for another reason: $(tail -n 2 "$logs/names.other" | cut -c1-300)"
  done
  [ "$(qs "SELECT count(*) || ' ' || (SELECT end_lsn || ' ' || generation FROM row_checkpoint) FROM row_events")" = "$before" ] || fail "names: the refused commands changed the sink"
  [ "$(q "SELECT count(*) FROM pg_replication_slots WHERE slot_name = 'other_slot'")" = 0 ] || fail "names: a refused command created a slot"
  pass "names: slot $OPS_SLOT and publication $OPS_PUB from a settings file: run 1 before the slot, run 2 during the snapshot of $tables tables, the pipeline killed in run 3 and started again; the sums of /metrics equal the sink ($streamed events of the stream, $reads READ)"
  pass "names: $(line state state)"
  pass "names: $(line snapshot snapshot)"
  pass "names: $(line journal12 journal)"
  pass "names: $(line journal3 journal)"
  pass "names: $(line events events)"
  pass "names: $(line schemas schemas)"
  pass "names: with another slot's name, --once, setup sink, status and snapshot are refused, the sink is unchanged and no slot is created"
}

part_metrics() {
  ops_start metrics
  [ "$(page /health)" = streaming ] || fail "metrics: /health does not say streaming: $(page /health)"
  page /status >"$logs/status.json" || fail "metrics: /status does not answer"
  python3 -c "
import json, sys
s = json.load(open(sys.argv[1]))
assert s['phase'] == 'streaming' and s['slot'] == '$OPS_SLOT' and s['publication'] == '$OPS_PUB', s
assert s['snapshot_rows'] == 350 and s['snapshot_tables_done'] == 4, s
" "$logs/status.json" || fail "metrics: /status is not what the pipeline did: $(cat "$logs/status.json")"
  [ "$(curl -s -o /dev/null -w '%{http_code}' "http://$ADMIN/other")" = 404 ] || fail "metrics: an unknown page is not 404"
  [ "$(curl -s -o /dev/null -w '%{http_code}' -X POST "http://$ADMIN/status")" = 405 ] || fail "metrics: POST is not refused"
  # Every sample of /metrics is a name and a number.
  page /metrics | python3 -c "
import sys
names = set()
for line in sys.stdin:
    if line.startswith('#'): continue
    name, value = line.rsplit(' ', 1)
    float(value)
    names.add(name.split('{')[0])
need = {'cdc_rows_received_total', 'cdc_rows_committed_total', 'cdc_commit_seconds_bucket', 'cdc_lag_bytes',
        'cdc_lag_seconds', 'cdc_backpressure_seconds_total', 'cdc_restarts_total', 'cdc_up', 'cdc_phase'}
assert need <= names, need - names
" || fail "metrics: /metrics cannot be read as samples"
  [ "$(metric cdc_up)" = 1 ] || fail "metrics: cdc_up is not 1"
  # Quiet: nothing waits, so the pipeline is not behind in time.
  [ "$(metric cdc_lag_seconds)" = 0.000 ] || fail "metrics: a quiet pipeline shows a lag of $(metric cdc_lag_seconds) s"
  # The sink stops answering while rows are written: the pipeline falls behind.
  docker pause "$S" >/dev/null
  for n in 1 2 3; do
    q "INSERT INTO orders(customer, total_cents) SELECT 'lag-$n-' || n, n FROM generate_series(1, 400) n"
  done
  sleep 6
  behind=$(metric cdc_lag_bytes)
  late=$(metric cdc_lag_seconds)
  docker unpause "$S" >/dev/null
  [ "$behind" -gt 10000 ] || fail "metrics: with the sink stopped cdc_lag_bytes is $behind"
  python3 -c "import sys; sys.exit(0 if float('$late') >= 4 else 1)" || fail "metrics: with the sink stopped for 6 s cdc_lag_seconds is $late"
  caught_up 60 || fail "metrics: the pipeline did not catch up when the sink answered again"
  [ "$(metric cdc_lag_seconds)" = 0.000 ] || fail "metrics: caught up, and cdc_lag_seconds is $(metric cdc_lag_seconds)"
  [ "$(metric cdc_rows_received_total)" = 1200 ] || fail "metrics: 1200 rows were written, cdc_rows_received_total is $(metric cdc_rows_received_total)"
  [ "$(metric cdc_rows_committed_total)" = 1200 ] || fail "metrics: cdc_rows_committed_total is $(metric cdc_rows_committed_total)"
  [ "$(metric cdc_transactions_committed_total)" = 3 ] || fail "metrics: cdc_transactions_committed_total is $(metric cdc_transactions_committed_total)"
  [ "$(restarts metrics)" = 0 ] || fail "metrics: the pipeline restarted"
  # Once the idle advance has stored the end of the WAL, nothing is behind in bytes either.
  zero=""
  for _ in $(seq 1 40); do
    [ "$(metric cdc_lag_bytes)" = 0 ] && zero=1 && break
    sleep 1
  done
  [ -n "$zero" ] || fail "metrics: a quiet pipeline stays $(metric cdc_lag_bytes) bytes behind"
  # The line of statistics comes every 3 s here and speaks of the time since the one before.
  said metrics " statistics phase=streaming rows=1200 transactions=3 " 10 || fail "metrics: no line of statistics shows the 1200 rows of 3 transactions: $(grep " statistics " "$logs/metrics" | tail -n 2 | cut -c1-300)"
  stats=$(grep -c " statistics " "$logs/metrics" || :)
  [ "$stats" -ge 3 ] || fail "metrics: $stats lines of statistics in the log"
  consumer_stop metrics
  # The same pipeline with its log as JSON: every line is an object with a message.
  q "INSERT INTO orders(customer, total_cents) VALUES ('json', 1)"
  CDC_LOG_FORMAT=json RUST_LOG=debug CDC_ADMIN_LISTEN='' "$bin/cdc" --once 2>"$logs/json.log" || fail "metrics: the run with a JSON log failed"
  python3 -c "
import json, sys
lines = [json.loads(line) for line in open(sys.argv[1])]
assert all('message' in l and 'level' in l and 'timestamp' in l and 'target' in l for l in lines)
committed = [l for l in lines if l['message'] == 'sink transaction committed']
assert committed and committed[0]['rows'] == 1 and committed[0]['span']['run'] == 1, committed
print(len(lines))
" "$logs/json.log" >"$logs/json.count" || fail "metrics: the JSON log cannot be read: $(head -n 2 "$logs/json.log" | cut -c1-300)"
  pass "metrics: /metrics, /status, /health answer; with the sink stopped the pipeline was $behind bytes and $late s behind, then 0; 1200 rows received and committed in 3 transactions; $stats lines of statistics; $(cat "$logs/json.count") lines of a JSON log read"
}

part_status() {
  ops_pair || fail "status: databases did not start"
  q "INSERT INTO orders(customer, total_cents) SELECT 'before-' || n, n FROM generate_series(1, 300) n"
  expect() { # name code text...: the exit code and what the lines hold
    ename=$1 ecode=$2
    shift 2
    [ "$src" = "$ecode" ] || fail "status: $ename: exit code $src, not $ecode: $(tail -n 3 "$logs/$ename.status" "$logs/$ename.status.err" | cut -c1-300)"
    for text; do
      has "$ename" "$text" || fail "status: $ename: no line with \"$text\": $(cat "$logs/$ename.status" | cut -c1-200)"
    done
  }
  src=$(status new)
  expect new 1 "sink type=postgres initialised=false" "attention the sink is not initialised" "slot name=$OPS_SLOT exists=false" "status result=attention"
  "$bin/cdc" setup sink >"$logs/status.setup" 2>&1 || fail "status: the sink was not set up"
  src=$(status unstarted)
  expect unstarted 1 "initialised=true" "attention no pipeline has started on this sink" "publication name=$OPS_PUB publishes=insert,update,delete,truncate tables=4"
  consumer_start status
  said status "snapshot done" 60 || fail "status: the first start did not finish its snapshot"
  caught_up 60 || fail "status: the pipeline did not catch up"
  src=$(status running)
  expect running 0 "slot name=$OPS_SLOT exists=true wal_status=reserved active=true" "table name=public.orders published=true select=true snapshot=done" \
    "schema_versions=1 versions_since_snapshot=0" "status result=ok" "^lag bytes="
  has running "^attention" && fail "status: a running pipeline needs attention: $(grep '^attention' "$logs/running.status")"
  owner=$(qs "SELECT owner FROM row_checkpoint")
  has running "owner=$owner generation=2" || fail "status: the owner of the sink is not shown"
  "$bin/cdc" status --json >"$logs/running.json" 2>/dev/null || fail "status: --json failed"
  python3 -c "
import json, sys
s = json.load(open(sys.argv[1]))
assert s['result'] == 'ok' and s['attention'] == [], s
kinds = [i['kind'] for i in s['items']]
assert kinds.count('table') == 4 and 'slot' in kinds and 'sink' in kinds and 'source' in kinds, kinds
" "$logs/running.json" || fail "status: --json is not the same report"
  # A change of the schema after the snapshot: the table has a version the snapshot did
  # not see. Which kind of change it was is not said.
  q "ALTER TABLE orders ADD COLUMN extra int DEFAULT 7; INSERT INTO orders(customer, total_cents) VALUES ('after', 1)"
  caught_up 60 || fail "status: the pipeline did not catch up after the DDL"
  src=$(status ddl)
  expect ddl 0 "table name=public.orders published=true select=true snapshot=done snapshot_lsn=[0-9A-F/]* schema_versions=2 versions_since_snapshot=1"
  # A table the pipeline may not read, published with a row filter and a column list.
  q "CREATE TABLE secret(id int PRIMARY KEY, v int); ALTER PUBLICATION $OPS_PUB ADD TABLE secret (id) WHERE (id > 0)"
  src=$(status unreadable)
  expect unreadable 1 "table name=public.secret published=true select=false snapshot=none" "attention the pipeline's role may not read public.secret" \
    "attention the publication $OPS_PUB has a row filter on 1 table" "attention the publication $OPS_PUB has a column list on 1 table"
  q "ALTER PUBLICATION $OPS_PUB DROP TABLE secret; DROP TABLE secret"
  # Stopped: nobody reads the slot, and what is written stays behind.
  consumer_stop status
  q "INSERT INTO orders(customer, total_cents) SELECT 'late-' || n, n FROM generate_series(1, 2000) n"
  src=$(status stopped --max-lag-bytes 1000)
  expect stopped 1 "active=false" "attention no pipeline reads the slot $OPS_SLOT" "attention the sink is [0-9]* bytes of WAL behind the source"
  # Tables asked for again and no pipeline to read them.
  "$bin/cdc" snapshot public.orders >"$logs/status.ask" 2>&1 || fail "status: the request for a snapshot failed"
  src=$(status asked)
  expect asked 1 "table name=public.orders published=true select=true snapshot=pending" "attention 1 table(s) wait for a snapshot and no pipeline is running"
  # The request opened the sink: it is the owner now.
  has asked "owner=$owner " && fail "status: after a request the sink still shows the pipeline as its owner"
  has asked "generation=3" || fail "status: after a request the generation is not 3: $(grep '^sink ' "$logs/asked.status")"
  # The slot is gone and the sink has a position.
  q "SELECT pg_drop_replication_slot('$OPS_SLOT')" >/dev/null
  src=$(status noslot)
  expect noslot 1 "exists=false" "attention the sink has a position and the slot $OPS_SLOT does not exist"
  # The server removed WAL the slot needed.
  ops_pair -c max_slot_wal_keep_size=1MB || fail "status: databases did not start"
  "$bin/cdc" setup sink >"$logs/status.setup2" 2>&1 || fail "status: the sink was not set up"
  CDC_ADMIN_LISTEN='' "$bin/cdc" --once >"$logs/status.once" 2>&1 || fail "status: the first start failed"
  q "CREATE TABLE filler(t text); INSERT INTO filler SELECT repeat('x', 1000) FROM generate_series(1, 40000); SELECT pg_switch_wal()" >/dev/null
  q "CHECKPOINT"
  src=$(status lost)
  expect lost 1 "wal_status=lost" "attention the slot $OPS_SLOT was invalidated"
  # The source cannot be asked.
  src=$(
    export CDC_SOURCE_URL=postgresql://cdc_replicator:local_only@127.0.0.1:1/row_lab
    status nosource
  )
  [ "$src" = 2 ] || fail "status: a source that cannot be reached gives exit code $src, not 2"
  [ ! -s "$logs/nosource.status" ] || fail "status: a report was printed without a source"
  pass "status: exit code 1 with its reason before the sink is set up, before the first start, with a table that cannot be read or has a row filter or a column list, stopped and behind, with a snapshot that waits (and the one that asked as owner), with the slot gone, with the slot invalidated; 0 while running, also after DDL (versions_since_snapshot=1); 2 without the source; --json"
}

part_idle() {
  # A pipeline learns that it was superseded when it commits. A server that nobody writes to
  # still writes a little WAL now and then, which becomes an idle advance and so a commit;
  # with the advances an hour apart the source is as quiet as one whose WAL does not move
  # (notes/v0.7-spec.md 6). Without the check such a pipeline does not learn of the request.
  export CDC_IDLE_SECS=3600 CDC_IDLE_CHECK_SECS=0
  ops_start idle0
  "$bin/cdc" snapshot public.orders >"$logs/idle0.ask" 2>&1 || fail "idle: the request failed"
  sleep 15
  alive || fail "idle: without the check the quiet pipeline ended: $(tail -n 1 "$logs/idle0" | cut -c1-300)"
  kill -9 "$cp"
  wait "$cp" 2>/dev/null || :
  # With it, it ends by itself.
  export CDC_IDLE_CHECK_SECS=3
  ops_start idle
  unset CDC_IDLE_CHECK_SECS CDC_IDLE_SECS
  asked_at=$(date +%s)
  "$bin/cdc" snapshot public.orders public.accounts >"$logs/idle.ask" 2>&1 || fail "idle: the request failed"
  ended=""
  for _ in $(seq 1 20); do
    alive || { ended=1 && break; }
    sleep 1
  done
  took=$(($(date +%s) - asked_at))
  [ -n "$ended" ] || fail "idle: the quiet pipeline still runs 20 s after tables were asked for"
  rc=0
  wait "$cp" || rc=$?
  [ "$rc" != 0 ] || fail "idle: the superseded pipeline ended as if it had been stopped"
  grep -q "superseded" "$logs/idle" || fail "idle: the pipeline ended for another reason: $(tail -n 1 "$logs/idle" | cut -c1-300)"
  [ "$(restarts idle)" = 0 ] || fail "idle: the superseded pipeline started again"
  # The next one reads the tables.
  consumer_start idle2
  said idle2 "snapshot done" 60 || fail "idle: the tables were not read by the next pipeline"
  caught_up 60 || fail "idle: the next pipeline did not catch up"
  check state state || fail "idle: the state differs: $(line state state)"
  check snapshot snapshot || fail "idle: the snapshot is not in order: $(line snapshot snapshot)"
  consumer_stop idle2
  pass "idle: with idle advances an hour apart and no check, a pipeline ran on for 15 s after tables were asked for; with a check every 3 s it ended as superseded after ${took} s, and the next one read the tables"
  pass "idle: $(line state state)"
}

# The sink's position and the tables that wait, as `cdc status` gives them: the way to
# ask a Kafka sink without reading its topics here.
kcaught_up() { # seconds
  target=$(q "SELECT pg_current_wal_lsn()")
  for _ in $(seq 1 "$1"); do
    "$bin/cdc" status >"$logs/k.status" 2>/dev/null || :
    at=$(sed -n 's/^sink .* position=\([^ ]*\) .*/\1/p' "$logs/k.status")
    if [ "$(q "SELECT '${at:-0/0}'::pg_lsn >= '$target'::pg_lsn")" = t ] &&
      ! grep -q "snapshot=pending\|snapshot=copying" "$logs/k.status"; then return 0; fi
    alive || return 1
    [ "$(restarts "$cname")" -lt 5 ] || return 1
    sleep 1
  done
  return 1
}
# copy NAME: `verifier kafka` reads the sink and stores the copy the comparisons read.
copy() { "$bin/verifier" kafka >"$logs/$1.out" 2>"$logs/$1.err"; }

part_kafka() {
  load="load --seed $LOAD_SEED --sessions $LOAD_SESSIONS --transactions $LOAD_TRANSACTIONS --big-rows $LOAD_BIG_ROWS --two-phase"
  broker_start || fail "kafka: the broker did not start"
  ops_pair -c logical_decoding_work_mem=64kB -c max_prepared_transactions=20 -c deadlock_timeout=100ms ||
    fail "kafka: databases did not start"
  export CDC_SINK_URL=kafka://$KAFKA_BROKERS/ops CDC_KAFKA_PARTITIONS=3
  export VERIFIER_KAFKA_URL=$CDC_SINK_URL
  "$bin/cdc" setup sink >"$logs/kafka.setup" 2>&1 || fail "kafka: the sink was not set up"
  # shellcheck disable=SC2086
  CDC_PUBLICATION=$OPS_PUB "$bin/producer" $load --run 1 --journal "$logs/kjournal1" >"$logs/kload1" 2>"$logs/kload1.err" || fail "kafka: run 1 failed"
  # Run 2 must outlast the opening of the sink and the slot's creation.
  # shellcheck disable=SC2086
  CDC_PUBLICATION=$OPS_PUB "$bin/producer" $load --run 2 --pause-ms 100 --journal "$logs/kjournal2" >"$logs/kload2" 2>"$logs/kload2.err" &
  lp=$!
  pids="$pids $lp"
  sleep 2
  consumer_start kafka
  said kafka "snapshot done" 300 || fail "kafka: the snapshot was not finished"
  wait "$lp" || fail "kafka: run 2 failed"
  kcaught_up 300 || {
    if docker logs "$C" 2>&1 | grep -Eq "$UNDECODABLE"; then return 75; fi
    fail "kafka: the pipeline did not catch up after run 2"
  }
  committed=$(metric cdc_rows_committed_total)
  reads=$(page /metrics | awk '/^cdc_snapshot_rows_total\{/ { sum += $2 } END { print sum + 0 }')
  consumer_stop kafka
  # Stopped, the sink can be read: the sums of the pipeline against what the topics hold.
  copy kafka1 || fail "kafka: after run 2 the verifier reports $(line kafka1 kafka || tail -n 1 "$logs/kafka1.err")"
  streamed=$(qs "SELECT count(*) FROM row_events WHERE event_index < 4294967296")
  [ "$committed" = "$streamed" ] || fail "kafka: cdc_rows_committed_total was $committed, the sink holds $streamed events of the stream"
  [ "$reads" = "$(ops READ)" ] || fail "kafka: cdc_snapshot_rows_total added up to $reads, the sink holds $(ops READ) READ events"
  tables=$(qs "SELECT count(*) FROM row_snapshots")
  # Run 3: the pipeline is killed in it and started again.
  check kreference reference start || fail "kafka: the reference slot was not created"
  consumer_start kafka2
  sleep 3
  # shellcheck disable=SC2086
  CDC_PUBLICATION=$OPS_PUB "$bin/producer" $load --run 3 --pause-ms 5 --journal "$logs/kjournal3" >"$logs/kload3" 2>"$logs/kload3.err" &
  lp=$!
  pids="$pids $lp"
  sleep 3
  kill -9 "$cp"
  wait "$cp" 2>/dev/null || :
  consumer_start kafka3
  wait "$lp" || fail "kafka: run 3 failed"
  kcaught_up 300 || fail "kafka: the pipeline did not catch up after run 3"
  [ "$(restarts kafka3)" = 0 ] || fail "kafka: the pipeline restarted: $(grep restarting "$logs/kafka3" | head -1 | cut -c1-300)"
  consumer_stop kafka3
  # Stopped: nobody reads the slot, which is the one thing that needs attention.
  src=$(status kstopped)
  [ "$src" = 1 ] || fail "kafka: \`cdc status\` of a stopped pipeline ended with $src"
  has kstopped "^sink type=kafka initialised=true .* owner=[0-9a-f]*-[0-9]* generation=[0-9]*$" || fail "kafka: the sink's line is: $(grep '^sink ' "$logs/kstopped.status")"
  has kstopped "^table name=public.orders published=true select=true snapshot=done snapshot_lsn=" || fail "kafka: the snapshot of a table is not shown"
  [ "$(grep -c '^attention' "$logs/kstopped.status")" = 1 ] || fail "kafka: a stopped pipeline needs attention for: $(grep '^attention' "$logs/kstopped.status")"
  copy kafka || fail "kafka: the verifier reports $(line kafka kafka || tail -n 1 "$logs/kafka.err")"
  check kstate state || fail "kafka: the state differs: $(line kstate state)"
  check ksnapshot snapshot || fail "kafka: the snapshot is not in order"
  check kevents events --wait 0 || fail "kafka: the events of run 3 differ from the reference: $(line kevents events)"
  check kjournal12 journal --before-snapshot "$logs/kjournal1" "$logs/kjournal2" || fail "kafka: runs 1 and 2 differ from their journals"
  check kjournal3 journal "$logs/kjournal3" || fail "kafka: run 3 differs from its journal"
  check kschemas schemas "$logs/kjournal3" || fail "kafka: the record of the schemas is not right"
  # The sink in use is not a new sink for a pipeline with another slot's name.
  for cmd in "--once" "setup sink" "status" "snapshot --all"; do
    # shellcheck disable=SC2086
    if CDC_SLOT=other_slot "$bin/cdc" $cmd >"$logs/kafka.other" 2>&1; then fail "kafka: \`cdc $cmd\` ran on the sink of another slot"; fi
    grep -q "a sink belongs to one slot" "$logs/kafka.other" || fail "kafka: \`cdc $cmd\` on the sink of another slot failed for another reason: $(tail -n 2 "$logs/kafka.other" | cut -c1-300)"
  done
  [ "$(q "SELECT count(*) FROM pg_replication_slots WHERE slot_name = 'other_slot'")" = 0 ] || fail "kafka: a refused command created a slot"
  copy kafka.after || fail "kafka: after the refused commands the verifier reports $(line kafka.after kafka || tail -n 1 "$logs/kafka.after.err")"
  [ "$(line kafka kafka)" = "$(line kafka.after kafka)" ] || fail "kafka: the refused commands changed the sink: $(line kafka.after kafka)"
  pass "kafka: slot $OPS_SLOT and publication $OPS_PUB into topics of 3 partitions: run 1 before the slot, run 2 during the snapshot of $tables tables, the pipeline killed in run 3 and started again; the sums of /metrics equal the sink ($streamed events of the stream, $reads READ)"
  pass "kafka: $(line kafka kafka)"
  pass "kafka: $(line kstate state)"
  pass "kafka: $(line ksnapshot snapshot)"
  pass "kafka: $(line kjournal12 journal)"
  pass "kafka: $(line kjournal3 journal)"
  pass "kafka: $(line kevents events)"
  pass "kafka: $(line kschemas schemas)"
  pass "kafka: \`cdc status\` reads a Kafka sink; with another slot's name, --once, setup sink, status and snapshot are refused and the sink is unchanged"
}

# tls_on CONTAINER: the server gets the certificate and takes TCP connections with TLS only.
tls_on() {
  docker cp "$tls/server.crt" "$1:/var/lib/postgresql/server.crt" >/dev/null
  docker cp "$tls/server.key" "$1:/var/lib/postgresql/server.key" >/dev/null
  docker exec -u root "$1" sh -c 'chown postgres:postgres /var/lib/postgresql/server.crt /var/lib/postgresql/server.key &&
    chmod 600 /var/lib/postgresql/server.key' || return 1
  docker exec -u postgres "$1" sh -c 'sed "s/^host /hostssl /" "$PGDATA/pg_hba.conf" >"$PGDATA/pg_hba.new" &&
    cat "$PGDATA/pg_hba.new" >"$PGDATA/pg_hba.conf" && rm "$PGDATA/pg_hba.new"' || return 1
  docker exec -i "$1" psql -XAtq -v ON_ERROR_STOP=1 -U postgres -c "ALTER SYSTEM SET ssl = on" \
    -c "ALTER SYSTEM SET ssl_cert_file = '/var/lib/postgresql/server.crt'" \
    -c "ALTER SYSTEM SET ssl_key_file = '/var/lib/postgresql/server.key'" -c "SELECT pg_reload_conf()" >/dev/null || return 1
  for _ in $(seq 1 20); do
    [ "$(docker exec -i "$1" psql -XAtq -U postgres -c "SHOW ssl")" = on ] && return 0
    sleep 1
  done
  return 1
}
# ends NAME TEXT COMMAND...: the command ends with an error that says TEXT, and without
# trying again.
ends() {
  ename=$1 etext=$2
  shift 2
  if "$@" >"$logs/$ename.out" 2>"$logs/$ename"; then fail "tls: $ename: the command succeeded"; fi
  grep -q "$etext" "$logs/$ename" || fail "tls: $ename: failed for another reason: $(tail -n 2 "$logs/$ename" | cut -c1-400)"
  if grep -q restarting "$logs/$ename"; then fail "tls: $ename: the pipeline tried again"; fi
}

# certificates: an authority, a server certificate it signed for the host localhost (and
# not for its address), and another authority, in $tls.
certificates() {
  tls=$logs/certs
  rm -rf "$tls"
  mkdir -p "$tls"
  (
    cd "$tls" || exit 1
    openssl req -x509 -newkey rsa:2048 -nodes -days 2 -subj "/CN=ops authority" -keyout ca.key -out ca.crt &&
      openssl req -x509 -newkey rsa:2048 -nodes -days 2 -subj "/CN=another authority" -keyout other.key -out other.crt &&
      openssl req -newkey rsa:2048 -nodes -subj "/CN=localhost" -keyout server.key -out server.csr &&
      printf 'subjectAltName=DNS:localhost\n' >san.cnf &&
      openssl x509 -req -in server.csr -CA ca.crt -CAkey ca.key -CAcreateserial -days 2 -extfile san.cnf -out server.crt &&
      openssl pkcs8 -topk8 -nocrypt -in server.key -out server.p8
  ) >"$logs/openssl" 2>&1
}

part_tls() {
  certificates || fail "tls: the certificates were not made"
  ops_pair || fail "tls: databases did not start"
  q "INSERT INTO orders(customer, total_cents) SELECT 'before-' || n, n FROM generate_series(1, 300) n"
  tls_on "$C" || fail "tls: the source did not turn TLS on"
  tls_on "$S" || fail "tls: the sink did not turn TLS on"
  # No password in a URL: each comes from a file only its owner may read.
  printf 'local_only\n' >"$tls/password"
  chmod 600 "$tls/password"
  full="sslmode=verify-full&sslrootcert=$tls/ca.crt"
  plain_source=$CDC_SOURCE_URL plain_sink=$CDC_SINK_URL plain_admin=$CDC_SOURCE_ADMIN_URL
  plain_vsource=$VERIFIER_SOURCE_URL plain_vsink=$VERIFIER_SINK_URL plain_vwork=$VERIFIER_WORK_URL
  source_at="postgresql://cdc_replicator@localhost:$SOURCE_PORT/row_lab"
  sink_at="postgresql://postgres@localhost:$SINK_PORT/row_sink"
  export CDC_SOURCE_URL="$source_at?$full" CDC_SOURCE_PASSWORD_FILE="$tls/password"
  export CDC_SINK_URL="$sink_at?$full" CDC_SINK_PASSWORD_FILE="$tls/password"
  # The producer and the verifier take their URLs whole.
  export CDC_SOURCE_ADMIN_URL="postgresql://postgres:local_only@localhost:$SOURCE_PORT/row_lab?$full"
  export VERIFIER_SOURCE_URL="postgresql://cdc_verifier:local_only@localhost:$SOURCE_PORT/row_lab?$full"
  export VERIFIER_SINK_URL="postgresql://postgres:local_only@localhost:$SINK_PORT/row_sink?$full"
  export VERIFIER_WORK_URL="postgresql://postgres:local_only@localhost:$SINK_PORT/row_verify?$full"

  # What must not work, before anything is written. Unencrypted: the servers refuse it.
  ends plain "no pg_hba.conf entry\|no encryption" env CDC_SOURCE_URL="$plain_source" CDC_SOURCE_PASSWORD_FILE= "$bin/cdc" --once
  # A certificate signed by an authority that is not trusted: the source, then the sink.
  ends other.source "certificate" env CDC_SOURCE_URL="$source_at?sslmode=verify-full&sslrootcert=$tls/other.crt" "$bin/cdc" --once
  "$bin/cdc" setup sink >"$logs/tls.setup" 2>&1 || fail "tls: the sink was not set up: $(tail -n 1 "$logs/tls.setup" | cut -c1-300)"
  ends other.sink "certificate" env CDC_SINK_URL="$sink_at?sslmode=verify-full&sslrootcert=$tls/other.crt" "$bin/cdc" --once
  # `cdc tap` asks the slot's position over SQL before it opens the stream: the SQL
  # connection is what refuses here too.
  ends other.tap "certificate\|TLS" env CDC_SOURCE_URL="$source_at?sslmode=verify-full&sslrootcert=$tls/other.crt" "$bin/cdc" tap --once
  # The right authority, and a host the certificate does not name.
  ends address "certificate\|IP address" env CDC_SOURCE_URL="postgresql://cdc_replicator@127.0.0.1:$SOURCE_PORT/row_lab?$full" "$bin/cdc" --once
  # What is not one of the three modes, and a file that is not there.
  ends prefer "disable, require" env CDC_SOURCE_URL="$source_at?sslmode=prefer" "$bin/cdc" --once
  ends nofile "cannot be read" env CDC_SOURCE_URL="$source_at?sslmode=verify-full&sslrootcert=$tls/none.crt" "$bin/cdc" --once
  ends verifier "certificate" env VERIFIER_SOURCE_URL="postgresql://cdc_verifier:local_only@localhost:$SOURCE_PORT/row_lab?sslmode=verify-full&sslrootcert=$tls/other.crt" "$bin/verifier" reference start
  ends producer "certificate" env CDC_SOURCE_ADMIN_URL="postgresql://postgres:local_only@localhost:$SOURCE_PORT/row_lab?sslmode=verify-full&sslrootcert=$tls/other.crt" "$bin/producer" create tls 1
  [ "$(q "SELECT count(*) FROM pg_replication_slots")" = 0 ] || fail "tls: a refused command created a slot"
  # Compared by the server: PostgreSQL 19 writes this position as 0/00000000.
  [ "$(qs "SELECT end_lsn = '0/0' AND generation = 0 FROM row_checkpoint")" = t ] || fail "tls: a refused command opened the sink"

  # The first start, a load and the comparisons, every connection encrypted and checked.
  consumer_start tls
  said tls "snapshot done" 60 || fail "tls: the first start did not finish its snapshot"
  caught_up 60 || fail "tls: the pipeline did not catch up after its snapshot"
  check tls.reference reference start || fail "tls: the reference slot was not created"
  CDC_PUBLICATION=$OPS_PUB "$bin/producer" load --seed "$LOAD_SEED" --sessions 2 --transactions 80 --big-rows 500 --run 3 \
    --journal "$logs/tjournal" >"$logs/tload" 2>"$logs/tload.err" || fail "tls: the load failed"
  caught_up 120 || fail "tls: the pipeline did not catch up after the load"
  # What the servers say about the connections they have: the stream, the pipeline's SQL
  # connections, none without TLS from outside.
  stream=$(q "SELECT count(*) FROM pg_stat_ssl s JOIN pg_stat_activity a USING (pid) WHERE a.backend_type = 'walsender' AND a.usename = 'cdc_replicator' AND s.ssl")
  [ "$stream" = 1 ] || fail "tls: the replication connection is not encrypted (walsenders with TLS: $stream)"
  open=$(q "SELECT count(*) FILTER (WHERE s.ssl) || ' ' || count(*) FILTER (WHERE NOT s.ssl) FROM pg_stat_ssl s JOIN pg_stat_activity a USING (pid) WHERE a.client_addr IS NOT NULL AND a.client_addr <> '127.0.0.1'")
  sopen=$(qs "SELECT count(*) FILTER (WHERE s.ssl) || ' ' || count(*) FILTER (WHERE NOT s.ssl) FROM pg_stat_ssl s JOIN pg_stat_activity a USING (pid) WHERE a.client_addr IS NOT NULL AND a.client_addr <> '127.0.0.1'")
  case "$open/$sopen" in
  [1-9]*" 0/"[1-9]*" 0") ;;
  *) fail "tls: connections with and without TLS: source $open, sink $sopen" ;;
  esac
  src=$(status tls.running)
  [ "$src" = 0 ] || fail "tls: \`cdc status\` ended with $src: $(grep '^attention' "$logs/tls.running.status" | head -3)"
  check tls.state state || fail "tls: the state differs: $(line tls.state state)"
  check tls.snapshot snapshot || fail "tls: the snapshot is not in order"
  check tls.events events --wait 120 || fail "tls: the events differ from the reference: $(line tls.events events)"
  check tls.journal journal "$logs/tjournal" || fail "tls: the load differs from its journal"
  check tls.schemas schemas "$logs/tjournal" || fail "tls: the record of the schemas is not right"
  [ "$(restarts tls)" = 0 ] || fail "tls: the pipeline restarted"
  consumer_stop tls
  # Encrypted without a check of the certificate.
  src=$(
    export CDC_SOURCE_URL="postgresql://cdc_replicator@127.0.0.1:$SOURCE_PORT/row_lab?sslmode=require"
    export CDC_SINK_URL="postgresql://postgres@127.0.0.1:$SINK_PORT/row_sink?sslmode=require"
    status tls.require
  )
  [ "$src" = 1 ] && has tls.require "attention no pipeline reads the slot" || fail "tls: with sslmode=require \`cdc status\` ended with $src"
  q "INSERT INTO orders(customer, total_cents) VALUES ('require', 1)"
  env CDC_SOURCE_URL="postgresql://cdc_replicator@127.0.0.1:$SOURCE_PORT/row_lab?sslmode=require" \
    CDC_SINK_URL="postgresql://postgres@127.0.0.1:$SINK_PORT/row_sink?sslmode=require" CDC_ADMIN_LISTEN= \
    "$bin/cdc" --once >"$logs/tls.require" 2>&1 || fail "tls: a run with sslmode=require failed: $(tail -n 1 "$logs/tls.require" | cut -c1-300)"
  # A password file that others may read is said, and used.
  cp "$tls/password" "$tls/open"
  chmod 644 "$tls/open"
  src=$(
    export CDC_SOURCE_PASSWORD_FILE="$tls/open"
    status tls.open
  )
  grep -q "the password file can be read by others than its owner" "$logs/tls.open.status.err" || fail "tls: a password file with mode 644 is not said"
  # No output of the pipeline holds a password: its log, `cdc config`, `cdc status`.
  "$bin/cdc" config >"$logs/tls.config" 2>&1 || fail "tls: \`cdc config\` failed"
  grep -q "sslrootcert=$tls/ca.crt" "$logs/tls.config" || fail "tls: \`cdc config\` does not show the URL"
  leaked=$(grep -l "local_only" "$logs"/tls "$logs"/tls.* "$logs"/other.* "$logs"/plain "$logs"/address "$logs"/prefer "$logs"/nofile 2>/dev/null | tr '\n' ' ')
  [ -z "$leaked" ] || fail "tls: the password is in: $leaked"
  pass "tls: both servers refuse unencrypted connections; with sslmode=verify-full and passwords from files: the first start, a load, $stream encrypted replication connection, TLS on all connections from outside (source: $open, sink: $sopen with and without)"
  pass "tls: $(line tls.state state)"
  pass "tls: $(line tls.events events)"
  pass "tls: $(line tls.journal journal)"
  pass "tls: a certificate of another authority (source, sink, `cdc tap`, verifier, producer), a host the certificate does not name, an unencrypted connection, sslmode=prefer and a missing sslrootcert end the command without a retry and without a slot; sslmode=require runs; no password in the logs, \`cdc config\` or \`cdc status\`"
  export CDC_SOURCE_URL="$plain_source" CDC_SINK_URL="$plain_sink" CDC_SOURCE_ADMIN_URL="$plain_admin"
  export VERIFIER_SOURCE_URL="$plain_vsource" VERIFIER_SINK_URL="$plain_vsink" VERIFIER_WORK_URL="$plain_vwork"
  unset CDC_SOURCE_PASSWORD_FILE CDC_SINK_PASSWORD_FILE
}

# kends NAME TEXT COMMAND...: the command fails, and its output says TEXT.
kends() {
  kname=$1 ktext=$2
  shift 2
  if "$@" >"$logs/$kname.out" 2>"$logs/$kname"; then fail "ktls: $kname: the command succeeded"; fi
  grep -qi "$ktext" "$logs/$kname" || fail "ktls: $kname: failed for another reason: $(tail -n 2 "$logs/$kname" | cut -c1-400)"
}

part_ktls() {
  certificates || fail "ktls: the certificates were not made"
  # A broker with two listeners: SECURE, published to the host, takes TLS and a password
  # (SASL_SSL, SCRAM-SHA-256); INSIDE is for the broker's own tools in the container. The
  # certificate and its key are given as text (PEM in one line), so nothing is mounted.
  inside=19092
  cat >"$tls/broker.env" <<EOF
KAFKA_NODE_ID=1
KAFKA_PROCESS_ROLES=broker,controller
KAFKA_LISTENERS=SECURE://:$KAFKA_PORT,INSIDE://:$inside,CONTROLLER://:9093
KAFKA_ADVERTISED_LISTENERS=SECURE://localhost:$KAFKA_PORT,INSIDE://localhost:$inside
KAFKA_INTER_BROKER_LISTENER_NAME=INSIDE
KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER
KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,INSIDE:PLAINTEXT,SECURE:SASL_SSL
KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093
KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1
KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1
KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1
KAFKA_AUTO_CREATE_TOPICS_ENABLE=false
KAFKA_SSL_KEYSTORE_TYPE=PEM
KAFKA_SSL_KEYSTORE_CERTIFICATE_CHAIN=$(tr '\n' ' ' <"$tls/server.crt")
KAFKA_SSL_KEYSTORE_KEY=$(tr '\n' ' ' <"$tls/server.p8")
KAFKA_SASL_ENABLED_MECHANISMS=SCRAM-SHA-256
KAFKA_LISTENER_NAME_SECURE_SCRAM___SHA___256_SASL_JAAS_CONFIG=org.apache.kafka.common.security.scram.ScramLoginModule required;
EOF
  broker_stop
  docker run -d --name "$K" -p "127.0.0.1:$KAFKA_PORT:$KAFKA_PORT" --env-file "$tls/broker.env" "$KAFKA_IMAGE" >/dev/null ||
    fail "ktls: the broker was not started"
  tool() { # a tool of the broker's distribution, through the listener INSIDE
    ktool=$1
    shift
    docker exec -i "$K" "/opt/kafka/bin/kafka-$ktool.sh" --bootstrap-server "localhost:$inside" "$@"
  }
  up=""
  for _ in $(seq 1 90); do
    tool topics --list >/dev/null 2>&1 && up=1 && break
    sleep 1
  done
  [ -n "$up" ] || { docker logs "$K" >"$logs/broker.out" 2>&1; fail "ktls: the broker did not start"; }
  tool configs --alter --add-config 'SCRAM-SHA-256=[password=kafka_only]' --entity-type users --entity-name cdc \
    >"$logs/ktls.user" 2>&1 || fail "ktls: the user was not created"
  ops_pair || fail "ktls: databases did not start"
  q "INSERT INTO orders(customer, total_cents) SELECT 'before-' || n, n FROM generate_series(1, 300) n"
  export CDC_SINK_URL="kafka://localhost:$KAFKA_PORT/secure" CDC_KAFKA_PARTITIONS=3
  export VERIFIER_KAFKA_URL=$CDC_SINK_URL
  base="broker.address.family=v4,sasl.mechanism=SCRAM-SHA-256,sasl.username=cdc"
  secure="security.protocol=sasl_ssl,ssl.ca.location=$tls/ca.crt,$base,sasl.password=kafka_only"
  # What must not work. The client says why in its own lines of the log.
  kends plain "transport" env CDC_KAFKA_CLIENT= "$bin/cdc" setup sink
  kends other "certificate verify failed" env "CDC_KAFKA_CLIENT=security.protocol=sasl_ssl,ssl.ca.location=$tls/other.crt,$base,sasl.password=kafka_only" "$bin/cdc" setup sink
  kends password "authentication" env "CDC_KAFKA_CLIENT=security.protocol=sasl_ssl,ssl.ca.location=$tls/ca.crt,$base,sasl.password=wrong" "$bin/cdc" setup sink
  [ -z "$(tool topics --list 2>/dev/null | grep '^secure\.' || :)" ] || fail "ktls: a refused setup created topics"
  export CDC_KAFKA_CLIENT="$secure" VERIFIER_KAFKA_CLIENT="$secure"
  "$bin/cdc" setup sink >"$logs/ktls.setup" 2>&1 || fail "ktls: the sink was not set up: $(tail -n 2 "$logs/ktls.setup" | cut -c1-300)"
  # The first start with its snapshot, changes of the stream, a request for a table, and
  # the next start: the producer, the readers and the admin client all go through SECURE.
  consumer_start ktls
  said ktls "snapshot done" 120 || fail "ktls: the first start did not finish its snapshot"
  q "INSERT INTO orders(customer, total_cents) SELECT 'stream-' || n, n FROM generate_series(1, 200) n; UPDATE orders SET status = 'paid' WHERE id % 3 = 0; DELETE FROM orders WHERE id % 7 = 0"
  kcaught_up 120 || fail "ktls: the pipeline did not catch up"
  "$bin/cdc" snapshot public.orders >"$logs/ktls.ask" 2>&1 || fail "ktls: the request for a snapshot failed: $(tail -n 1 "$logs/ktls.ask" | cut -c1-300)"
  for _ in $(seq 1 30); do
    alive || break
    sleep 1
  done
  if alive; then fail "ktls: the pipeline did not end after the request"; fi
  wait "$cp" 2>/dev/null || :
  grep -q superseded "$logs/ktls" || fail "ktls: the pipeline ended for another reason: $(tail -n 1 "$logs/ktls" | cut -c1-300)"
  consumer_start ktls2
  said ktls2 "snapshot done" 120 || fail "ktls: the table was not read again"
  kcaught_up 120 || fail "ktls: the next pipeline did not catch up"
  consumer_stop ktls2
  src=$(status ktls.stopped)
  [ "$src" = 1 ] && has ktls.stopped "^sink type=kafka initialised=true" || fail "ktls: \`cdc status\` ended with $src: $(tail -n 2 "$logs/ktls.stopped.status.err" | cut -c1-300)"
  "$bin/cdc" inspect --last 1 >"$logs/ktls.inspect" 2>"$logs/ktls.inspect.err" || fail "ktls: \`cdc inspect\` failed"
  grep -q "^secure.checkpoint" "$logs/ktls.inspect" || fail "ktls: \`cdc inspect\` shows no position record"
  # The verifier reads the same broker with its own client.
  kends verifier "transport\|disconnected\|timed out\|all brokers" env VERIFIER_KAFKA_CLIENT= "$bin/verifier" kafka
  copy ktls.kafka || fail "ktls: the verifier reports $(line ktls.kafka kafka || tail -n 1 "$logs/ktls.kafka.err")"
  check ktls.state state || fail "ktls: the state differs: $(line ktls.state state)"
  check ktls.snapshot snapshot || fail "ktls: the snapshot is not in order"
  check ktls.schemas schemas || fail "ktls: the record of the schemas is not right"
  # Every connection the broker has from outside came through SECURE; the passwords are
  # in no output.
  "$bin/cdc" config >"$logs/ktls.config" 2>&1 || fail "ktls: \`cdc config\` failed"
  grep -q "sasl.password" "$logs/ktls.config" || fail "ktls: \`cdc config\` does not name the client's settings"
  leaked=$(grep -l "kafka_only\|local_only" "$logs"/ktls "$logs"/ktls2 "$logs"/ktls.* "$logs"/plain "$logs"/other "$logs"/password "$logs"/verifier 2>/dev/null | tr '\n' ' ')
  [ -z "$leaked" ] || fail "ktls: a password is in: $leaked"
  pass "ktls: a broker with TLS and SCRAM-SHA-256: setup, the first start with its snapshot, changes, a request for a table and the next start, \`cdc status\`, \`cdc inspect\`, and the verifier with its own client"
  pass "ktls: $(line ktls.kafka kafka)"
  pass "ktls: $(line ktls.state state)"
  pass "ktls: $(line ktls.snapshot snapshot)"
  pass "ktls: no encryption, a certificate of another authority and a wrong password are refused (setup); no encryption is refused to the verifier; no password in the logs or \`cdc config\`"
  unset CDC_KAFKA_CLIENT VERIFIER_KAFKA_CLIENT
}

# online_while NAME [--kafka]: compares again and again while the load $lp runs. After the
# second comparison the pipeline is killed and started again. Counts in `made` the
# comparisons that were made, in `unmade` those that could not be (exit code 2: a table
# changed under each of five snapshots, or the sink did not come), and in `busy` those
# whose boundary had transactions running at it or events after it.
online_while() {
  wname=$1
  shift
  made=0 unmade=0 busy=0 round=0
  while kill -0 "$lp" 2>/dev/null; do
    round=$((round + 1))
    orc=0
    "$bin/verifier" state --online --wait 90 "$@" >"$logs/$wname.$round.out" 2>"$logs/$wname.$round.err" || orc=$?
    case $orc in
    0)
      made=$((made + 1))
      if grep -q "^boundary .* running=[1-9]\|^boundary .* events_after=[1-9]" "$logs/$wname.$round.out"; then busy=$((busy + 1)); fi
      ;;
    2) unmade=$((unmade + 1)) ;;
    *) fail "$wname: comparison $round, made while the source was written to, differs: $(grep '^boundary \|^state \|^kafka ' "$logs/$wname.$round.out" | tr '\n' ' ')" ;;
    esac
    if [ "$round" = 2 ]; then
      kill -9 "$cp"
      wait "$cp" 2>/dev/null || :
      consumer_start "$wname.again"
    fi
  done
  wait "$lp" || fail "$wname: the load failed"
  [ "$round" -gt 2 ] || fail "$wname: the load ended after $round comparisons, before the pipeline was killed"
  [ "$made" -ge 3 ] || fail "$wname: only $made of $round comparisons could be made: $(tail -n 1 "$logs/$wname.$round.err" | cut -c1-300)"
  [ "$busy" -ge 1 ] || fail "$wname: no comparison was cut where transactions were running or events followed"
}
part_online() {
  load="load --seed $LOAD_SEED --sessions $LOAD_SESSIONS --big-rows $LOAD_BIG_ROWS --two-phase"
  ops_pair -c logical_decoding_work_mem=64kB -c max_prepared_transactions=20 -c deadlock_timeout=100ms ||
    fail "online: databases did not start"
  "$bin/cdc" setup sink >"$logs/online.setup" 2>&1 || fail "online: the sink was not set up"
  # shellcheck disable=SC2086
  CDC_PUBLICATION=$OPS_PUB "$bin/producer" $load --transactions "$LOAD_TRANSACTIONS" --run 1 --journal "$logs/ojournal1" >"$logs/oload1" 2>"$logs/oload1.err" || fail "online: run 1 failed"
  consumer_start online
  said online "snapshot done" 300 || fail "online: the snapshot was not finished"
  caught_up 300 || {
    if docker logs "$C" 2>&1 | grep -Eq "$UNDECODABLE"; then return 75; fi
    fail "online: the pipeline did not catch up after its snapshot"
  }
  # shellcheck disable=SC2086
  CDC_PUBLICATION=$OPS_PUB "$bin/producer" $load --transactions "$ONLINE_TRANSACTIONS" --run 2 --pause-ms "$ONLINE_PAUSE_MS" --journal "$logs/ojournal2" >"$logs/oload2" 2>"$logs/oload2.err" &
  lp=$!
  pids="$pids $lp"
  sleep 1
  online_while online
  caught_up 300 || {
    if docker logs "$C" 2>&1 | grep -Eq "$UNDECODABLE"; then return 75; fi
    fail "online: the pipeline did not catch up after the load"
  }
  check ostate state || fail "online: with the writes stopped the state differs: $(line ostate state)"
  check ojournal journal "$logs/ojournal2" || fail "online: run 2 differs from its journal"
  consumer_stop online.again
  pass "online: $made comparisons made while the load ran ($unmade could not be made), the pipeline killed after the second; $busy cut where transactions were running or events followed; none differs"
  pass "online: the last one: $(grep '^boundary ' "$logs/online.$round.out" || :) $(grep '^state ' "$logs/online.$round.out" || :)"
  pass "online: afterwards, with the writes stopped: $(line ostate state)"
  pair_stop

  # The same into Kafka, where a transaction is open most of the time.
  broker_start || fail "online: the broker did not start"
  ops_pair -c logical_decoding_work_mem=64kB -c max_prepared_transactions=20 -c deadlock_timeout=100ms ||
    fail "online: databases did not start"
  export CDC_SINK_URL=kafka://$KAFKA_BROKERS/online CDC_KAFKA_PARTITIONS=3
  export VERIFIER_KAFKA_URL=$CDC_SINK_URL
  "$bin/cdc" setup sink >"$logs/konline.setup" 2>&1 || fail "online: the Kafka sink was not set up"
  # shellcheck disable=SC2086
  CDC_PUBLICATION=$OPS_PUB "$bin/producer" $load --transactions "$LOAD_TRANSACTIONS" --run 1 --journal "$logs/kojournal1" >"$logs/koload1" 2>"$logs/koload1.err" || fail "online: run 1 failed (Kafka)"
  consumer_start konline
  said konline "snapshot done" 300 || fail "online: the snapshot into Kafka was not finished"
  kcaught_up 300 || {
    if docker logs "$C" 2>&1 | grep -Eq "$UNDECODABLE"; then return 75; fi
    fail "online: the pipeline did not catch up after its snapshot (Kafka)"
  }
  # shellcheck disable=SC2086
  CDC_PUBLICATION=$OPS_PUB "$bin/producer" $load --transactions "$ONLINE_TRANSACTIONS" --run 2 --pause-ms "$ONLINE_PAUSE_MS" --journal "$logs/kojournal2" >"$logs/koload2" 2>"$logs/koload2.err" &
  lp=$!
  pids="$pids $lp"
  sleep 1
  online_while konline --kafka
  kcaught_up 300 || {
    if docker logs "$C" 2>&1 | grep -Eq "$UNDECODABLE"; then return 75; fi
    fail "online: the pipeline did not catch up after the load (Kafka)"
  }
  consumer_stop konline.again
  copy kostate.kafka || fail "online: stopped, the verifier reports $(line kostate.kafka kafka || tail -n 1 "$logs/kostate.kafka.err")"
  check kostate state || fail "online: with the writes stopped the state differs (Kafka): $(line kostate state)"
  check kojournal journal "$logs/kojournal2" || fail "online: run 2 differs from its journal (Kafka)"
  pass "online: Kafka: $made comparisons made while the load ran ($unmade could not be made), the pipeline killed after the second; $busy cut where transactions were running or events followed; none differs"
  pass "online: Kafka: the last one: $(grep '^kafka ' "$logs/konline.$round.out" || :)"
  pass "online: Kafka: the last one: $(grep '^boundary ' "$logs/konline.$round.out" || :) $(grep '^state ' "$logs/konline.$round.out" || :)"
  pass "online: Kafka: afterwards, with the writes stopped: $(line kostate state)"
  broker_stop
}

cargo build --locked --workspace --bins 2>&1 | tail -n 1
for part in $ONLY; do
  case $part in
  config | metrics | status | idle | tls | ktls) "part_$part" ;;
  # Again, with a fresh source, when the source server itself ended.
  names | kafka | online)
    for attempt in 1 2 3 4; do
      rc=0
      "part_$part" || rc=$?
      [ "$rc" = 0 ] && break
      [ "$rc" = 75 ] && [ "$attempt" -lt 4 ] || fail "$part: the source server could not decode the WAL of its slot, $attempt times"
      echo "NOTE  $part: the source server could not decode the WAL of its slot (attempt $attempt): $(docker logs "$C" 2>&1 | grep -m1 -Eo "($UNDECODABLE).*" | cut -c1-120); the part is run again"
      kill -9 "$cp" 2>/dev/null || :
      wait "$cp" 2>/dev/null || :
      pair_stop
    done
    ;;
  *) fail "unknown part: $part" ;;
  esac
  for p in $pids; do kill -9 "$p" 2>/dev/null || :; done
  pids=""
done
echo "ALL PASS: $ONLY"
