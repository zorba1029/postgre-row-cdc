#!/bin/sh
# Where the pipeline's time goes (notes/v0.9-spec.md 3.2): release binaries on a backlog,
# with the times of the stages summed (CDC_STAGE_TIMES=1). Results of the recorded runs:
# notes/measurement.md.
# Uses its own throw-away containers on ports 55581 (source), 55582 (a PostgreSQL sink),
# 55583 and 55588 (proxies of the two), 55584 (Toxiproxy's API), 55585-55587 (broker; 55587
# is its proxy); the lab is not touched.
#   SINKS="pg kafka"                 the sinks to measure
#   RTTS="0 20"                      round trips added between the pipeline and each server,
#                                    in ms, through Toxiproxy (0: no proxy)
#   LOADS="small big wide snapshot"  the backlogs:
#     small     SMALL_TX=50000    single-row transactions
#     big       BIG_ROWS=500000   one transaction of this many rows
#     wide      WIDE_ROWS=100000  one transaction of rows with 30 columns and 700 bytes
#     snapshot  SNAP_ROWS=1000000 a first start without a slot on a table of this many rows
#   KEEP_LOGS=   not empty: the pipeline's logs stay in target/stages-logs
#   STAGE_TIMES=0  the stages are not measured, and only `process seconds` is printed: what
#                  measuring costs is the difference to a run with it
#   PROFILE=     seconds: each run is also sampled that long by /usr/bin/sample (macOS), from
#                its first second on; the call trees stay in target/stages-profiles. A run
#                that is sampled is slower: do not take its times
# Each backlog is written while no pipeline runs and then stored by one `cdc --once`. The
# line `stages` that run logs for its phase gives the times; `process seconds` is the
# whole run of the program by this machine's clock. The percentages are of the phase without
# its beginning and end, which do not grow with the rows (opening and closing).
set -eu
C=pg-row-cdc-stages
K=$C-broker
SOURCE_PORT=55581
SINK_PORT=55582
PROXY_SOURCE_PORT=55583
API_PORT=55584
KAFKA_PORT=55585
PG_PROXY_PORT=55588
PROXY_SINK_PORT=$PG_PROXY_PORT
SINKS=${SINKS:-"pg kafka"}
RTTS=${RTTS:-"0 20"}
LOADS=${LOADS:-"small big wide snapshot"}
SMALL_TX=${SMALL_TX:-50000}
BIG_ROWS=${BIG_ROWS:-500000}
WIDE_ROWS=${WIDE_ROWS:-100000}
SNAP_ROWS=${SNAP_ROWS:-1000000}
bin=./target/release
. scripts/broker.sh
. scripts/pair.sh
# Never unset: without it the programs would use the lab of compose.yaml.
pg_sink=$CDC_SINK_URL
work=target/stages-logs
rm -rf "$work"
mkdir -p "$work"
proxied=""

die() {
  echo "FAIL  $*"
  exit 1
}
cleanup() {
  broker_stop
  [ -z "$proxied" ] || proxy_stop
  pair_stop
  [ -n "${KEEP_LOGS:-}" ] || rm -rf "$work"
}
trap cleanup EXIT
now() { perl -MTime::HiRes=time -e 'printf "%.3f\n", time'; }
out() { printf 'RESULT\t%s\t%s\n' "$1" "$2"; }

# fresh SINK RTT [SETUP]: a new source and a new sink of that kind, and the URLs the
# pipeline uses (through the proxies when a round trip is added).
fresh() {
  [ -z "$proxied" ] || proxy_stop
  proxied=""
  broker_stop
  export CDC_SINK_URL=$pg_sink
  unset VERIFIER_KAFKA_URL
  PAIR_SETUP=${3:-setup}
  if [ "$1" = kafka ]; then
    broker_start || die "the broker did not start"
    export CDC_SINK_URL=kafka://$KAFKA_BROKERS/stages
    export VERIFIER_KAFKA_URL=$CDC_SINK_URL
    PROXY_SINK_PORT=$KAFKA_PROXIED
  else
    PROXY_SINK_PORT=$PG_PROXY_PORT
  fi
  pair_start >"$work/setup" 2>&1 || die "databases did not start: $(tail -1 "$work/setup")"
  pipe_source=$CDC_SOURCE_URL
  pipe_sink=$CDC_SINK_URL
  [ "$2" != 0 ] || return 0
  proxy_start || die "the proxies did not start"
  proxied=yes
  pipe_source=postgresql://cdc_replicator:local_only@127.0.0.1:$PROXY_SOURCE_PORT/row_lab
  if [ "$1" = kafka ]; then
    # The proxy named sink leads to the broker's second listener.
    docker network connect "$N" "$K"
    api POST /proxies/sink "{\"upstream\":\"$K:$KAFKA_INNER\"}" || die "the proxy of the broker was not set"
    pipe_sink=kafka://127.0.0.1:$KAFKA_PROXIED/stages
  else
    pipe_sink=postgresql://postgres:local_only@127.0.0.1:$PG_PROXY_PORT/row_sink
  fi
  for side in source sink; do
    toxic "$side" late-up latency upstream "{\"latency\":$(($2 / 2))}"
    toxic "$side" late-down latency downstream "{\"latency\":$(($2 / 2))}"
  done
}

# measure LABEL PHASE ROWS: one `cdc --once` on what is waiting, and what its line `stages`
# of that phase says.
measure() {
  log=$work/$(echo "$1" | tr ' =' '__').log
  t0=$(now)
  CDC_SOURCE_URL=$pipe_source CDC_SINK_URL=$pipe_sink CDC_STAGE_TIMES=${STAGE_TIMES:-1} CDC_STATS_SECS=0 \
    "$bin/cdc" --once >"$log" 2>&1 &
  pipeline=$!
  if [ -n "${PROFILE:-}" ]; then
    mkdir -p target/stages-profiles
    sleep 1
    sample "$pipeline" "$PROFILE" -file "target/stages-profiles/$(basename "$log" .log).txt" >/dev/null 2>&1 || :
  fi
  wait "$pipeline" || die "$1: the pipeline failed: $(grep -v ' stored ' "$log" | tail -1)"
  t1=$(now)
  if [ "${STAGE_TIMES:-1}" = 0 ]; then
    out "$1: process seconds, stages not measured" "$(echo "$t0 $t1" | awk '{printf "%.2f", $2 - $1}')"
    return 0
  fi
  grep " stages phase=$2 " "$log" | tail -1 | python3 -c "
import sys
label, wanted, t0, t1 = sys.argv[1], int(sys.argv[2]), float(sys.argv[3]), float(sys.argv[4])
line = sys.stdin.read().strip()
if not line:
    sys.exit('no line of stages')
f = {}
for word in line.replace('times=', '').split():
    name, _, value = word.partition('=')
    f[name] = value
t = {name: float(f[name]) for name in
     ('seconds', 'waited', 'source', 'mailbox', 'write', 'commit', 'drain', 'close', 'prepare', 'shut',
      'decode', 'encode', 'exchange', 'finish')}
rows = int(f['rows']) + int(f['snapshot_rows'])
if rows < wanted:
    sys.exit('%d rows stored, %d expected' % (rows, wanted))
# Without what does not grow with the rows. In the stream: the closing of the source (the
# client reports the last position at its own interval, a wait of up to a second) and of
# the sink. Before it: opening the sink, creating the slot and taking the snapshot, and
# closing the connections at the end.
if f['phase'] == 'streaming':
    apart = t['close'] + t['shut']
else:
    apart = t['prepare'] + t['shut']
phase = t['seconds'] - apart
def out(what, value):
    print('RESULT\t%s: %s\t%s' % (label, what, value))
def part(seconds):
    return '%.3f (%.0f%%)' % (seconds, 100 * seconds / phase)
out('process seconds', '%.2f' % (t1 - t0))
out('seconds of the phase, without its beginning and end / rows / rows per second',
    '%.3f / %d / %d' % (phase, rows, rows / phase))
out('seconds of its beginning and end', '%.3f' % apart)
out('transactions / commits', '%s / %s' % (f['transactions'], f['commits']))
if f['phase'] == 'streaming':
    receiver = t['source'] + t['waited'] + t['drain'] - t['shut']
    out('receiver: waits for the source', part(t['source']))
    out('receiver:   of it decoding', part(t['decode']))
    out('receiver: waits for room in the mailbox', part(t['waited']))
    out('receiver: has stopped reading and waits for the sink actor', part(t['drain'] - t['shut']))
    out('receiver: accounted for', '%.0f%%' % (100 * receiver / phase))
    out('sink actor: waits for the mailbox', part(t['mailbox']))
else:
    out('reader: waits for the next piece', part(t['source']))
out('sink actor: writes', part(t['write']))
out('sink actor:   of it encoding', part(t['encode']))
out('sink actor: commits', part(t['commit']))
out('sink actor:   of writes and commits, exchanges with the store', part(t['exchange']))
out('sink actor:   of commits, the store\'s commit', part(t['finish']))
if f['phase'] == 'streaming':
    actor = t['mailbox'] + t['write'] + t['commit']
else:
    actor = t['source'] + t['write'] + t['commit']
out('sink actor: accounted for', '%.0f%%' % (100 * actor / phase))
" "$1" "$3" "$t0" "$t1" || die "$1: the line of stages could not be read"
}

cargo build --release --locked --workspace --bins
for sink in $SINKS; do
  for rtt in $RTTS; do
    streams=""
    for load in $LOADS; do [ "$load" = snapshot ] || streams="$streams $load"; done
    if [ -n "$streams" ]; then
      fresh "$sink" "$rtt"
      # The first run of a sink opens connections and, in Kafka, creates topics.
      q "INSERT INTO orders(customer,total_cents) VALUES ('warm', 0)"
      measure "$sink rtt=$rtt warm" streaming 1 >/dev/null
    fi
    for load in $streams; do
      case $load in
        small)
          q "DO \$\$ BEGIN FOR i IN 1..$SMALL_TX LOOP
               INSERT INTO orders(customer,total_cents) VALUES ('small', i); COMMIT;
             END LOOP; END \$\$"
          measure "$sink rtt=$rtt small ($SMALL_TX single-row transactions)" streaming "$SMALL_TX"
          ;;
        big)
          q "INSERT INTO orders(customer,total_cents) SELECT 'big', g FROM generate_series(1,$BIG_ROWS) g"
          measure "$sink rtt=$rtt big (one transaction of $BIG_ROWS rows)" streaming "$BIG_ROWS"
          ;;
        wide)
          # 30 columns: integers, numerics, times, short texts and one long text.
          q "CREATE TABLE stage_wide(id bigint PRIMARY KEY,
               i1 int, i2 int, i3 int, i4 int, i5 int, i6 bigint, i7 bigint, i8 bigint, i9 bigint, i10 bigint,
               n1 numeric(12,2), n2 numeric(12,2), n3 numeric(12,2), n4 numeric(12,2), n5 numeric(12,2),
               t1 timestamptz, t2 timestamptz, t3 timestamptz, t4 timestamptz, t5 timestamptz,
               s1 text, s2 text, s3 text, s4 text, s5 text, s6 text, s7 text, s8 text, note text);
             ALTER PUBLICATION row_lab_pub ADD TABLE stage_wide;
             GRANT SELECT ON stage_wide TO cdc_replicator, cdc_verifier"
          # A table that is published after the first start gets no snapshot; its changes
          # are delivered (the pipeline says so once).
          q "INSERT INTO stage_wide SELECT g, g, g+1, g+2, g+3, g+4, g*10, g*11, g*12, g*13, g*14,
               g/7.0, g/11.0, g/13.0, g/17.0, g/19.0,
               now(), now() - interval '1 day', now() - interval '2 days', now() + interval '1 hour', now(),
               md5(g::text), md5((g+1)::text), md5((g+2)::text), md5((g+3)::text),
               'short', 'text', md5((g+4)::text), md5((g+5)::text), repeat(md5(g::text), 12)
             FROM generate_series(1,$WIDE_ROWS) g"
          measure "$sink rtt=$rtt wide (one transaction of $WIDE_ROWS rows of 30 columns)" streaming "$WIDE_ROWS"
          ;;
        *) die "unknown load $load" ;;
      esac
    done
    case " $LOADS " in
      *" snapshot "*)
        fresh "$sink" "$rtt" "setup --no-slot"
        q "INSERT INTO orders(customer,total_cents) SELECT 'snap', g FROM generate_series(1,$SNAP_ROWS) g"
        measure "$sink rtt=$rtt snapshot (a table of $SNAP_ROWS rows)" snapshot "$SNAP_ROWS"
        ;;
    esac
  done
done
echo DONE
