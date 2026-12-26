#!/bin/sh
# Precheck Q2 of Phase 9 (notes/v0.9-spec.md 8): three Kafka nodes (KRaft, each controller and
# broker) started by plain `docker run`, and what they do when nodes are killed.
#
#   sh experiments/v09-precheck/q2-cluster/run.sh            every part
#   ONLY="ready find" sh experiments/v09-precheck/q2-cluster/run.sh
#
# Parts: ready (how long until the cluster answers, memory), layout (replication of new and
# internal topics, the addresses seen from the host), find (leader and transaction
# coordinator), kill (the leader of a partition killed and started again), two (two of three
# nodes down), heap (start time and memory with the image's own heap).
# Needs docker, python3, perl. Uses only containers pg-row-cdc-q2-k1..k3, the network
# pg-row-cdc-q2-net and the ports 55551-55553 on 127.0.0.1, and removes them at the end
# (KEEP=1: leaves them). Prints lines beginning with RESULT.
set -u
cd "$(dirname "$0")" || exit 1
. ./cluster.sh

ONLY=${ONLY:-ready layout find kill two heap}
OUT=${TMPDIR:-/tmp}/q2-cluster.$$
mkdir -p "$OUT"
failed=0

finish() {
  [ "${KEEP:-0}" = 1 ] || cluster_stop
  rm -rf "$OUT"
}
trap finish EXIT
trap 'exit 1' INT TERM

wanted() { case " $ONLY " in *" $1 "*) return 0 ;; esac; return 1; }
fail() { echo "FAIL  $*"; failed=1; }
ask() { n=$1; shift; python3 ./ask.py "127.0.0.1:$(port "$n")" "$@"; }
# other N: the nodes that are not N.
other() { for o in $NODES; do [ "$o" = "$1" ] || printf '%s ' "$o"; done; }
memory() {
  docker stats --no-stream --format '{{.Name}}={{.MemUsage}}' $(for n in $NODES; do node "$n"; done) |
    sed -e "s/$PREFIX-//" -e 's/ \/ .*//' | sort | paste -sd' ' -
}

# produce VIA TOPIC COUNT [PROPERTY...]: records of 100 bytes with acks=all, through node VIA.
# Prints the tool's output; the last line says how many were sent. The tool is ended after
# LIMIT seconds (default 120) with a line that says so: a producer can wait without an error
# and without an end (see the case `fresh` of the part `two`).
produce() {
  via=$1 topic=$2 count=$3
  shift 3
  docker exec -i "$(node "$via")" timeout "${LIMIT:-120}" /opt/kafka/bin/kafka-producer-perf-test.sh \
    --bootstrap-server "$(node "$via"):19092" --topic "$topic" --num-records "$count" --record-size 100 \
    --throughput -1 --command-property acks=all "$@" 2>&1
  [ $? -lt 124 ] || echo "org.apache.kafka.NoException: the producer was still waiting after ${LIMIT:-120} s and was ended"
}

# errors FILE: the distinct errors in a producer's output, the most frequent first.
errors() {
  grep -o 'org\.apache\.kafka[A-Za-z.]*Exception.*' "$1" | sed 's/[0-9][0-9]* ms has passed/N ms has passed/' |
    sort | uniq -c | sort -rn | head -n 3 | sed 's/^ *\([0-9]*\) /\1x /' | paste -sd'|' -
}

# codes FILE: the error codes of the broker's answers that the producer tried again after (it
# logs them as warnings), with how often.
codes() {
  grep -o 'retrying.*Error: [A-Z_]*' "$1" | sed 's/.*Error: //' | sort | uniq -c | sed 's/^ *\([0-9]*\) /\1x /' | paste -sd',' -
}

# count TOPIC: the records a consumer reads from partition 0, which it reads from the leader.
count() {
  kafka console-consumer --topic "$1" --partition 0 --offset earliest --timeout-ms 6000 2>/dev/null | wc -l | tr -d ' '
}

# wait_state VIA TOPIC SECONDS TEST: until `leader isr` of partition 0, as node VIA tells the
# host, passes the test (a shell function given the two). Prints the milliseconds it took.
wait_state() {
  ws_start=$(now_ms)
  ws_end=$((ws_start + $3 * 1000))
  while [ "$(now_ms)" -lt "$ws_end" ]; do
    # shellcheck disable=SC2046
    if st=$(ask "$1" leader "$2" 0 2>/dev/null) && "$4" $st; then
      echo $(($(now_ms) - ws_start))
      return 0
    fi
    sleep 0.1
  done
  echo timeout
  return 1
}
full() { [ "$2" != "${2#*,*,}" ]; }                    # three replicas in sync
led_by_other() { [ "$1" -ge 0 ] && [ "$1" != "$KILLED" ]; }
two_in_sync() { [ "$2" != "${2#*,}" ] && ! full "$@"; }

# preferred: every partition led by the first of its replicas again, as after the start.
preferred() {
  kafka leader-election --election-type PREFERRED --all-topic-partitions >/dev/null 2>&1 || :
}

# settle: the three brokers registered, the test topics fully in sync and led as created.
settle() {
  cluster_wait || return 1
  for n in $NODES; do wait_state 1 "q2.l$n" 120 full >/dev/null || return 1; done
  preferred
  for n in $NODES; do
    [ "$(leader "q2.l$n" 0)" = "$n" ] || { sleep 3; preferred; }
  done
}

topics() {
  # q2.lN: one partition whose first replica, and so its leader after the start, is node N.
  kafka topics --create --if-not-exists --topic q2.l1 --replica-assignment 1:2:3 >/dev/null
  kafka topics --create --if-not-exists --topic q2.l2 --replica-assignment 2:3:1 >/dev/null
  kafka topics --create --if-not-exists --topic q2.l3 --replica-assignment 3:1:2 >/dev/null
}

# ---------------------------------------------------------------------------------------------
start_ms=$(now_ms)
cluster_start || exit 1
for n in $NODES; do
  node_wait "$n" || exit 1
  eval "answer_$n=$(($(now_ms) - start_ms))"
done
cluster_wait || exit 1
ready_ms=$(($(now_ms) - start_ms))
topics
topics_ms=$(($(now_ms) - start_ms))

if wanted ready; then
  # The broker's own word: the time from the container's start to "Kafka Server started".
  for n in $NODES; do
    began=$(docker inspect -f '{{.State.StartedAt}}' "$(node "$n")")
    line=$(docker logs "$(node "$n")" 2>&1 | grep -m 1 'Kafka Server started' | sed 's/^\[\([^]]*\)\].*/\1/')
    echo "RESULT ready node=$n container_started=$began server_started=\"$line\" answers_after_ms=$(eval echo \$answer_$n)"
  done
  echo "RESULT ready image=$KAFKA_IMAGE heap=\"$HEAP\" three_registered_after_ms=$ready_ms topics_created_after_ms=$topics_ms"
  echo "RESULT memory when=idle heap=\"$HEAP\" $(memory)"
fi

if wanted layout; then
  echo "RESULT layout host_sees=\"$(ask 1 brokers | paste -sd';' -)\""
  kafka topics --create --topic q2.plain --partitions 3 >/dev/null
  described=$(kafka topics --describe --topic q2.plain)
  echo "RESULT layout topic=q2.plain created_without_settings $(echo "$described" | sed -n '1s/.*\(ReplicationFactor: [0-9]*\).Configs: \(.*\)/\1 \2/p' | sed 's/: /=/')"
  echo "RESULT layout min_insync_origin=\"$(kafka configs --describe --entity-type topics --entity-name q2.plain --all 2>/dev/null | sed -n 's/.*min.insync.replicas=2 .*synonyms={\(.*\)}/\1/p')\""
  echo "RESULT layout $(kafka features describe 2>/dev/null | awk '/eligible.leader|metadata.version|transaction.version/ { printf "%s=%s ", $2, $8 }')"
  # The internal topics are created when first needed: a transaction and a consumer group.
  produce 1 q2.plain 300 --transactional-id q2-layout --transaction-duration-ms 100 >/dev/null
  kafka console-consumer --topic q2.plain --group q2-group --from-beginning --timeout-ms 5000 >/dev/null 2>&1
  for t in __transaction_state __consumer_offsets; do
    d=$(kafka topics --describe --topic "$t" 2>/dev/null)
    echo "RESULT layout topic=$t $(echo "$d" | sed -n '1s/.*PartitionCount: \([0-9]*\).ReplicationFactor: \([0-9]*\).*\(min.insync.replicas=[0-9]*\).*/partitions=\1 replication=\2 \3/p') partitions_fully_in_sync=$(echo "$d" | grep -c 'Isr: [0-9],[0-9],[0-9]')"
  done
fi

if wanted find; then
  # (a) the leader of a partition: from the host with ask.py, in the image with kafka-topics.sh.
  for n in $NODES; do
    echo "RESULT find topic=q2.l$n partition=0 leader_by_host=$(ask 1 leader "q2.l$n" 0 | cut -d' ' -f1) leader_by_tool=$(leader "q2.l$n" 0) isr=$(isr "q2.l$n" 0)"
  done
  # (b) the coordinator of a transactional.id, three ways: FindCoordinator from the host,
  # computed (the partition of __transaction_state and its leader), and kafka-transactions.sh
  # (which knows only ids that were used).
  for id in q2-txn-a q2-txn-b pg-row-cdc.some.id; do
    produce 1 q2.l1 50 --transactional-id "$id" --transaction-duration-ms 100 >/dev/null
    part=$(txn_partition "$id")
    by_tool=$(kafka transactions describe --transactional-id "$id" 2>/dev/null | awk 'NR == 2 { print $1 }')
    echo "RESULT find transactional_id=$id partition=$part leader_of_partition=$(txn_coordinator "$id") find_coordinator=$(ask 1 coordinator "$id" | cut -d' ' -f1) kafka_transactions=$by_tool"
  done
  echo "RESULT find active_controller=$(active_controller)"
fi

# kill_case NAME NODE: the leader of q2.l<NODE> is killed, written past, and started again.
kill_case() {
  kc_name=$1 KILLED=$2
  kc_topic=q2.l$KILLED
  kc_via=$(other "$KILLED" | cut -d' ' -f1)
  settle || { fail "$kc_name: the cluster did not settle"; return; }
  kc_controller=$(active_controller)
  kc_expected=$(($(count "$kc_topic") + 2000))   # other parts wrote to the topic too
  produce "$kc_via" "$kc_topic" 1000 >"$OUT/before"
  docker kill "$(node "$KILLED")" >/dev/null
  kc_elect=$(wait_state "$kc_via" "$kc_topic" 60 led_by_other)
  kc_tool_start=$(now_ms)
  # The same as kafka-topics.sh --describe says it (each call takes a second or two).
  while :; do
    kc_leader=$(leader "$kc_topic" 0 "$kc_via")
    case $kc_leader in "$KILLED" | none | '') [ $(($(now_ms) - kc_tool_start)) -gt 60000 ] && break ;; *) break ;; esac
  done
  kc_isr=$(isr "$kc_topic" 0 "$kc_via")
  kc_controller_after=$(kafka_on "$kc_via" metadata-quorum describe --status 2>/dev/null | awk '$1 == "LeaderId:" { print $2 }')
  echo "RESULT kill case=$kc_name killed=$KILLED active_controller_before=$kc_controller new_leader_after_ms=$kc_elect leader=$kc_leader isr=$kc_isr active_controller_after=$kc_controller_after"
  produce "$kc_via" "$kc_topic" 1000 >"$OUT/during"
  echo "RESULT kill case=$kc_name while_down acks=all isr=$kc_isr produced=\"$(tail -n 1 "$OUT/during" | cut -d, -f1)\" errors=\"$(errors "$OUT/during")\""
  kc_start=$(now_ms)
  docker start "$(node "$KILLED")" >/dev/null
  kc_back=$(wait_state "$kc_via" "$kc_topic" 120 full)
  node_wait "$KILLED" || fail "$kc_name: the node did not answer again"
  kc_answers=$(($(now_ms) - kc_start))
  echo "RESULT kill case=$kc_name started_again in_sync_after_ms=$kc_back answers_after_ms=$kc_answers leader=$(leader "$kc_topic" 0) isr=$(isr "$kc_topic" 0)"
  # Its data: made the leader again, it serves the records written before it was killed and
  # those written while it was down.
  preferred
  sleep 2
  kc_sizes=$(kafka log-dirs --describe --topic-list "$kc_topic" 2>/dev/null | tail -n 1 |
    python3 -c 'import json,sys; print(",".join(str(l["partitions"][0]["size"]) for b in sorted(json.load(sys.stdin)["brokers"], key=lambda b: b["broker"]) for l in b["logDirs"]))')
  kc_count=$(count "$kc_topic")
  echo "RESULT kill case=$kc_name data leader_after_preferred_election=$(leader "$kc_topic" 0) records_read_from_it=$kc_count expected=$kc_expected log_bytes_per_broker=$kc_sizes"
  [ "$kc_count" = "$kc_expected" ] || fail "$kc_name: $kc_count records, not $kc_expected"
}

if wanted kill; then
  settle
  controller=$(active_controller)
  kill_case plain "$(other "$controller" | cut -d' ' -f1)"
  settle
  kill_case controller "$(active_controller)"
fi

# two_report NAME TOPIC...: with nodes 2 and 3 down, what a producer through node 1 gets.
two_report() {
  tr_name=$1
  shift
  LIMIT=60
  for tr_topic; do
    produce 1 "$tr_topic" 20 delivery.timeout.ms=15000 request.timeout.ms=5000 max.block.ms=10000 >"$OUT/two"
    echo "RESULT two case=$tr_name topic=$tr_topic leader_as_node_1_says=$(ask 1 leader "$tr_topic" 0 2>&1 | tr ' ' '/') sent=\"$(grep 'records sent' "$OUT/two" | tail -n 1 | cut -d, -f1)\" broker_answers=\"$(codes "$OUT/two")\" errors=\"$(errors "$OUT/two")\""
  done
  produce 1 q2.l1 20 delivery.timeout.ms=15000 request.timeout.ms=5000 max.block.ms=10000 \
    --transactional-id "q2-two-$tr_name" --transaction-duration-ms 100 >"$OUT/two"
  echo "RESULT two case=$tr_name transactional topic=q2.l1 sent=\"$(grep 'records sent' "$OUT/two" | tail -n 1 | cut -d, -f1)\" broker_answers=\"$(codes "$OUT/two")\" errors=\"$(errors "$OUT/two")\""
  LIMIT=120
  echo "RESULT two case=$tr_name quorum=\"$(kafka_on 1 metadata-quorum describe --status 2>&1 | grep -m 1 -e LeaderId -e Exception | tr -s ' ' | cut -c 1-160)\""
}

two_recover() {
  tw_start=$(now_ms)
  docker start "$(node 2)" "$(node 3)" >/dev/null
  if settle; then
    tw_ms=$(($(now_ms) - tw_start))
    produce 1 q2.l1 500 >"$OUT/after1"
    produce 1 q2.l2 500 >"$OUT/after2"
    produce 1 q2.l1 100 --transactional-id "q2-two-after-$1" --transaction-duration-ms 100 >"$OUT/after3"
    echo "RESULT two case=$1 recovered_after_ms=$tw_ms then q2.l1=\"$(tail -n 1 "$OUT/after1" | cut -d, -f1)\" q2.l2=\"$(tail -n 1 "$OUT/after2" | cut -d, -f1)\" transactional=\"$(tail -n 1 "$OUT/after3" | cut -d, -f1)\" errors=\"$(errors "$OUT/after1")$(errors "$OUT/after2")$(errors "$OUT/after3")\""
  else
    fail "two $1: the cluster did not recover"
    for n in $NODES; do docker logs --tail 20 "$(node "$n")" 2>&1 | sed "s/^/  k$n: /"; done
  fi
}

if wanted two; then
  # At once: the quorum of controllers is lost together with the replicas.
  # Node 1 has given a producer its id before (see the case `fresh`).
  settle || fail "two: the cluster did not settle"
  produce 1 q2.l1 10 >/dev/null
  docker kill "$(node 2)" "$(node 3)" >/dev/null
  two_report at-once q2.l1 q2.l2
  two_recover at-once

  # One after the other: the first is taken out of the in-sync replicas before the second goes.
  KILLED=2
  docker kill "$(node 2)" >/dev/null
  wait_state 1 q2.l1 60 two_in_sync >/dev/null || fail "two: the in-sync replicas did not shrink"
  wait_state 1 q2.l2 60 led_by_other >/dev/null
  docker kill "$(node 3)" >/dev/null
  two_report in-turn q2.l1 q2.l2
  two_recover in-turn

  # The node that is left was started again and no producer has asked it for an id since: it
  # has none to give (the controller hands them out in blocks).
  docker kill "$(node 1)" >/dev/null
  docker start "$(node 1)" >/dev/null
  settle || fail "two: the cluster did not settle"
  docker kill "$(node 2)" "$(node 3)" >/dev/null
  two_report fresh q2.l1
  LIMIT=60
  produce 1 q2.l1 20 delivery.timeout.ms=15000 request.timeout.ms=5000 max.block.ms=10000 enable.idempotence=false >"$OUT/two"
  LIMIT=120
  echo "RESULT two case=fresh enable.idempotence=false topic=q2.l1 sent=\"$(grep 'records sent' "$OUT/two" | tail -n 1 | cut -d, -f1)\" broker_answers=\"$(codes "$OUT/two")\" errors=\"$(errors "$OUT/two")\""
  two_recover fresh

  # For comparison, replicas missing while the controllers still have their quorum: a topic
  # that wants all three in sync, and one node down.
  kafka topics --create --if-not-exists --topic q2.m3 --replica-assignment 1:2:3 --config min.insync.replicas=3 >/dev/null
  KILLED=3
  docker kill "$(node 3)" >/dev/null
  wait_state 1 q2.m3 60 two_in_sync >/dev/null || fail "two: the in-sync replicas of q2.m3 did not shrink"
  produce 1 q2.m3 20 delivery.timeout.ms=15000 request.timeout.ms=5000 max.block.ms=10000 >"$OUT/two"
  echo "RESULT two case=min-3-one-down topic=q2.m3 state=$(ask 1 leader q2.m3 0 | tr ' ' '/') sent=\"$(grep 'records sent' "$OUT/two" | tail -n 1 | cut -d, -f1)\" broker_answers=\"$(codes "$OUT/two")\" errors=\"$(errors "$OUT/two")\""
  docker start "$(node 3)" >/dev/null
  wait_state 1 q2.m3 120 full >/dev/null || fail "two: q2.m3 did not come back in sync"
  produce 1 q2.m3 20 >"$OUT/two"
  echo "RESULT two case=min-3-one-down back sent=\"$(tail -n 1 "$OUT/two" | cut -d, -f1)\""
fi

wanted ready && echo "RESULT memory when=end heap=\"$HEAP\" $(memory)"

if wanted heap; then
  # The image's own heap (-Xmx1G -Xms1G), for the memory a script has to allow.
  HEAP="-Xmx1G -Xms1G"
  start_ms=$(now_ms)
  cluster_start && cluster_wait || fail "heap: no start"
  echo "RESULT ready image=$KAFKA_IMAGE heap=\"$HEAP\" three_registered_after_ms=$(($(now_ms) - start_ms))"
  topics
  for n in $NODES; do produce "$n" "q2.l$n" 200000 >/dev/null; done
  echo "RESULT memory when=after_600000_records heap=\"$HEAP\" $(memory)"
fi

[ "$failed" = 0 ] && echo "RESULT q2 done" || echo "RESULT q2 done with failures"
exit "$failed"
