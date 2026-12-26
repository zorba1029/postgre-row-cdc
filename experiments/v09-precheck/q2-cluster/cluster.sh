# Sourced by run.sh: three Apache Kafka nodes (KRaft, each one controller and broker) as
# throw-away containers started by plain `docker run`, in the style of scripts/broker.sh.
#
# Names: containers pg-row-cdc-q2-k1..k3, network pg-row-cdc-q2-net, host ports 55551-55553.
# Nothing else is touched.
#
# Every node has three listeners:
#   DIRECT      :5555N  published to the host, announced as 127.0.0.1:5555N (programs on the host)
#   INNER       :19092  announced as <container name>:19092 (the brokers among themselves, and
#                       the tools run inside a container: a tool that used DIRECT inside a
#                       container would be sent to 127.0.0.1:5555M for another node, which is
#                       the container itself)
#   CONTROLLER  :9093   the KRaft quorum, <container name>:9093
KAFKA_IMAGE=${KAFKA_IMAGE:-apache/kafka:4.4.0}
PREFIX=pg-row-cdc-q2
NET=$PREFIX-net
BASE_PORT=55550
NODES="1 2 3"
# Any 22 characters of base64 (a UUID); the three nodes must be given the same one.
CLUSTER_ID=${CLUSTER_ID:-cTJjbHVzdGVycTJjbHVzdA}
# The JVM's heap. The image's default is -Xmx1G -Xms1G.
HEAP=${HEAP:--Xmx512m -Xms512m}

node() { echo "$PREFIX-k$1"; }
port() { echo $((BASE_PORT + $1)); }

VOTERS="1@$(node 1):9093,2@$(node 2):9093,3@$(node 3):9093"
INNER_ALL="$(node 1):19092,$(node 2):19092,$(node 3):19092"
KAFKA_BROKERS="127.0.0.1:$(port 1),127.0.0.1:$(port 2),127.0.0.1:$(port 3)"

# now_ms: milliseconds since the epoch (macOS date has no %N).
now_ms() { perl -MTime::HiRes=time -e 'printf "%d\n", time * 1000'; }

# kafka_on N TOOL ARGS: a tool of the distribution, run in node N against that node only.
kafka_on() {
  n=$1
  tool=$2
  shift 2
  docker exec -i "$(node "$n")" "/opt/kafka/bin/kafka-$tool.sh" --bootstrap-server "$(node "$n"):19092" "$@"
}

# up: the first node that runs, or nothing.
up() {
  for n in $NODES; do
    [ "$(docker inspect -f '{{.State.Running}}' "$(node "$n")" 2>/dev/null)" = true ] && { echo "$n"; return 0; }
  done
  return 1
}

# kafka TOOL ARGS: the same, in the first node that runs.
kafka() { kafka_on "$(up)" "$@"; }

node_run() {
  n=$1
  p=$(port "$n")
  # shellcheck disable=SC2086
  docker run -d --name "$(node "$n")" --hostname "$(node "$n")" --network "$NET" \
    -p "127.0.0.1:$p:$p" \
    -e "CLUSTER_ID=$CLUSTER_ID" \
    -e "KAFKA_HEAP_OPTS=$HEAP" \
    -e "KAFKA_NODE_ID=$n" -e KAFKA_PROCESS_ROLES=broker,controller \
    -e "KAFKA_LISTENERS=DIRECT://:$p,INNER://:19092,CONTROLLER://:9093" \
    -e "KAFKA_ADVERTISED_LISTENERS=DIRECT://127.0.0.1:$p,INNER://$(node "$n"):19092" \
    -e KAFKA_INTER_BROKER_LISTENER_NAME=INNER \
    -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
    -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,DIRECT:PLAINTEXT,INNER:PLAINTEXT \
    -e "KAFKA_CONTROLLER_QUORUM_VOTERS=$VOTERS" \
    -e KAFKA_DEFAULT_REPLICATION_FACTOR=3 \
    -e KAFKA_MIN_INSYNC_REPLICAS=2 \
    -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=3 \
    -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=3 \
    -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=2 \
    -e KAFKA_AUTO_CREATE_TOPICS_ENABLE=false \
    ${BROKER_SETTINGS:-} "$KAFKA_IMAGE" >/dev/null
}

# cluster_stop: the containers with their anonymous volumes (the image declares three, the
# data directory among them: without -v they stay behind), and the network.
cluster_stop() {
  for n in $NODES; do
    docker rm -f -v "$(node "$n")" >/dev/null 2>&1 || :
  done
  docker network rm "$NET" >/dev/null 2>&1 || :
}

cluster_start() {
  cluster_stop
  docker network create "$NET" >/dev/null
  for n in $NODES; do node_run "$n"; done
}

# node_wait N SECONDS: until node N answers a request for the topics.
node_wait() {
  for _ in $(seq 1 "${2:-90}"); do
    kafka_on "$1" topics --list >/dev/null 2>&1 && return 0
    sleep 1
  done
  echo "FAIL  the node $(node "$1") did not start" >&2
  return 1
}

# brokers_registered: how many brokers the cluster knows as running (not fenced).
brokers_registered() {
  kafka broker-api-versions 2>/dev/null | grep -c '^[^ 	].*(id: [0-9]* rack'
}

# cluster_wait: every node answers and the three brokers are registered.
cluster_wait() {
  for n in $NODES; do node_wait "$n" || return 1; done
  for _ in $(seq 1 60); do
    [ "$(brokers_registered)" = 3 ] && return 0
    sleep 1
  done
  echo "FAIL  the three brokers did not register" >&2
  return 1
}

# leader TOPIC PARTITION [NODE]: the id of the partition's leader ("none" without one), as node
# NODE (default: the first that runs) says.
leader() {
  kafka_on "${3:-$(up)}" topics --describe --topic "$1" 2>/dev/null |
    awk -v p="$2" '$3 == "Partition:" && $4 == p { print $6 }'
}

# isr TOPIC PARTITION [NODE]: the partition's in-sync replicas, like "1,2,3".
isr() {
  kafka_on "${3:-$(up)}" topics --describe --topic "$1" 2>/dev/null |
    awk -v p="$2" '$3 == "Partition:" && $4 == p { print $10 }'
}

# active_controller: the id of the leader of the KRaft quorum.
active_controller() {
  kafka metadata-quorum describe --status 2>/dev/null | awk '$1 == "LeaderId:" { print $2 }'
}

# txn_partition ID [PARTITIONS]: the partition of __transaction_state that holds the
# transactional.id: the absolute value of Java's String.hashCode() (a signed 32-bit number;
# the smallest one counts as 0), modulo the number of partitions
# (transaction.state.log.num.partitions, default 50). ASCII ids only. Clearing the sign bit
# instead, as the producer's partitioner does for keys, gives another partition.
txn_partition() {
  perl -e '
    my $h = 0;
    $h = ($h * 31 + ord) & 0xffffffff for split //, $ARGV[0];
    $h -= 4294967296 if $h >= 2147483648;
    $h = $h == -2147483648 ? 0 : abs $h;
    print $h % $ARGV[1], "\n";' "$1" "${2:-50}"
}

# txn_coordinator ID: the broker that is the transaction coordinator of the transactional.id,
# computed: the leader of its partition of __transaction_state. The topic exists only after
# the first transactional producer asked for a coordinator.
txn_coordinator() {
  leader __transaction_state "$(txn_partition "$1")"
}
