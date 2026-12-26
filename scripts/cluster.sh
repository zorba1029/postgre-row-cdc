# Sourced by the scripts that need a throw-away Kafka cluster: three nodes (KRaft, each one
# controller and broker), started by plain `docker run`. Set before sourcing:
#   K           prefix of the names: the containers are ${K}1, ${K}2, ${K}3, the network ${K}net
#   KAFKA_PORT  host port of node 1; nodes 2 and 3 take the two after it
# From the environment: KAFKA_IMAGE (default apache/kafka:4.4.0), KAFKA_HEAP (the JVM's heap of
# a node, default -Xmx512m -Xms512m), BROKER_SETTINGS (more `-e NAME=value` for each node).
# Provides cluster_start, cluster_stop, cluster_wait, node (the name of node N), node_kill,
# node_start, node_wait, running (the nodes that run), kafka (a tool of the distribution, in
# the first node that runs), kafka_on (in node N), leader, isr, active_controller,
# txn_coordinator, cluster_evidence, and KAFKA_BROKERS for the programs.
#
# Every node has three listeners:
#   DIRECT      published to the host and announced as 127.0.0.1:PORT, for programs on the host
#   INNER       :19092, announced as <container>:19092: the brokers among themselves, and the
#               tools that run inside a container (over DIRECT a tool would be sent to
#               127.0.0.1:PORT of another node, which inside a container is the container)
#   CONTROLLER  :9093, the KRaft quorum
# Topics get three replicas and min.insync.replicas=2 unless they say otherwise, and so do
# the topics of transactions and of consumer offsets (notes/v0.9-spec.md 3.5, 8.1).
KAFKA_IMAGE=${KAFKA_IMAGE:-apache/kafka:4.4.0}
KAFKA_HEAP=${KAFKA_HEAP:--Xmx512m -Xms512m}
KAFKA_NET=${K}net
KAFKA_NODES="1 2 3"
# Any 22 characters of base64 (a UUID): the three nodes must be given the same one.
KAFKA_CLUSTER_ID=cGdyb3djZGNjbHVzdGVyMQ

node() { echo "$K$1"; }
node_port() { echo $((KAFKA_PORT + $1 - 1)); }
KAFKA_BROKERS=127.0.0.1:$(node_port 1),127.0.0.1:$(node_port 2),127.0.0.1:$(node_port 3)

# kafka_on N TOOL ARGS: for example `kafka_on 2 topics --list`, asked of node N only.
kafka_on() {
  kn=$1
  tool=$2
  shift 2
  docker exec -i "$(node "$kn")" "/opt/kafka/bin/kafka-$tool.sh" --bootstrap-server "$(node "$kn"):19092" "$@"
}
# running: the nodes that run, like "1 3".
running() {
  for kn in $KAFKA_NODES; do
    [ "$(docker inspect -f '{{.State.Running}}' "$(node "$kn")" 2>/dev/null)" = true ] && printf '%s ' "$kn"
  done
  echo
}
# kafka TOOL ARGS: the same, in the first node that runs.
kafka() {
  set -- "$(running | cut -d' ' -f1)" "$@"
  [ -n "$1" ] || return 1
  kafka_on "$@"
}

node_run() {
  kp=$(node_port "$1")
  # shellcheck disable=SC2086
  docker run -d --name "$(node "$1")" --hostname "$(node "$1")" --network "$KAFKA_NET" \
    -p "127.0.0.1:$kp:$kp" \
    -e "CLUSTER_ID=$KAFKA_CLUSTER_ID" -e "KAFKA_HEAP_OPTS=$KAFKA_HEAP" \
    -e "KAFKA_NODE_ID=$1" -e KAFKA_PROCESS_ROLES=broker,controller \
    -e "KAFKA_LISTENERS=DIRECT://:$kp,INNER://:19092,CONTROLLER://:9093" \
    -e "KAFKA_ADVERTISED_LISTENERS=DIRECT://127.0.0.1:$kp,INNER://$(node "$1"):19092" \
    -e KAFKA_INTER_BROKER_LISTENER_NAME=INNER \
    -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
    -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,DIRECT:PLAINTEXT,INNER:PLAINTEXT \
    -e "KAFKA_CONTROLLER_QUORUM_VOTERS=1@$(node 1):9093,2@$(node 2):9093,3@$(node 3):9093" \
    -e KAFKA_DEFAULT_REPLICATION_FACTOR=3 -e KAFKA_MIN_INSYNC_REPLICAS=2 \
    -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=3 \
    -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=3 \
    -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=2 \
    -e KAFKA_AUTO_CREATE_TOPICS_ENABLE=false \
    ${BROKER_SETTINGS:-} "$KAFKA_IMAGE" >/dev/null
}

# The containers with their anonymous volumes (the image declares three), and the network.
cluster_stop() {
  for kn in $KAFKA_NODES; do docker rm -f -v "$(node "$kn")" >/dev/null 2>&1 || :; done
  docker network rm "$KAFKA_NET" >/dev/null 2>&1 || :
}

# node_wait N [SECONDS]: until node N answers.
node_wait() {
  for _ in $(seq 1 "${2:-90}"); do
    kafka_on "$1" topics --list >/dev/null 2>&1 && return 0
    sleep 1
  done
  echo "FAIL  the node $(node "$1") did not start" >&2
  return 1
}
# registered: how many brokers the cluster counts as running.
registered() { kafka broker-api-versions 2>/dev/null | grep -c '(id: [0-9]* rack' || :; }
# cluster_wait: every node answers and the three brokers are registered.
cluster_wait() {
  for kn in $KAFKA_NODES; do node_wait "$kn" || return 1; done
  for _ in $(seq 1 90); do
    [ "$(registered)" = 3 ] && return 0
    sleep 1
  done
  echo "FAIL  the three brokers did not register" >&2
  return 1
}
cluster_start() {
  cluster_stop
  docker network create "$KAFKA_NET" >/dev/null
  for kn in $KAFKA_NODES; do
    # A host port can be in use for a moment (see scripts/broker.sh).
    for _ in 1 2 3 4 5; do
      node_run "$kn" && break
      docker rm -f -v "$(node "$kn")" >/dev/null 2>&1 || :
      sleep 3
    done
  done
  cluster_wait
}
# node_kill N: the node ends without a word (SIGKILL). node_start N: it starts again with
# what it had on its disk, and is waited for.
node_kill() { docker kill "$(node "$1")" >/dev/null; }
# A start that fails because the host port is in use is not tried again: the container
# then starts without its network, and the node never answers (seen in CI; the workflow
# reserves the ports instead).
node_start() {
  docker start "$(node "$1")" >/dev/null
  node_wait "$1"
}

# leader TOPIC PARTITION: the id of the partition's leader ("none" without one).
leader() { kafka topics --describe --topic "$1" 2>/dev/null | awk -v p="$2" '$3 == "Partition:" && $4 == p { print $6 }'; }
# isr TOPIC PARTITION: the partition's in-sync replicas, like "1,2,3".
isr() { kafka topics --describe --topic "$1" 2>/dev/null | awk -v p="$2" '$3 == "Partition:" && $4 == p { print $10 }'; }
# in_sync: no partition of any topic lacks a replica in its in-sync set.
in_sync() {
  [ "$(registered)" = 3 ] || return 1
  [ -z "$(kafka topics --describe --under-replicated-partitions 2>/dev/null)" ]
}
# active_controller: the id of the leader of the KRaft quorum.
active_controller() { kafka metadata-quorum describe --status 2>/dev/null | awk '$1 == "LeaderId:" { print $2 }'; }
# txn_coordinator ID: the broker that coordinates the transactions of the transactional.id:
# the leader of its partition of __transaction_state, which is the absolute value of Java's
# String.hashCode() of the id (a signed 32-bit number) modulo 50. ASCII ids only.
txn_coordinator() {
  leader __transaction_state "$(perl -e '
    my $h = 0;
    $h = ($h * 31 + ord) & 0xffffffff for split //, $ARGV[0];
    $h -= 4294967296 if $h >= 2147483648;
    $h = $h == -2147483648 ? 0 : abs $h;
    print $h % 50, "\n";' "$1")"
}

# cluster_evidence DIR: what each node printed, for a failed run.
cluster_evidence() {
  for kn in $KAFKA_NODES; do docker logs "$(node "$kn")" 2>&1 | gzip >"$1/broker$kn.out.gz" || :; done
}
