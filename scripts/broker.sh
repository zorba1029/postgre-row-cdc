# Sourced by the scripts that need a throw-away Kafka broker. Set before sourcing:
#   K           name of the broker container
#   KAFKA_PORT  host port of the broker. Two more are taken: KAFKA_PORT+1 is a second listener
#               inside the container, for a proxy to connect to, and KAFKA_PORT+2 is the
#               address that listener announces, where the proxy listens on the host.
# From the environment: KAFKA_IMAGE (default apache/kafka:4.4.0), BROKER_SETTINGS (more
# `-e NAME=value` for the container).
# Provides broker_start, broker_stop, broker_wait, broker_evidence, kafka (a tool of the broker's
# distribution, run in the container against the broker), and KAFKA_BROKERS for the programs.
KAFKA_IMAGE=${KAFKA_IMAGE:-apache/kafka:4.4.0}
# What the console tools call the settings of their output and input: renamed in Kafka 4.2.
case $KAFKA_IMAGE in
*:3.* | *:4.[01].*) FORMATTER=--property READER=--property ;;
*) FORMATTER=--formatter-property READER=--reader-property ;;
esac
KAFKA_INNER=$((KAFKA_PORT + 1))
KAFKA_PROXIED=$((KAFKA_PORT + 2))
KAFKA_BROKERS=127.0.0.1:$KAFKA_PORT

# kafka TOOL ARGS: for example `kafka topics --list`.
kafka() {
  tool=$1
  shift
  docker exec -i "$K" "/opt/kafka/bin/kafka-$tool.sh" --bootstrap-server "localhost:$KAFKA_PORT" "$@"
}

broker_wait() {
  for _ in $(seq 1 90); do
    kafka topics --list >/dev/null 2>&1 && return 0
    sleep 1
  done
  echo "FAIL  the broker $K did not start" >&2
  return 1
}

broker_stop() {
  # -v: the image declares anonymous volumes, which would stay behind.
  docker rm -f -v "$K" >/dev/null 2>&1 || :
}

# broker_evidence DIR TOPIC...: what the broker holds, for a failed run. Its own output, the
# transactions as the coordinator recorded them (with the partitions of each), and of every
# partition of the topics named each batch with its producer, its markers and its records.
# A consumer cannot show these: it is not given markers nor what was aborted.
broker_evidence() {
  dir=$1
  shift
  docker logs "$K" >"$dir/broker.out" 2>&1 || :
  docker exec -i "$K" sh -c '
    data=$(dirname "$(find / -xdev -name meta.properties -not -path "/proc/*" 2>/dev/null | head -n 1)")
    [ -d "$data" ] || { echo "no data directory"; exit 0; }
    files() { find "$@" -name "*.log" 2>/dev/null | sort | paste -sd, -; }
    echo "=== transactions"
    found=$(files "$data"/__transaction_state-*)
    [ -z "$found" ] || /opt/kafka/bin/kafka-dump-log.sh --transaction-log-decoder --files "$found" |
      grep -v -e "^Dumping" -e "^Log starting"
    for topic; do
      echo "=== $topic"
      found=$(files "$data"/"$topic"-[0-9]*)
      [ -n "$found" ] || { echo "no log of this topic"; continue; }
      /opt/kafka/bin/kafka-dump-log.sh --deep-iteration --print-data-log --files "$found"
    done' sh "$@" 2>&1 | gzip >"$dir/broker.dump.gz" || :
}

# broker_start: a fresh single broker (KRaft). Topics are not created by being named: the
# sink creates the ones it needs, and a mistyped name must fail.
broker_start() {
  broker_stop
  # A host port can be in use for a moment: the ports of these scripts are in the range a
  # Linux kernel takes local ports of outgoing connections from, and a CI run failed on it.
  for _ in 1 2 3 4 5; do
    broker_run && break
    broker_stop
    sleep 3
  done
  broker_wait
}
broker_run() {
  # shellcheck disable=SC2086
  docker run -d --name "$K" -p "127.0.0.1:$KAFKA_PORT:$KAFKA_PORT" \
    -e KAFKA_NODE_ID=1 -e KAFKA_PROCESS_ROLES=broker,controller \
    -e "KAFKA_LISTENERS=DIRECT://:$KAFKA_PORT,PROXIED://:$KAFKA_INNER,CONTROLLER://:9093" \
    -e "KAFKA_ADVERTISED_LISTENERS=DIRECT://127.0.0.1:$KAFKA_PORT,PROXIED://127.0.0.1:$KAFKA_PROXIED" \
    -e KAFKA_INTER_BROKER_LISTENER_NAME=DIRECT \
    -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
    -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,DIRECT:PLAINTEXT,PROXIED:PLAINTEXT \
    -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093 \
    -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 \
    -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1 \
    -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 \
    -e KAFKA_AUTO_CREATE_TOPICS_ENABLE=false \
    ${BROKER_SETTINGS:-} "$KAFKA_IMAGE" >/dev/null
}
