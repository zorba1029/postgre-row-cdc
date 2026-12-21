#!/bin/sh
# The questions of notes/v0.6-spec.md section 8 against a throw-away broker.
#   ONLY="p2 p4"   run only these: cost p2 p3 p4 p5 p6 p7
#   KEEP=1         keep the containers
set -eu
cd "$(dirname "$0")"
ONLY=${ONLY:-"cost p2 p3 p4 p5 p6 p7"}
PORT=${PORT:-55493}
INNER=$((PORT + 1))
PROXIED=$((PORT + 2))
API=$((PORT + 3))
C=pc-broker
P=pc-proxy
N=pc-net
IMAGE=${IMAGE:-apache/kafka:4.4.0}
TOXIPROXY=ghcr.io/shopify/toxiproxy:2.12.0
bin=./target/release/kafka-precheck
export PC_BROKERS=127.0.0.1:$PORT

cleanup() {
  [ -n "${KEEP:-}" ] && return
  docker rm -f "$C" "$P" >/dev/null 2>&1 || :
  docker network rm "$N" >/dev/null 2>&1 || :
}
trap cleanup EXIT
wants() {
  case " $ONLY " in *" $1 "*) return 0 ;; esac
  return 1
}
api() { curl -sf -X "$1" "http://127.0.0.1:$API$2" ${3:+-d "$3"} >/dev/null; }

cargo build --release --locked 2>&1 | tail -1
docker rm -f "$C" "$P" >/dev/null 2>&1 || :
docker network rm "$N" >/dev/null 2>&1 || :
docker network create "$N" >/dev/null
# Two listeners: DIRECT for everything that must not go through the proxy, PROXIED for the
# program under test. The broker announces the proxy's address for the second one (P6).
docker run -d --name "$C" --network "$N" -p "127.0.0.1:$PORT:$PORT" \
  -e KAFKA_NODE_ID=1 -e KAFKA_PROCESS_ROLES=broker,controller \
  -e "KAFKA_LISTENERS=DIRECT://:$PORT,PROXIED://:$INNER,CONTROLLER://:9093" \
  -e "KAFKA_ADVERTISED_LISTENERS=DIRECT://127.0.0.1:$PORT,PROXIED://127.0.0.1:$PROXIED" \
  -e KAFKA_INTER_BROKER_LISTENER_NAME=DIRECT \
  -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
  -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,DIRECT:PLAINTEXT,PROXIED:PLAINTEXT \
  -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093 \
  -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 \
  -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1 \
  -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 \
  -e KAFKA_AUTO_CREATE_TOPICS_ENABLE=false \
  "$IMAGE" >/dev/null
for _ in $(seq 1 90); do
  docker exec "$C" /opt/kafka/bin/kafka-topics.sh --bootstrap-server "localhost:$PORT" --list >/dev/null 2>&1 && break
  sleep 1
done
echo "RESULT broker $(docker exec "$C" /opt/kafka/bin/kafka-topics.sh --version 2>/dev/null | head -1), image $IMAGE"

for check in cost p2 p3 p4 p5 p7; do
  if wants "$check"; then "$bin" "$check"; fi
done

if wants p6; then
  docker run -d --name "$P" --network "$N" -p "127.0.0.1:$API:8474" -p "127.0.0.1:$PROXIED:15000" "$TOXIPROXY" >/dev/null
  for _ in $(seq 1 30); do
    api GET /version 2>/dev/null && break
    sleep 1
  done
  api POST /proxies "{\"name\":\"broker\",\"listen\":\"0.0.0.0:15000\",\"upstream\":\"$C:$INNER\"}"
  "$bin" create pc.p6
  echo "RESULT p6 through the proxy:"
  PC_TOPIC=pc.p6 PC_BROKERS=127.0.0.1:$PROXIED "$bin" ping
  api POST /proxies/broker '{"enabled":false}'
  echo "RESULT p6 with the proxy closed (a failure is expected):"
  PC_TOPIC=pc.p6 PC_BROKERS=127.0.0.1:$PROXIED "$bin" ping || :
  echo "RESULT p6 directly, while the proxy is closed:"
  PC_TOPIC=pc.p6 "$bin" ping
  api POST /proxies/broker '{"enabled":true}'
  api POST /proxies/broker/toxics '{"type":"latency","attributes":{"latency":20}}'
  echo "RESULT p6 through the proxy with 20 ms added each way downstream:"
  PC_TOPIC=pc.p6 PC_BROKERS=127.0.0.1:$PROXIED "$bin" ping
fi
echo DONE
