#!/bin/sh
# cdc and producer together: the INSERT, UPDATE and DELETE of one order arrive in order.
# Run against the lab databases with no other writers. SOURCE_PORT and SINK_PORT select
# another lab than the default one of compose.yaml.
set -eu
# Another lab is another Compose project (see the Makefile).
if [ -n "${SOURCE_PORT:-}${SINK_PORT:-}" ]; then
  export COMPOSE_PROJECT_NAME="postgres-row-cdc-${SOURCE_PORT:-}-${SINK_PORT:-}"
fi
export CDC_SOURCE_URL=postgresql://cdc_replicator:local_only@127.0.0.1:${SOURCE_PORT:-55432}/row_lab
export CDC_SOURCE_ADMIN_URL=postgresql://postgres:local_only@127.0.0.1:${SOURCE_PORT:-55432}/row_lab
export CDC_SINK_URL=postgresql://postgres:local_only@127.0.0.1:${SINK_PORT:-55436}/row_sink
bin=./target/debug
logs=$(mktemp -d)
cleanup() {
  if [ -n "${producer:-}" ]; then kill "$producer" 2>/dev/null || :; fi
  if [ -n "${consumer:-}" ]; then kill "$consumer" 2>/dev/null || :; fi
  # Both logs start with a fixed-width local timestamp, so a plain sort interleaves them.
  cat "$logs"/producer "$logs"/consumer 2>/dev/null | sort
  rm -f "$logs"/producer "$logs"/consumer
  rmdir "$logs"
}
trap cleanup EXIT
"$bin/cdc" setup
"$bin/cdc" --once
# The per-row `event` lines are logged at debug.
RUST_LOG=info,sink_postgres=debug "$bin/cdc" 2>"$logs/consumer" &
consumer=$!
"$bin/producer" demo 1000 2>"$logs/producer" &
producer=$!
for i in 1 2 3 4 5 6; do
  sleep 1
  kill -0 "$consumer" "$producer"
  if grep -q ' event op=DELETE ' "$logs/consumer"; then
    id=$(sed -n 's/.* order op=INSERT id=\([0-9]*\) .*/\1/p' "$logs/producer" | head -n 1)
    test -n "$id"
    ops=$(grep -E "\"id\":$id[,}]" "$logs/consumer" | sed -n 's/.* event op=\([A-Z]*\) .*/\1/p' | paste -sd, -)
    test "$ops" = INSERT,UPDATE,DELETE
    echo "PASS order=$id $ops"
    exit 0
  fi
done
exit 1
