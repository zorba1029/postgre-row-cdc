#!/bin/sh
# Run against the dedicated Compose DB with no other writers.
set -eu
unset DATABASE_URL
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
"$bin/cdc" --mode "${MODE:-streaming}" --once
# The per-row `event` lines are logged at debug.
RUST_LOG=info,sink_postgres=debug,cdc::polling=debug \
  "$bin/cdc" --mode "${MODE:-streaming}" 2>"$logs/consumer" &
consumer=$!
"$bin/producer" demo 1000 2>"$logs/producer" &
producer=$!
for i in 1 2 3 4 5 6; do
  sleep 1
  kill -0 "$consumer" "$producer"
  if grep -q ' event op=DELETE ' "$logs/consumer"; then
    id=$(sed -n 's/.* order op=INSERT id=\([0-9]*\) .*/\1/p' "$logs/producer" | head -n 1)
    test -n "$id"
    ops=$(grep -F "\"id\":\"$id\"" "$logs/consumer" | sed -n 's/.* event op=\([A-Z]*\) .*/\1/p' | paste -sd, -)
    test "$ops" = INSERT,UPDATE,DELETE
    echo "PASS order=$id $ops"
    exit 0
  fi
done
exit 1
