#!/bin/sh
# Run against the dedicated Compose DB with no other writers.
set -eu
unset DATABASE_URL
bin=./target/debug
logs=$(mktemp -d)
cleanup() {
  if [ -n "${producer:-}" ]; then kill "$producer" 2>/dev/null || :; fi
  if [ -n "${consumer:-}" ]; then kill "$consumer" 2>/dev/null || :; fi
  cat "$logs"/producer "$logs"/consumer 2>/dev/null | sort -n
  rm -f "$logs"/producer "$logs"/consumer
  rmdir "$logs"
}
trap cleanup EXIT
"$bin/consumer" setup
"$bin/consumer" --mode "${MODE:-streaming}" --once
"$bin/consumer" --mode "${MODE:-streaming}" >"$logs/consumer" &
consumer=$!
"$bin/producer" demo 1000 >"$logs/producer" &
producer=$!
for i in 1 2 3 4 5 6; do
  sleep 1
  kill -0 "$consumer" "$producer"
  if grep -q 'consumer DELETE' "$logs/consumer"; then
    id=$(sed -n '1s/.*id=\([0-9]*\) .*/\1/p' "$logs/producer")
    test -n "$id"
    ops=$(grep -F "\"id\":\"$id\"" "$logs/consumer" | awk '{print $3}' | paste -sd, -)
    test "$ops" = INSERT,UPDATE,DELETE
    echo "PASS order=$id $ops"
    exit 0
  fi
done
exit 1
