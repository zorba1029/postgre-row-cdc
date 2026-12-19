#!/bin/sh
# Condition 12 of notes/v0.5-spec.md: a sink transaction of one batch costs two round trips.
# Measures the latency of single-row transactions without and with a round trip added
# between the pipeline and each server (scripts/bench.sh), and compares the medians.
#   RTT_MS=20      the added round trip
#   ALLOWED=3      how many round trips the median may grow by: half of one from the source,
#                  one for the rows with the checkpoint, half for the commit to arrive, and
#                  one of margin
# The transactions are 150 ms apart, longer than a sink transaction takes, so that none
# waits for the one before it.
set -eu
RTT_MS=${RTT_MS:-20}
ALLOWED=${ALLOWED:-3}
median() { # added round trip
  RTT_MS=$1 LAT_GAP_MS=150 LAT_N=${LAT_N:-100} ONLY_LATENCY=1 sh scripts/bench.sh |
    awk -F '\t' '$2 ~ /^latency ms/ {split($3, v, " "); print v[1]}'
}
direct=$(median 0)
[ -n "$direct" ] || { echo "FAIL  no latency without the added round trip"; exit 1; }
late=$(median "$RTT_MS")
[ -n "$late" ] || { echo "FAIL  no latency with the added round trip"; exit 1; }
added=$(echo "$late $direct" | awk '{printf "%.1f", $1 - $2}')
trips=$(echo "$added $RTT_MS" | awk '{printf "%.1f", $1 / $2}')
if [ "$(echo "$added $RTT_MS $ALLOWED" | awk '{print ($1 <= $2 * $3) ? "ok" : "no"}')" = ok ]; then
  echo "PASS  round trips: median latency $direct ms, with ${RTT_MS} ms added $late ms: $added ms more, $trips round trips (allowed: $ALLOWED)"
else
  echo "FAIL  round trips: median latency $direct ms, with ${RTT_MS} ms added $late ms: $added ms more, $trips round trips (allowed: $ALLOWED)"
  exit 1
fi
