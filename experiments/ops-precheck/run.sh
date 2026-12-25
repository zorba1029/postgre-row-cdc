#!/bin/sh
# Whether the set of transactions of an ordinary snapshot (pg_current_snapshot(): xmin, xmax, xip)
# is an exact boundary for comparing a source with a sink while writes go on, asked before
# Phase 8 was built (notes/v0.8-spec.md, 3.5 and section 8, P1 to P4).
# Throw-away servers, no port on the host.
#   PG_VERSION=17 sh experiments/ops-precheck/run.sh [subxact sync async boundary wrap]
#   SNAPSHOTS=200 (of boundary and of wrap), GAP_MS=100 (between two snapshots),
#   CLIENTS=12 (of the load), STALL_MS=300 (how long the commits are held, every second; 0: never),
#   WRAP_BEFORE=30000 (how many xids before 2^32 the server of `wrap` starts; its snapshots
#   begin when the load is half their period away from 2^32), ASYNC_ROUNDS=200
set -u
here=$(cd "$(dirname "$0")" && pwd)
version=${PG_VERSION:-17}
parts=${*:-subxact sync async boundary wrap}
C=ops-precheck-pg
W=ops-precheck-wrap
failed=0

finish() {
  docker rm -f "$C" "$W" >/dev/null 2>&1
}
trap finish EXIT
trap 'exit 1' INT TERM

ready() {
  n=0
  until docker exec "$1" psql -U postgres -X -q -c "SELECT 1" >/dev/null 2>&1 &&
    docker exec "$1" psql -U postgres -X -At -c "SELECT pg_postmaster_start_time() < now() - interval '1 second'" 2>/dev/null | grep -q t; do
    sleep 0.5
    n=$((n + 1))
    [ "$n" -gt 120 ] && { echo "FAIL  the server $1 did not start"; docker logs "$1" 2>&1 | tail -20; exit 1; }
  done
  sleep 2
}

SETTINGS="-c wal_level=logical -c max_prepared_transactions=40 -c max_replication_slots=20 -c max_connections=100"

finish
case " $parts " in
*" subxact "* | *" sync "* | *" async "* | *" boundary "*)
  docker run -d --name "$C" -e POSTGRES_PASSWORD=pw "postgres:$version-alpine" $SETTINGS >/dev/null || exit 1
  ready "$C"
  echo "server: $(docker exec "$C" psql -U postgres -X -At -c 'SHOW server_version')"
  ;;
esac

for part in $parts; do
  case $part in
  subxact | sync | async | boundary)
    python3 "$here/check.py" "$part" "$C" || failed=1
    ;;
  wrap)
    # A cluster whose next xid is a little below 2^32. Every row initdb made is frozen first
    # (its xids would be in the future), the page of pg_xact that holds the next xid must
    # exist, and the oldest xid must be near it or the server refuses to assign xids.
    # autovacuum is off: the tables made here are never frozen, and nothing may truncate pg_xact.
    next=$((4294967296 - ${WRAP_BEFORE:-30000}))
    docker run -d --name "$W" --user postgres --entrypoint sh "postgres:$version-alpine" -c "
      set -e
      initdb -D /tmp/pgx -U postgres >/dev/null 2>&1
      pg_ctl -D /tmp/pgx -w start >/dev/null 2>&1
      vacuumdb -U postgres -a -F -q
      pg_ctl -D /tmp/pgx -w stop >/dev/null 2>&1
      dd if=/dev/zero of=/tmp/pgx/pg_xact/0FFF bs=8192 count=32 2>/dev/null
      pg_resetwal -f -x $next -u $((next - 1000000)) -D /tmp/pgx >/dev/null
      exec postgres -D /tmp/pgx $SETTINGS -c autovacuum=off" >/dev/null || exit 1
    ready "$W"
    echo "server (wrap): $(docker exec "$W" psql -U postgres -X -At -c 'SHOW server_version'), next xid $(docker exec "$W" psql -U postgres -X -At -c 'SELECT pg_current_xact_id()')"
    python3 "$here/check.py" wrap "$W" || failed=1
    ;;
  *)
    echo "unknown part: $part"
    exit 2
    ;;
  esac
done
if [ "$failed" = 0 ]; then
  echo "ALL PASS: PostgreSQL $version: $parts"
else
  echo "FAIL: PostgreSQL $version"
  exit 1
fi
