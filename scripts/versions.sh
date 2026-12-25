#!/bin/sh
# Condition 13 of notes/v0.5-spec.md, 15 of notes/v0.7-spec.md and 15 of notes/v0.8-spec.md: the checks against each
# major version of PostgreSQL,
# source and sink of the same version. One line per version and check; the logs stay in
# target/versions-logs.
#   VERSIONS="15 16 17 18 19"
#   CHECKS="verifier-check verify faults snapshot ops"
# `make verify` runs with the shortened settings CI uses.
set -u
VERSIONS=${VERSIONS:-"15 16 17 18 19"}
CHECKS=${CHECKS:-"verifier-check verify faults snapshot ops"}
logs=target/versions-logs
mkdir -p "$logs"
failed=0
for version in $VERSIONS; do
  # The registry not answering is no reason to stop if the image is here already.
  docker pull -q "postgres:$version-alpine" >/dev/null 2>&1 ||
    docker image inspect "postgres:$version-alpine" >/dev/null 2>&1 || {
    echo "FAIL  PostgreSQL $version: no image"
    failed=1
    continue
  }
  for check in $CHECKS; do
    case $check in
      verify) set -- verify BIG_ROWS=100000 ROUNDS=6 QUIET_SECS=120 ;;
      *) set -- "$check" ;;
    esac
    started=$(date +%s)
    if PG_VERSION=$version make "$@" >"$logs/$version-$check.log" 2>&1; then
      echo "PASS  PostgreSQL $version $check ($(($(date +%s) - started)) s): $(grep '^ALL PASS' "$logs/$version-$check.log" | tail -1)"
    else
      echo "FAIL  PostgreSQL $version $check ($(($(date +%s) - started)) s): $(grep '^FAIL' "$logs/$version-$check.log" | head -1)"
      failed=1
    fi
  done
done
exit $failed
