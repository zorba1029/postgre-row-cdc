#!/bin/sh
# Dependency rules of notes/v0.3-spec.md 3.1 and notes/v0.4-spec.md 3.7, checked on the resolved dependency graph.
set -eu

# cdc-core depends on the standard library only.
deps=$(cargo tree --locked -p cdc-core -e normal --prefix none | sed 1d)
if [ -n "$deps" ]; then
  echo "cdc-core must not have dependencies:" >&2
  echo "$deps" >&2
  exit 1
fi
# cdc-engine knows the outside through cdc-core only: no database driver, no source or sink
# implementation.
drivers=$(cargo tree --locked -p cdc-engine -e normal --prefix none |
  grep -E '^(postgres|tokio-postgres|pgwire-replication|source-postgres|sink-postgres|sink-kafka|rdkafka) ' || :)
if [ -n "$drivers" ]; then
  echo "cdc-engine must not depend on:" >&2
  echo "$drivers" | sort -u >&2
  exit 1
fi
# A source or a sink knows the pipeline through cdc-core only, and no other source or sink.
# The PostgreSQL sink also uses the JSON encoder; the Kafka sink is handed an encoder.
for rule in 'source-postgres:cdc-engine|cdc-json|cdc-debezium|sink-postgres|sink-kafka|rdkafka' \
  'sink-postgres:cdc-engine|cdc-debezium|source-postgres|sink-kafka|pgwire-replication|rdkafka' \
  'sink-kafka:cdc-engine|cdc-json|cdc-debezium|source-postgres|sink-postgres|postgres|tokio-postgres|pgwire-replication'\
  'cdc-debezium:cdc-engine|cdc-json|source-postgres|sink-postgres|sink-kafka|rdkafka|postgres|tokio-postgres'; do
  crate=${rule%%:*}
  others=$(cargo tree --locked -p "$crate" -e normal --prefix none | grep -E "^(${rule#*:}) " || :)
  if [ -n "$others" ]; then
    echo "$crate must not depend on:" >&2
    echo "$others" | sort -u >&2
    exit 1
  fi
done
# The verifier shares no code with what it checks.
shared=$(cargo tree --locked -p verifier -e normal --prefix none |
  grep -E '^(cdc-core|cdc-engine|cdc-json|cdc-debezium|source-postgres|sink-postgres|sink-kafka|pgwire-replication) ' || :)
if [ -n "$shared" ]; then
  echo "verifier must not depend on:" >&2
  echo "$shared" | sort -u >&2
  exit 1
fi
# How a PostgreSQL connection is made (TLS) is shared by the pipeline and the verifier; it
# is nothing of what the verifier checks, and it knows no crate of the workspace.
own=$(cargo tree --locked -p pg-connect -e normal --prefix none | sed 1d |
  grep -E '^(cdc-[a-z]+|source-postgres|sink-postgres|sink-kafka|pgwire-replication|rdkafka) ' || :)
if [ -n "$own" ]; then
  echo "pg-connect must not depend on:" >&2
  echo "$own" | sort -u >&2
  exit 1
fi
# Only a program decides to end the process. Fault injection reaches the libraries as a Probe.
exits=$(grep -rn 'process::exit\|process::abort' crates --include='*.rs' || :)
if [ -n "$exits" ]; then
  echo "library crates must not end the process:" >&2
  echo "$exits" >&2
  exit 1
fi
echo "dependency rules hold"
