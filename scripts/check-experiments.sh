#!/bin/sh
# The experiments with a Cargo.toml are workspaces of their own, so that what they depend on
# stays out of the pipeline's lock file. Some use the pipeline's crates by path, and nothing
# else builds them: experiments/kafka-contract stopped compiling when cdc-core lost a name
# in Phase 8, and nobody saw it until an editor did. This builds each of them (clippy, with
# warnings as errors). One target directory for all, so that the Kafka client is built once.
set -eu
root=$(pwd)
for manifest in experiments/*/Cargo.toml; do
  dir=$(dirname "$manifest")
  echo "checking $dir"
  (cd "$dir" && CARGO_TARGET_DIR="$root/target/experiments" cargo clippy --locked --all-targets -- -D warnings)
done
echo "the experiments build"
