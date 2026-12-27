.PHONY: check sim build up smoke live verify verifier-check ops security quickstart takeover deny snapshot snapshot-faults snapshot-bench faults kafka-sink kafka-faults kafka-cluster disk-full soak kafka-contract bench kafka-bench stages online-bench round-trips versions kafka-precheck snapshot-precheck ops-precheck down

BIG_ROWS ?= 1000000
ROUNDS ?= 12
QUIET_SECS ?= 600
SEEDS ?= 5000
START ?= 1

# The lab on other ports is another Compose project. Without this, `make up` with SOURCE_PORT
# or SINK_PORT set would recreate the containers of the default lab and lose what they hold.
ifneq ($(SOURCE_PORT)$(SINK_PORT),)
export COMPOSE_PROJECT_NAME := postgres-row-cdc-$(SOURCE_PORT)-$(SINK_PORT)
endif

# Needs no database.
check:
	cargo fmt --all --check
	cargo clippy --locked --workspace --all-targets -- -D warnings
	cargo test --locked --workspace
	sh scripts/check-deps.sh
	sh scripts/check-experiments.sh

# Deterministic simulation: the real pipeline against the in-memory source and sink, with
# faults, crashes and stops drawn from each seed. Needs no database. `make check` runs 200
# seeds; this runs SEEDS of them from START. One failing seed, with its record:
#   SIM_SEED=<seed> cargo test -p cdc-testkit --test simulation seeds -- --nocapture
sim:
	SIM_SEEDS=$(SEEDS) SIM_START=$(START) cargo test --release --locked -p cdc-testkit \
		--test simulation seeds_hold_the_invariants -- --nocapture

build:
	cargo build --locked --workspace --bins

up:
	docker compose up -d --wait

# The two scripts below write to the lab databases; stop any running cdc and producer first.
smoke: build up
	sh scripts/smoke.sh

live: build up
	sh scripts/live-test.sh

# Completion conditions 2-9 of notes/v0.2-spec.md with source and sink in different servers,
# in throw-away containers on ports 55433 and 55443. The lab is not used. BIG_ROWS and ROUNDS shorten or lengthen the run.
verify: build
	BIG_ROWS=$(BIG_ROWS) ROUNDS=$(ROUNDS) QUIET_SECS=$(QUIET_SECS) sh scripts/verify.sh

# The verifier must report events damaged on purpose, in each of its comparisons
# (notes/v0.4-spec.md, condition 7), and snapshots and their record damaged on purpose
# (notes/v0.7-spec.md, condition 13).
# Throw-away containers on ports 55438 and 55448.
verifier-check: build
	sh scripts/verifier-check.sh

# The load generator writes while the pipeline is killed, the servers restart and the network
# to each server is disturbed through Toxiproxy; then the verifier's four checks
# (notes/v0.4-spec.md, conditions 5 and 8). Throw-away containers on ports 55435, 55445,
# 55455-55457; about 12 minutes.
faults: build
	sh scripts/faults.sh

# The initial snapshot (notes/v0.7-spec.md, conditions 3-7, 9-12): a first start without a
# slot reads the tables (every replica identity, every type), then the stream; the seeded
# workload before, during and after the snapshot; what the first start writes to the source;
# the first start ended at seven points; tables asked for again with `cdc snapshot`
# (condition 11). Throw-away containers on ports 55451 and 55452, about 7 minutes.
# ONLY="rows load" runs some (rows never ddl wait load i7 crash again).
snapshot: build
	sh scripts/snapshot.sh

# Faults while the initial snapshot is taken, through Toxiproxy: a reading connection ended,
# the source restarted, the sink away, a second pipeline, slow and reset connections, a
# transaction open at the start. Throw-away containers on ports 55511-55515.
# ONLY="reader two" runs some (reader source down two net long).
snapshot-faults: build
	sh scripts/snapshot-faults.sh

# Measures the initial snapshot with release binaries: readers 1, 2, 4, 8, chunk sizes, the
# COPY alone, the WAL kept under a writer, memory with the sink paused. Throw-away
# containers on ports 55453 and 55454. ROWS=10000000 for the large table of condition 8.
snapshot-bench:
	cargo build --release --locked --workspace --bins
	cargo build --release --locked -p source-postgres --example snapshot_read
	sh scripts/snapshot-bench.sh

# The Kafka sink on a throw-away source and broker (ports 55439, 55449, 55497-55499): the sink
# contract on the broker, topics created inside the transaction that writes to them (new),
# setup and start check, events end to end, crash points, the batch limit, one writer; then the verifier reading Kafka: typed values and TRUNCATE (multi), the
# seeded workload on topics of 1 and of 3 partitions (load), a sink damaged on purpose (damage).
# Then the initial snapshot into Kafka (notes/v0.7-spec.md, condition 4): a first start
# without a slot while the workload runs, and tables asked for again with `cdc snapshot`
# (snapshot). About 20 minutes. ONLY="setup one" runs some.
kafka-sink:
	sh scripts/kafka-sink.sh

# Faults on the Kafka path (notes/v0.6-spec.md 3.10): the load runs while the pipeline is
# killed, source and broker are restarted, the network is disturbed and a second pipeline
# takes the sink; then one large transaction with the broker frozen. The verifier reads Kafka
# afterwards. Then every table is asked for again, and the pipeline is killed and the broker
# restarted while they are read (snapshot). Ports 55461-55467, about 30 minutes.
# ONLY="crash two" runs some.
kafka-faults:
	sh scripts/kafka-faults.sh

# The sink contract on Kafka (notes/kafka-contract-report.md): a throw-away broker on port
# 55492, about 25 minutes. Builds experiments/kafka-contract, which is not in the workspace.
kafka-contract:
	sh experiments/kafka-contract/run.sh

# Latency, idle cost and throughput with release binaries, in throw-away containers on ports
# 55434 and 55444.
# Results of the last recorded run: notes/measurement.md.
bench:
	cargo build --release --locked --workspace --bins
	sh scripts/bench.sh

# The same for the Kafka path, in throw-away containers on ports 55468, 55469 and 55481-55483.
# BATCHES="1 1000 100000" measures the backlogs with these values of CDC_BATCH_ROWS.
kafka-bench:
	cargo build --release --locked --workspace --bins
	cargo build --release --locked -p verifier --example kafka_bench
	sh scripts/kafka-bench.sh

# Where the pipeline's time goes: backlogs stored with the times of the stages summed, both
# sinks, with and without an added round trip (ports 55581-55588). About 10 minutes; not in CI.
stages:
	sh scripts/stages.sh

# What `verifier state --online` costs on a table of ROWS rows (default 10 million): time,
# the verifier's memory, how long the source's xmin is held (ports 55591, 55592). Not in CI.
online-bench:
	sh scripts/online-bench.sh

# The Kafka sink on three brokers: leaders and the transaction coordinator killed, two of
# three down, min.insync.replicas not met, rolling restarts, a snapshot (ports 55601, 55602,
# 55605-55607). About 25 minutes. KILLS=1 ROLLS=1 is the short run of CI.
kafka-cluster:
	sh scripts/kafka-cluster.sh

# A server without disk space left (notes/v0.9-spec.md 3.6): the source's WAL with and
# without max_slot_wal_keep_size, a PostgreSQL sink (three cases), a broker. Ports 55611,
# 55612, 55615. About 8 minutes; not in CI.
disk-full:
	sh scripts/disk-full.sh

# The long run (notes/v0.9-spec.md 3.7): two pipelines on one source, faults, comparisons,
# cycle after cycle until the passed cycles add up to HOURS. Resumable; the record is
# target/soak/results. Ports 55621-55629, 55631, 55632. Not in CI.
soak:
	sh scripts/soak.sh

round-trips:
	cargo build --release --locked --workspace --bins
	sh scripts/round-trips.sh

# verifier-check, the shortened verify, faults, snapshot and ops on each of PostgreSQL 15-19
# (notes/v0.5-spec.md, condition 13; notes/v0.7-spec.md, condition 15; notes/v0.8-spec.md,
# condition 15). About 36 minutes a version. VERSIONS="15 19" CHECKS="snapshot" runs some.
versions:
	sh scripts/versions.sh

kafka-precheck:
	sh experiments/kafka-precheck/run.sh

# What an operator uses: the settings file, a slot and a publication with other names,
# /metrics, `cdc status`, a quiet pipeline that learns it was superseded, the comparison
# while the source is written to, TLS to PostgreSQL and to Kafka (notes/v0.8-spec.md).
# ONLY="names status" runs some parts. Ports 55531-55536. About 10 minutes.
ops:
	sh scripts/ops.sh

# What the security review relies on: no password in any output, names that hold SQL, the
# roles' limits, the HTTP pages (notes/security-review.md).
security:
	sh scripts/security.sh

# The commands of notes/quickstart.md, as they stand there.
quickstart:
	sh scripts/quickstart.sh

# The sinks of an earlier version (its binary `cdc` in OLD, default target/v09-bin) taken over.
takeover:
	sh scripts/takeover.sh

# Known vulnerabilities, licences and origin of the dependencies. Needs cargo-deny.
deny:
	cargo deny --locked check

VERSIONS ?= 15 16 17 18 19
# Whether the transactions of an ordinary snapshot are an exact boundary for a comparison
# while the source is written to (notes/v0.8-spec.md 8). About a minute a version; needs python3.
ops-precheck:
	for v in $(VERSIONS); do PG_VERSION=$$v sh experiments/ops-precheck/run.sh || exit 1; done

# What PostgreSQL does with a slot's exported snapshot (notes/v0.7-spec.md 8). VERSIONS="15 19" for some.
snapshot-precheck:
	for v in $(VERSIONS); do PG_VERSION=$$v sh experiments/snapshot-precheck/run.sh || exit 1; done

down:
	docker compose stop
