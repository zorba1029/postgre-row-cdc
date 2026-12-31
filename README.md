# pg-row-cdc

English | [한국어](README-KR.md)

**A change data capture (CDC) engine that delivers row changes from PostgreSQL to Kafka or to another PostgreSQL server.** It is written in Rust and runs as a single binary, without a JVM or Kafka Connect. For Kafka it can write records of the same shape as Debezium's.

The application is not changed. `cdc` reads committed changes from the WAL through logical replication (`pgoutput`); it needs no triggers and writes nothing to the source database.

> **Status: 1.0.0.** The ten planned phases are done. All load and all faults used in testing were generated, and **it has never been run in production.** No licence has been chosen yet ([Licence](#licence)).

~~~mermaid
flowchart LR
  A[SQL of the application] --> T[(Source PostgreSQL)]
  T -->|WAL / pgoutput| C[cdc]
  C -->|events + position| K[(Kafka)]
  C -->|events + position| S[(Another PostgreSQL)]
  C -.->|reports only positions confirmed as stored| T
~~~

## What it does

- **Capture:** INSERT, UPDATE, DELETE and TRUNCATE, for many tables, with all four replica identities and a record of schema changes
- **Initial snapshot:** delivers the existing rows first, then continues with the changes. Chosen tables can be read again
- **Delivery:** at least once. Every event has a key by which duplicates can be recognised. Writes to Kafka are transactional
- **Recovery:** restarts after transient errors and continues from the position stored in the sink
- **Operation:** settings file, Prometheus metrics, status command, JSON logs, TLS, comparison with the source without stopping writes

Tested versions: PostgreSQL 15–19; Kafka 3.9.2, 4.0.2 and 4.4.0.

## Quick start

See changes to order data being delivered between a source and a sink that run in containers. You need Rust 1.88 or later, a C compiler, make, perl and Docker Compose v2.

In terminal 1, prepare the lab and run `cdc`.

~~~sh
docker compose up -d --wait
cargo build --locked --workspace --bins
./target/debug/cdc setup
./target/debug/cdc
~~~

When `consumer ready` appears, generate orders in terminal 2. This creates, pays and deletes an order over and over, one step a second.

~~~sh
./target/debug/producer demo 1000
~~~

Terminal 1 prints a `stored` line for every change. Stop both with Ctrl+C, look at the stored events, then stop the servers.

~~~sh
./target/debug/cdc inspect
docker compose stop
~~~

[notes/lab.md](notes/lab.md) explains the log and the tables. **To connect your own PostgreSQL**, follow [notes/quickstart.md](notes/quickstart.md). The documents in `notes/` are in Korean.

## How it was tested

The delivery guarantees were defined first, and the means to check them were built along with the engine. The guarantees are seven invariants (completeness, integrity, order, recognisable duplicates, safe positions, bounded resources, no interference with the source) and a contract for sinks ([plan](notes/pg-row-dev-plan-spec.md), chapter 5).

| Means | What it does |
|---|---|
| Deterministic simulation | Connects the same engine code to an in-memory source and sink and injects different faults for each seed. CI uses 20,000 new seeds in every run |
| Independent verifier | `verifier` shares no code with the engine and compares the delivered events with the source |
| Faults on real servers | Kills, restarts of servers and brokers, network failures and full disks under load, followed by a comparison |
| Long run | Load, faults and comparisons repeated for a total of 72 hours. In 145 cycles nothing was missing or duplicated. The longest that a single process ran was 2 hours 17 minutes |

`make check` and `make sim` run without a database. The other commands are in [notes/testing.md](notes/testing.md).

## Compared with Debezium

Measured against Debezium 3.8 with the same source, table and broker. The ranges come from different Debezium settings.

| | pg-row-cdc | Debezium 3.8 |
|---|---|---|
| Latency, p50 | 7 ms | 64–487 ms |
| Snapshot of 10 million rows | 25 s | 38–84 s |
| Memory | 16–93 MB (RSS of the process) | 1.2–2.7 GB (peak memory of the container) |
| Throughput with single-row transactions | 1 | up to 1.8 times as high (tuned, without Kafka transactions) |

The memory figures measure different things, so only their order of magnitude can be compared. The conditions and all results are in [notes/debezium-comparison.md](notes/debezium-comparison.md).

**What Debezium has and this does not:** sources other than PostgreSQL, schema registry and Avro, incremental snapshots, transformations (SMT).

## Main limits

- It does not continue automatically after the source fails over to a standby, and the engine itself has no high-availability setup.
- DDL itself is not delivered. After DDL that changes existing rows, the table has to be read again with `cdc snapshot`.
- The initial snapshot refuses a publication with partitioned tables, row filters or column lists.
- It stores events; it does not apply them to the same tables in another database. A consumer that does so has to be written separately.
- If a single Kafka broker without replication is killed during a commit, events can be written twice. This was seen twice in CI and is not fixed.

All rules and limits are in [notes/behavior.md](notes/behavior.md).

## Documents

Except for `SECURITY.md` and `CLAUDE.md`, these are in Korean.

| To do this | Read |
|---|---|
| See it work in the lab | [notes/lab.md](notes/lab.md) |
| Connect your own PostgreSQL | [notes/quickstart.md](notes/quickstart.md) |
| Configure, observe, handle failures | [notes/operations.md](notes/operations.md) |
| Write a program that receives the events | [notes/behavior.md](notes/behavior.md); for the Debezium format, [notes/operations.md](notes/operations.md), chapter 10 |
| Security | [SECURITY.md](SECURITY.md), [notes/security-review.md](notes/security-review.md) |
| Performance | [notes/measurement.md](notes/measurement.md) |
| Change the code and test it | [notes/testing.md](notes/testing.md), [CLAUDE.md](CLAUDE.md) |
| Design and development records | [notes/pg-row-dev-plan-spec.md](notes/pg-row-dev-plan-spec.md) and, for each phase, the spec, the development log and the test results (`v*-spec.md`, `dev-log-v*.md`, `results-v*.md` in `notes/`) |

## Repository layout

| Path | Contents |
|---|---|
| `apps/cdc` | The pipeline's binary: commands, settings, combining source and sink, the admin address |
| `apps/verifier` | The verifier that compares the sink with the source |
| `apps/producer` | Order generator and seeded load |
| `crates/cdc-core`, `cdc-engine` | Shared types and interfaces; the engine (receiving, storing, restarting, the snapshot phase). No dependency on a database driver |
| `crates/source-postgres` | Replication stream, `pgoutput` decoder, initial snapshot |
| `crates/sink-postgres`, `sink-kafka` | The two sinks |
| `crates/cdc-json`, `cdc-debezium` | The two event formats |
| `crates/pg-connect`, `cdc-telemetry` | TLS for PostgreSQL connections; logs and metrics |
| `crates/cdc-testkit` | Simulation: in-memory source and sinks, fault injection, invariant checker |
| `experiments/`, `scripts/`, `sql/` | Checks made before the design and comparison experiments, test scripts, table definitions |

The direction of dependencies between crates is a rule, checked by `make check`.

## Development

It was built in Phases 1–10: logical streaming, the structure of the engine and the simulation, the sink contract and the verifier, multiple tables and types, the Kafka sink, the initial snapshot, operational features, performance, 1.0. Each phase has a spec and a development log that also records what was not done and the mistakes made.

Candidates for after 1.0 are a MySQL source, exactly-once delivery, incremental snapshots, file and S3 sinks, and a web console. Nothing is scheduled.

## Licence

No licence has been chosen yet. The repository is public, but no permission is given to use, modify or distribute this code. This will be decided when the project is more complete.
