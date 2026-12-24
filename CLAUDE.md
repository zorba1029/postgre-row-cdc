# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What this is

A learning lab for PostgreSQL change data capture: the `cdc` binary reads committed row changes of every table of the publication `row_lab_pub` from the WAL of one PostgreSQL server (logical replication, `pgoutput`) and stores them as JSON events in `row_events`, together with the versions of the tables' schemas (`row_schemas`) and a checkpoint, in another PostgreSQL server. `producer` generates orders and seeded workloads; `verifier` checks what was stored. README and `notes/` are written in Korean; code, comments and log messages are in English.

The work follows written specs. Before changing structure or behaviour, read the spec of the current phase:

- `notes/pg-row-dev-plan-spec.md` — the phase plan (v0.1 … v1.0), design principles, and the invariants I1–I7 that every phase's completion conditions refer to.
- `notes/v0.7-spec.md` — the current phase (branch `v0.7-snapshot`): the initial snapshot. Rows that were there before the slot are read under the exported snapshot of a temporary slot and delivered as `READ` events; the stream then leaves out, per table, what committed before that snapshot. Section 9 lists the steps, `notes/dev-log-v0.7.md` says which are done. **Built so far (Steps 2 to 5):** the model and the engine (`Op::{Read, SnapshotBegin, SnapshotEnd}`, `RowEvent.index: u64`, the record of snapshots `cdc_core::Progress` and `Sink::advance`, the `Snapshot` trait, the snapshot phase `cdc-engine/src/snapshot.rs`, the leaving out per table in the Sink Actor), the simulation, and **the first start on PostgreSQL with the PostgreSQL sink**: `source_postgres::PgSnapshot` (the slot by replication command, the temporary slot, the Relation from the catalog, reading in chunks of pages with several connections, `CDC_SNAPSHOT_WORKERS`), `row_snapshots` in `sink-postgres`, `verifier snapshot`, `make snapshot`. A source without a slot (`cdc setup source --no-slot`) gets its snapshot at the first start of `cdc`; with a slot (plain `cdc setup`) everything is as before. Step 4 also made the runtime of `cdc` multi-threaded and measured (`make snapshot-bench`): the readers are about thirty times faster than the PostgreSQL sink, so their number does not change how long a snapshot takes. Step 5 checked going on after an interruption on real servers (`make snapshot ONLY=crash`, `make snapshot-faults`): the unit is the table, also when only the sink was lost (3.10 of the spec said chunks; the dev-log says why not), and a slot's creation that was given up is ended in the server. Not built yet: `cdc snapshot <table>` (Step 6), the Kafka sink (`KafkaConnector` still uses `cdc_core::NoSnapshot`; Step 7), the CI job (Step 8). The order of lock and snapshot differs from decision 16 as it was confirmed: see 3.1 of the spec.
- `notes/v0.6-spec.md` — the last finished phase (branch `v0.6-kafka-sink`): a second sink, Kafka. One Kafka transaction per commit of the pipeline, a topic per table with the row's identity as key, the event with a `source` object, a topic of schema versions, the verifier reading Kafka. Section 9 lists the steps, all done (`notes/dev-log-v0.6.md`); section 6 what is still missing (one broker without replication, no tombstones, one partition for tables without a key, a source transaction must fit in the Kafka transaction timeout).
- `notes/v0.5-spec.md` — the event model (`Value`, `Old`, `RowEvent`), typed values and the stored event of format 2, schema versions, several tables and all four replica identities, TRUNCATE, schema changes, the sink transaction in two round trips, PostgreSQL 15–19. Section 3.7 says after which DDL the events still give the table's rows; section 6 what is still missing. `notes/dev-log-v0.5.md` records each finished step with what was verified, what was not run, and mistakes.
- `notes/v0.4-spec.md` — source and sink in different servers, the sink contract S1–S6, a replication-only role, timeouts, the verifier, the load generator, fault injection.
- `notes/v0.3-spec.md` — workspace split, `Source`/`Sink`/`Connector`, deterministic simulation. `notes/v0.2-spec.md` — the streaming design and the completion conditions 2–9 that `make verify` still checks.
- `notes/kafka-contract-report.md` — the sink contract tried on Kafka (`experiments/kafka-contract`, not part of the workspace).

Each phase also keeps the output its checks and measurements printed: `notes/results-v0.N.md` holds the result lines (`PASS`, `FAIL`, `ALL PASS`, `RESULT`) of every run a step's dev-log entry relies on, verbatim, with the command, and the CI run of each commit. Add to it in the step's commit; a run that failed belongs there too.

The spec describes the target and the dev-log what was built; where they differ, the dev-log says why. Check the dev-log and the code for what is actually there, and do not document or call planned things as if they existed.

## Commands

```sh
make check           # fmt --check, clippy -D warnings, unit tests, scripts/check-deps.sh. No database needed
make sim             # deterministic simulation with faults: SEEDS=5000 START=1 (release build). No database needed
make build           # cargo build --locked --workspace --bins  ->  target/debug/{cdc,producer,verifier}
make up              # the lab: source on 127.0.0.1:55432, sink on 127.0.0.1:55436 (Docker Compose)
make smoke           # replay after an injected crash, rollback, duplicates (lab)
make live            # cdc + producer together; checks INSERT,UPDATE,DELETE order of one order (lab)
make verify          # conditions of v0.2 and v0.4 in throw-away containers (ports 55433, 55443); 20 min and more
make verifier-check  # the verifier must report events damaged on purpose (ports 55438, 55448)
make snapshot        # the initial snapshot: first start without a slot (rows, never, ddl, wait, load, i7, crash); ports 55451, 55452; ~5 min
make snapshot-faults # faults while the snapshot is taken, through Toxiproxy (reader, source, down, two, net, long); ports 55511-55515; ~7 min; not in CI
make snapshot-bench  # the snapshot measured with release binaries: readers 1-8 with and without a sink, chunk sizes, WAL kept, memory with the sink paused (ports 55453, 55454); ~7 min; not in CI
make faults          # load + injected faults through Toxiproxy, then the four checks of the verifier; ~12 min
make bench           # latency, idle cost, throughput with release binaries (ports 55434, 55444)
make kafka-bench     # the same for the Kafka path (ports 55468, 55469, 55481-55483); BATCHES="1 1000" measures the backlogs with these batch limits
make round-trips     # a sink transaction costs two round trips: bench twice, medians compared; not in CI
make versions        # verifier-check, the shortened verify and faults on PostgreSQL 15-19; ~19 min each; not in CI
make kafka-sink      # the Kafka sink: contract tests on a broker, new topics on a slow broker, setup, events, crash points, batch limit, one writer, then the verifier on Kafka (multi, load on 1 and 3 partitions, damage); ~10 min
make kafka-faults    # load + injected faults on the Kafka path (pipeline killed, source and broker restarted, network, a second pipeline, 1M rows with the broker frozen), then the verifier on Kafka; ~20 min
make kafka-contract  # the experiment of Phase 4: the sink contract on a throw-away Kafka broker; ~25 min
make kafka-precheck  # what Kafka and its client do, asked before Phase 6 was designed; ~4 min
make snapshot-precheck  # what PostgreSQL 15-19 do with a slot's exported snapshot, asked before Phase 7 was built; ~7 min, needs python3
```

- One test: `cargo test -p cdc-engine <name>` (packages: `cdc-core`, `cdc-engine`, `cdc-json`, `source-postgres`, `sink-kafka`, `sink-postgres`, `cdc-telemetry`, `cdc-testkit`, `cdc`, `producer`, `verifier`).
- One simulation seed with its record: `SIM_SEED=<seed> cargo test -p cdc-testkit --test simulation seeds -- --nocapture`. `make check` runs 200 seeds. After changing `cdc-engine`, run `make sim`.
- Decoder property tests (`proptest`) live in `crates/source-postgres/src/pgoutput_properties.rs`; `PROPTEST_CASES=200000 cargo test --release -p source-postgres properties` runs more cases. A failure is saved under `proptest-regressions/`; commit that file.
- `make verify ONLY="4 6 load"` runs some conditions (`4 msg 6 5 stop 3 9 match one 8 7 hang quiet multi ddl load i7`). `make verify BIG_ROWS=100000 ROUNDS=6 QUIET_SECS=120` is the shortened run CI uses. `make faults ONLY="crash servers"` likewise (`crash servers down net`); a failed run leaves its logs in `target/faults-logs`.
- `make bench RTT_MS=20` adds a round trip between the pipeline and each server. `LAT_GAP_MS` is the pause between the transactions of the latency sample (default 50); `ONLY_LATENCY=1` stops after it.
- `smoke` and `live` write to the lab and need exclusive use of the slot: stop any running `cdc` and `producer` first. Everything else uses its own throw-away containers and does not touch the lab.
- `PG_VERSION=16 make verify` runs a script's throw-away servers on that major version (default 17; 15–19 pass, notes/v0.5-spec.md 3.14). `make versions VERSIONS="15 19" CHECKS="verify"` runs some.
- `make kafka-sink ONLY="load damage"` runs some parts (`contract new setup events crash batch one multi load damage`); a failed run leaves its logs in `target/kafka-sink-logs`, with what the broker holds of the topics whose events differ (`broker.dump.gz`). The part `new` (`crates/sink-kafka/tests/new_topics.rs`, `NEW_TOPICS`, `NEW_CPUS`) limits the broker's CPU and reads the client's debug log; it depends on a race, so a run of it that passes does not show much: with the fix undone it failed in two runs of three (`notes/dev-log-v0.7.md`). `make kafka-faults ONLY="crash two"` likewise (`crash servers down net two big`; `BIG_ROWS`, `RSS_LIMIT_MB`, `FREEZE_SECS`), logs in `target/kafka-faults-logs`.
- `make snapshot ONLY="rows load"` runs some parts (`rows never ddl wait load i7 crash`); a failed run leaves its logs in `target/snapshot-logs`. `wait` makes an `ALTER TABLE` wait for the locks of the first reader. `crash` ends the first start at seven points, which it finds in the log of an undisturbed start (`--crash-at after-sink:N`), and starts again. `make snapshot-faults ONLY="reader long"` likewise (`BIG`, `RATE`, `LONG`, `KEEP_LOGS=1`; logs in `target/snapshot-faults-logs`): its faults come when one large table is done and the next is being read, and the sink is slowed down (`RATE` kB/s) so that this moment exists on any machine. Do not edit a script while it runs: the shell reads it as it goes. `make snapshot-bench ROWS=10000000 ONLY="copy frozen"` is the run of completion condition 8 (`copy read workers chunks wal frozen`). Its `load` part is run again (a line `NOTE`) when the source server itself could not decode the WAL of the slot: PostgreSQL 17.12 did that a few times in a hundred runs with a slot created under load with DDL (`notes/dev-log-v0.7.md`, Step 3; cause not known).
- `SOURCE_PORT`/`SINK_PORT` make another lab under another Compose project; the default lab is left alone.
- Long runs need the machine awake: wrap the whole run in one `caffeinate -i`. The container runtime has stopped answering after the machine slept.
- CI (`.github/workflows/ci.yml`) has six jobs: `check` (`make check`), `sim` (20,000 seeds that change per run), `verify` (`make verifier-check` and the shortened `make verify`), `faults`, `kafka-sink` (`make kafka-sink`) and `kafka-faults` (`make kafka-faults BIG_ROWS=100000`). A failed `faults`, `kafka-sink` or `kafka-faults` job keeps its logs as an artifact.

Running by hand: `./target/debug/cdc setup` (or `setup source`, `setup sink`; `setup source --no-slot` leaves the slot to the first start of `cdc`, which then takes the snapshot), then `./target/debug/cdc` (`--once`, `--crash-at before-sink|mid-sink|after-sink|after-feedback|after-slot[:N]`, N: which time the point is reached), `cdc tap [--once]`, `cdc inspect`; `producer demo INTERVAL_MS`, `producer create CUSTOMER CENTS`, `producer load --seed N ...`; `verifier state`, `verifier reference start|stop`, `verifier events`, `verifier journal [--before-snapshot] FILE...`, `verifier snapshot`, `verifier schemas [FILE...]`, `verifier kafka`, `verifier kafka position`.

Connections come from the environment; without it the lab is used. `CDC_SOURCE_URL` (the pipeline, as `cdc_replicator`), `CDC_SINK_URL`, `CDC_SOURCE_ADMIN_URL` (`setup source` and the producer), `VERIFIER_SOURCE_URL` (as `cdc_verifier`), `VERIFIER_SINK_URL`, `VERIFIER_WORK_URL`, `VERIFIER_KAFKA_URL` (`kafka://…/<prefix>`, for `verifier kafka` only). `scripts/pair.sh` sets all of them for a throw-away pair. `CDC_BATCH_ROWS` (default 1000) is the batch limit of the pipeline, with either sink. `CDC_SNAPSHOT=initial|never` (default `initial`) says what a first start without a slot does: read the tables, or only create the slot. `CDC_SNAPSHOT_CHUNK_BLOCKS` (default 512) is the size of a chunk in pages, `CDC_SNAPSHOT_WORKERS` (default 4) the number of connections that read; the memory of a snapshot grows with both (a chunk for each reader and two more). `CDC_SNAPSHOT_START_SECS` (default 300) is how long creating the slot or a snapshot waits for the transactions that are open before it is given up and tried again. `CDC_SNAPSHOT_TEST_PAUSE_MS` and `CDC_SNAPSHOT_TEST_LOCK_PAUSE_MS` are for `scripts/snapshot.sh` only.

`CDC_SINK_URL=kafka://<host:port>[,…]/<prefix>` chooses the Kafka sink (the prefix: letters, digits, `_`, `-`). Its settings: `CDC_KAFKA_PARTITIONS` and `CDC_KAFKA_REPLICATION` (of the topics it creates for tables; default 1), `CDC_KAFKA_TXN_TIMEOUT_MS` (default 900000), `CDC_KAFKA_QUEUE_KBYTES`, `CDC_KAFKA_INT8_AS_TEXT=1`, `CDC_KAFKA_CLIENT=name=value,…`. `cdc setup sink` creates `<prefix>.checkpoint` and `<prefix>.schemas`; `cdc inspect [--last N]` prints committed records (topic, partition, offset, key, value, separated by tabs). A consumer of the topics must use `isolation.level=read_committed`.

## Architecture

Cargo workspace (`crates/*`, `apps/*`); dependency versions live in the root `Cargo.toml`.

```
cdc-core         shared types (Change, Relation, Lsn, Point), the Source/Sink/Connector/Probe/Encoder traits,
                 Error, the numbering of schema versions (Versions), who may open a sink (Claim),
                 the Snapshot trait and the record of snapshots (Progress, Advance)
cdc-engine       Receiver Actor, Sink Actor, Supervisor, the snapshot phase   -> cdc-core, tokio, tracing
source-postgres  replication connection, pgoutput Decoder, slot and server queries,
                 PgSnapshot (snapshot.rs): slots by replication command, tables read under the exported snapshot   -> cdc-core
cdc-testkit      in-memory Source/Sink with faults (a sink like PostgreSQL, a log, a sink like Kafka),
                 an in-memory snapshot source, invariant checker, simulation (tests/simulation.rs)
cdc-json         the event and a schema version as JSON; JsonEncoder for sinks that store records   -> cdc-core
sink-postgres    multi-row INSERT + checkpoint, ownership of the sink    -> cdc-core, cdc-json
sink-kafka       one Kafka transaction per commit, topic per table, position and schema topics,
                 ownership of the sink    -> cdc-core, rdkafka (is handed an Encoder)
cdc-telemetry    log initialisation
apps/cdc         CLI, signal handling, PgConnector and KafkaConnector (start state, opening both ends),
                 setup, `tap`
apps/producer    order generator; `load`: the seeded workload (plan.rs) and its journal (load.rs)
apps/verifier    state, events, journal and schemas: the sink against the source; `kafka`: a Kafka sink read and
                 copied for them; shares no code with the pipeline
experiments/kafka-contract   Sink and Connector on Kafka, its own workspace
```

Dependency direction is a rule, not a habit (`scripts/check-deps.sh`, part of `make check`):

- `cdc-core` depends on the standard library only.
- `apps/cdc` runs on a multi-threaded runtime (the readers of a snapshot parse rows at the same time); the engine does not rely on it, and the simulation runs it on one thread.
- `cdc-engine` must not depend on a database driver. It sees the outside only through the traits in `crates/cdc-core/src/port.rs`, so the same code runs against in-memory implementations.
- A source or a sink depends on `cdc-core`, not on the engine and not on another source or sink. `sink-postgres` also uses `cdc-json`; `sink-kafka` does not: it is handed an `Encoder`.
- `verifier` must not depend on `cdc-core`, `cdc-engine`, `cdc-json`, `source-postgres`, `sink-postgres` or `sink-kafka`: what it reports is only worth something if it shares no code with what it checks.
- Library crates never end the process.

### The pipeline

```
Source -> Receiver Actor --bounded channel (1024) of Change--> Sink Actor -> Sink
              ^                                                    |
              +---------------- Durable (watch) -------------------+
Supervisor: asks the Connector for the start state, opens Source and Sink, runs both actors, restarts them
```

- **Nothing is written to the source.** `row_events` and `row_checkpoint` are in the sink. The pipeline connects to the source as `cdc_replicator` (LOGIN REPLICATION, SELECT on the published tables only, which the snapshot needs); `setup source` needs an administrator, `setup sink` does not.
- **A sink transaction is two exchanges.** `sink-postgres` sends `BEGIN READ WRITE`, new schema versions, the rows and the checkpoint without waiting for each answer (`tokio::join!` with `biased;`), checks that the checkpoint moved, then sends `COMMIT`. The connection is read-only by default, so that none of these can take effect outside the transaction. Every 500 rows are answered before more are sent. A sink that returned an error is not used again.
- **The Kafka producer sends one request at a time** (`max.in.flight.requests.per.connection=1`), a record that is reported as delivered without an offset fails the commit, and a producer that aborted a transaction is replaced before the next one (with one request at a time, the next transaction of the same producer was refused for skipped sequence numbers). With several requests on their way a record was lost without an error: the first request to a partition the broker had listed and not opened yet was turned down, the next was accepted, and librdkafka took the first for stored ("implicitly acked"); the broker accepts any first sequence number of a producer it has no record of in a partition. Do not raise the setting (`CDC_KAFKA_CLIENT` can), and do not drop the check of the offset (`notes/dev-log-v0.7.md`).
- **Position rule (I5).** The only position reported to the server is the one the sink has made durable. Events and checkpoint are stored in one sink transaction. Each run starts from the sink's checkpoint, not from the slot.
- **Delivery is at-least-once.** Every event has the key `(commit_lsn, event_index)`; the sink inserts with `ON CONFLICT DO NOTHING`, so a replayed transaction shows `inserted=0`.
- **Backpressure.** The channel between the actors is bounded; when the sink is slow the receiver stops reading. The Sink Actor commits only between source transactions (batch closes at `Settings::batch_rows` rows, default 1,000 and `CDC_BATCH_ROWS`, at 50 ms, or at an empty mailbox).
- **Idle advance.** While the published table is quiet, keepalives become `Change::Idle` markers (at most one per 10 s) so the checkpoint and the slot still move.
- **Supervision is one-for-all.** When one actor stops, the other is stopped and both restart from the checkpoint. Only errors the source or sink classified as transient (`cdc_core::Error::transient`) are retried, with backoff 1 s … 30 s; everything else ends the process. Classification happens in `source-postgres` / `sink-postgres`, never in the engine.
- **Every call to the outside is bounded.** Sink calls 30 s, reading the start state and opening 10 s, closing the source 15 s; beyond that the call is given up as a transient error. A source that sends nothing for its `silence_limit` (the server's `wal_sender_timeout`; the client stays quiet when idle so that the server asks) is taken for dead. A source that ends the stream is a transient error too.
- **First start.** No slot, a sink without a position and `CDC_SNAPSHOT=initial`: the engine records the published tables as pending, creates the slot, lists the tables again (one published meanwhile), records the slot's position, and reads the tables before the stream starts. `PgSnapshot` takes the snapshot of a temporary slot first, then `ACCESS SHARE` on the tables in the reading transaction, then compares each table's definition as that snapshot sees it with the definition now; a difference means the table was changed in between and another snapshot is taken (up to five). With several readers, all take the snapshot first, the first one locks and may wait, and the others lock at once with `NOWAIT`: a reader that waited would wait behind a statement that waits for the first reader, for ever and unseen by the server, so a refused lock means another snapshot too. Creating a slot waits in the server for every open transaction, also after the client has gone: a creation that is given up ends its server process from another connection (`GivenUp` in `snapshot.rs`), or the next start finds the slot in use and ends after 30 s as if another pipeline were running. A run that is interrupted goes on by tables: those that are done are skipped, one that was being read is read again from its beginning under a new snapshot, and the rows of the attempt that was given up stay in the sink before its last `SNAPSHOT_BEGIN`. Taking the lock before the snapshot deadlocks with a waiting TRUNCATE or ALTER TABLE without the server noticing: do not go back to that order. A publication with something that is not a plain table, a row filter, a column list or published generated columns is refused.
- **Start check.** The run is refused when the slot is missing (and the sink has a position), invalidated (`wal_status=lost`), ahead of the sink checkpoint, or when the sink is not initialised for this source (system identifier, database, timeline), or is the source itself. These are fatal by design; do not turn them into retries.
- **One pipeline per sink (S6).** The rule is `cdc_core::Claim`, used by every connector and sink, the in-memory ones included. Each process chooses an owner name; opening the sink writes it to `row_checkpoint.owner` and raises `generation`, and a commit checks the generation. A pipeline that finds another owner ends as `superseded` and never takes the sink back. An opening whose answer was lost is recognised as its own by the name. There is no advisory lock; the slot allows one reader.
- **Crash injection.** The source and the sink tell a `Probe` when they pass a named `Point`, only for a transaction that carried events. `--crash-at` installs `CrashProbe` (`apps/cdc`), which exits with code 86 there. `smoke.sh`, `verify.sh` and `faults.sh` depend on the code and on replay afterwards.

### Rules for `cdc-engine` (v0.3-spec 3.4)

The engine is meant to run deterministically under Tokio's paused time: use `tokio::time` only (no `std::time::Instant::now`, no `SystemTime`), `select!` with `biased;` ordered stop → durable → receive, randomness only from a seed passed in, no threads.

### Checking what was stored

- `verifier state` rebuilds the table from the events and compares it with the source (writes must have stopped).
- `verifier reference start` creates a second slot (`test_decoding`) before the changes to compare; `verifier events` matches every decoded change with the stored events by transaction id and place, and drops the slot.
- `verifier journal` compares the journal of `producer load` with the sink: committed markers present once, rolled back ones absent. Rows carry the transaction and statement that wrote them in `orders.origin` (`r1.s2.t3`, `r1.s2.t3.n4`).
- `verifier snapshot` checks the snapshots in the sink: markers in pairs and equal to `row_snapshots`, `READ` only between them and numbered from 2³² without gaps, a row once in the last snapshot of its table, no stream event of a table before its snapshot's position. `verifier state` starts a table from the `READ` events after its last `SNAPSHOT_BEGIN`; `verifier journal` counts a marker row found in a `READ`, a transaction found partly in `READ` and partly in the stream as `split`, and takes the journal of a run that ended before the slot with `--before-snapshot`.
- `verifier schemas` checks the record of schema versions (`row_schemas`): numbers without gaps, no version equal to the one before it, every event pointing to a recorded version and having its columns, the newest version equal to the source's catalog; with the journals of the load, every DDL that changed a table made one version with the schema the journal recorded.
- `verifier kafka` reads a Kafka sink to its end as a consumer of committed records (its own reader in `apps/verifier/src/kafka.rs`, rdkafka only), refuses with exit code 2 while a transaction is open, checks what only Kafka can get wrong (an event twice in a partition, order within a partition, the partition of a key, TRUNCATE in every partition, records that do not match their value, events beyond the position record, another content in an uncommitted copy) and stores a copy as `row_events`, `row_schemas`, `row_checkpoint` in the database of `VERIFIER_SINK_URL`, which must hold nothing else (the table `verifier_kafka_copy` marks a copy). The four checks above then run on the copy unchanged; use `verifier events --wait 0` there.
- `producer load` changes the schema of its session's table (one transaction in `--ddl-one-in`, default 30; 0: none). `verifier events` reads a change of a table with several versions by the identity of the version its stored event points to, and `verifier state` drops the values of columns that a later version does not have.
- `producer load` never looks at the database when it plans, so one seed gives each session the same SQL in every run.

## Logging

All binaries log through `tracing` to **stderr**; stdout carries only command results (`producer create` prints the id, `producer load` its totals, `cdc inspect` the events, `verifier` its result lines). Keep it that way: scripts capture stdout as data.

- `RUST_LOG` selects levels (default `info`). Targets are crate names: `cdc`, `cdc_engine`, `source_postgres`, `sink_postgres`, `producer`, `verifier`. `RUST_LOG=debug` also shows the drivers' SQL.
- `stream{run=N}` is the span of the N-th life of the two actors.
- Scripts parse log lines and result lines: `live-test.sh` matches ` event op=DELETE ` (a debug line; the script sets `RUST_LOG=info,sink_postgres=debug`) and ` order op=INSERT id=`; `verify.sh`, `faults.sh` and `kafka-faults.sh` grep `restarting`, `invalidated`, `ahead of the sink checkpoint`, `superseded`, `the source sent nothing for`, `the sink did not answer`, `the source keeps the WAL` (with `behind_bytes=`); `snapshot.sh` greps `snapshot done`, `another one is taken` (with `tables=`), `a statement waits for the tables of the snapshot`, `the snapshot is made, waiting before the tables are locked`, `the first reader has its locks`, and for `crash` the lines `snapshot of a table begins` (with `relation=`), `chunk stored` (debug, with `rows=`), `snapshot of a table is done`; `snapshot-faults.sh` greps `restarting`, `superseded`, `creating the replication slot took longer than`, `starting the snapshot took longer than`; `snapshot-bench.sh` reads the times of `snapshot taken` and `snapshot done`; the scripts read `field=value` from the lines `state …`, `events …`, `journal …`, `schemas …`, `snapshot …`, `kafka …`, `position …` of the verifier and `load …` of the producer. Changing those messages, their fields or their level means changing the scripts in the same change.
- Use `%` for string fields (`op = %"INSERT"`); without it the value is quoted and the scripts' patterns no longer match.

## Scope and limits

The tables of one publication (`row_lab_pub`; the lab has `orders` with identity FULL, `order_items` DEFAULT, `accounts` USING INDEX, `type_lab` for the types, and the load's own tables), one slot (`row_lab_slot`), one pipeline per sink, source and sink in different PostgreSQL servers (15–19, the same version on both in every run so far), no TLS. TRUNCATE is one event per table. A changed schema is a new row of `row_schemas`; DDL itself is not delivered, and after DDL that changes existing rows (ADD COLUMN with a default, RENAME COLUMN) the events no longer give the table's rows. Integers, floats and booleans are JSON numbers and booleans; everything else is PostgreSQL's text. The initial snapshot exists for the PostgreSQL sink only and is taken at the first start only (no snapshot of one table on request, none for a table published later); an interruption during it goes on by tables, not by chunks. No streaming of transactions in progress, no two-phase decoding. An unsupported message stops the run without acknowledging the transaction. `cdc setup` is for the dedicated lab only, and refuses a sink that holds events of format 1. A Kafka sink was run against one broker (Apache Kafka 4.4.0) without replication, encryption or authentication. Section 6 of `notes/v0.6-spec.md`, of `notes/v0.5-spec.md` and of `notes/v0.4-spec.md` list the known gaps to a production system and the phase each belongs to.
