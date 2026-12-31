# The comparison with Debezium (Phase 9, `notes/v0.9-spec.md` 3.8)

`run.sh` measures `cdc` with its Kafka sink and Debezium's PostgreSQL connector on Kafka Connect
the same way, from outside: a consumer of committed records on the host, and the counters of the
process or the container. It is not part of the workspace and not in CI. The report is
`notes/debezium-comparison.md`; this directory only holds what makes the numbers.

`records.sh` is another comparison (Phase 10, `notes/v1.0-spec.md` 3.5): Debezium and `cdc` with
`CDC_KAFKA_FORMAT=debezium` read one source, and `records.py` compares their records one by one.
The differences that are allowed are listed there; any other fails the run. About a minute, after
`make build`; ports 55671-55673, records in `target/debezium-records`.

## Running

```sh
caffeinate -i sh experiments/debezium-compare/run.sh                 # everything, about an hour
ONLY="cdc dbz small big" sh experiments/debezium-compare/run.sh      # some subjects, some measures
sh experiments/debezium-compare/run.sh down                          # remove the containers
```

Needs docker, curl, python3, perl, cargo, and the image `quay.io/debezium/connect:3.8.0.Final`.
Ports 55641 (PostgreSQL), 55642 (Kafka), 55643 (Connect's REST interface); containers
`pg-row-cdc-dbz-{pg,kafka,connect}`, network `pg-row-cdc-dbz-net`. Logs in
`target/debezium-compare-logs`. A snapshot of 10 million rows puts about 6 GB into the broker's
container for a Debezium subject; it goes with the container.

Subjects (`ONLY` names some; without one, all): `cdc`, `dbz` (at least once, defaults),
`dbz-tuned` (at least once, the settings of `TUNED`), `dbz-eos` (exactly once). One at a time,
each group of measures on a fresh source and a fresh broker.

Measures (`ONLY` names some; without one, all): `latency idle start small big` (one life of the
containers), `snapshot`, `kill`.

| Variable | Default | |
|---|---|---|
| `LAT_N`, `LAT_GAP_MS` | 200, 50 | single-row INSERTs of the latency sample and the pause between them |
| `IDLE_SECS` | 30 | the idle window |
| `SMALL_TX` | 50000 | backlog of single-row transactions |
| `BIG_ROWS` | 500000 | rows of the one large transaction |
| `SNAP_ROWS` | 10000000 | rows of the table the snapshot reads |
| `KILL_TX`, `KILL_CLIENTS`, `KILL_RATE` | 60000, 4, 0 | the load of `kill`: pgbench transactions (INSERT, UPDATE, DELETE of one row: three source transactions), its clients, its rate (0: no limit) |
| `HEAP_OPTS` | the image's (`-Xms256M -Xmx2G`) | the worker's heap |
| `TUNED` | see below | connector settings of `dbz-tuned`, `NAME=VALUE` separated by spaces |
| `DBZ_SETTINGS` | none | more connector settings for every Debezium subject |
| `QUIET_SECS`, `LIMIT_SECS` | 3, 3600 | how long a topic is watched for records beyond the expected ones; how long a measure may take |
| `BUILD` | 1 | 0: do not build `target/release/cdc` and the consumer |
| `PG_VERSION`, `KAFKA_IMAGE`, `DEBEZIUM_IMAGE` | 17, `apache/kafka:4.4.0`, `quay.io/debezium/connect:3.8.0.Final` | |

## What is the same for every subject

- The source: `postgres:17-alpine`, `wal_level=logical`, the table
  `items(id bigint identity primary key, customer text, cents int, note text)` with replica
  identity DEFAULT, the publication `cmp_pub FOR TABLE public.items` and the role `cdc_replicator`
  (LOGIN REPLICATION, SELECT on the table), all made by the script. Debezium is given the
  publication (`publication.autocreate.mode=disabled`); each subject creates the slot `cmp_slot`
  at its first start, on a fresh server.
- The broker: one, with the settings of `scripts/broker.sh`. The table's topic
  `cmp.public.items` (one partition, no replication) is created by the script before the subject.
- The consumer (`src/main.rs`, rdkafka): on the host, `isolation.level=read_committed`,
  `fetch.wait.max.ms=5`. A time is taken when a record is given to it, with the host's clock; a
  subject's start is the moment just before the script starts the process or the container.
- The order of the steps, the SQL of the loads, and the sizes.

## The lines

Every result is a line `RESULT subject=… measure=… key=value …` on stdout.

- `conditions subject=all` — images, the topic, the table, the consumer, Docker and the host, the
  sizes, and what is not equal. `conditions subject=X` — what the subject runs with: for `cdc` the
  values `cdc config` prints; for Debezium the JVM's options from the running process, the
  worker's `offset.flush.*` and `exactly.once.*` from its properties file, the connector's
  configuration as the REST interface returns it, and the documented defaults of what was not set.
  `kafka_transactions` says what the subject writes per source transaction.
- `measure=first-start` — not a measure: the first start on an empty table with one row written
  right after it. It only says that the subject streams before the measures begin.
- `measure=latency` — `p50_ms p95_ms max_ms`: from the source's answer to the INSERT (which
  commits) until the record is given to the consumer; `from_sending_*`: from sending the INSERT.
- `measure=idle` — CPU milliseconds of the subject, of the source's container and of the broker's
  container over `seconds`, and the WAL the source wrote meanwhile.
- `measure=start` — `seconds`: the subject stopped, one row written; from the start (process, or
  `docker start` of the worker's container with its connector registered) until the record is
  readable.
- `measure=small`, `measure=big` — `seconds`: from the start until the last of `rows` is readable;
  `rows_per_s`; `seconds_to_first_record`; `rows_per_s_after_start`: without the seconds of
  `measure=start` of the same run (only when `start` was measured); the memory (below);
  `more_records`: row records that came in the `QUIET_SECS` after the last expected one (anything
  but 0 fails the run: the subject wrote something twice after an orderly stop).
- `measure=snapshot` — `seconds`: from the first start until the last of `rows` READ records is
  readable; `seconds_from_registering` (Debezium): from the POST of the connector, which the
  script sends as soon as the worker's REST interface answers; `table_bytes`.
- `measure=kill` — `killed_after_s`: how far into the load the subject was killed (when half of
  the load's rows were inserted); `records_readable_before_restart`; `catch_up_seconds`: from the
  start after the load has ended until every expected key and operation was seen once (`none`
  when one never came: the consumer gives up a minute after the last record, and a `FAIL` line
  follows);
  `records`, `distinct`, `expected`, `missing`, `duplicates` (`records - distinct`), `twice_c/u/d/t/r`
  (keys with more than one record of that operation; `t`: tombstone, `r`: snapshot),
  `most_copies`, `other_records` (the markers of a snapshot `cdc` writes into the topic),
  `load_tps` (pgbench).
- `peak_rss_mb` (`cdc`) and `cgroup_memory_peak_mb` (Debezium) are the most memory since the
  subject's last start, and **not the same quantity**: the resident set of one process, sampled
  five times a second with `ps`, and `memory.peak` of the container's cgroup.
- `FAIL …` says what did not work; the last line is `RESULT ALL PARTS RAN` or
  `RESULT SOME PARTS FAILED` (exit code 1).

## What is not equal

- **Where they run.** `cdc` is a process on the host and reaches the source and the broker
  through the published ports of the container runtime; Debezium runs in a container on their
  network. With a runtime that keeps containers in a virtual machine (macOS) the two paths differ,
  and so do the CPUs the two may use.
- **Memory**: see above. The JVM also takes what its heap setting allows, so Debezium's number
  follows `HEAP_OPTS` more than the load; measure with two heaps to see it.
- **What is written.** `cdc`: one Kafka transaction per commit of the pipeline (whole source
  transactions, up to 1,000 rows or 50 ms), with the position in it. Debezium at least once: no
  transactions, the position stored every `offset.flush.interval.ms` (60 s in the image).
  Debezium exactly once: one transaction per poll batch. The values differ too: Debezium's
  envelope without schemas was about 520 bytes larger than the row
  (`experiments/v09-precheck/q5-debezium/REPORT.md`), and `dbz-tuned` compresses (lz4).
- **A DELETE** is two records for Debezium (the event and a tombstone, `tombstones.on.delete=true`
  by default) and one for `cdc`. Only `kill` deletes: its expected records are 4 a pgbench
  transaction for Debezium and 3 for `cdc` (`records_per_transaction`).
- **The snapshot.** `cdc` reads with 4 connections by default (`snapshot.workers`), Debezium with
  one thread (`snapshot.max.threads=1`). `cdc` writes two markers into the topic.
- **The start.** For `cdc` it is the process; for Debezium the container: the JVM, the worker
  joining its group, and the connector's task. In `snapshot` Debezium's first start also has the
  worker's start before the connector can be registered (`seconds_from_registering` is without it).
- **The first position.** Debezium at least once starts with the snapshot again when it is
  stopped before it stored a position; the script waits for the first stored position (up to
  `offset.flush.interval.ms`) before it measures. `cdc` and Debezium exactly once need no wait.
- **Duplicates after a kill** of Debezium at least once are everything since the last stored
  position: a function of `offset.flush.interval.ms` and of when the kill comes, not of the load.

## The settings of `dbz-tuned`

The documentation of Debezium 3.8 gives no numbers for throughput. Read on 2026-12-26:

- the connector's reference (debezium.io/documentation/reference/stable/connectors/postgresql.html)
  describes `max.batch.size` (2048), `max.queue.size` (8192), `poll.interval.ms` (500),
  `snapshot.fetch.size` (10240) and says only "Always set the value of max.queue.size to be larger
  than the value of max.batch.size";
- the FAQ (debezium.io/documentation/faq) says to shorten `offset.flush.interval.ms` and raise
  `offset.flush.timeout.ms` when records come very fast and offsets cannot be flushed, to *reduce*
  `max.batch.size` and `max.queue.size` when batches are too large, and that
  `producer.override.*` in a connector needs `connector.client.config.override.policy=ALL`;
- the posts tagged `performance` on debezium.io/blog measure with defaults or other deployments
  (Debezium Server, the embedded engine) and recommend no values for Kafka Connect.

So the values are this script's choice, of documented settings only:

| Setting | Value | Default | Why |
|---|---|---|---|
| `max.batch.size` | 8192 | 2048 | four times the default: more records a poll |
| `max.queue.size` | 32768 | 8192 | the default's ratio to the batch (four times), as the reference asks for a larger queue |
| `poll.interval.ms` | 50 | 500 | how long the connector waits for new events in each iteration |
| `producer.override.batch.size` | 262144 | 16384 | Kafka's producer: larger requests |
| `producer.override.linger.ms` | 10 | 5 | Kafka's producer: time to fill them |
| `producer.override.compression.type` | lz4 | none | Kafka's producer: less to send and store |

The worker of the image accepted the overrides without a setting of its own, and its log shows
the producer with them. `TUNED="…"` replaces the list.

## Left out

- A Debezium snapshot with several threads (`snapshot.max.threads`; the reference calls the
  chunked form incubating): `DBZ_SETTINGS="snapshot.max.threads=4"` would run it; not tried.
- The heap at a second size: run again with `HEAP_OPTS`.
- A kill before Debezium's first stored position, and a kill with the subject started again
  while the load still runs.
- Idle cost and latency are measured once, in the life of the subject that took the first start.
