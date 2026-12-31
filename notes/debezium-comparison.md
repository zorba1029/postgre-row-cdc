# Comparison measurements with Debezium (v0.9, 2026-12-26)

English | [한국어](debezium-comparison-kr.md)

`cdc` (Kafka sink) and the PostgreSQL connector of Debezium 3.8.0.Final (Kafka Connect) were measured from the outside, with the same source, the same table and the same broker. The results, one line each:

- **Latency**: `cdc` p50 7 ms. Debezium has about 480 ms with its defaults (polling interval 500 ms), and 65 ms with the polling interval reduced to 50 ms.
- **Throughput**: with a large transaction (5 million rows) `cdc` is the fastest (230,000 rows per second; Debezium 110,000–210,000). With single-row transactions (500,000) the tuned Debezium is 1.8 times as fast as `cdc` (200,000 against 120,000 per second). Compared with Debezium exactly-once, which gives the same guarantee (Kafka transactions), `cdc` is 1.2 times as fast.
- **Initial snapshot** (10 million rows): `cdc` 25 seconds, Debezium with defaults 73 seconds, tuned 38 seconds, exactly-once 83 seconds.
- **Resources**: the peak RSS of `cdc` is 16–93 MB. The container of the Debezium worker had 1.8–2.7 GB with a heap of 2 GB, and 1.2–1.7 GB with a heap of 1 GB (these are not the same quantity: see below).
- **Start**: `cdc` 2.2–2.6 seconds, Debezium 11 seconds.
- **Kill**: `cdc` had 0 missing and 0 duplicates. Debezium at-least-once had 0 missing, and all records after the last stored position (about 120,000) were written again. Debezium exactly-once had 0 duplicates, but in three of five runs one tombstone was not in the topic.

The figures were measured on one machine, and the two sides run in different places (`cdc` on the host, Debezium in a container). Read only the items where the difference is several times; do not read differences of tens of percent.

## Conditions

| | Kept the same for all |
|---|---|
| Source | PostgreSQL 17.12 (`postgres:17-alpine`), `wal_level=logical`. Table `items(id bigint identity primary key, customer text, cents int, note text)`, replica identity DEFAULT, about 60 bytes of data per row (1.0 GB for 10 million rows). The script creates the publication and the role (`cdc_replicator`: LOGIN REPLICATION, SELECT on the table); each target creates its slot at its first start |
| Broker | One Apache Kafka 4.4.0 broker, no replication. The script creates the table's topic (1 partition) beforehand |
| Measuring side | A consumer on the host (rdkafka, `isolation.level=read_committed`). The time a record was received and the time the target was started are both taken from the host's clock |
| Order | Only one target runs at a time. Each group of measurements (stream, snapshot, kill) starts with a new source and a new broker |

| Target | Settings | How it writes to the topic |
|---|---|---|
| `cdc` | Release build (commit `87ca2a7`), all defaults: batches of 1,000 rows or 50 ms, 4 connections reading the snapshot, chunks of 512 pages | One Kafka transaction per commit of the pipeline (a source transaction is not split). The position is a record of that transaction too. Values are JSON, and schemas are in a separate topic. It does not write tombstones |
| Debezium defaults | One Kafka Connect 4.4.0 worker in distributed mode, one task. JVM `-Xms256M -Xmx2G`, G1. `plugin.name=pgoutput`, JSON converter (`schemas.enable=false`). The rest are defaults: `max.batch.size=2048`, `max.queue.size=8192`, `poll.interval.ms=500`, `snapshot.fetch.size=10240`, `snapshot.max.threads=1`, `tombstones.on.delete=true`, producer `linger.ms=5`, `batch.size=16384`, no compression | No transactions. The position is stored every `offset.flush.interval.ms` (60 seconds). A DELETE is two records, the event and a tombstone |
| Debezium tuned | In addition to the above `max.batch.size=8192`, `max.queue.size=32768`, `poll.interval.ms=50`, producer `batch.size=262144`, `linger.ms=10`, `compression.type=lz4` | The same. Records are compressed |
| Debezium exactly-once | In addition to the defaults, worker `exactly.once.source.support=enabled`, connector `exactly.once.support=required` | One Kafka transaction per poll batch (up to 2,048 records), with the position in it. It is unrelated to the boundaries of source transactions |

The tuned values were chosen for this measurement. The documentation of Debezium 3.8 (connector reference, FAQ, posts with the tag `performance`; read on 2026-12-26) recommends no figures for throughput: the reference only says to set "`max.queue.size` larger than `max.batch.size`", and the FAQ says to reduce both values when batches are large. So, using only settings that are in the documentation, the batch and the queue were made four times as large, the polling interval was reduced to one tenth, and the producer's requests were made large. There may be values that are more favourable to Debezium.

## Results

**Latency** (200 single-row INSERTs at intervals of 50 ms; from the source's answer to the INSERT until the consumer receives the record, ms; two runs):

| Target | p50 | p95 | Maximum |
|---|---:|---:|---:|
| `cdc` | 7.2 / 7.5 | 15.1 / 16.6 | 23.7 / 23.4 |
| Debezium defaults | 474.7 / 486.5 | 846.5 / 860.3 | 935.7 / 961.0 |
| Debezium tuned | 64.0 / 65.7 | 104.9 / 102.3 | 128.2 / 115.3 |
| Debezium exactly-once | 411.2 / 439.2 | 724.1 / 675.5 | 1,014.7 / 794.5 |

**Backlog** (what was written while the target was stopped; from the start until the last record is read; one run):

| Target | Start (s) | 500,000 single rows (s) | Rows/s without the start | Transaction of 5 million rows (s) | Rows/s without the start |
|---|---:|---:|---:|---:|---:|
| `cdc` | 2.16 | 6.49 | 115,473 | 23.64 | 232,774 |
| Debezium defaults | 11.30 | 15.36 | 123,152 | 48.98 | 132,696 |
| Debezium tuned | 11.15 | 13.61 | 203,252 | 35.22 | 207,727 |
| Debezium exactly-once | 11.49 | 16.86 | 93,109 | 56.39 | 111,358 |

"Start" is the time from starting a stopped target, for which one row was written, until that record is read (measured in the same run). For `cdc` the large transaction is one Kafka transaction, so its first record is read only at 20.1 seconds (with Debezium, records are read one after another from 16.6–17.9 seconds on). In backlogs one tenth the size (50,000 single rows, 500,000 rows; two runs) most of the time is the start: `cdc` 2.6–3.0 seconds and 4.1 seconds, Debezium 11.3–12.7 seconds and 13.4–26.2 seconds.

**Initial snapshot** (10 million rows; from the first start until the last `READ` record is read, seconds; two runs):

| Target | From the start | From registering the connector | Rows/s |
|---|---:|---:|---:|
| `cdc` (4 reading connections) | 24.67 / 24.90 | – | 405,350 / 401,606 |
| `cdc` (1 reading connection) | 23.54 | – | 424,808 |
| Debezium defaults | 72.55 / 72.58 | 64.06 / 63.68 | about 156,000 from registering |
| Debezium tuned | 38.74 / 37.53 | 30.14 / 29.01 | about 338,000 from registering |
| Debezium exactly-once | 84.00 / 82.51 | 75.19 / 74.17 | about 134,000 from registering |

**Resources and start**:

| Target | CPU in 30 idle seconds (ms) | Start (s) | Memory |
|---|---:|---:|---|
| `cdc` | 30 / 20 | 2.60 / 2.60 | Peak RSS: start 16 MB, backlog 19–30 MB, snapshot 93 MB (67 MB with 1 connection), kill 20 MB |
| Debezium defaults | 376 / 477 | 11.27 / 11.32 | Peak of the cgroup: 2.0–2.7 GB with a heap of 2 GB, 1.3–1.7 GB with a heap of 1 GB |
| Debezium tuned | 762 / 725 | 10.82 / 10.85 | 1.8–2.6 GB, 1.2–1.5 GB with a heap of 1 GB |
| Debezium exactly-once | 1,138 / 846 | 11.41 / 11.38 | 2.0–2.6 GB, 1.2–1.5 GB with a heap of 1 GB |

In the same 30 seconds the broker's CPU time was 913 / 959 ms with `cdc`, 791 / 725 ms with the Debezium defaults, 746 / 739 ms tuned, and 1,124 / 1,163 ms with exactly-once: also when it is quiet, `cdc` writes its position every 10 seconds in a Kafka transaction.

**Kill** (pgbench with 60,000 transactions, each an INSERT, an UPDATE and a DELETE of one row. The target is killed when half of the rows are in, and started again after the load has ended. Expected records: 180,001 for `cdc`, 240,001 for Debezium including tombstones):

| Target | Runs | From the new start until everything is read (s) | Missing | Records written twice |
|---|---:|---:|---:|---:|
| `cdc` | 2 | 3.37 / 2.85 | 0 / 0 | 0 / 0 |
| Debezium defaults | 2 | 13.33 / 13.16 | 0 / 0 | 118,769 / 116,648 |
| Debezium tuned | 2 | 12.24 / 12.16 | 0 / 0 | 120,412 / 120,547 |
| Debezium exactly-once | 5 | 13.41 / 13.27 (the two in which everything arrived) | 1 in each of three runs | 0 (all five) |
| Debezium exactly-once, `tombstones.on.delete=false` | 3 | 13.05 / 12.96 / 13.13 | 0 | 0 |

## Interpretation

- **Debezium's latency is its polling interval.** With the default of 500 ms p50 is about 480 ms, with 50 ms it is 65 ms. `cdc` commits at once when there is nothing more to receive, so it has no interval (7 ms). That value is close to the time of one Kafka transaction.
- **With single-row transactions, `cdc` is slower in proportion to the number of Kafka transactions.** `cdc` commits a transaction every 1,000 rows (or 50 ms). Debezium at-least-once, which uses no transactions, equals `cdc` with its defaults (120,000 against 120,000), and is 1.8 times as fast with larger batches and compression. Exactly-once, which uses transactions, is slower than `cdc` (90,000). With a large transaction `cdc` writes one transaction and does not have that cost; what remains is the encoding (`measurement.md`).
- **The difference in the snapshot is not the number of reading connections.** `cdc` takes the same time with a single connection (23.5 seconds): the slow side is the writing side. That the tuned Debezium is twice as fast as the defaults is also a difference on the writing side (the producer's batches and compression).
- **Memory is not a comparable quantity here, but the order of magnitude differs.** The RSS of `cdc` is 16–93 MB depending on the load, and the peak of the Debezium container follows the heap setting (about 2 GB with 2 GB, about 1.4 GB with 1 GB).
- **The duplicates after a kill are exactly the difference between the guarantees.** At-least-once writes again from the last stored position (every 60 seconds): in these runs, that was every record written before the kill. `cdc` and exactly-once write the position in the same Kafka transaction as the events, so there are no duplicates.
- **With Debezium exactly-once a tombstone was missing.** In three of five runs all 60,000 DELETE events were there, but only 59,999 tombstones. The two runs whose logs were examined look the same: the last record of the last Kafka transaction committed before the worker was killed is the DELETE event of some key, the first record of the restarted worker is the next change, and the tombstone of that key is nowhere in the partition (`results-v0.9.md`). With tombstones switched off, nothing was missing in all three runs. From observation, this is the case in which a DELETE event and its tombstone are split over two poll batches (transactions) and only the first is committed. The cause was not verified in Debezium's code. It did not appear in the precheck (the worker restarted at once in the middle of the load, twice). In a topic with compaction, the DELETE event of that key stays and is not removed. `cdc` does not write tombstones yet (`v0.6-spec.md`, chapter 6), so there is nothing to compare on this point.

## What could not be made equal

| Item | `cdc` | Debezium |
|---|---|---|
| Where it runs | A process on the host. It reaches the source and the broker through ports published by the container runtime (OrbStack) | A container in the same network as the source and the broker |
| What was measured as memory | RSS of the process (the maximum of five samples per second) | `memory.peak` of the container's cgroup (the whole JVM and the page cache) |
| What was measured as start | Start of the process | Start of the worker container in which the connector is registered (JVM, the worker joining its group, the task). "From the start" of the snapshot includes the time to wait for the worker to come up and to register the connector |
| Records | Values are small (schemas in another topic), a DELETE is one record | Values carry `source` and times and are about 520 bytes larger (precheck), a DELETE is two records. The tuned one compresses |
| Kafka transactions | One per commit. A consumer never sees only a part of a source transaction | None with at-least-once. With exactly-once one per poll batch: a source transaction can be seen split between batches |
| How the snapshot is read | Read in page ranges under an exported snapshot | One thread reads with `SELECT` (several threads were not measured) |
| First stored position | The first commit | At-least-once has no position until the first `offset.flush.interval.ms`, and if stopped before that it takes the snapshot again. The script measures only after waiting for the first position to be stored (that wait is not included in any figure) |

## Method

`experiments/debezium-compare/run.sh` (not in CI; the meaning of each line is in `README.md`). Runs: everything twice, only Debezium with a heap of 1 GB once, the snapshot of `cdc` with one reading connection once, the backlog of ten times the size once, the kill of exactly-once three more times with tombstones and three times without. All result lines are in `results-v0.9.md`. The machine has 14 cores (Apple M4 Max), with 14 CPUs and 23.5 GB for the container runtime. The measurements were made while no other checks were running.

## Limits

- There are only one or two runs. Between the two complete runs, the backlog of 500,000 rows of the Debezium defaults differed, 26.2 seconds and 16.2 seconds (22.1 seconds and 11.9 seconds to the first record). The cause was not examined.
- It is one machine. The source, the broker, the target and the measuring side share its CPUs. `cdc` and Debezium reach the source and the broker by different ways (table above).
- The table has a single shape (four columns, about 60 bytes), with one partition, one broker, no replication and no TLS. Wide rows, several tables and several tasks were not measured.
- The tuned values of Debezium were chosen for this measurement. Several snapshot threads (`snapshot.max.threads`), incremental snapshots and Debezium Server were not measured.
- There is one moment for the kill (when half of the rows are in), and the new start comes after the load has ended. The number of duplicates of at-least-once is determined by the time since the position was stored, so these figures belong to those runs.
- The WAL the source wrote during the idle period was left out of the comparison. It was about 294 kB with `cdc` and exactly-once and about 1 kB with the other two, but for the former two that period coincided with the moment 30 seconds after the server came up (automatic ANALYZE of `items`), while for the latter two it came later, because of the wait for the first position. This was verified with the time in `pg_stat_all_tables.last_autoanalyze`.
