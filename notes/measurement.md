# Measurements

English | [한국어](measurement-kr.md)

## Where the time goes (v0.9, 2026-12-25)

With every load the slow side is the sink. With the PostgreSQL sink, exchanging rows with the server takes 46–93% of the sink side's time; with the Kafka sink and no added round-trip time, JSON encoding takes 60–74%. Receiving from the source and decoding is 23% or less of the receiving side's time, and the receiving side spends the rest waiting for the sink. Step 3 raised the default number of rows the PostgreSQL sink sends at once from 500 to 2,000: a large transaction became 1.3 times as fast without a round-trip time and 2.7 times as fast at 20 ms ("The default number of rows sent at once" below). The tables before that section are from when it was 500.

The sum of the stages accounted for 90% or more of each actor's time in all 16 runs (receiving side 90–99%, sink side 97–101%).

### Stages

These are the stages measured with `CDC_STAGE_TIMES=1`. The first eight divide up the time the two actors waited, the last four are parts of them.

| Stage | Whose | Meaning |
|---|---|---|
| `source` | Receiving side (in the snapshot, the reading side) | Waiting for the source's next change (next chunk). `decode` is part of it |
| `waited` | Receiving side | Waiting for room in the channel (`Measured::Waited` of Phase 8) |
| `drain` | Receiving side | Reading has stopped; waiting for the sink side to store what it received |
| `mailbox` | Sink side | Waiting for something to receive |
| `write`, `commit` | Sink side | The sink's writes and commits. `encode` is part of `write`, `exchange` (handing over to the store and waiting for the answer) of both, `finish` (the store's commit) of `commit` |
| `prepare`, `close`, `shut` | | Preparing the snapshot (opening the sink, slot, snapshot), closing the source, closing the sink. They do not grow with the number of rows, so they were left out of the times and throughputs below |

### Results

Loads: 50,000 single-row transactions, one transaction of 500,000 rows, one transaction of 100,000 rows with 30 columns (about 700 bytes), and the first start with a table of 1 million rows (snapshot). The percentages are of the time of that run (without beginning and end).

PostgreSQL sink:

| Load | Round-trip time | Time (s) | Rows/s | Receiving: source (of which decoding) | Receiving: waiting for the channel | Sink: write | Sink: commit | Of which exchange with the server | Of which encoding |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Single rows | 0 | 1.09 | 45,930 | 9% (2%) | 86% | 52% | 45% | 46% | 4% |
| Large transaction | 0 | 7.76 | 64,430 | 15% (4%) | 81% | 87% | 0% | 66% | 10% |
| Wide rows | 0 | 3.81 | 26,231 | 23% (5%) | 74% | 78% | 1% | 50% | 21% |
| Snapshot | 0 | 13.04 | 76,696 | 0% | – | 98% | 1% | 73% | 13% |
| Single rows | 20 ms | 6.48 | 7,721 | 2% (1%) | 95% | 53% | 46% | 69% | 1% |
| Large transaction | 20 ms | 34.49 | 14,496 | 2% (1%) | 96% | 98% | 0% | 93% | 3% |
| Wide rows | 20 ms | 9.02 | 11,088 | 6% (3%) | 92% | 94% | 1% | 80% | 11% |
| Snapshot | 20 ms | 68.37 | 14,625 | 0% | – | 97% | 3% | 93% | 2% |

Kafka sink:

| Load | Round-trip time | Time (s) | Rows/s | Receiving: source (of which decoding) | Receiving: waiting for the channel | Sink: write | Sink: commit | Of which exchange with the broker | Of which encoding |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Single rows | 0 | 0.53 | 95,305 | 14% (4%) | 76% | 29% | 61% | 33% | 19% |
| Large transaction | 0 | 1.41 | 354,351 | 18% (7%) | 72% | 81% | 0% | 10% | 60% |
| Wide rows | 0 | 0.84 | 119,673 | 16% (12%) | 80% | 89% | 0% | 5% | 74% |
| Snapshot | 0 | 2.42 | 413,987 | 0% | – | 90% | 9% | 20% | 61% |
| Single rows | 20 ms | 5.89 | 8,492 | 2% (1%) | 95% | 6% | 92% | 61% | 4% |
| Large transaction | 20 ms | 5.06 | 98,733 | 5% (2%) | 72% | 74% | 21% | 75% | 16% |
| Wide rows | 20 ms | 3.76 | 26,590 | 3% (2%) | 67% | 69% | 29% | 79% | 15% |
| Snapshot | 20 ms | 14.30 | 69,956 | 0% | – | 27% | 73% | 72% | 18% |

The large transaction (500,000 rows) with different numbers of rows sent at once by the PostgreSQL sink (`CDC_SINK_INSERT_ROWS`, default 500):

| Rows sent at once | Round trip 0: rows/s | Round trip 20 ms: rows/s |
|---:|---:|---:|
| 100 | 69,584 | 3,638 |
| 500 (default) | 64,430 | 14,496 |
| 2,000 | 98,345 | 41,103 |
| 10,000 | 99,144 | 81,491 |

CPU profile (`/usr/bin/sample`, no added round-trip time, a large transaction of 1 million rows, 300,000 wide rows, a snapshot of 2 million rows). The percentages group the samples that were using the CPU by their topmost function:

| Run | JSON (`serde_json`, `cdc_json`, `BTreeMap`) | Allocating and freeing | Copying and comparing memory | Clock | librdkafka | Decoding of the source |
|---|---:|---:|---:|---:|---:|---:|
| PostgreSQL, large transaction | 18% | 22% | 18% | 18% | – | 5% |
| PostgreSQL, wide rows | 28% | 25% | 29% | 6% | – | 4% |
| PostgreSQL, snapshot | 26% | 28% | 24% | 10% | – | 5% |
| Kafka, large transaction | 15% | 22% | 13% | 18% | 9% | 5% |
| Kafka, wide rows | 20% | 25% | 22% | 10% | 8% | 3% |
| Kafka, snapshot | 19% | 24% | 16% | 14% | 11% | 4% |

The cost of switching the measurement on (three runs each, alternating off and on):

| Run | Off | On |
|---|---|---|
| `make bench`, 50,000 single rows (rows/s) | 35,971 / 60,241 / 62,500 | 60,241 / 64,935 / 64,103 |
| `make bench`, transaction of 500,000 rows (rows/s) | 73,099 / 76,923 / 89,928 | 74,405 / 83,333 / 84,175 |
| `make bench`, latency p50 (ms) | 3.2 / 3.4 / 3.3 | 3.6 / 3.5 / 3.5 |
| `make kafka-bench`, 100,000 single rows (s) | 3.05 / 3.10 / 3.05 | 3.46 / 3.53 / 3.60 |
| `make kafka-bench`, transaction of 1 million rows (s) | 5.54 / 5.02 / 5.20 | 5.34 / 5.34 / 5.34 |
| `make kafka-bench`, 300,000 single rows (s; twice each) | 4.67 / 4.48 | 4.74 / 5.31 |
| Kafka in `make stages`, 200,000 single rows, run time of `cdc --once` (s; twice each) | 4.54 / 4.52 | 4.56 / 4.52 |

The cost of the comparison while the source is written to (`make online-bench`, `orders` with 10 million rows, one row written every 50 ms during the comparison):

| Item | Value |
|---|---:|
| Storing 10 million rows in the PostgreSQL sink (s) | 126.2 |
| Source table / `row_events` of the sink (MB) | 788 / 2,995 |
| `verifier state --online` (s) | 58.3 |
| Peak RSS of `verifier` (MB) | 9 |
| Time for which the session of `verifier` held the source's `xmin` (s) | 2.2 |
| Working database of `verifier` (MB) | 3,130 |
| Result | `missing=0 extra=0 different=0` |

### Interpretation

- **The source side is not the bottleneck.** The receiving side waited for the channel for 67–96% of the time. Decoding (`decode`) is 1–12%. In the snapshot, the time spent waiting for the reading side is 0% (the same result as "the reading side is about thirty times as fast as the sink" in `dev-log-v0.7.md`).
- **The time of the PostgreSQL sink is the time the server takes to process the INSERTs and the time spent waiting for its answers.** Without a round-trip time, the exchange of 66% (large transaction) is the server's work: 5.1 seconds for 500,000 rows, about 10 µs per row. At 20 ms, a round trip waiting for the answer is added for every 500 rows: 34.5 seconds for 1,000 batches, about 34 ms per batch. Sending more rows at once reduces both (table above): fewer statements mean less work for the server, and there are fewer round trips.
- **The time of the Kafka sink, when the broker is near, is the time to turn events into JSON.** According to the profile, that consists of building a `serde_json::Value` (a `BTreeMap` with the column names as keys), writing it as a string and discarding it: allocating and freeing, copying, and comparing keys are more than half of the CPU. Writing directly without the intermediate value could reduce this work, but the bytes of the stored events (the order of the keys) have to stay exactly the same.
- **For single-row transactions with a round-trip time, the time is the commit.** At 20 ms, one commit takes about 127 ms with the PostgreSQL sink (67 ms of writing and 58 ms of committing) and about 118 ms with the Kafka sink. That is more than 2 round trips (40 ms). The reading is that the answers to two batches of 500 rows, the check before the commit, and `COMMIT` are a round trip each. The number of round trips was not counted separately.
- **The cost of switching the measurement on is smaller than the difference between runs, on the PostgreSQL path and with `cdc --once`.** In the single-row backlog of `make kafka-bench`, the run with it on was slower in all five pairs (0.07–0.83 seconds). The cause was not found: the run time of storing the same load with `cdc --once` showed no difference, nor did the large transaction. The measurement is therefore off by default, and the figures of runs with it on are used to look at the proportions of the stages. The "clock" of 6–18% in the profile comes from runs with the measurement on and so includes the clock readings of the stages (Tokio's time limits read the clock too; they were not measured separately).
- **The comparison while the source is written to takes less than 1 minute for 10 million rows, and the memory of `verifier` is constant** (9 MB: it was 9 MB with 1 million rows too). The source's `xmin` is held for the 2.2 seconds in which the table is copied. The cost is the space of the working database (about 3.1 GB: four times the source table, the same size as the sink's events). It meets the criterion of decision 6 (within 10 minutes, constant memory), so no lighter comparison is built.

### Step 3: what to do

| Candidate | Grounds | Assessment |
|---|---|---|
| Raise the default number of rows the PostgreSQL sink sends at once | Large transaction of 500,000 rows: with 2,000, +53% at round trip 0 and +184% at 20 ms | Chosen. The value is decided by the other loads (single rows, wide rows, snapshot), the memory with a stopped sink, and the checks of condition 1. It reaches the same goal as "sending on without waiting for the answer" of 3.3 with a single setting |
| Writing with `COPY` | What remains at round trip 0 is the server's INSERT time | Decide after seeing the result of the above. It has to go through a temporary table and affects the rule of 2 round trips |
| Encoding without going through `serde_json::Value` | 60–74% of the sink side's time on the Kafka path, 10–21% on the PostgreSQL path | Second choice. Decision 4 speaks of one stage, so decide separately after the first is finished |
| Encoding in another thread, several connections | | Not done. The candidates above reduce the same time without affecting the rules of order and commit |

### The default number of rows sent at once (Step 3)

The default was raised from 500 to 2,000. PostgreSQL sink, four loads, rows/s. 500 and 2,000 were measured twice.

| Load | Round-trip time | 500 | 1,000 | 2,000 | 5,000 |
|---|---:|---:|---:|---:|---:|
| 50,000 single rows | 0 | 61,023 / 48,158 | 64,145 | 54,594 / 58,589 | 56,592 |
| Transaction of 500,000 rows | 0 | 65,879 / 61,674 | 70,628 | 81,431 / 79,644 | 85,889 |
| 100,000 wide rows | 0 | 33,166 / 28,052 | 31,306 | 38,890 / 33,473 | 34,700 |
| Snapshot of 1 million rows | 0 | 78,913 / 72,536 | 86,382 | 91,764 / 90,677 | 94,085 |
| 50,000 single rows | 20 ms | 7,490 / 7,183 | 9,237 | 11,836 / 11,688 | 11,851 |
| Transaction of 500,000 rows | 20 ms | 13,587 / 13,858 | 24,765 | 38,210 / 36,950 | 56,895 |
| 100,000 wide rows | 20 ms | 11,163 / 10,239 | 16,514 | 24,492 / 23,557 | 32,676 |
| Snapshot of 1 million rows | 20 ms | 14,084 / 13,554 | 24,826 | 37,519 / 37,863 | 57,544 |

- Compared with 500 (averages of the two runs), 2,000 gives at a round trip of 20 ms 2.7 times for the large transaction, 2.7 times for the snapshot, 2.2 times for wide rows and 1.6 times for single rows, and without a round-trip time +26% for the large transaction and +20% for the snapshot. It meets the criterion for adoption of 3.3 (+20% for the target load, within −5% for the other loads).
- For the single-row load without a round-trip time, the two runs with 500 differed from each other by 27%. The other values lie between them, so no difference is read for this load. The batch limit (`CDC_BATCH_ROWS`) is 1,000, so values above 1,000 do not change the number of statements of this load. The gain at 20 ms comes from one batch being one statement instead of two.
- Why 2,000 and not 5,000: without a round-trip time the difference between the two is small (large transaction +6%, snapshot +3%), while the rows held in memory and the rows sent before an error is known are 2.5 times as many. Where the round trip to the sink is long, raise it with the setting (`operations.md`).

### Method

`make stages` (`scripts/stages.sh`): the load is written beforehand to a new source and sink, and one `CDC_STAGE_TIMES=1 cdc --once` stores it. The values are those of the `stages` line that this run logs on leaving a phase (snapshot, stream). Release build (rustc 1.101.0); PostgreSQL 17 and Kafka 4.4.0 (one broker) in containers on the same machine (14 cores); the round-trip time is added by Toxiproxy between the pipeline and the two servers, half in each direction. The three loads of the stream are written one after another to the same source and sink. The profile is `PROFILE=6` (samples during 6 seconds from the second second of the run), the comparison while the source is written to is `make online-bench`. The result lines are in `results-v0.9.md`.

### Limits

- There is one run per combination. The same load of `make bench` differed by up to 20% from run to run (the "Off" column above), so small differences between the throughputs in the tables are not read. The proportions of the stages are probably more stable than that, but were not measured repeatedly.
- The source, the sink and the pipeline are on one machine. The server's work (INSERT) and the pipeline's work share the same CPUs.
- The stages are times of waiting. `exchange` cannot separate the time the server worked from the time of the network. "The server's work" above was read from the difference between a round-trip time of 0 and 20 ms.
- The wide rows have a single shape (30 columns, one long text). The snapshot is of the one table `orders`, with four reading connections (the default).
- The profile was grouped by the topmost function only. Whose allocations and copies they are (encoding, decoding, the driver) was not followed through the call tree. Allocations made by the functions grouped as JSON are counted under "allocating".
- The comparison while the source is written to was measured once, with the PostgreSQL sink, one table and light writes (about 10 per second).

## Kafka path (v0.6, 2026-12-21)

The Kafka sink stores a large transaction about 2.4 times as fast as the PostgreSQL sink (about 180,000 rows per second against 76,000), and a backlog of small transactions at the same level or better once the cost of the start is subtracted (about 100,000 per second). In return, the start takes about 1.6 seconds, and the latency until a change is visible to a consumer is about 12 ms at p50. From a batch limit of 1,000 on there is no difference in throughput, so the default for Kafka stays at 1,000 as well.

| Item | Kafka sink | PostgreSQL sink (same day, same size) |
|---|---:|---:|
| Latency p50 / p95 / maximum (ms) | 11.5 / 16.8 / 28.1 | 5.0 / 8.6 / 19.7 |
| From the start until one row is stored (s) | 1.61 | not measured |
| Backlog of 100,000 single-row transactions (s) | 2.59 | 1.68 |
| Throughput of the above (rows/s) | 38,610 | 59,524 |
| Throughput of the above without the cost of the start (rows/s) | 102,040 | not measured |
| Backlog of a single transaction of 1 million rows (s) | 5.55 | 13.21 |
| Throughput of the above (rows/s) | 180,180 | 75,700 |
| Peak RSS during the backlogs (MB) | 14, 20 | 12, 10 |
| Engine CPU during 30 idle seconds (ms) | 30 | 0 |
| Source CPU during 30 idle seconds (ms) | 0 | 0 (source + sink) |

The latencies of the two columns are measured in different ways ("Method" below). The backlog times include the start of the engine in both columns.

The backlog of 100,000 single-row transactions with different batch limits (`CDC_BATCH_ROWS`):

| Batch limit | Backlog (s) | Throughput (rows/s) | Throughput without the cost of the start (rows/s) | Cost of the start in the same run (s) |
|---:|---:|---:|---:|---:|
| 1 | 327.72 | 305 | 307 | 2.06 |
| 100 | 6.49 | 15,408 | 20,366 | 1.58 |
| 1,000 | 2.59 | 38,610 | 102,040 | 1.61 |
| 10,000 | 2.48 | 40,322 | 104,166 | 1.52 |
| 100,000 | 2.36 | 42,372 | 125,000 | 1.56 |

The backlog of the transaction of 1 million rows is the same for all five values, 5.55–5.78 seconds, because one transaction is one Kafka transaction regardless of the batch limit.

Memory with a stopped broker (`big` of `make kafka-faults`: a transaction of 1 million rows with the broker stopped for 40 seconds):

| `CDC_KAFKA_QUEUE_KBYTES` | Peak RSS while stopped (MB) | Peak RSS overall (MB) |
|---:|---:|---:|
| 32,768 (default) | 86 | 87 |
| 4,096 | 26 | 27 |

### Interpretation

- **The default batch limit**: one Kafka transaction costs about 3.3 ms (305 per second with a limit of 1). With a limit of 100 it is about 20,000 per second, with 1,000 about 100,000, and above that the differences in total time (2.36–2.59 seconds) are within the spread of the cost of the start (1.52–2.06 seconds). No gain from raising the limit was verified, so the default for Kafka stays at 1,000. Why it does not grow above 1,000 (presumably the age limit of a batch, 50 ms, and the empty mailbox close the batch first) was not measured separately.
- **Large transactions**: the Kafka sink sends on without waiting for answers, and the client groups what it sends. The PostgreSQL sink receives an answer for every 500 rows.
- **Small transactions**: the total time is longer with Kafka (2.59 seconds against 1.68 seconds). About 1.6 seconds of it are the start (initialising the transactional producer, reading the position and schema topics).
- **Latency**: the 11.5 ms of the Kafka side run from the source's answer to the COMMIT until a `read_committed` consumer has received the event. The commit of the Kafka transaction and the consumer's fetch are included. Measured from sending the INSERT it is 15.6 / 23.2 / 61.3 ms.
- **Memory**: 14–20 MB in normal operation. When the broker does not answer, the client's send queue fills up, and the peak RSS follows the limit of the queue (87 MB with 32 MB, 27 MB with 4 MB). The limit is set with `CDC_KAFKA_QUEUE_KBYTES`.
- **Idle cost**: the engine's CPU is 30 ms in 30 seconds (0 ms with the PostgreSQL sink). The client's threads communicate with the broker periodically. The broker's CPU was 1,190 ms with the engine and 1,030 ms without.
- **The source's WAL while idle**: it was 313,880 bytes in 30 seconds (19,080 bytes in the run of the PostgreSQL sink). The engine does not write to the source, so this looks like what the source itself wrote after the preceding writes, but the cause was not verified. That it is 0 bytes at a source without writes is verified by `i7` of `make verify` (with the PostgreSQL sink).

### Method

- Runs: `make kafka-bench BATCHES="1000 1 100 10000 100000"` (`scripts/kafka-bench.sh`), for comparison `make bench SMALL_TX=100000 BIG_ROWS=1000000`, for the queue `CDC_KAFKA_QUEUE_KBYTES=4096 ONLY=big make kafka-faults`. Release build (debug build for the measurement of the queue), throw-away containers (PostgreSQL 17, one Apache Kafka 4.4.0 broker, 1 partition).
- Latency: one process (`apps/verifier/examples/kafka_bench.rs`) makes 200 single-row INSERTs at intervals of 50 ms while reading the same topic with `read_committed`. Both times are from the clock of that process. The consumer's `fetch.wait.max.ms` is 5. The latency of the PostgreSQL sink is the difference between the commit times of the two servers, so the two values do not cover the same span.
- Backlog: changes are accumulated while the engine is stopped; the time runs from just before the engine is started until the position record that covers those changes is visible to a consumer. The cost of the start is the value measured just before with one row, on the same source and sink.
- A new source and a new sink (another prefix on the same broker) are used for each batch limit. A measurement counts as a result only if `verifier kafka` and `verifier state` pass afterwards.
- The result lines printed are in `notes/results-v0.6.md`.

### Limits

- Each configuration was run once. The spread of the cost of the start (1.52–2.06 seconds) becomes the error of the "throughput without the cost of the start".
- One machine (Apple Silicon, OrbStack), one broker, replication 1, no added round-trip time. With several brokers and replication, the cost of a commit is different. No measurement was made with an added round-trip time.
- The table measured is `orders` (replica identity `FULL`), so all events go to partition 0. The throughput for tables with a key and for several partitions was not measured.
- The events are small. Large values and tables with many columns were not measured.

## Type conversion, record of schema versions, 2 round trips (v0.5, 2026-12-20)

On the same machine, latency and throughput are at the level of v0.4 (throughput about 4% lower, around the resolution of the measurement). With a round-trip time between the engine and the servers, the increase in latency fell from about 7 round trips to about 2.3, and the throughput of small transactions became 1.6 times as high at a round trip of 20 ms. The throughput of large transactions did not change under a round-trip time.

| Item | Direct connection (2 runs) | Proxy, delay 0 | Round trip +2 ms | Round trip +20 ms |
|---|---:|---:|---:|---:|
| Latency p50 (ms) | 4.9, 5.0 | 5.8 | 16.2 | 51.3 |
| Latency p95 (ms) | 8.6, 9.8 | 7.3 | 21.1 | 62.7 |
| Latency maximum (ms) | 24.2, 31.1 | 31.6 | 42.2 | 99.6 |
| Backlog of 20,000 single-row transactions (s) | 0.35, 0.35 | 0.35 | 1.16 | 3.62 |
| Throughput of the above (rows/s) | 57,143, 57,143 | 57,143 | 17,241 | 5,525 |
| Backlog of a single transaction of 200,000 rows (s) | 2.54, 2.68 | 2.85 | 5.95 | 14.64 |
| Throughput of the above (rows/s) | 78,740, 74,627 | 70,175 | 33,613 | 13,661 |
| Peak RSS during the backlogs (MB) | 10, 11 | 10 | 10 | 10 |
| Server CPU during 30 idle seconds (ms, source + sink) | 20, 10 | 0 | 0 | 0 |
| Engine CPU during 30 idle seconds (ms) | 0 | 0 | 0 | 0 |

Compared with the same items of v0.4 (section below):

| Item | v0.4 | v0.5 | Change |
|---|---:|---:|---|
| Direct connection, latency p50 (ms) | 6.7, 5.1 | 4.9, 5.0 | same level |
| Direct connection, single-row transactions (rows/s) | 60,606, 58,824 | 57,143, 57,143 | about 4% lower |
| Direct connection, transaction of 200,000 rows (rows/s) | 80,000, 79,365 | 78,740, 74,627 | about 4% lower |
| Round trip +20 ms, latency p50 (ms) | 150.0 | 51.3 | one third |
| Round trip +20 ms, single-row transactions (rows/s) | 3,484 | 5,525 | 1.6 times |
| Round trip +20 ms, transaction of 200,000 rows (rows/s) | 13,396 | 13,661 | the same |
| Round trip +2 ms, latency p50 (ms) | 27.5 | 16.2 | |
| Round trip +2 ms, single-row transactions (rows/s) | 13,889 | 17,241 | 1.2 times |

### Interpretation

- **The cost of type conversion and of recording schema versions**: with a direct connection the throughput is about 4% lower. The backlog time of the single-row transactions is read in units of 0.01 seconds (from 0.33–0.34 seconds to 0.35 seconds), so the resolution is about 3%, and there are two measurements. It cannot be stated for certain that it became lower, and if it did, it is by about that much. A schema version is recorded once per table, at the beginning, so during the backlog the only cost is the conversion of values and the added columns (`relation_oid`, `schema_version`, `key`).
- **Latency**: at a round trip of 20 ms, p50 is about 46 ms longer than with a direct connection. That is 2.3 round trips (half of one for the source, 2 for the sink, and about 1 ms for each section through the proxy). The 150 ms of v0.4 contained 4.5 round trips mixed with the time spent waiting for the preceding transaction (`notes/v0.5-spec.md` 3.13). With an interval of 150 ms between the writes, which removes the waiting, the values are 5.6 ms and 52.2 ms.
- **Throughput of small transactions**: one sink transaction became 2 round trips, and at a round trip of 20 ms, 3,484 rows per second became 5,525. The size of a batch (1,000 rows or 50 ms) is unchanged.
- **The throughput of large transactions is unchanged**: for every 500 rows the server's answer is received before more is sent, so 200,000 rows take 400 round trips. At a round trip of 20 ms that is 13,661 rows per second. Sending on without waiting for the answers would reduce this, but it changes the limit of the memory and the moment at which an error becomes known (3.13). It was not changed in this phase.
- **Memory**: 10–11 MB (v0.4 had 9 MB). It does not depend on the round-trip time.
- **Idle cost**: the engine's CPU is 0 ms, the source's WAL is 19,080 bytes in 30 seconds.

### Method

- Runs: `make bench` (twice), `make bench RTT_MS=1` (proxy only, delay 0), `RTT_MS=2`, `RTT_MS=20`. The latency without the waiting is `LAT_GAP_MS=150 ONLY_LATENCY=1`. Release build, throw-away containers (PostgreSQL 17.12, source 55434, sink 55444).
- The table measured is `orders` (replica identity `FULL`). Otherwise the method is that of v0.4 below.
- The result lines printed are in `notes/results-v0.5.md`.

### Limits

- Only the direct connection was run twice, the others once each. The maximum differs from run to run.
- It is one machine (Apple Silicon, OrbStack), and the delay that was added is a fixed value.
- The events are small. Large values, TOAST, tables with many columns, and tables whose replica identity is not `FULL` were not measured.
- Only PostgreSQL 17 was measured. The throughput under a load that contains schema changes was not measured.

## Separate servers and round-trip time (v0.4, 2026-12-19)

After the source and the sink were separated into different servers, latency and throughput on the same machine are still at the level of v0.2. When there is a round-trip time between the engine and the servers, the latency grows by about 7 times the round-trip time, and at a round trip of 20 ms the throughput falls to one seventeenth, for small transactions. The cause is the number of round trips that one sink transaction takes; reducing it is not within the scope of this phase.

| Item | Direct connection (2 runs) | Proxy, delay 0 | Round trip +2 ms | Round trip +20 ms |
|---|---:|---:|---:|---:|
| Latency p50 (ms) | 6.7, 5.1 | 6.1 | 27.5 | 150.0 |
| Latency p95 (ms) | 11.2, 8.6 | 9.5 | 33.3 | 197.1 |
| Latency maximum (ms) | 39.4, 11.7 | 10.7 | 58.4 | 219.4 |
| Backlog of 20,000 single-row transactions (s) | 0.33, 0.34 | 0.33 | 1.44 | 5.74 |
| Throughput of the above (rows/s) | 60,606, 58,824 | 60,606 | 13,889 | 3,484 |
| Backlog of a single transaction of 200,000 rows (s) | 2.50, 2.52 | 2.56 | 6.11 | 14.93 |
| Throughput of the above (rows/s) | 80,000, 79,365 | 78,125 | 32,733 | 13,396 |
| Peak RSS during the backlogs (MB) | 9 | 9 | 9 | 9 |
| Server CPU during 30 idle seconds (ms, source + sink) | 0, 10 | 10 | 0 | 0 |
| Engine CPU during 30 idle seconds (ms) | 0 | 0 | 0 | 0 |

### Interpretation

- **The cost of the separation**: the values with a direct connection are at the level of the "multi-row INSERT" column of v0.2 (latency p50 5.8 ms, 71,429 rows/s, 99,010 rows/s). The throughput is about 15–20% lower, but the values of v0.2 were measured once, and since then a column of the event (`origin`) and the sink's generation check were added, so the effect of the separation alone cannot be singled out.
- **The proxy itself**: a proxy without an added delay does not differ from a direct connection. The changes below are due to the delay that was added.
- **Latency**: at a round trip of 20 ms, p50 grew by about 144 ms. That is about 7 round trips. Half a round trip is from the source to the engine, and one sink transaction (begin, INSERT, update of the checkpoint, commit, and the prepare steps between them) is the rest. At a round trip of 2 ms it grew by about 21 ms, which looks like 10 round trips, but the proxy's delay has a granularity of 1 ms, so small values turn out larger than they should be. The value at 20 ms is taken as the reference.
- **Throughput of small transactions**: the Sink Actor groups several source transactions into one sink transaction (1,000 rows or 50 ms), but each batch takes several round trips. At a round trip of 20 ms that is 3,484 rows per second.
- **Throughput of large transactions**: one INSERT carries 500 rows, so 200,000 rows take 400 round trips or more. At a round trip of 20 ms that is 13,396 rows per second.
- **Memory**: 9 MB, regardless of the round-trip time. With a slow sink too, the bounded channel stops the receiving.
- **Where it can be reduced**: sending the statements of a sink transaction at once (pipelining), the size of the INSERT batches. These are left to the performance items of Phase 8 (operational features).

### Method

- Runs: `make bench`, `make bench RTT_MS=2`, `RTT_MS=20`, `RTT_MS=1` (proxy only, delay 0). Release build, throw-away containers (`postgres:17-alpine`, source 55434, sink 55444).
- Round-trip time: only the engine connects to the two servers through Toxiproxy 2.12.0, and each proxy adds half of the round trip in both directions. The side that writes the load and the side that measures connect to the servers directly.
- Latency, backlogs, RSS and idle cost are measured as in "Method" of v0.2 below. The latency is the difference between the commit times of the two servers, which use the clock of the same machine.

### Limits

- Only the direct connection was measured twice, the others once each. The maximum differs from run to run, as the latency maximum of the direct connection shows with 39.4 ms and 11.7 ms.
- Everything is on one machine (Apple Silicon, OrbStack). The delay that was added is a fixed value, without loss or jitter.
- The events are small (about 130 bytes of JSON per row). Large rows and TOAST values were not measured.
- During the 30 idle seconds the source's WAL grew by about 19 kB. That value includes work of the server left over from the preceding latency measurement (checkpoints and so on), so it is not in the table. That the engine causes no WAL while idle is verified separately by `i7` of `make verify`, after the server has settled.

---

## Streaming compared with polling (v0.2, 2026-12-18)

Streaming has a latency about 45 times shorter than polling, a backlog throughput 20 to 290 times as high depending on the scenario, and its memory does not grow with a large transaction. The throughput of streaming was at first limited to about 10,000 rows per second, and became 70,000 to 100,000 rows per second after the sink was changed to multi-row INSERTs. The decision to make streaming the default mode of v0.2 stands.

### Results

| Item | Polling | Streaming (INSERT per row) | Streaming (multi-row INSERT) |
|---|---:|---:|---:|
| Latency p50 / p95 / maximum (ms) | 262.1 / 479.5 / 515.1 | 5.3 / 7.9 / 11.8 | 5.8 / 9.4 / 23.2 |
| Server CPU during 30 idle seconds (ms) | 250 | 10 | 20 |
| Consumer CPU during 30 idle seconds (ms) | 30 | 0 | 0 |
| Backlog of 20,000 single-row transactions (s) | 82.46 | 1.96 | 0.28 |
| Throughput of the above (rows/s) | 243 | 10,204 | 71,429 |
| Backlog of a single transaction of 200,000 rows (s) | 43.72 | 19.26 | 2.02 |
| Throughput of the above (rows/s) | 4,575 | 10,384 | 99,010 |
| Peak RSS with the transaction of 200,000 rows (MB) | 343 | 8 | 9 |

### Interpretation (v0.2)

- **Latency**: the latency of polling is distributed evenly within the polling interval (500ms). The latency of streaming is the round-trip time of one sink transaction.
- **Small transactions**: polling makes separate round trips for storing, committing and advancing the slot for each transaction, and creates a new decoding session with each peek call. Streaming groups several source transactions into one sink transaction.
- **Large transactions**: polling loads the whole result of the peek into memory (343MB for 200,000 rows). Streaming uses only a bounded channel and a buffer of 500 rows, so it does not depend on the size of the transaction.
- **Idle cost**: polling creates a decoding session twice per second even when there are no changes. Streaming only exchanges keepalives and feedback.
- **What decides the throughput**: with an INSERT per row, both scenarios stopped at about 10,000 rows per second. The cause is the round trip made for each row. The sink was changed to gather up to 500 rows and send them in one INSERT that uses `unnest` arrays. The storage key, the boundaries of sink transactions and the checkpoint rules are unchanged. After the change, conditions 2~9 of `make verify` all passed, and the transaction of 1 million rows went from 142 seconds to 32 seconds (debug build).

### Method (v0.2)

- Runs: `make bench` (`bench.sh`). Release build, its own throw-away container (`postgres:17-alpine`, port 55434, `track_commit_timestamp=on`), a new database for each mode.
- Latency: 200 single-row INSERTs are made at 20 per second, and for each row `pg_xact_commit_timestamp(sink transaction) - pg_xact_commit_timestamp(source transaction)` is computed. Both times are from the server's clock.
- Idle cost: the difference in CPU time in `/proc/<pid>/stat` of the server processes the consumer uses (backend, walsender). The resolution is 10ms.
- Backlog: changes are accumulated while the consumer is stopped, the consumer is started, and the server time just before the start is subtracted from the time of the last sink commit. The start time of the consumer is included.
- Peak RSS: `ps` samples at intervals of 0.2 seconds during the backlog.

### Limits (v0.2)

- Each item was run once. There are no repeated measurements and no variance.
- The database and the consumer are on the same machine (Apple Silicon, OrbStack). Where network round trips are long, the figures for the INSERT per row and for polling get worse.
- For the item with a backlog time of less than 1 second (0.28 seconds), the start time of the consumer has a large share, so the error of the throughput value is large.
- The "INSERT per row" column was measured with the binary from before the change to the sink, in the same run as polling. The "multi-row INSERT" column is a separate run.
- The events are small (about 100 bytes of JSON per row). Large rows and TOAST values were not measured.
