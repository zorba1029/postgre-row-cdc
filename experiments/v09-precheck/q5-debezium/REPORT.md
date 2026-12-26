# Precheck Q5: Debezium's PostgreSQL connector for the comparison of Phase 9

Run on 2026-12-25 for `notes/v0.9-spec.md` 3.8 and 8 (Q5). Debezium 3.8.0.Final runs against
PostgreSQL 17.12 and the Kafka 4.4.0 broker, at least once and exactly once, on one broker; every
part of the script ran.

Statements are **verified by running** unless marked **[doc]** (read from the documentation of
Debezium 3.8 on debezium.io) or said to be an inference. Sizes are small and the numbers only show
that things work: they are not measurements.

## Files

- `run.sh` — POSIX sh; `sh run.sh` repeats the run in about 10 minutes.
  `ONLY="basic snapshot kill idle eos-basic eos-snapshot eos-kill"` chooses parts, `KEEP=1` leaves
  the containers, `sh run.sh down` removes them. Needs docker, curl, python3. Containers
  `pg-row-cdc-q5-{pg,kafka,connect}`, network `pg-row-cdc-q5-net`, ports 55571 (PostgreSQL),
  55572 (Kafka), 55573 (Connect's REST interface).
- `connector.json` — the connector's configuration; the script fills the placeholders.
- `q5.py` — helper: configuration, times, counting the records of a topic.
- `out/` — output of the runs (ignores itself in git; 211 MB of topic dumps, can be deleted).
  `out/run-1.txt` is the full run the lines below come from; the second `eos-kill` run was printed
  to the terminal only.

The containers and the network are removed. The image `quay.io/debezium/connect:3.8.0.Final`
(1.59 GB) stays.

## 1. Versions

- Latest stable release: **Debezium 3.8.0.Final**, 2026-12-17 [doc: debezium.io/releases; 3.7.1.Final
  and 3.6.4.Final are the newest of the older stable series]. Tested by the project against
  PostgreSQL 15–19, `pgoutput` and `decoderbufs`, JDBC driver 42.7.15, Kafka Connect 3.1 and later,
  Java 17+ [doc].
- Image `quay.io/debezium/connect:3.8.0.Final` (arm64 available): Kafka Connect and kafka-clients
  4.4.0, OpenJDK 25.0.5, debezium-connector-postgres 3.8.0.Final, postgresql-42.7.15.jar. The same
  Kafka version as the broker.
- Broker: the settings of `scripts/broker.sh`, with a listener for the Docker network
  (`NET://pg-row-cdc-q5-kafka:9092`) in place of `PROXIED`. `auto.create.topics.enable=false` is
  fine: Connect creates its three internal topics itself, and the tables' topics when the connector
  has `topic.creation.default.replication.factor=1` and `topic.creation.default.partitions=1`.
- Source: `postgres:17-alpine` with `wal_level=logical`, as `scripts/pair.sh` starts it.

```
RESULT versions postgres=17.12 kafka_image=apache/kafka:4.4.0 debezium_image=quay.io/debezium/connect:3.8.0.Final connect=4.4.0 rows=1000000
```

## 2. The working configuration and the records

Worker (environment of the image; any `CONNECT_X_Y` becomes the worker property `x.y`):
`BOOTSTRAP_SERVERS`, `GROUP_ID`, `CONFIG_STORAGE_TOPIC`, `OFFSET_STORAGE_TOPIC`,
`STATUS_STORAGE_TOPIC`, `CONNECT_CONFIG_STORAGE_REPLICATION_FACTOR=1`,
`CONNECT_OFFSET_STORAGE_REPLICATION_FACTOR=1`, `CONNECT_STATUS_STORAGE_REPLICATION_FACTOR=1`.
Distributed mode, one node.

Connector (`connector.json`): `connector.class=io.debezium.connector.postgresql.PostgresConnector`,
`plugin.name=pgoutput`, `database.*`, `topic.prefix`, `slot.name`, `publication.name`,
`publication.autocreate.mode=filtered`, `table.include.list`, `key.converter` and `value.converter`
`org.apache.kafka.connect.json.JsonConverter` with `schemas.enable=false`, and the two
`topic.creation.default.*` settings. The source user was the superuser.

Records of the topic `<prefix>.<schema>.<table>`, key `{"id":1}` (8 bytes), table with replica
identity DEFAULT:

```
RECORD kind=c offset=0 key_bytes=8 value_bytes=590
  key   {"id":1}
  value {"before":null,"after":{"id":1,"name":"first","amount":"BOI=","big":9007199254740993,"flag":true,"at":"2026-12-25T10:00:00.000000Z","day":20812,"doc":"{\"a\": 1}"},"source":{"version":"3.8.0.Final","connector":"postgresql","name":"alo_small","ts_ms":1798201999436,"snapshot":"false","db":"row_lab","sequence":"[null,\"221448072\"]","ts_us":1798201999436626,"ts_ns":1798201999436626000,"schema":"q5","table":"small","txId":748,"lsn":221448072,"xmin":null,"origin":null,"origin_lsn":null},"transaction":null,"op":"c","ts_ms":1798201999465,"ts_us":1798201999465860,"ts_ns":1798201999465860909}
RECORD kind=u offset=1 key_bytes=8 value_bytes=598
  key   {"id":1}
  value {"before":null,"after":{"id":1,"name":"second","amount":null,"big":9007199254740993,"flag":true,"at":"2026-12-25T10:00:00.000000Z","day":20812,"doc":"{\"a\": 1}"},"source":{"version":"3.8.0.Final","connector":"postgresql","name":"alo_small","ts_ms":1798201999479,"snapshot":"false","db":"row_lab","sequence":"[\"221448416\",\"221448416\"]","ts_us":1798201999479959,"ts_ns":1798201999479959000,"schema":"q5","table":"small","txId":749,"lsn":221448416,"xmin":null,"origin":null,"origin_lsn":null},"transaction":null,"op":"u","ts_ms":1798201999483,"ts_us":1798201999483467,"ts_ns":1798201999483467173}
RECORD kind=d offset=2 key_bytes=8 value_bytes=546
  key   {"id":1}
  value {"before":{"id":1,"name":"","amount":null,"big":null,"flag":null,"at":null,"day":null,"doc":null},"after":null,"source":{"version":"3.8.0.Final","connector":"postgresql","name":"alo_small","ts_ms":1798201999519,"snapshot":"false","db":"row_lab","sequence":"[\"221448600\",\"221448600\"]","ts_us":1798201999519820,"ts_ns":1798201999519820000,"schema":"q5","table":"small","txId":750,"lsn":221448600,"xmin":null,"origin":null,"origin_lsn":null},"transaction":null,"op":"d","ts_ms":1798202000001,"ts_us":1798202000001202,"ts_ns":1798202000001202062}
RECORD kind=tombstone offset=3 key_bytes=8 value_bytes=4
  key   {"id":1}
  value null
RESULT basic mode=alo topic_records=4 records=3 key_bytes=8 value_bytes=578
RESULT basic mode=alo converters=default records=1 key_bytes=159 value_bytes=3776
```

A row of the snapshot has `"op":"r"` and `"snapshot":"first"` in `source`.

Defaults:

- The image's converters are `JsonConverter` with `schemas.enable=true`: every key and value is
  `{"schema":…,"payload":…}`. For this table of eight columns the value is 3,776 bytes instead
  of 578 (6.5 times), the key 159 instead of 8.
- Seen in the records: `numeric` as base64 bytes (`decimal.handling.mode=precise`), `date` as days
  since the epoch, `timestamptz` as ISO text, `jsonb` as a string, `bigint` as a JSON number, a
  DELETE followed by a tombstone (`tombstones.on.delete=true`), and for DEFAULT identity a `before`
  with the key only (the non-null text column as `""`).
- [doc] `plugin.name=decoderbufs` (so `pgoutput` must be set), `publication.autocreate.mode=all_tables`,
  `snapshot.mode=initial`, `provide.transaction.metadata=false`, `heartbeat.interval.ms=0`,
  `lsn.flush.mode=connector`.

## 3. Initial snapshot of 1,000,000 rows

Table of four columns (about 60 bytes of data a row) present before the connector, one topic
partition, a fresh worker container for each run.

```
RESULT snapshot mode=alo rows=1000000 end_offset=1000000 post_to_first_record_ms=3264 post_to_last_record_ms=12894 container_start_to_first_record_ms=14244 cpu_ms=19881 memory_now="1.982GiB / 23.5GiB" memory_peak_mb=2621
  log … Finished exporting 1000000 records for table 'q5.big' (1 of 1 tables); total duration '00:00:09.195'
RESULT snapshot mode=eos rows=1000000 end_offset=1000489 post_to_first_record_ms=3330 post_to_last_record_ms=15504 container_start_to_first_record_ms=13341 cpu_ms=17679 memory_now="649.6MiB / 23.5GiB" memory_peak_mb=2476
  log … Finished exporting 1000000 records for table 'q5.big' (1 of 1 tables); total duration '00:00:11.684'
```

12.9 s from registering the connector to the last record in the topic (15.5 s with exactly-once,
where the end offset also counts 489 transaction markers).

Settings that govern it, all left at the default in the runs [doc, Debezium 3.8]:

| Setting | Default |
|---|---|
| `snapshot.mode` | `initial` |
| `snapshot.fetch.size` | 10240 |
| `max.batch.size` | 2048 |
| `max.queue.size` | 8192 |
| `max.queue.size.in.bytes` | 0 (no limit) |
| `poll.interval.ms` | 500 |
| `snapshot.max.threads` | 1 (more than 1 splits a table by ranges of the primary key) |
| `snapshot.isolation.mode` | `serializable` |
| `snapshot.locking.mode` | `none` |
| `incremental.snapshot.chunk.size` | 1024 |

## 4. Exactly-once

- Needs [doc, and run]: the worker with `exactly.once.source.support=enabled` (here
  `CONNECT_EXACTLY_ONCE_SOURCE_SUPPORT=enabled` on a fresh Connect group), distributed mode, Kafka
  Connect 3.3 or later, and the connector with `exactly.once.support=required`.
  `transaction.boundary` must be `poll` for Debezium's connectors; it is the default.
- The PostgreSQL connector is in the list of connectors that support it [doc]. The same page warns
  that the correctness of Kafka's transactions has not been studied and names KAFKA-17734,
  KAFKA-17754 and KAFKA-17582 [doc].
- A worker without the setting refuses such a connector:

```
RESULT basic mode=alo exactly.once.support=required http=400 answer="{"error_code":400,"message":"Connector configuration is invalid and contains the following 1 error(s):
This worker does not have exactly-once source support enabled. …"}"
```

- One broker is enough with the settings `scripts/broker.sh` already has
  (`transaction.state.log.replication.factor=1`, `transaction.state.log.min.isr=1`). Not tried
  without them.
- The topic is written in transactions (the partition's log read with `kafka-dump-log.sh`):

```
RESULT kill mode=eos batches=8778 transactional=8778 control=142 records_not_committed=0
```

  (first run: 8810 batches, all transactional, 157 markers.) One Kafka transaction per poll batch
  (up to `max.batch.size` records), not per source transaction: 240,001 records in about 150
  transactions. The stored position is committed in that transaction: the first position was
  stored after 1.1 s instead of 60 s.

## 5. Measuring the worker from outside

- **Heap.** `/kafka/bin/connect-distributed.sh` sets `KAFKA_HEAP_OPTS="-Xms256M -Xmx2G"` when it is
  unset; the image's entrypoint copies `HEAP_OPTS` to `KAFKA_HEAP_OPTS`, so
  `-e HEAP_OPTS="-Xms256M -Xmx1G"` on the container sets it (`run.sh` passes `HEAP_OPTS` on). The
  default was confirmed from `/proc/1/cmdline` of the running worker; a changed value was read in
  the entrypoint, not run. The collector is G1 with `MaxGCPauseMillis=20`.
- **Memory.** `docker stats --no-stream` for the present value, `/sys/fs/cgroup/memory.peak` in the
  container for the peak (cgroup v2; works). The peak was 2.0–2.6 GB with the 2 GB heap, above the
  heap, also for an idle worker.
- **CPU.** `usage_usec` of `/sys/fs/cgroup/cpu.stat` in the container (cumulative, exact);
  `docker stats` for a percentage.

```
RESULT idle mode=alo cpu_ms_in_30s=691 cpu_now=2.85% memory_now="1020MiB / 23.5GiB" memory_peak_mb=2011
```

- **Start.** Times are Docker's `StartedAt`/`FinishedAt` and the records' `CreateTime`, all on the
  containers' clock. Container start to the REST interface answering: 8.4–14 s.

```
RESULT worker mode=alo start_to_rest_ms=8465 java="-Xms256M -Xmx2G"
RESULT worker mode=alo start_to_rest_ms=10752 java="-Xms256M -Xmx2G"
RESULT worker mode=alo start_to_rest_ms=8460 java="-Xms256M -Xmx2G"
RESULT worker mode=alo start_to_rest_ms=8668 java="-Xms256M -Xmx2G"
RESULT worker mode=eos start_to_rest_ms=13986 java="-Xms256M -Xmx2G"
RESULT worker mode=eos start_to_rest_ms=9808 java="-Xms256M -Xmx2G"
RESULT worker mode=eos start_to_rest_ms=8429 java="-Xms256M -Xmx2G"
```

  Container start to the first record of a snapshot, the connector registered as soon as REST
  answers: 13–14 s (`container_start_to_first_record_ms` in section 3). Start after a kill to the
  first new record: 13.2 s and 14.3 s (`start_to_first_record_ms` in section 6).

## 6. The worker killed in the middle of a load

60,000 pgbench transactions, each INSERT, UPDATE and DELETE of one row (three source transactions);
`docker kill` of the worker 8 s into the load, `docker start` at once; then every record of the
topic read (`isolation.level=read_committed`) and counted per primary key and operation. Expected:
4 records a row (c, u, d, tombstone) and one seed row, 240,001.

```
RESULT kill mode=alo first_position_stored_after_ms=60057 offsets={"offsets":[{"partition":{"server":"alo_load"},"offset":{"lsn_proc":221806040,"lsn_events_processed":1,"messageType":"INSERT","lsn":221806040,"txId":773,"ts_usec":1798202205418553}}]}
RESULT kill mode=alo offsets_at_kill=17837 end_offset=258149 transactions=60000 ids=60000 records=258149 expected=240001 missing=0 duplicates=18148 keys_twice_c=4539 keys_twice_u=4537 keys_twice_d=4536 keys_twice_tombstone=4536 most_copies=2 start_to_first_record_ms=13199 tps=763.410858
RESULT kill mode=eos first_position_stored_after_ms=1123 offsets={"offsets":[{"partition":{"server":"eos_load"},"offset":{"lsn_proc":249695448,"lsn_events_processed":1,"messageType":"INSERT","lsn":249695448,"txId":180799,"ts_usec":1798202593059499}}]}
RESULT kill mode=eos offsets_at_kill=45080 end_offset=240158 transactions=60000 ids=60000 records=240001 expected=240001 missing=0 duplicates=0 keys_twice_c=0 keys_twice_u=0 keys_twice_d=0 keys_twice_tombstone=0 most_copies=1 start_to_first_record_ms=14333 tps=886.459975
RESULT kill mode=eos offsets_at_kill=46294 end_offset=240143 transactions=60000 ids=60000 records=240001 expected=240001 missing=0 duplicates=0 keys_twice_c=0 keys_twice_u=0 keys_twice_d=0 keys_twice_tombstone=0 most_copies=1 start_to_first_record_ms=14359 tps=1040.952674
```

- **At least once:** nothing lost; everything written since the last stored position is written
  again. The position is stored every `offset.flush.interval.ms`, 60 s in this image
  (`OFFSET_FLUSH_INTERVAL_MS`), so all of the roughly 18,000 records since the load began came
  twice. The number of duplicates is mostly a function of that interval and of where in it the
  kill falls.
- **Exactly once:** no duplicate and nothing missing in two runs, for a consumer of committed
  records; no record of an aborted transaction was in the partition either time.
- **Not run:** a kill before the first position is stored. By the connector's rules
  (`snapshot.mode=initial`, no stored offset) it should take the whole snapshot again; the script
  waits for a stored position before the load to keep this out. This is an inference.

## What makes a fair comparison difficult

- **Value format.** Debezium's envelope is about 520 bytes a record beyond the row without schemas
  (the `source` block, three timestamps) and 3.8 kB with the default schemas; `numeric` and `date`
  are encoded differently from `cdc`. Schemas must be off, and said to be, or throughput compares
  the sizes of JSON.
- **A DELETE is two records** (event and tombstone) unless `tombstones.on.delete=false`; `cdc`
  writes no tombstones.
- **Duplicates after a kill** depend on `offset.flush.interval.ms` (60 s here; Kafka's sample file
  has 10 s). The "records written again" of 3.8 needs that setting in its table. With exactly-once
  the unit is a poll batch, not a source transaction or a commit of the pipeline.
- **Latency.** `poll.interval.ms=500` is how long the connector waits when it has nothing [doc]; it
  may put a floor under the latency. Not measured here.
- **Memory.** The JVM takes what `-Xmx` allows (peak 2.6 GB at a 2 GB heap for the snapshot), so
  "maximum memory" is the heap setting more than the workload: measure at two heap sizes. The
  image loads 14 connector plugins, which is part of the 8–14 s to REST.
- **Roles and publication.** Debezium made its own publication and slot as superuser. For the
  comparison it should get the existing publication (`publication.autocreate.mode=disabled`) and a
  replication role; not tried here. Its snapshot is one thread, serializable, without table locks
  by default; the stream starts after the snapshot, as in `cdc`.
- **The load set the pace of section 6.** pgbench with `-R 3000` reached 760–1,040 tps (three
  commits a transaction, in a container): no throughput number should be taken from this run.
- **The tools disturb.** The console consumer and `kafka-get-offsets.sh` ran in the broker's
  container during the runs (a JVM start of about a second each), which blurs times below a second
  or two.

## Not done

A run with a changed heap; exactly-once without the broker's transaction-log settings; latency;
PostgreSQL other than 17; `decoderbufs`; the kill before the first stored position.
