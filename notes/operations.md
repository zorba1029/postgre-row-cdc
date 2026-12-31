# pg-row-cdc operator's document

English | [한국어](operations-kr.md)

| Item | Description |
|---|---|
| Reader | An operator who connects the pipeline (`cdc`) to a source and a sink outside the lab and runs it |
| Purpose | Preparing the source and the sink, settings, observation, comparison, procedures for common situations |
| Level | Procedures and setting values. The reasons for the design are in `v0.8-spec.md` and the specs before it |
| Applies to | v1.0. The order of steps for a first start is in `quickstart.md`. What is written here was verified by running `make ops` and `make security`; what was not verified is listed separately in chapter 9 |

**Summary.** One pipeline is in charge of one slot, one publication and one sink. The operator creates the publication and the roles at the source, initialises the sink with `cdc setup sink`, and then runs `cdc`. While it runs, `/metrics` and `cdc status` show the lag and anything that needs attention, and `verifier state --online` compares without stopping writes. On errors from which it does not restart by itself the process ends, so a process manager (systemd, a container runtime) should start it again.

## 1. Preparing the source

`cdc setup source` handles only the tables and names of the lab. For any other source, an administrator runs the following directly.

```sql
-- Server settings: wal_level = logical (needs a restart), spare max_replication_slots and max_wal_senders
-- Upper limit of the WAL a slot may hold: max_slot_wal_keep_size (beyond it the slot is invalidated; chapter 5)
CREATE ROLE cdc_replicator LOGIN REPLICATION PASSWORD '...';
CREATE PUBLICATION shop_pub FOR TABLE public.orders, public.order_items
  WITH (publish = 'insert,update,delete,truncate');
GRANT SELECT ON public.orders, public.order_items TO cdc_replicator;  -- read by the snapshot
-- For comparisons: one more role with the privileges to read and to replicate
CREATE ROLE cdc_verifier LOGIN REPLICATION PASSWORD '...';
GRANT SELECT ON public.orders, public.order_items TO cdc_verifier;
```

- In `pg_hba.conf`, allow ordinary connections and `replication` connections for both roles.
- Put only plain tables into the publication. Row filters, column lists and the publication of generated columns are refused.
- To deliver `UPDATE` and `DELETE` of a table without a key, set its `REPLICA IDENTITY` (`FULL` or an index).
- Do not create a slot. The pipeline creates it at its first start, and delivers the rows that are in the tables at that moment as a snapshot.

`cdc status` tells whether the preparation is right (chapter 4): a missing publication, operations that are not published, tables without the privilege to read them, things that are refused.

## 2. Settings

Values come from three places, and the earlier one wins: environment variables, the settings file (`cdc --config FILE` or `CDC_CONFIG=FILE`), the default. Unknown keys and invalid values are refused before the start. `cdc config` prints the value and the origin of every setting, with passwords masked.

```toml
[source]
url = "postgresql://cdc_replicator@db1.internal:5432/shop?sslmode=verify-full&sslrootcert=/etc/cdc/ca.crt"
password_file = "/run/secrets/source"   # the first line is the password; make it readable by its owner only
slot = "shop_cdc"                       # lower-case letters, digits, _ ; up to 40 bytes
publication = "shop_pub"

[sink]
url = "kafka://k1:9092,k2:9092/shop"    # or postgresql://...
# password_file = "/run/secrets/sink"

[sink.kafka]
partitions = 3
replication = 3

[sink.kafka.client]                     # passed to librdkafka as it is
"security.protocol" = "SASL_SSL"
"sasl.mechanism" = "SCRAM-SHA-256"
"sasl.username" = "cdc"
"sasl.password" = "..."
"ssl.ca.location" = "/etc/cdc/kafka-ca.crt"

[pipeline]
stats_secs = 60

[admin]
listen = "127.0.0.1:9187"
```

| Name in the file | Environment variable | Default | Meaning |
|---|---|---|---|
| `source.url`, `sink.url` | `CDC_SOURCE_URL`, `CDC_SINK_URL` | the lab | Source, sink (Kafka if it is `kafka://host:port[,…]/prefix`) |
| `source.password_file`, `sink.password_file` | `CDC_SOURCE_PASSWORD_FILE`, `CDC_SINK_PASSWORD_FILE` | none | File with the password of the URL's user |
| `source.slot`, `source.publication` | `CDC_SLOT`, `CDC_PUBLICATION` | `row_lab_slot`, `row_lab_pub` | Names |
| `pipeline.batch_rows`, `pipeline.batch_age_ms` | `CDC_BATCH_ROWS`, `CDC_BATCH_AGE_MS` | 1000, 50 | Number of rows gathered into one commit, and how long to wait for them |
| `pipeline.sink_call_secs`, `pipeline.connect_secs` | `CDC_SINK_CALL_SECS`, `CDC_CONNECT_SECS` | 30, 10 | Time limits of a sink call and of connecting |
| `pipeline.backoff_min_secs`, `pipeline.backoff_max_secs` | `CDC_BACKOFF_MIN_SECS`, `CDC_BACKOFF_MAX_SECS` | 1, 30 | Wait before a restart |
| `pipeline.idle_secs` | `CDC_IDLE_SECS` | 10 | Interval at which the position is advanced while the source is quiet |
| `pipeline.idle_check_secs` | `CDC_IDLE_CHECK_SECS` | 10 | Interval at which, without commits, the ownership of the sink and requests are checked (0: not done) |
| `pipeline.stats_secs` | `CDC_STATS_SECS` | 60 | Interval of the statistics line in the log (0: none) |
| `pipeline.stage_times` | `CDC_STAGE_TIMES` | 0 | With 1, the time of each stage is measured (chapter 4 below) |
| `snapshot.mode`, `snapshot.chunk_blocks`, `snapshot.workers`, `snapshot.start_secs` | `CDC_SNAPSHOT`, `CDC_SNAPSHOT_CHUNK_BLOCKS`, `CDC_SNAPSHOT_WORKERS`, `CDC_SNAPSHOT_START_SECS` | `initial`, 512, 4, 300 | Snapshot |
| `sink.postgres.insert_rows` | `CDC_SINK_INSERT_ROWS` | 2000 | Number of rows the PostgreSQL sink sends at once. A larger transaction takes one round trip for every such number of rows. If the round trip to the sink is long (tens of ms), raise it to 5000 or more: at 20 ms, a transaction of 500,000 rows was stored at about 38,000 rows per second with 2,000 and about 57,000 with 5,000. That many rows are held in memory (lower it if a row has tens of kB) |
| `sink.kafka.*` | `CDC_KAFKA_PARTITIONS` and others | see `cdc config` | Kafka sink |
| `sink.kafka.format` | `CDC_KAFKA_FORMAT` | `native` | Format of the records. `debezium` is compatible with Debezium (chapter 10). It is chosen when the sink is first initialised and cannot be changed |
| `sink.kafka.tombstones` | `CDC_KAFKA_TOMBSTONES` | 0 with `native`, 1 with `debezium` | With 1, a tombstone with the same key (a record whose value is null) is written after each DELETE that has a key |
| `sink.kafka.keys` | `CDC_KAFKA_KEYS=schema.table=column+column,…` | none | Record keys of tables whose replica identity is `FULL` or `NOTHING`. In the file: `"public.orders" = ["id"]` |
| `sink.kafka.client` | `CDC_KAFKA_CLIENT=name=value,…` | none | Settings of the Kafka client |
| `admin.listen` | `CDC_ADMIN_LISTEN` | none (does not listen) | Address of `/metrics`, `/status`, `/health` |
| `admin.allow_remote` | `CDC_ADMIN_ALLOW_REMOTE` | 0 | With 1, an address that other hosts can reach is opened too. Otherwise the start is refused |
| `log.format` | `CDC_LOG_FORMAT` | `text` | With `json`, one JSON object per line |

Settings are read at the start only. **A sink belongs to one slot.** Running with another slot name on a sink in use is refused with `a sink belongs to one slot`, and the sink is not changed.

## 3. Start and end

```sh
cdc --config /etc/cdc/cdc.toml setup sink    # creates the sink's tables (or topics) and initialises them for this source
cdc --config /etc/cdc/cdc.toml               # runs. Without a slot, creates it, reads the snapshot, then delivers changes
```

- Normal end: `SIGTERM` or `SIGINT`. Exit code 0.
- After a transient error (lost connection, time limit) the pipeline restarts within the process, at intervals of 1–30 seconds (`restarting`).
- If, with a Kafka sink, the start is given up again and again with `a transaction of the sink has not ended`, the brokers have not yet been able to make the records of an accepted commit readable (the position topic has fewer replicas in sync than `min.insync.replicas`). When the missing broker returns, the pipeline goes on by itself. Meanwhile the slot at the source holds the WAL.
- Any other error ends the process (exit code 1). This includes the refusals of the start check (the slot is missing, invalidated or ahead of the sink; the sink belongs to another source or another slot), a TLS failure, and `superseded`. Have the process started again automatically, but if it keeps ending for the same reason, see the procedures in chapter 5.
- Use only one pipeline per sink. When a second pipeline opens the sink, the first ends as `superseded`.

## 4. Observation

**`cdc status [--json] [--max-lag-bytes N]`.** It only reads the source and the sink, and works also when no pipeline is running. Exit code 0 means that there is nothing to do, 1 that something needs attention (one `attention …` line per reason), 2 that the state could not be read.

```text
source id=7445…/shop timeline=1 wal_end=3/A1C0F28 version=17.12
slot name=shop_cdc exists=true wal_status=reserved active=true active_pid=412 confirmed=3/A1C0EF0 retained_bytes=56
publication name=shop_pub publishes=insert,update,delete,truncate tables=2
sink type=kafka initialised=true source=7445…/shop timeline=1 position=3/A1C0EF0 owner=… generation=4
lag bytes=56
table name=public.orders published=true select=true snapshot=done snapshot_lsn=0/1A2B3C0 schema_versions=2 versions_since_snapshot=1
status result=ok
```

Reasons for attention: the slot has been invalidated or its WAL is beyond the retention limit; no connection reads the slot (the pipeline is not running); the publication is missing or does not publish some operations; something that is refused (a row filter, a column list, anything that is not a plain table); a table without the privilege to read it; a sink that is not initialised; a sink of another source or timeline; the sink has a position but there is no slot; a lag above `--max-lag-bytes`; a request for a table that is not in the publication; tables waiting to be read while there is no pipeline.

A table whose `versions_since_snapshot` is not 0 had its schema changed after its last snapshot. If that was DDL that changes existing rows (adding a column with a default, renaming a column), the table cannot be rebuilt from the events alone, so have it read again with `cdc snapshot`. The pipeline cannot judge this.

**The running process** (the address in `admin.listen`. It has no authentication, so open it only on a local address or in a trusted network. An address that is not local needs `admin.allow_remote = 1`. It accepts 32 connections at a time, each for up to 10 seconds).

| Path | Contents |
|---|---|
| `GET /health` | 200 while changes are being delivered or the snapshot is being read, 503 while starting or waiting to restart |
| `GET /status` | Phase, names, positions, lag and running totals as JSON |
| `GET /metrics` | Prometheus text format |

| Metric | What to look for |
|---|---|
| `cdc_lag_bytes` | The difference between the end of the source's WAL and the sink's position. If it keeps growing, the sink is slower than the source |
| `cdc_lag_seconds` | The age of the oldest transaction that was received and not yet committed. 0 when caught up |
| `cdc_rows_received_total`, `cdc_rows_committed_total` | Rows received and rows committed. When rows are delivered again, the latter is larger |
| `cdc_commit_seconds` | The time of one sink commit (histogram) |
| `cdc_backpressure_seconds_total` | The time the receiving side waited for the sink |
| `cdc_restarts_total` | Number of restarts. If it grows, the reason is in the `restarting` lines of the log |
| `cdc_snapshot_rows_total{table}`, `cdc_snapshot_tables_done_total` | Progress of the snapshot |
| `cdc_phase{phase}`, `cdc_up` | Phase (`starting`, `snapshot`, `streaming`, `waiting`) |

Even if no metrics are collected, a line is logged every `stats_secs`: `statistics phase=streaming rows=… transactions=… commits=… commit_ms=… waited_ms=… checkpoint=… lag_bytes=… lag_s=… restarts=…`. Logs go to standard error; with `log.format = "json"`, each line is a JSON object.

**Times of the stages.** With `pipeline.stage_times = 1` the pipeline adds up the time spent in each stage. `/metrics` then has `cdc_stage_seconds_total{stage}` and `cdc_stage_measurements_total{stage}`, and on leaving a phase (snapshot, stream) and at the end one line is logged: `stages phase=… seconds=… rows=… … times=source=… mailbox=… write=… commit=… drain=… close=… prepare=… shut=… decode=… encode=… exchange=… finish=…`. The first eight (`source`: waiting for the source; `mailbox`: the sink side waiting for something to receive; `write`, `commit`: the sink's writes and commits; `drain`, `close`, `prepare`, `shut`: beginning and end) divide up the time of the two actors; the last four are parts of them (`decode` of `source`, `encode` of `write`, `exchange` of `write` and `commit`, `finish` of `commit`). Switch it on to find what is slow. It is off by default.

## 5. Procedures

| Situation | Check | What to do |
|---|---|---|
| The lag keeps growing | `cdc_lag_bytes`, `cdc_commit_seconds`, `cdc_backpressure_seconds_total` | Look at the throughput of the sink. Because of the slot the source cannot remove WAL, so act before `retained_bytes` comes close to `max_slot_wal_keep_size` |
| The slot has been invalidated (`wal_status=lost`) | `cdc status`, `invalidated` from the start check | This slot cannot be continued: some of the changes after the sink's position have been removed from the source. Drop the slot, initialise a new sink and start from the beginning (with the snapshot). First find out whether `max_slot_wal_keep_size` or the throughput of the sink was the cause |
| A table has to be read again (DDL that cannot be rebuilt, a suspected mismatch) | `versions_since_snapshot`, the result of a comparison | `cdc snapshot SCHEMA.TABLE...` or `--all`. The running pipeline ends as `superseded` (also with a quiet source, within `idle_check_secs`), and the pipeline started next reads those tables and then continues the stream |
| A table was added to the publication | `snapshot=none` in `cdc status` | Changes after it was added are delivered. If you need the rows from before that, request them with `cdc snapshot` |
| It ended as `superseded` | The log, `owner` in `cdc status` | Another pipeline opened the sink, or there was a request. Make sure that no two pipelines are running on one sink, then start it again |
| `a sink belongs to one slot` | `source.slot` in the settings | Set the slot name back to the one with which the sink was initialised. To change the name, use a new sink |
| The source failed over to a standby | The start check refuses because the timeline differs | `notes/failover-report.md` |
| The source's disk is filling with WAL | `cdc status --max-lag-bytes N` (exit code 1), `retained_bytes`, `cdc_lag_bytes` | While the pipeline does not read, the source cannot remove the slot's WAL. With `max_slot_wal_keep_size`, the slot is invalidated at the limit (the row above). Without it, the source server ends with a PANIC when the disk is full: the application's writes stop too. Make space, start the server again and run the pipeline; the slot then advances and the WAL is removed at the next checkpoint. While the server is down, the pipeline only keeps retrying |
| The disk of the PostgreSQL sink is full | `No space left on device` (SQLSTATE 53100) in the `restarting` lines of the log, or connections are lost | The pipeline does not end, it retries. Meanwhile WAL accumulates at the source (the row above). If only the file system of the data is full, the server stays up, and the pipeline goes on once space has been made. If the file system of the WAL is full, the server ends, so make space and then start the server again |
| The disk of a Kafka broker is full | The broker closes its log directory and ends | The pipeline retries. Make space and start the broker again; the pipeline then goes on |
| Some Kafka brokers are missing | The `restarting` lines of the log | With one of three missing (replication 3, `min.insync.replicas=2`), the pipeline goes on. However, the topic of a table that appears in the sink for the first time meanwhile cannot be created (it needs as many brokers as the replication factor: `InvalidReplicationFactor`, or a timeout of `creating a topic`), so the pipeline waits at that table's change and goes on when the broker returns. Without a majority, requests time out and the pipeline only keeps retrying |
| A Kafka consumer does not see events | The consumer's `isolation.level` | It must be `read_committed`. After the pipeline has been killed, later records are not visible until the next pipeline ends the open transaction |

## 6. Comparison

Checks that the sink equals the source, without stopping writes. `verifier` shares no code with the pipeline.

```sh
export VERIFIER_SOURCE_URL=… VERIFIER_SINK_URL=… VERIFIER_WORK_URL=…   # the working database is for the verifier only
export VERIFIER_SLOT=shop_cdc VERIFIER_PUBLICATION=shop_pub
verifier state --online [--wait 60] [--table public.orders]
# Kafka sink: VERIFIER_SINK_URL is an empty database for the copy, VERIFIER_KAFKA_URL=kafka://…/shop
verifier state --online --kafka
```

- Exit code 0 means equal, 1 a mismatch (`missing`, `extra`, `different` and lines with examples), 2 that no comparison could be made. 2 is not a mismatch: the sink did not catch up within the time limit, or the pipeline is reading a table again, or a table was changed (DDL, `TRUNCATE`) in each of the five snapshots.
- Cost: all tables of the publication and all events of the sink are copied into the working database. While copying, cleanup (VACUUM) at the source is held at that point in time, and `TRUNCATE` and `ALTER TABLE` on those tables wait. For large tables, split the comparison with `--table` or make it at a quiet time.
- A pipeline has to be running. With a quiet source the sink's position advances every `idle_secs`, so the comparison waits that long.
- After DDL that changes existing rows, a table shows up as a mismatch until it is read again (chapter 4).
- The checks that exist only for the copy from Kafka (the same event twice, order within a partition, the partition of a key) are printed as well (the `kafka …` line).

The comparisons for when writes can be stopped (`verifier state`, `events`, `journal`, `schemas`, `snapshot`, `kafka`) are described in `CLAUDE.md` under "Checking what was stored".

## 7. Encryption and passwords

- PostgreSQL: `sslmode=verify-full&sslrootcert=/path/ca.crt` in the URL. `require` only encrypts and does not verify the server. The default is `disable`; `prefer` and `verify-ca` are refused. With `verify-full` the host has to be a name that is in the certificate; an IP address is not accepted. Without `sslrootcert`, the server is verified against the list of public certificate authorities.
- On a TLS failure (a certificate from another authority, a name that does not match, a server that does not accept encryption) the process ends without retrying.
- Keep passwords in `password_file`. Even if they are in the URL or an environment variable, they do not appear in the log, `cdc config` or `cdc status`.
- To notice lost connections quickly, put `keepalives_idle`, `keepalives_interval`, `keepalives_retries` and `tcp_user_timeout` into the URL for ordinary connections. A replication connection is taken for lost when nothing arrives for the server's `wal_sender_timeout`.
- Kafka: put `security.protocol`, `ssl.ca.location` and `sasl.*` into `[sink.kafka.client]`. For `verifier`, give them as `VERIFIER_KAFKA_CLIENT=name=value,…`.

## 8. Upgrading

**What was verified**

| Subject | Versions |
|---|---|
| PostgreSQL | 15–19. Different versions of source and sink: 15 and 19, in both directions (load, kills, snapshot) |
| Kafka brokers | 4.4.0 (one broker, and three: KRaft, also acting as controllers, replication 3, `min.insync.replicas=2`). 3.9.2 and 4.0.2 with one broker |
| Platform | macOS arm64, Linux x86_64. Linux arm64 was not verified |
| Rust | 1.88 or later (build and unit tests on 1.88) |
| Sinks of an earlier version | A PostgreSQL sink and a Kafka sink filled by v0.9 are taken over as they are. As long as the default format is used, it is also possible to go back to v0.9 |

**Upgrading from v0.9.** Stop the pipeline, replace the executable, and start it. The sink is not converted. One setting has to be changed: if `admin.listen` is an address that is not local, add `admin.allow_remote = 1`.

**What does not change during v1.x.** The fields of event format 2 and their meaning, the representation in the Debezium format, the names and structure of the sink's tables and topics, the names and meaning of the settings, exit codes, the names of the metrics. Fields, settings and metrics may be added, so a consumer must ignore fields it does not know. The wording of log messages, the Rust API of the crates, and the output of `verifier` and `producer` are not promised.

- Set `sink.kafka.keys` before the first event of the table goes into the sink. If an entry is added, removed or changed after that, the start is refused (`cannot be changed`), because the changes of one row would be split over two partitions. If a named column does not exist in the table, the pipeline ends at the first change of that table. For tables whose replica identity determines the key (`DEFAULT`, `USING INDEX`) it is not used. Whether the named columns are unique for each row is not checked.
- The headers of a tombstone are `lsn`, `index` (the same as those of the DELETE) and `part=1`. `sink.kafka.tombstones` can be changed at any time. The topics this engine creates are not compacted, so to have tombstones remove old records, change the topic's `cleanup.policy` yourself. `VERIFIER_KAFKA_TOMBSTONES=1 verifier kafka` checks that every DELETE has a tombstone.
- `sink.kafka.replication` applies both to the topics that `cdc setup sink` creates and to those the pipeline creates for each table. If it is changed after initialisation to more than the number of brokers in the cluster, the topics of new tables cannot be created and the pipeline only keeps retrying.
- Size the heap of the brokers to the number of partitions. In the checks, a broker with a heap of 512 MB ended with `OutOfMemoryError` at about 700 topics (about 2,100 partitions, replication 3). There is one topic per table.
- The build needs perl (OpenSSL is built from source for the TLS of the Kafka client).

## 9. What was not verified, and limits

- Client certificates (mTLS), a Kafka cluster with separate controllers and brokers, brokers with several disks (JBOD).
- The admin address has no authentication and no encryption.
- Settings do not change while the pipeline runs.
- It does not continue automatically after a failover of the source. There is no standby instance of the engine (`notes/failover-report.md`).
- The comparison while the source is written to copies the whole tables. There is no way to compare only counts or checksums.
- The stream starts only when the snapshot has finished. The WAL the source writes meanwhile is held by the slot: the amount is the duration of the snapshot × the rate at which the source writes WAL (during the 110–120 seconds of reading 10 million rows into a PostgreSQL sink, at a source writing 2,000 changes per second, it was 48 MB, and catching up took 5 seconds). Before the snapshot of a large table, size the source's disk and `max_slot_wal_keep_size` for that amount: if it is exceeded, the slot is invalidated and everything has to be done again from the beginning.
- With a Kafka sink, one source transaction has to be written completely within the time limit of a Kafka transaction (`sink.kafka.txn_timeout_ms`, 15 minutes, which is both the default and the broker's maximum). At the measured throughput that is from about 24 million rows (wide rows, a round trip of 20 ms to the broker) to 300 million rows (narrow rows, no round trip). A transaction that exceeds it does not get through, and the pipeline repeats at the same place.
- A large transaction is delivered only after it has been committed. Until then the source server keeps changes beyond `logical_decoding_work_mem` (default 64 MB) on disk (801 MB for 5 million rows, about 2.8 times the size of the table).
- Two known defects remain (`CLAUDE.md`): a killed Kafka broker completing a transaction without its markers (seen twice with one broker and no replication. The events are written twice. It shows as `duplicated` and `position_back` of `verifier kafka`. With three brokers it did not appear in 189 kills under load, but that is not enough to say that it does not happen), and the source server being unable to decode the WAL of a slot that was created during load and DDL.

## 10. Debezium-compatible format

With `sink.kafka.format = "debezium"`, JSON of the same shape as that of the PostgreSQL connector of Debezium 3.8.0.Final is written to the topics of the tables. One set of Debezium settings was taken as the reference (`notes/v1.0-spec.md` 3.1: no schemas, decimals and `interval` as strings, `bytea` as base64, tombstones on). A Debezium with other settings represents values differently.

- **The format does not change.** The format at the time of `cdc setup sink` is kept in the position record, and with another format the pipeline, `cdc setup sink` and `cdc snapshot` are all refused (`holds events of the format …`). To change it, start with a new prefix. The `sink` line of `cdc status` has `format=`.
- `sink.kafka.int8_as_text` cannot be used with this format.
- For tables whose replica identity is `FULL` or `NOTHING`, Debezium takes the primary key as the record key. In this engine it is set with `sink.kafka.keys`. If it is not set, there are no keys and no tombstones.
- An `UPDATE` that changes the key is split into a `d` of the old key, a tombstone, and a `c` of the new key. The three are in one Kafka transaction.
- If the replica identity is not `FULL`, the columns of `before` that are not part of the key are null. They cannot be told apart from values that were null (the same as in Debezium).
- The beginning and the end of a snapshot are written not to the table's topic but to `<prefix>.snapshots`, with the key `<OID>/<LSN>/<index>`. LSN and index are the same as the headers `lsn` and `index`.
- The headers `lsn`, `index` (to recognise duplicates), `part` (from the second record of an event on), `oid` and `schema_version` are additions of this engine.

**Representation of values**

| Type | JSON |
|---|---|
| Integers, floating-point numbers, booleans, `oid` | Number, boolean. `NaN` and infinities are strings |
| `numeric`, `money` | String. `NaN` is `"NAN"`, the infinities are `"POSITIVE_INFINITY"` and `"NEGATIVE_INFINITY"` |
| `date` | Number of days since 1970-01-01 |
| `timestamp`, `time` | Milliseconds with a precision of 0–3, otherwise microseconds |
| `timestamptz`, `timetz` | String in UTC (`2026-12-27T01:11:12.123456Z`, `01:11:12.5Z`) |
| `interval` | `P1Y2M3DT4H5M6.7S` |
| `bytea` | base64 |
| `bit(1)` | Boolean |
| `bit(n)`, `varbit` | base64 of the little-endian bytes, without trailing zero bytes |
| `point` | `{"x":…,"y":…,"wkb":…,"srid":null}` |
| One-dimensional arrays | JSON array. The elements follow the rules above |
| Other types | The server's text |
| TOAST values the server did not send | `"__debezium_unavailable_value"`. For `bytea` it is the base64 of that string, for arrays an array with it as its element (for integer arrays the codes of its characters, for `uuid` arrays `b68a35a7-17ad-35b3-af2a-ae46edb4545a`). For a table with `FULL`, the value of the previous row is used |

**Comparison.** `verifier kafka` recognises the format from the position record, and the other commands (`state`, `events`, `snapshot`, `journal`, `schemas`, `state --online --kafka`) are used as they are. If there is a column of a type whose source values this format does not keep exactly, no comparison is made and the command ends with exit code 2: `timetz` (time zone), `varbit` (length), `money` (notation of the locale), arrays of `real` and `double precision`, and `bit` and `point`, for which no rule to convert them back was made. The options of `TRUNCATE` are not compared. Arrays whose lower bound is not 1 are reported as different.

**Differences from Debezium.** `experiments/debezium-compare/records.sh` has both read one source and compares the records one by one. A difference that is not listed below is a failure.

- `source.version`, `source.name`, and the time at which the record was made: `ts_ms`, `ts_us`, `ts_ns`.
- The first value of `source.sequence`. In snapshot records `source.ts_*`, `source.lsn`, `source.txId`, `source.sequence`, `source.snapshot` (always `"true"`).
- Debezium's headers `__debezium.context.*` are absent, and the headers above are present in addition.
- `TRUNCATE` is written once per partition.
- After a `DELETE` in a table with replica identity `FULL` and no key, Debezium writes a record with neither key nor value. This engine does not.
- Types whose columns Debezium leaves out are written as the server's text or as arrays: composite types, `pg_lsn`, multiranges, arrays of `interval`, domains, `point`, `varbit`, `money` and `xml`.
- Values that Debezium writes as null are written: multidimensional arrays (the server's text), arrays of `name` and `bit`, `numeric` arrays that contain `NaN` or an infinity, and, among TOAST values that were not sent, `varbit` and arrays of `numeric` and `timestamp` (the string above).
- `box` is the server's text (in Debezium a geometry object). Other geometric types were not compared.
