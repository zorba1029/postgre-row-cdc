# Getting started

English | [한국어](quickstart-kr.md)

| Item | Description |
|---|---|
| Reader | An operator connecting `cdc` to their own PostgreSQL for the first time |
| Purpose | The commands from the build to the first comparison. What the settings mean and what to do about failures is in `operations.md` |
| Verification | `make quickstart` runs the code blocks of this document as they stand, from top to bottom. Only the addresses of the servers and the kind of build are replaced |

**What you need.** Rust 1.88 or later, a C compiler, make, perl (for the build), `psql`. A source running PostgreSQL 15–19 (`wal_level = logical`), and another PostgreSQL server or a Kafka cluster to use as the sink. Replace the example addresses `source.example:5432`, `sink.example:5432`, `kafka.example:9092` and the passwords with your own.

## 1. Build

```sh
cargo build --release --locked
```

The executables are `target/release/cdc` (the pipeline) and `target/release/verifier` (the comparison).

## 2. Preparing the source

An administrator of the source runs this in the source's database. Here two tables of the database `shop` are delivered.

```sql source
CREATE ROLE cdc_replicator LOGIN REPLICATION PASSWORD 'change-me-1';
CREATE ROLE cdc_verifier LOGIN REPLICATION PASSWORD 'change-me-2';
CREATE PUBLICATION shop_pub FOR TABLE public.orders, public.order_items
  WITH (publish = 'insert,update,delete,truncate');
GRANT SELECT ON public.orders, public.order_items TO cdc_replicator, cdc_verifier;
```

`pg_hba.conf` must allow both ordinary connections and `replication` connections for the two roles. Do not create a slot.

## 3. Preparing the sink

An administrator of the sink server runs this. `shop_events` holds the events, `shop_verify` the working tables of the comparison.

```sql sink
CREATE ROLE cdc_sink LOGIN PASSWORD 'change-me-3';
CREATE DATABASE shop_events OWNER cdc_sink;
CREATE DATABASE shop_verify OWNER cdc_sink;
```

## 4. Settings

Keep the passwords in files that only their owner can read.

```sh
umask 077
echo 'change-me-1' > source.pw
echo 'change-me-3' > sink.pw
cat > cdc.toml <<'END'
[source]
url = "postgresql://cdc_replicator@source.example:5432/shop"
password_file = "source.pw"
slot = "shop_cdc"
publication = "shop_pub"

[sink]
url = "postgresql://cdc_sink@sink.example:5432/shop_events"
password_file = "sink.pw"

[admin]
listen = "127.0.0.1:9187"
END
target/release/cdc --config cdc.toml config
```

For a server on another host, append `?sslmode=verify-full&sslrootcert=/path/ca.crt` to the URL (`operations.md`, chapter 7).

## 5. Initialisation and first start

At this point `status` gives exit code 1 and `attention no pipeline has started on this sink`. If there are other `attention` lines, resolve them first.

```sh
target/release/cdc --config cdc.toml setup sink
target/release/cdc --config cdc.toml status || true
```

Start the pipeline. The first start creates the slot, delivers the rows that already exist as a snapshot, and then follows the changes. In production, run it under a process manager that starts it again when it ends.

```sh
nohup target/release/cdc --config cdc.toml > cdc.log 2>&1 &
echo $! > cdc.pid
sleep 10
curl -fsS http://127.0.0.1:9187/health
target/release/cdc --config cdc.toml status
```

The answer of `/health` is `streaming` (`snapshot` if the snapshot has not finished), and the exit code of `status` is 0.

## 6. Comparison

This may be run while the source is still being written to. Exit code 0 and `missing=0 extra=0 different=0` mean that the source's tables can be rebuilt from the events in the sink.

```sh
export VERIFIER_SLOT=shop_cdc VERIFIER_PUBLICATION=shop_pub
export VERIFIER_SOURCE_URL="postgresql://cdc_verifier:change-me-2@source.example:5432/shop"
export VERIFIER_SINK_URL="postgresql://cdc_sink:change-me-3@sink.example:5432/shop_events"
export VERIFIER_WORK_URL="postgresql://cdc_sink:change-me-3@sink.example:5432/shop_verify"
target/release/verifier state --online --wait 60
```

## 7. Looking at the events

```sql events
SELECT s.table_name, e.event->>'op' AS op, count(*)
FROM row_events e JOIN row_schemas s ON s.relation_oid = e.relation_oid AND s.version = e.schema_version
GROUP BY 1, 2 ORDER BY 1, 2;
```

## 8. Stopping

On a `TERM` signal the pipeline finishes the commit in progress and ends. When started again, it continues from the position in the sink. **While it is stopped, the source cannot remove the slot's WAL.** When you no longer use it, stop the pipeline and then drop the slot at the source (end of chapter 9).

```sh
kill -TERM "$(cat cdc.pid)"
```

## 9. Delivering to Kafka

To deliver the same source to Kafka as well, use a separate slot and settings file for each sink. The format is chosen at the beginning and cannot be changed later (`operations.md`, chapter 10). With three or more brokers, use `replication = 3`.

```sh
cat > kafka.toml <<'END'
[source]
url = "postgresql://cdc_replicator@source.example:5432/shop"
password_file = "source.pw"
slot = "shop_kafka"
publication = "shop_pub"

[sink]
url = "kafka://kafka.example:9092/shop"

[sink.kafka]
format = "debezium"
partitions = 3
replication = 1
END
target/release/cdc --config kafka.toml setup sink
target/release/cdc --config kafka.toml --once
target/release/cdc --config kafka.toml inspect --last 1
```

`--once` delivers up to the source's current position and ends. To keep delivering, run it as in chapter 5. A consumer reads the topic `shop.public.orders` with `isolation.level=read_committed`.

Drop the slots that are no longer used. After that, those sinks cannot be continued.

```sql source
SELECT pg_drop_replication_slot('shop_kafka');
SELECT pg_drop_replication_slot('shop_cdc');
```
