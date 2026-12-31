# v0.8 (Phase 8) development log

English | [한국어](dev-log-v0.8-kr.md)

The spec is `v0.8-spec.md`. For each finished step it records what was done, what differs from the spec, what was verified, what was not run, and mistakes. The result lines are in `results-v0.8.md`.

In this phase all 14 decisions were settled at the beginning and Steps 1–8 were carried out one after another. So there was no commit per step; everything was committed at once after the full regression was finished. The runs of each step are those of the time when that step's code went in, and at the end everything was run again ("Full regression").

## Step 1: Settling the spec and the precheck (2026-12-25)

### What was done

- `notes/v0.8-spec.md`. The 14 decisions were settled as proposed.
- `experiments/ops-precheck` (`run.sh`, `check.py`) and `make ops-precheck`. It runs five parts (`subxact sync async boundary wrap`) on temporary servers. It uses no port of the host. `wrap` makes a cluster whose next transaction number is just before 2³² (`pg_resetwal`), so that the load passes the wraparound.

### What the precheck changed

- **The rule of the comparison while the source is written to was wrong (P4).** The first proposal was "seen if `xid < xmax` and not in `xip`. Applied only to events whose commit position is `L0` or later". Transactions that the snapshot did not see although their commit record is before `L0` existed in 3–9 of 40 snapshots taken under load, and the table made from the changes chosen by that rule differed from the snapshot every time. With commits that wait for synchronous replication it could be produced on purpose (`sync`). The rule that places the 32-bit number relative to `xmin` was never wrong on 15–19 and in the range that passes the wraparound. Point 6 of 3.5 was corrected.
- **`L1` has to be the insert position (P3).** `pg_current_wal_lsn()` and the flush position were sometimes before the record of a commit the snapshot saw (every time with `synchronous_commit=off`). Point 3 of 3.5 was corrected.
- **The Kafka client had no TLS (P6).** The build until now was `ENABLE_SSL 0`. It was changed to `ssl-vendored`.
- **`tokio-postgres` does not know `verify-full` and `sslrootcert` (P7).** The crate `pg-connect`, which parses the URL itself, was made (chapter 4 of the spec said that no new crate is made).

### What was verified

- P1–P4: `ALL PASS` on PostgreSQL 15.20, 16.16, 17.12, 18.7, 19.0. The same runs also show whether the boundary check detects a wrong rule: with one seen transaction left out it differed 40 times out of 40, with one unseen transaction added 40 times out of 40.

### What was not run

- No separate program was made for P5 (the committed end of Kafka). `make ops ONLY=online` of Step 5 answers it.
- P8 and P9 were answered by the implementation. The build time before and after adding `hyper` was not measured.

### Mistakes

- Two auxiliary tasks that had been given the precheck ended without a report. The programs were left, so they were run directly to get the results. The questions about TLS (P6, P7) were answered by reading the source of the crates.

## Step 2: Settings file, names, time limits

### What was done

- `apps/cdc/src/config.rs`: the table of settings (`KEYS`: name in the file, environment variable, default), the TOML file (`--config`, `CDC_CONFIG`), `cdc config`. A value of the file is put in the place of the environment variable when that environment variable is absent. Unknown keys, values of another type and files that cannot be read are refused before the start.
- `cdc-core/src/names.rs`: the names of the slot and the publication (`set_names`, `slot()`, `publication()`), the check of the names (lower-case letters, digits, `_`; slot 40 bytes).
- In `Settings` of `cdc-engine`: `batch_age`, `sink_call`, `connect`, `backoff_min`, `backoff_max`, `idle_interval`, `idle_check`. The defaults are the earlier constants.
- Both sinks refuse a sink that has the position record of another slot name (`a sink belongs to one slot`). It is a fatal error.
- `VERIFIER_SLOT`, `VERIFIER_PUBLICATION` of `verifier`, `CDC_PUBLICATION` of `producer`.
- `cdc setup source` refuses when the names in the settings differ from those of the lab.

### What differs from the spec

- The names are not passed as values but set once per process. The places that use the names are the source, both sinks, both connectors, the snapshot and `tap`, and one process runs only one pipeline.
- The settings are not read into a struct but kept as a table. The existing code that reads the settings (environment variables) need not be changed, and `cdc config` comes from the same table.
- The limits of Kafka's commit, abort and opening steps are not set separately but determined from `sink_call_secs` and `connect_secs` (put in at Step 4).

### What was verified

- `make ops ONLY="config names"`: the precedence (environment, file, default, `--config` before `CDC_CONFIG`), 8 kinds of settings that are refused, with other names (`ops_slot`, `ops_pub`) everything from the first start (snapshot, load) to a kill and a new start, six kinds of comparison. With another slot name `--once`, `setup sink`, `status` and `snapshot --all` are refused, the sink does not change and no slot is created (conditions 3, 4, 5).

## Step 3: Metrics

### What was done

- `cdc-core/src/meter.rs`: `Meter` and `Measured` (received, waited, end of WAL, commit, chunk, table done, restart, phase).
- The measuring points of the engine (`Env`, `supervisor::run_metered`). Time is measured with `tokio::time` only.
- `cdc-telemetry/src/metrics.rs`: `Counters` (atomic variables) and the Prometheus text. `apps/cdc/src/admin.rs`: `/metrics`, `/status`, `/health` with `hyper`, and the line `statistics` in the log.
- `cdc-testkit`: `World` implements `Meter` and records the events. The invariant `Violation::Measured`.

### What differs from the spec

- Some names and definitions of the metrics (written in the table of 3.2). `cdc_lag_seconds` is the age of the oldest transaction that was received and could not be committed yet.
- The invariant of the simulation is "the commit position that `Meter` heard does not exceed the position of the sink". A commit whose answer did not arrive is only in the sink.
- One exception of "made no progress (`Stuck`)" was removed from the simulation: with the idle check, a quiet pipeline that received a request ends.

### What was verified

- `make sim SEEDS=20000`: 0 failures.
- `make ops ONLY="names metrics kafka"`: after the load `cdc_rows_committed_total` is equal to the number of stream events in the sink, and the sum of `cdc_snapshot_rows_total` is equal to the number of `READ` events (both sinks). When the sink is paused (`docker pause`), `cdc_lag_bytes` and `cdc_lag_seconds` grow, and when it is released they become 0 (condition 6).
- The cost of the metrics (condition 7) is in `make bench` of "Full regression".

## Step 4: JSON logs, `cdc status`, idle check

### What was done

- `CDC_LOG_FORMAT=json` (`init_as` of `cdc-telemetry`).
- `apps/cdc/src/status.rs`: `cdc status [--json] [--max-lag-bytes N]`. Exit codes 0, 1, 2.
- `Sink::check` (both sinks and the in-memory implementation) and the idle check of the Sink Actor (`idle_check`).
- The time limits of the Kafka sink are determined from the limits of the pipeline. `sink.postgres.insert_rows`.

### What differs from the spec

- The wording of the log messages was not changed (3.3). `/status` has no last error (3.4).
- `/health` is 200 also while a snapshot is being read.

### What was verified

- `make ops ONLY="status idle metrics"`: the exit codes and reasons of `cdc status` (before the sink is initialised, before the first start, a table that cannot be read, a row filter, a column list, stopped and behind, a waiting snapshot, the owner after a request, no slot, an invalidated slot, the source not reached), `--json`, `versions_since_snapshot=1` after DDL (condition 8). On a quiet source with the idle advance set to one hour, without the check it did not end for 15 seconds after the request, and with a check every 3 seconds it ended as `superseded` after 3 seconds (condition 9). 67 lines of JSON log were parsed line by line.

### Mistakes

- An item of `cdc status --json` had two `kind` (the kind of the item and the kind of the sink). That of the sink was changed to `type`.
- The check of `status` expected the generation after the first start to be 1. The first start opens the sink twice (snapshot, stream).
- The check of `idle` missed that the idle advance makes commits also on a "quiet source". It was changed to set the idle advance to one hour and to compare only the presence and absence of the check.
- The check of `metrics` counted the lines before the third statistics line had appeared.

## Step 5: Comparison while the source is written to

### What was done

- `verifier state --online [--wait SECS] [--kafka] [--table SCHEMA.TABLE]...` (`Boundary`, `read_source`, `events_sql` of `apps/verifier/src/state.rs`). `--table` can also be used without `--online`.
- `verifier kafka --online [--wait SECS]` (`apps/verifier/src/kafka.rs`): it reads to the committed end and puts into the copy only what is up to one position record.
- `online` of `scripts/ops.sh`: it repeats the comparison while a load runs (with DDL, `TRUNCATE` and prepared transactions), and after the second comparison kills the pipeline and starts it again. The PostgreSQL sink first, then the Kafka sink.
- `scripts/verifier-check.sh`: it makes the damage with a running pipeline and one transaction left prepared.

### What differs from the spec

- The rule and `L1` (Step 1).
- Three things that were not in the spec were added. (1) The locks on the tables and the comparison of the files: when `TRUNCATE` or a rewriting `ALTER TABLE` is committed after the snapshot, it shows that snapshot an empty table (the same as the precheck of Phase 7 showed). (2) The limit on the schema versions: if a version made by DDL that the snapshot did not see is used, the values of columns dropped afterwards are also missing from the events that were seen. (3) No comparison is made while the pipeline is reading a table again: `READ` rows have no transaction number.
- On Kafka "whether the position record has reached `L1`" alone was not enough. Even when the position record is visible, the markers of its transaction may not be in the partitions of the tables yet. It waits until the next position record is visible or there is no open transaction, and asks for the end after that (3.5).

### What was verified

- `make ops ONLY=online`: 63 comparisons under load with the PostgreSQL sink, 3 with the Kafka sink. 0 mismatches, 0 comparisons that could not be made. At the boundary of every comparison there was a transaction in progress, or there were events after the boundary (condition 10).
- `make verifier-check`: the INSERT of a transaction that began after the one in progress left out (`missing=1`), that of a transaction that ended before it left out (`missing=1`), a `READ` left out, a value changed (`different=1`), an event added with the number of a seen transaction (`extra=1`). The events of a transaction committed after the snapshot are not counted (`events_after=1`, a match). In the next comparison, which saw that transaction, leaving out its INSERT gives `missing=1`. A table that is being read again and a sink that does not catch up give exit code 2 (condition 11).

### What was not run

- The detection of damage with `--online` on a Kafka sink was not done separately. The comparison after the copy is made is the same code as for the PostgreSQL sink.
- The cost on large tables (time, how far the cleanup of the source is held back). Chapter 6 hands it to Phase 9.
- A sink with events whose transaction numbers are 2³¹ or more apart.

### Mistakes

- The first version of `verifier-check` was wrong twice. (1) The row chosen for "leave out the INSERT of an old transaction" had a later UPDATE. In `orders` the whole row is the identity, so the row was restored from the UPDATE alone and the result was a match. This is not a defect of the comparison but an error of the check. (2) Nothing was written to the source after the pipeline was stopped, so the comparison ended without waiting for the sink. It was changed to commit one transaction while the pipeline is stopped.

## Step 6: TLS, password files, TCP settings

### What was done

- `crates/pg-connect`: it parses `sslmode` and `sslrootcert` of the URL and makes the rustls configuration (`split`, `connector`, `open`, `client`, `tls_failure`). Every PostgreSQL connection of the pipeline, `verifier` and `producer` use it. For the replication connection the same mode is passed to `tls-rustls` of `pgwire-replication`.
- A TLS failure is classified as a fatal error (`source-postgres`, `sink-postgres`).
- `source.password_file`, `sink.password_file`.
- Kafka: `ssl-vendored` of `rdkafka`. The client settings that concern the connection are also passed to the consumers and the admin client. `VERIFIER_KAFKA_CLIENT` of `verifier`.
- `tls` and `ktls` of `scripts/ops.sh`. The rule for `pg-connect` in `scripts/check-deps.sh`.

### What differs from the spec

- A new crate (Step 1).
- `prefer` and `verify-ca` are refused.
- The replication connection has no TCP settings (P7).
- So that `cdc setup sink` shows the reason why it cannot reach Kafka, the initialisation first asks with a consumer: the admin client does not pass on the log of librdkafka, so only the time limit was shown.

### What was verified

- `make ops ONLY=tls`: with both servers accepting encrypted connections only, the first start, the load and the comparison with `verify-full` and password files. The replication connection was encrypted (`pg_stat_ssl`). A certificate of another authority, a host that is not in the certificate (an IP address), an unencrypted connection, `prefer` and a certificate file that does not exist end without another try. There is no password in the logs (conditions 12, 13).
- `make ops ONLY=ktls`: on a broker that accepts only TLS and SCRAM-SHA-256: initialisation, first start and snapshot, changes, a request for a table and the next start, `cdc status`, `cdc inspect`, `verifier`. An unencrypted connection, a certificate of another authority and a wrong password are refused.

### What was not run

- The case where only the replication connection gets a wrong certificate was not made separately. The ordinary connection of the same URL fails first.
- The effect of TCP keepalive and `tcp_user_timeout` (the time until a broken connection is noticed) was not measured. Only that the settings are passed to the driver was verified.
- The case where a running pipeline meets a wrong certificate of Kafka. librdkafka reports this as a transport failure, so it is expected to try again. What was verified is the refusal by `setup sink` and `verifier`.
- Client certificates (mTLS).

### Mistakes

- `target()` (`apps/cdc/src/main.rs`) parsed the URL directly with the driver, so it failed with `verify-full`. It was changed to `pg_connect::open`.
- In `ops.sh` the directory of the certificates and the log file had the same name (`$logs/tls`).

## Step 7: Investigation

### What was done

- `experiments/failover` (`run.sh`, `lib.sh`, `tools.py`) and `notes/failover-report.md`. With a primary server, a physical standby and a sink started as containers, the following were run: resuming after a failover (parts `slot clean crash async diverge held`), the procedure when it cannot go on (`resnap`), 15 and 16 (`resnap spare`), a second `cdc` process (`two takeover cut`). 17.12 all of it, 18.7 and 19.0 the failover parts, 15.20 and 16.16 `resnap spare`.
- The conclusions of the investigation are in chapters 1 and 7 of the report. The only thing implemented is the one correction below.

### What differs from the spec

- 3.7 said that this is only investigated and not implemented. The investigation found a defect of the start check, and that was corrected. `cdc` read the timeline of the source from `pg_control_checkpoint()`, but this value is the timeline of the last checkpoint, so a promoted server names the old timeline until the checkpoint that ends the recovery is finished (measured: 66–69 seconds). If the WAL of the new source passed the position of the sink in the meantime, `cdc` did not refuse but started, and skipped committed rows. Now it is read from the name of the WAL file the server is writing (`source_postgres::TIMELINE`; `identity`, `cdc status`, `cdc setup sink`).
- The rest of what the report proposes (going on from a promoted source, the failover slot setting, the wording of the error of `cdc snapshot`, the order in which a superseded process checks the owner, the way of standing by) was not implemented.

### What was verified

- Before the correction: in `diverge` of `experiments/failover/run.sh`, `cdc --once` started with exit code 0, and `verifier state` was `extra=19999 different=1` (17.12, 18.7, 19.0).
- After the correction: at the same stage it ends with the error that the timeline differs (17.12, `diverge clean`). `diverge` was changed to fail if `cdc` starts at that stage.

### What was not run

- The failover experiment on 18.7 and 19.0, and the remaining parts on 17.12, with the corrected binaries.
- The list in chapter 8 of the report (Kafka sink, `pg_rewind`, a second failover, point-in-time recovery and so on).
- `experiments/failover` is not a target of `make` and is not in CI. The only regression check of the timeline correction is running this experiment by hand.

### Mistakes

- Reading the timeline from the last checkpoint had been there since the start check of Phase 4. The start check had never been run against a server that had just been promoted.

## Step 8: Runs per version, CI, documents

### What was done

- `ops` in the default checks of `scripts/versions.sh`. The job `ops` in CI (the eighth job).
- `notes/operations.md`, the README, `CLAUDE.md`, the status in `pg-row-dev-plan-spec.md`.

### What was verified, what was not run

Written in "Full regression".

### Mistakes

- The part `idle` of `ops.sh` waited for a pipeline whose idle advance was set to an interval of one hour to catch up to the end of the WAL after the snapshot. If the server writes a record of its own in the meantime, that pipeline does not catch up (because there is no idle advance). On 17 nothing was written in the meantime and it passed; in the first run on 19 it failed. For that case it was changed to wait for the log line that says the stream has started.
- The part `tls` of `ops.sh` compared the position of the sink with the string `0/0`. PostgreSQL 19 writes `0/00000000`. `snapshot.sh` had a comment about the same thing, and the new script got it wrong again. It was changed so that the server compares.

## Full regression (2026-12-25)

The result lines are in "Full regression" of `results-v0.8.md`. The runs fall into two parts: the first run with the code before the timeline correction (Step 7), and the verification after it.

### First run (PostgreSQL 17, before the correction)

| Command | Result | Time |
|---|---|---:|
| `make ops` | Passed | 572 s |
| `make verify BIG_ROWS=100000 ROUNDS=6 QUIET_SECS=120` | Passed | 622 s |
| `make faults` | Passed | 510 s |
| `make snapshot` | Passed | 273 s |
| `make kafka-sink` | Passed | 1,226 s |
| `make kafka-faults` | Passed | 1,406 s |
| `make versions VERSIONS="15 16 18 19" CHECKS="verifier-check ops"` | 15, 16, 18 passed. 19 passed `verifier-check`, **`ops` failed** (`idle`, the mistake above) | 2,036 s |
| `make bench` | Below | 106 s |

Before that, `make check`, `make sim SEEDS=20000` (0 failures) and `make verifier-check` (passed in the third run, Step 5) were run.

### After the correction

The SQL that reads the timeline is a place every start passes, so it was run again on each version.

| Command | Result |
|---|---|
| `make check` | Passed |
| `PG_VERSION=19 make ops` | **Failed** (`tls`, the mistake above). `idle` passed |
| `make ops` (17) | Passed |
| `make snapshot` (17) | Passed |
| `make versions VERSIONS="15 16 18" CHECKS="ops"` | Passed |
| `PG_VERSION=19 make ops` (after the comparison in `tls` was corrected) | Passed |
| `PG_VERSION=17 sh experiments/failover/run.sh diverge clean` | Passed (Step 7) |

### Cost of the metrics (completion condition 7)

The values of one `make bench` and the last baseline of Phase 7 (`results-v0.7.md`, the two runs after the change to the multi-threaded runtime).

| Measurement | Phase 7 (two runs) | Phase 8 (one run) |
|---|---|---|
| Latency p50 / p95 (ms) | 4.9 / 8.3, 4.7 / 7.0 | 3.6 / 7.2 |
| 20,000 single-row transactions (rows/s) | 55,556, 62,500 | 60,606 |
| One transaction of 200,000 rows (rows/s) | 84,746, 94,340 | 86,957 |
| Maximum RSS (MB) | 12, 11 | 13 |
| CPU of the pipeline in 30 idle seconds (ms) | 0, 0 | 0 |

The values are between the two values of Phase 7 or better. The values of Phase 8 are of one run, and the RSS is 1 MB larger. The Kafka path (`make kafka-bench`) was not run.

### Completion conditions (chapter 5 of the spec)

| # | Grounds | Status |
|---:|---|---|
| 1 | `verify`, `faults`, `snapshot`, `kafka-sink`, `kafka-faults`, `verifier-check` of the first run | Passed. "The bytes of the events are the same" was not compared separately: `cdc-json` did not change in this phase |
| 2 | `make sim SEEDS=20000` | Passed |
| 3, 4, 5, 6, 8, 9, 12, 13 | `names`, `kafka`, `config`, `metrics`, `status`, `idle`, `tls`, `ktls` of `make ops` | Passed (15–19) |
| 7 | The table above | Within the range, as seen in one run |
| 10 | `online` of `make ops` | Passed. The fault injection is one kill of the pipeline (it was not run during the faults of `faults.sh`) |
| 11 | `make verifier-check` | Passed. Whether damage is detected in the comparison on Kafka while the source is written to was not run (Step 5) |
| 14 | `failover-report.md` | Done |
| 15 | `versions.sh`, `ops` in CI, `operations.md` | Done. The CI result is in `results-v0.8.md` |

### What was not run

- `make verify`, `make faults`, `make kafka-sink`, `make kafka-faults`, `make verifier-check` after the timeline was corrected. The first run is of the code before the correction. CI runs them on PostgreSQL 17 (the results are in the CI table of `results-v0.8.md`).
- `verify`, `faults`, `snapshot` on versions other than 17. With the code of this phase only `verifier-check` (before the correction) and `ops` were run on 15–19.
- `make kafka-bench`, `make snapshot-bench`, `make snapshot-faults`, `make round-trips`.
- What each step lists under "What was not run".
