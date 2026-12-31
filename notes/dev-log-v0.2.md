# pg-row-cdc development log — Phase 2 (v0.2 logical streaming)

English | [한국어](dev-log-v0.2-kr.md)

This records the implementation of v0.2 step by step. The steps are defined in chapter 7 of [v0.2-spec.md](v0.2-spec.md). Each entry gives the changes, the results of the verification, the facts found, and the effect on the next step. The newest step is at the bottom.

| Step | Content | State | Date |
|---:|---|---|---|
| 1 | Typed decoder, polling separated, CLI | done | 2026-12-17 |
| 2 | Choice of the replication client, and the replication connection | done | 2026-12-17 |
| 3 | Receiver, Sink, Supervisor | done | 2026-12-17 |
| 4 | Idle advance, backpressure, reconnection, orderly shutdown | done | 2026-12-17 |
| 5 | Start check, fault injection, state reconstruction, large transaction | done | 2026-12-17 |
| 6 | Measurement against polling, multi-row INSERT, CI | done | 2026-12-18 |

The database used for verification is not the lab database (port 55432) but a throw-away container (`postgres:17-alpine`, port 55433), because the v0.1 Consumer is running on the lab database and holds the advisory lock. The throw-away container is deleted after the verification.

## Step 1: typed decoder, and polling separated (2026-12-17)

### Changes

- `src/pgoutput.rs`: turns one pgoutput message into one `Change`. The restriction to `public.orders` was removed, and the type OID and typmod are kept.
- `src/event.rs` (new): the check for the supported table (`public.orders`, FULL) and the conversion to JSON were separated from the decoder. The stored format is the same as in v0.1.
- `src/polling.rs` (new): the polling loop of v0.1 was moved here.
- `src/consumer.rs`: only the CLI is left. `--mode polling|streaming` and `--crash-at before-sink|mid-sink|after-sink|after-feedback` were added. The default is polling.
- `Makefile` (new): `check`, `smoke`, `live`.

### Verification

| Item | Result |
|---|---|
| `make check` (fmt, clippy, unit tests) | passed. 13 tests (v0.1 had 2) |
| `smoke.sh`, `live-test.sh` | PASS |
| `--crash-at`, four points | exit code 86 at all of them. When run again, before-sink and mid-sink give `inserted=1`, after-sink gives `inserted=0`, after-feedback has no redelivery |
| State reconstruction SQL (appendix B of the spec) | 0 rows of difference |

### Facts found

- Each peek of the polling mode is a new decoding session, so the Relation message comes again every time. Therefore a new `Decoder` is made for each peek.
- `Cell::Text(Bytes)` of the spec was changed to `Text(String)`. The stored format is a JSON string, so the UTF-8 check is needed anyway.

## Step 2: replication client and replication connection (2026-12-17)

### Changes

- `pgwire-replication` 0.5.0 was chosen as the replication client. It is based on Tokio and its licence is Apache-2.0 OR MIT. The TLS feature is off and only SCRAM authentication is on.
- `src/streaming.rs` (new): makes the settings of the replication connection from `DATABASE_URL`, and sends `START_REPLICATION` with the sink checkpoint as the start position.
- `consumer tap [--once]` (new): receives the replication stream, prints it and does not store it. It reports no new position, so the slot does not advance. `--once` ends after receiving up to the end of the WAL as it was at the start.
- `begin` and `commit` were added to `Decoder`, because the client interprets BEGIN and COMMIT itself.

### Verification

| Item | Result |
|---|---|
| `make check` | passed. 15 tests |
| SCRAM-SHA-256 authentication and `START_REPLICATION` | succeeded. Shown in `pg_stat_replication` as `pg-row-cdc`, `streaming` |
| Receiving 3 transactions that had piled up | received in the order BEGIN, RELATION, INSERT/UPDATE/DELETE, COMMIT. The content is the same as the polling result |
| Slot and storage after tap | `confirmed_flush_lsn` unchanged, 0 rows in `row_events` |
| Polling Consumer after tap | stored the same 3 transactions as they were (`inserted=1,1,2`) |
| tap after a checkpoint | the start position is the checkpoint (`0/198A3D0`) and transactions already stored do not come again |
| Receiving live | received each of 5 changes of the Producer |
| Slot after tap ended | `active = f` |

### Facts found

- Of the three conditions in chapter 6 of the spec, the delivery of the WAL end by Keepalive and the setting of the flush value were confirmed by running. Feedback while reading is paused was confirmed from the source code only; it is to be confirmed by running in Step 4.
- When the flush the client reported is behind the server's send position, the server sends a Keepalive right after sending a transaction and right before sending the next one. Two Keepalives came for one transaction. It must not be assumed that Keepalives come rarely.
- The `wal_end` of the Keepalive advances even when only WAL that is not published is produced (`0/198B0D8` → `0/198B110`). This value is the basis of the idle advance (`Idle`).
- When there is no checkpoint and `0/0` is given as the start position, the server sends from the slot's `confirmed_flush_lsn`. The flush reported then is `0/0`, and the slot did not move.
- The replication connection and the feedback timer are owned by an internal worker of the client. `stop_at_lsn` is judged only on XLogData, so it does not end in the idle state. The end of `--once` was judged by the `wal_end` of the Keepalive.

### Effect on the next step

- The Receiver Actor turns the events received with `recv()` into `Change` and puts them into the channel, and calls `update_applied_lsn` when `durable_lsn` changes. The feedback timer of 3.1 of the spec is not implemented by us.
- The `Idle` marker is not made for every Keepalive, but only outside a transaction, when `wal_end` is ahead of the end of the last COMMIT, and at most once every 10 seconds.
- Step 3 additionally needs the features `sync`, `rt-multi-thread` and `macros` of `tokio`.

## Step 3: Receiver, Sink, Supervisor (2026-12-17)

### Changes

- `src/sink.rs` (new): the Sink Actor. It owns the SQL connection through `tokio-postgres`. It writes the rows in the order of arrival, commits them together with the checkpoint at a boundary of source transactions, and then announces `Durable { lsn, with_events }` through a watch channel. A batch closes at whichever comes first: 1,000 rows, 50ms, or the moment the Mailbox is empty. The handling of `Idle` is implemented too (the sending side is Step 4).
- `src/receiver.rs` (new): the Receiver Actor. It turns replication events into `Change`, puts them into a bounded channel (1,024), and calls `update_applied_lsn` when `durable_lsn` changes. It goes on passing on `durable_lsn` while the Mailbox is full.
- `src/supervisor.rs` (new): starts the two Actors and waits for them. When one ends with an error, the other is stopped at once. There is no retry (Step 4).
- `consumer --mode streaming [--once] [--crash-at POINT]` works. The default is still polling.
- `final_lsn` was added to `Change::Begin`.
- `smoke.sh`, `live-test.sh` and the `Makefile` take `MODE`. Example: `make smoke MODE=streaming`.

### Verification

| Item | Result |
|---|---|
| `make check` | passed. 15 tests |
| `smoke.sh` (streaming, polling) | both PASS. Includes `confirmed_flush_lsn >= end_lsn` at the end |
| `live-test.sh` (streaming, polling) | both PASS |
| Latency from the change to its storage | streaming 2–4ms, polling 35–530ms (difference between the log times of Producer and Consumer, a sample of 3 each) |
| `--crash-at`, four points (streaming) | exit code 86 at all of them. When run again, before-sink and mid-sink give `inserted=1`, after-sink and after-feedback have no redelivery |
| Right after after-sink | the slot (`0/198AF20`) is behind the checkpoint (`0/198B470`), and they are equal after the next run |
| 30 transactions (3,000 rows) and a single transaction of 3,000 rows | all 31 source transactions stored |
| A single transaction of 20,000 rows | stored (3.2 seconds, debug build) |
| State reconstruction SQL | 0 rows of difference after each scenario |

### Facts found

- The final LSN in the BEGIN of pgoutput equals the commit LSN of the COMMIT. The sink can know the storage key before the COMMIT, so it does not collect a transaction in memory. At the COMMIT the sink checks that the two values are equal.
- A difference from polling: when the process ends at after-sink, polling receives the same transaction again and gives `inserted=0`, while streaming gives the checkpoint as the start position, so the server does not send it again. The idempotency key remains as the protection for the case of a start before the checkpoint.
- The row event log is printed at the time of storing. When the sink transaction is rolled back, rows that were printed may not have been stored. What confirms the storage is the line `commit=... events=... inserted=...`.
- The client's `stop()` does not send a last feedback. At shutdown the Receiver closes the connection after confirming that the final `durable_lsn` was sent (at most 10 seconds).
- The client's `status_interval` is both the Keepalive interval and the upper limit of the delay in sending `durable_lsn`. It was set to 1 second.
- When the result of `tokio::select!` holds a `Permit` of the channel, the whole of `self` is treated as borrowed. This was solved by cloning the sender.

### What is left

- Each row costs one round trip for its INSERT. Whether to improve the throughput (multi-row INSERT or pipelining) is decided after the measurement in Step 6.
- An error in streaming ends the process. Reconnection, orderly shutdown on Ctrl+C, sending `Idle` and the backpressure test are Step 4.
- The Supervisor and the two Actors have no unit tests that run without a database. They were verified by integration scenarios on a throw-away database.

## Step 4: idle advance, backpressure, reconnection, orderly shutdown (2026-12-17)

### Changes

- `src/receiver.rs`: when the `wal_end` of a Keepalive received outside a transaction is ahead of the position already passed on, `Change::Idle` is sent. The interval is 10 seconds or more. On the stop signal (watch) it stops reading. The internal buffer of the client was reduced to 1,024.
- `src/supervisor.rs`: divides errors into transient errors and fatal errors. On a transient error both Actors are taken down and started again from the checkpoint after a backoff (1 to 30 seconds, spread over the upper half). After running for 60 seconds or more the backoff goes back to its beginning. On Ctrl+C and SIGTERM the shutdown sequence is run, and it is aborted when it does not finish within 10 seconds.
- What counts as a transient error: I/O errors, a closed connection, SQLSTATE 08xxx, 57P01–57P03, 53300, 55006 (the slot is still in use). Other errors are not retried.
- When the SQL connection for the lock is broken, a restart connects again and takes the advisory lock again.

### Verification

| Condition | Result |
|---|---|
| 4 Idle advance | after writing 5,000 rows to another table while `orders` was left alone, `confirmed_flush_lsn` advanced from `0/198A028` to `0/19DB098`. The same value as the checkpoint, 0 row events |
| 6 Reconnection | recovered from each of: walsender terminated, sink connection terminated, database restarted; stored the changes made afterwards |
| 5 Backpressure | with `wal_sender_timeout=5s` the sink was stopped for 15 seconds and 30,000 rows were inserted. The same walsender was kept and everything was stored without a restart. Consumer RSS about 9MB |
| Orderly shutdown | exit code 0 for both SIGTERM and SIGINT. After the end the slot position and the checkpoint are equal and the slot is inactive |
| Unit tests | 19 (idle decision, error classification, backoff) |

### Facts found

- The last condition of chapter 6 of the spec, feedback while reading is paused, was confirmed by running. 30,000 rows exceed the two buffers (1,024 each), so reading from the socket had really stopped.
- With idle markers the position the Receiver reported becomes equal to the server's send position, and from then on Keepalives are not frequent.
- The first version of the verification script cut the connection for the lock instead of the sink connection, because the two connections could not be told apart. The sink connection was given `application_name = pg-row-cdc-sink`, and this was verified again in the script of Step 5.
- A fact this mistake showed: when only the connection for the lock is broken during operation, the Consumer does not notice and the advisory lock is released. In streaming mode the slot allows only one connection, so a second Consumer is stopped at the slot, but polling mode does not have this protection. It was not fixed.

## Step 5: start check, slot invalidation, fault injection, large transaction (2026-12-17)

### Changes

- `src/supervisor.rs`: checks the slot at every start. When the slot is missing, `wal_status = lost`, or `confirmed_flush_lsn` is ahead of the checkpoint, it prints the cause and how to recover, and ends without a retry. Without a checkpoint it starts from the position of the slot.
- The default mode was changed to streaming. `--mode polling` remains.
- `verify.sh`, `make verify` (new): check conditions 2 to 9 in a throw-away container of their own. `state-check.sql` (new) is the state reconstruction SQL of condition 2.

### Verification (`make verify`, run on 2026-12-17)

| Condition | Result |
|---|---|
| 4, 5, 6, orderly shutdown | PASS (the same content as in Step 4. 6 terminates the sink connection correctly) |
| 2, 3 fault injection | after 12 terminations under load (2 at each of the four `--crash-at` points, 4 times `kill -9`), the state rebuilt from 32,770 events equals `orders` |
| 9 Large transaction | a single transaction of 1 million rows stored in 142 seconds. Maximum RSS 9MB (debug build) |
| 8 Start check | when the slot is advanced by hand, the start is refused and not retried |
| 7 Slot invalidation | when `wal_status = lost` is caused by piling up WAL with the sink stopped and `max_slot_wal_keep_size=1MB`, the running Consumer ends with exit code 1 and another run is refused too |
| Unit tests | 20 |

### Facts found

- When the slot is invalidated, the server cuts off the walsender. The Consumer takes this for a transient error and enters the restart procedure, but the start check finds `lost` and ends it. It does not fall into a retry loop.
- Most of the time for 1 million rows is the INSERT sent once for each row (about 7,000 rows per second). The memory did not depend on the size of the transaction.
- `smoke.sh` and `live-test.sh` were not run again after the default mode was changed. Both scripts passed in both modes in Step 3, and only the default of `MODE` changed.

### What is left

- Step 6: measurement against polling, the decision whether to improve the throughput, CI.
- The start check exists in streaming mode only.
- `verify.sh` needs Docker and takes several minutes, so it has to go into CI with a smaller `BIG_ROWS`.

## Step 6: measurement against polling, throughput, CI (2026-12-18)

### Changes

- `bench.sh`, `make bench` (new): measure the latency, idle cost, load throughput and maximum RSS of both modes with a release build. They use a throw-away container of their own (port 55434). Latency and load time are computed from the commit timestamps of the server.
- `src/sink.rs`: collects up to 500 rows and sends them with one INSERT that uses `unnest` arrays. The number `inserted` for each source transaction is computed from the counts per `commit_lsn` that the INSERT returns. Rows are printed at the time of the INSERT.
- `.github/workflows/ci.yml` (new): runs `make check` and `make verify BIG_ROWS=100000 ROUNDS=6`. The only external action used is `actions/checkout`.
- `Makefile`: `bench` added, `verify` takes `BIG_ROWS` and `ROUNDS`. `Cargo.toml`: `rust-version = "1.88"`.
- `notes/measurement.md` (new): the measurement report.

### Verification

| Item | Result |
|---|---|
| Latency p50 | polling 262ms, streaming 5.8ms |
| Loading 20,000 single-row transactions | polling 82.5 seconds, streaming 1.96 seconds (INSERT per row), 0.28 seconds (multi-row INSERT) |
| Loading a transaction of 200,000 rows | polling 43.7 seconds / RSS 343MB, streaming 19.3 seconds → 2.0 seconds / RSS 9MB |
| `make verify` (after the sink change, 1 million rows) | conditions 2 to 9 all PASS. Transaction of 1 million rows 142 seconds → 32 seconds, maximum RSS 11MB (debug build) |
| `make check` | 20 unit tests passed |

### Facts found

- With an INSERT per row, both small and large transactions stopped at about 10,000 rows per second. The limiting factor was the number of round trips.
- Polling puts a large transaction into memory as a whole (343MB for 200,000 rows). The memory of streaming does not depend on the size of the transaction.
- Polling uses CPU of the server also when idle (250ms in 30 seconds), because every peek call makes a decoding session.

### What is left

- The CI workflow has not been run on GitHub. The result of the first run has to be checked after the push.
- Each item was measured once. The limits are written in measurement.md.
- `smoke.sh` and `live-test.sh` were still not run again after the default mode was changed (the v0.1 Consumer is running on the lab database).
- The start check exists in streaming mode only. The case in which only the connection for the lock is broken (Step 4) was not fixed.
