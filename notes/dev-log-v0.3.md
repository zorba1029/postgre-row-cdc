# pg-row-cdc development log — Phase 3 (v0.3 restructuring and simulation)

English | [한국어](dev-log-v0.3-kr.md)

This is the record of Phase 3 by Step. The Steps are defined in chapter 8 of [v0.3-spec.md](v0.3-spec.md), the place of the Phase in chapter 9 of [pg-row-dev-plan-spec.md](pg-row-dev-plan-spec.md). Each entry gives what was implemented, the results of the verification, the facts found, and what is left. The newest Step is at the bottom. The branch is `v0.3-restructure`.

| Step | Content | State | Date |
|---:|---|---|---|
| 1 | The spec of Phase 3 settled | done | 2026-12-19 |
| 2 | Restructuring into a workspace | done | 2026-12-19 |
| 3 | Introduction of the interfaces | done | 2026-12-19 |
| 4 | `cdc-testkit` | done | 2026-12-19 |
| 5 | Simulation runner, `make sim`, CI | done | 2026-12-19 |
| 6 | Crash points as a `Probe`, the `event` log at `debug` | done | 2026-12-19 |
| 7 | Property tests of the decoder | done | 2026-12-19 |

## Step 1: the spec of Phase 3 (2026-12-19)

### What was implemented

- `notes/v0.3-spec.md` (new): the crates and the direction of their dependencies, a draft of the interfaces of source, sink and connector, the rules for deterministic execution under virtual time, the fault model and the invariant checks of the testing crate, 8 completion conditions, 7 Steps.
- The earlier draft about several tables and types was moved to `notes/v0.6-spec-draft.md` (the order changed later and it became `v0.5-spec-draft.md`).
- The development log was split into one file per Phase. The former `dev-log.md` became `dev-log-v0.2.md`.

### Facts found

- With the `test-util` feature and a single-threaded runtime, Tokio can start with the time paused, and when there is nothing to do it moves the clock to the next timer by itself. `select!` checks its branches in random order by default, and `biased;` fixes the order. The runtime option that sets the seed of the order is an unstable feature. (2026-12-19, Tokio documentation)
- The places in the present code that read the time are `Instant::now` (the Receiver's idle interval, the sink's batch time, the Supervisor's running time) and `SystemTime` (logs and the seed of the backoff). There are four `select!`, none of them `biased`.

### What is left

- Nothing. The three decisions of chapter 6 of the spec (the form of the logic, the clock, the name of the executable) were settled as proposed on 2026-12-19.

## Step 2: restructuring into a workspace (2026-12-19)

### What was implemented

- The root `Cargo.toml` was changed into a workspace and the dependency versions were put in one place. The version is 0.3.0.
- Files moved. The logic was not changed.

| Before | After |
|---|---|
| The types of `src/pgoutput.rs`; `lsn`, `CrashAt`, `SLOT` of `src/lib.rs` | `crates/cdc-core` |
| `Decoder` of `src/pgoutput.rs`, the connection settings of `src/streaming.rs` | `crates/source-postgres` |
| `src/event.rs`, `src/sink.rs` | `crates/sink-postgres` |
| `src/receiver.rs`, `src/supervisor.rs` | `crates/cdc-engine` |
| `src/logging.rs` | `crates/cdc-telemetry` |
| `src/consumer.rs`, `src/polling.rs`, `tap` of `src/streaming.rs` | `apps/cdc` |
| `src/producer.rs` | `apps/producer` |
| `sql/schema.sql` | `sql/source.sql`, `sql/sink.sql` |

- The executable `consumer` was renamed to `cdc`. The commands and options are the same. The scripts and the README were changed accordingly.
- `scripts/check-deps.sh` (new) was put into `make check`. It checks that `cdc-core` has no external dependency.
- CI was made to run on pushes to `v0.*` branches.

### Results of the verification

- `make check` passed: 20 unit tests, the check of the dependency rules.
- `sh scripts/verify.sh` (1 million rows, 12 times) passed entirely: 4, 6 (4 restarts), 5, orderly shutdown, 3 (32,758 events), 9 (27 seconds, maximum RSS 11MB), 8, 7.

### What was done differently from the spec

- `tap` was put into `apps/cdc`, not into `source-postgres`, because it uses both the decoder (`source-postgres`) and the JSON conversion (`sink-postgres`). 3.1 of the spec was changed.
- The error of parsing the string of `CrashAt` was changed from `anyhow::Error` to `String`, because `cdc-core` must depend on the standard library only.

### What changed

- The module names in the logs changed from `pg_row_cdc::...` to the crate names (`cdc`, `cdc_engine`, `source_postgres`, `sink_postgres`). `RUST_LOG=pg_row_cdc=debug` no longer works. The table in the README was changed.

## Step 3: introduction of the interfaces (2026-12-19)

### What was implemented

- `crates/cdc-core/src/port.rs` (new): the interfaces `Source`, `Sink`, `Connector`, and `Durable`, `RowEvent`, `SourceEvent`, `SlotState`, `StartState`.
- `crates/cdc-core/src/error.rs` (new): `Error`. It distinguishes transient errors from fatal errors; the text shown and the chain of causes are those of the wrapped error.
- `crates/source-postgres`: `PgSource` implements `Source`. The replication connection, the decoding, the reporting of the position and the wait for the last report at shutdown came here. The classification of errors by SQLSTATE, the queries for the start check (`slot_state`, `wal_end`) and the connection that holds the advisory lock (`connect`) are here too.
- `crates/sink-postgres`: `PgSink` implements `Sink`. Multi-row INSERT, checkpoint, the logs `event` and `stored`, reading the checkpoint (`checkpoint`).
- `crates/cdc-engine`: `receiver_actor.rs` (`ReceiverActor`), `sink_actor.rs` (`SinkActor`), `supervisor.rs`. All are generic over the interfaces. The dependencies are `cdc-core`, `anyhow`, `tokio` and `tracing` only.
- `apps/cdc/src/connector.rs` (new): `PgConnector` combines `PgSource` and `PgSink`. The handling of the stop signals (Ctrl+C, SIGTERM) and the creation of the runtime were moved to `apps/cdc` too.
- `scripts/check-deps.sh`: fails when `cdc-engine` depends on a database driver or on an implementation of a source or a sink.
- Actor was added to the names of the structs and files that are Actors (the user's opinion, 2026-12-19).

### Responsibilities that moved

| Content | Before | After |
|---|---|---|
| Giving events the key `(commit_lsn, index)`, the time of the commit (boundary, 1,000 rows, 50ms, empty mailbox) | Sink | `SinkActor` |
| The number of rows in one INSERT (500), the number stored per source transaction | Sink | `PgSink` |
| Deciding whether it is inside a transaction | asked the decoder | `ReceiverActor` tracks it by Begin and Commit |
| Whether to restart | the Supervisor inspected the driver's error types | the implementation classifies and the Supervisor looks only at the classification |
| The SQL connection for the start check | synchronous client | asynchronous client. The Supervisor became an async function |
| Spreading of the backoff | the current time, each time | a sequence made from a seed. The executable uses the start time as the seed |

### Results of the verification

- `make check` passed: 25 unit tests, the check of the dependency rules (completion condition 2).
- `sh scripts/verify.sh` (1 million rows, 12 times) passed entirely (completion condition 1): 4, 6 (3 restarts), 5, orderly shutdown, 3 (32,763 events), 9 (28 seconds, maximum RSS 11MB), 8, 7.
- Throughput (completion condition 3). Release build, throw-away container, 3 times each. The commit before, `c75f0f6`, was built separately and measured under the same conditions.

| Item | Commit before | Step 3 |
|---|---|---|
| 20,000 single-row transactions (seconds) | 0.29, 0.31, 0.30 | 0.30, 0.31, 0.32 |
| 1 transaction of 200,000 rows (seconds) | 2.19, 2.11, 2.20 | 2.20, 2.19, 2.08 |

  The difference between the two versions is within the variation of repeated measurements. The latency was p50 5.9ms, p95 8.5ms (once).

### Facts found

- The streaming figures in `measurement.md` (0.28 seconds, 2.02 seconds) are from before the logs were changed to `tracing`. The commit before this Step, which is after the change of the logs, gives 0.29–0.31 seconds and 2.11–2.20 seconds. These values are to be taken as the baseline.
- The number of restarts in condition 6 changed from 4 to 3. The check looks only at whether it recovers, so it passes. The cause was not verified. Candidates are the different values of the backoff spreading and the change of the start check's connection to an asynchronous one.

### What was done differently from the spec

- `report` takes a `Durable` (the position and `with_events`), not only the position. `close` was added to `Sink`. 3.2 of the spec was adjusted to the implementation.
- The check for unsupported tables moved from the time of receiving to the time of storing, because the checking function is in `sink-postgres` and the engine cannot call it. The result (stop with a fatal error) is the same, and the beginning of the error changes from `receiver stopped` to `sink stopped`.
- The process exit at the crash points is still inside `PgSource` and `PgSink`. Step 6 moves it to a `Probe`.
- `select!` is not `biased` yet. This is applied in Step 5.

### What is left

- `SLOT` of `cdc-core` and the log text of the engine (`public.orders`) have to be moved to settings. This is done in Phase 4.
- `transient_state` exists separately in `source-postgres` and `sink-postgres`, so that the two crates do not depend on each other.

## Step 4: cdc-testkit (2026-12-19)

### What was implemented

`crates/cdc-testkit` (new). Its dependencies are `cdc-core` and `tokio`; `cdc-engine` is used in tests only.

| File | Content |
|---|---|
| `script.rs` | A script made from a seed: transactions in commit order (0 to 2,500 rows), with stretches of unpublished WAL between them. It mixes three tables (one with identity FULL, two with DEFAULT) |
| `world.rs` | The state that remains between runs: the confirmed position of the slot, the stored content and the checkpoint of the sink, the record of events. The frequency of the faults (`Faults`) |
| `source.rs` | `FakeSource`. Sends whole transactions in commit order, and when opened again sends from the beginning of the first transaction that ends after the confirmed position. Sends KeepAlive in idle stretches and at the end |
| `sink.rs` | `MemorySink`. A transactional kind (everything lost on a failure before the commit, equal keys ignored, position stored) and an appending kind (on a failure an arbitrary leading part remains, no position stored) |
| `connector.rs` | `FakeConnector` |
| `check.rs` | The checker. Returns violations of I1 to I6 and of the progress condition by kind |
| `rng.rs` | SplitMix64. No external random number crate is used |

Injected faults: the source connection breaks, position reports are delayed and lost, `write` fails, `commit` fails before storing, `commit` fails after storing (only the confirmation is lost), connecting fails, and yields and delays (virtual time) at each call.

### Results of the verification

- Completion condition 4. When one error at a time is put into the result of a correct run, the checker returns exactly that kind (9 unit tests): a missing event, a duplicate with different content, a changed order, an added event that does not exist and changed content, a position reported ahead, an unbounded buffer, a position not delivered to the server. A duplicate with the same content is not a violation.
- Tests that connect the real engine to the fake source and sink (`tests/pipeline.rs`, virtual time):
  - A run like `--once` without faults: both kinds, 10 seeds each. No violation, no duplicate.
  - Runs with faults: both kinds, 25 seeds each (50 runs). No violation. They take 13 seconds (debug build).
- A check with an error put into the engine on purpose: when `SinkActor` was changed to announce the position before storing, the run failed at the first seed. At the restart the engine's start check stopped with "the slot is ahead of the checkpoint". It was not caught as an I5 violation by the checker. It was undone after the check.
- `make check` passed.

### Facts found

- **Two runs of the same seed differ.** `a_seed_repeats_exactly` in `tests/pipeline.rs` failed. We take the reason to be that the engine's `select!` picks one of the ready branches at random (this agrees with the Tokio documentation, but the cause was not isolated and verified). The test was marked `ignore`, to be turned on after `biased` is applied in Step 5.
- When the fault frequency per call is high, a large transaction never gets through. With the first values (source breaks 1/400) a transaction of 2,500 rows was not delivered within 1 hour of virtual time, because a transaction has to come whole over one connection. The frequency was lowered to 1/20,000. This is a matter of the settings of the fault model and not a defect of the engine, but it means that in a real environment too a large transaction makes no progress when the connection breaks often.
- The fake source copied the whole transaction at every call, so 50 runs took 114 seconds. Without the copying it is 13 seconds.

### What was done differently from the spec

- Several tables were put into the script. This was not in the spec; it was added to see whether the engine is independent of the tables (the user's question, 2026-12-19). The product code (`PgSink`) still takes `public.orders` only.
- The injection of a fatal error (slot invalidation), the abort of the process, and stop requests at arbitrary moments were not added. The runner of Step 5 deals with them.

### What is left

- The upper limit for I6 in the checker was given as 1,026 in the tests (1,024 of the mailbox and 1 held by each Actor).
- The order of the generalisation was decided (2026-12-19): the load generator and the Kafka contract experiment go into Phase 4, the generalisation is Phase 5 and the Kafka sink Phase 6. The criterion is to settle first the event model, on which several places depend, and only to add to it afterwards. Chapter 9 of `pg-row-dev-plan-spec.md` was changed.

## Step 5: simulation runner (2026-12-19)

### What was implemented

- **The determinism rules were applied to the engine.** All 6 `select!` of `cdc-engine` were made `biased`, and their order was set to stop, durable position, input. `crates/cdc-engine/clippy.toml` forbids the clock and the threads of the standard library (`Instant::now`, `SystemTime::now`, `thread::sleep`, `thread::spawn`). It was verified that `make check` fails when a forbidden call is put in.
- **Events at the level of the process were added to `cdc-testkit`.** `Plan` (what is to happen in one run) and `World::arm`: at a moment given as a number of calls, the process is aborted, a stop is requested, or the slot is invalidated. An abort is expressed as that call not returning; the runner drops the runtime and so removes the Actors where they are. `commit` can also be aborted between storing and answering.
- **Two faults were added** (see 3 of "Facts found" below): a slow sink (`sink_stalls`) and a keepalive in the middle of a transaction (`keepalive_in_transaction`).
- **The runner `crates/cdc-testkit/tests/simulation.rs`.** One seed decides the script (1 to 60 transactions, one in 15 has 1,500 rows), the kind of sink, the fault frequencies, 0 to 5 interrupted runs (abort or stop request), and whether the slot is invalidated (1/15). At the end there is one run without faults, and the checker (I1 to I6, progress) is applied. For seeds with an invalidated slot it is checked whether the engine refuses to run and whether what was stored until then is correct.
- **How to run it.** `make check` runs 200 seeds. `make sim SEEDS=5000 START=1` runs the given range with a release build. `SIM_SEED=<seed> cargo test -p cdc-testkit --test simulation seeds -- --nocapture` runs one seed and prints the end of the record of events when it fails.
- **CI.** The job `sim` was added. It runs 20,000 seeds that change with the run number. On a failure the seed is printed.

### Defects of the engine the simulation found (2, fixed)

1. **A restart after a stop request.** When a transient error (for example a failure of the last store) occurred while shutting down after a stop request, the Supervisor forgot the stop request and tried to restart. In the test it waited again for a stop signal that had already completed and panicked; in the real program it would have connected again after Ctrl+C instead of ending. A `Stop` that remembers the request was introduced, and a transient error after the request now logs a warning and ends normally. What could not be stored is received again at the next start.
2. **Stuck with the checkpoint ahead of the slot.** When the process was aborted after something was stored in the sink and before its position was delivered to the server, and there was no new change afterwards, the slot never advanced (8 of 20,000 seeds). The engine reported a position only after a `commit`, and when there is nothing new to store after a restart there is no `commit` either. v0.2 had relied on the replication client sending the start position with its first status report. `ReceiverActor` now reports the start position explicitly when it starts, and this was written into the contract of `Source::report`.

### Results of the verification

- Completion condition 5 (determinism): 30 seeds were run twice each, and the records of events and the stored results are equal (`a_seed_repeats_exactly`). It also checks that 10 or more of them contain an abort or a broken connection. This is the test that failed in Step 4; it passed after `biased` was applied.
- Completion condition 6: 0 violations in `make sim SEEDS=100000`. It takes 37 seconds with a release build.
- Distribution of the scenarios (`scenarios_cover_both_sinks_and_every_disruption`): 200 seeds contain both kinds of sink, 100 or more aborts, 50 or more stop requests, and 4 or more slot invalidations. The seeds in which the mailbox fills up are 5 or more in 300 (`slow_sinks_fill_the_mailbox`).
- Three errors put into the engine on purpose (3,000 seeds each, undone after the check):

| Error put in | Seeds that detected it | What detected it |
|---|---:|---|
| `SinkActor` announces the position before storing | 2,984 | I5 of the checker (position reported ahead) |
| An idle marker is made in the middle of a transaction | 1,061 | `SinkActor`'s own check ("idle marker inside a transaction") |
| Rows are dropped when the mailbox is full | 523 | I2 of the checker (content changed: a later row gets the number of an earlier one) |

- `make check` passed. `make verify` (real PostgreSQL 17, 1 million rows, 12 kills) passed in every item: 4, 6 (3 restarts), 5, orderly shutdown, 3 (32,731 events), 9 (29 seconds, 11 MB), 8, 7.

### Facts found

1. The cause of the non-determinism assumed in Step 4 was right. With only `biased` applied and nothing else changed, the determinism test passed.
2. As soon as process aborts and stop requests were added, the simulation found defects it had not found with the faults of Step 4 alone. Both defects appear only at a certain moment between two events, and the fault injection on the real system (the 12 kills of `verify.sh`) had not shown them so far.
3. **When the fake environment is gentler than the real one, passing loses its meaning.** At first two of the three errors (idle marker, dropped rows) were not detected, because the fake source did not send keepalives in the middle of a transaction, and the in-memory sink did not become slow, so the mailbox did not fill up. They were detected after the two faults were added. A procedure that checks the simulation itself with errors put in on purpose is needed.
4. There was also one error in the runner. In 5 seeds in which the slot was invalidated after every confirmation, the stop condition of the test held before the engine's start check, and it was wrongly judged as "went on running although invalidated". It was changed not to use the stop condition in that run.

### What was done differently from the spec

- 3.6 of the spec drew the runner as a separate program, but it was made an integration test (`tests/simulation.rs`), so that it goes into `cargo test` and `make check` as it is and the engine is only a development dependency.
- The behaviour of the engine was changed in two places (the fixes of the defects above). This is an exception to the principle "Phase 3 changes the structure only".

### What is left

- There are only three errors put in on purpose, and they were put in by hand. There is no automated mutation testing.
- The fake source imitates only those behaviours of PostgreSQL that are written in 3.5 of the spec. The inside of the replication client (the feedback timer) and the real drivers are outside the simulation (chapter 7 of the spec).
- Whether the CI job `sim` really runs on GitHub has to be checked after the push.
- The share of seeds in which the mailbox fills up is low (5 or more in 300 are required), because a large transaction and a slow sink have to coincide.

## Step 6: crash points as an interface, and the log level (2026-12-19)

### What was implemented

- **`Point` and `Probe` were put into `cdc-core`.** `CrashAt` was renamed to `Point` (it is the name of a point; aborting is one of the things that can be done there). `Probe` is a trait with the single method `reached(point)`, and the default implementation `NoProbe` does nothing.
- **The exit calls were removed from the libraries.** `PgSink` and `PgSource` take an `Arc<dyn Probe>` and only tell it when they reach a point. `CrashProbe`, which ends the process with exit code 86, is in `apps/cdc` and is installed only with `--crash-at`. The condition "fires only for a transaction that had events" stays on the calling side as it was.
- The point `after-feedback` is announced by the feedback observer of the replication client. Before, the observer was attached only with `--crash-at after-feedback`; now it is always attached (it reads one atomic variable at each status report).
- **A check was added.** `scripts/check-deps.sh` fails when there is a `process::exit` or `process::abort` under `crates/`.
- **The `event` line per row was lowered to `debug`** (`sink-postgres`, polling mode). The `stored` line (one per source transaction) stays at `info`. The `event` line of `tap` is the output of that command, so it was left at `info`.
- `live-test.sh` runs the Consumer with `RUST_LOG=info,sink_postgres=debug,cdc::polling=debug`. `RUST_LOG=warn` was removed from condition 9 of `verify.sh`, because at the default level the log of a transaction of 1 million rows is one line.
- The log table and the examples of the README, and CLAUDE.md, were changed.

### Results of the verification

- Completion condition 7: `cdc-engine`, `sink-postgres` and `source-postgres` have no call that ends the process (`check-deps.sh`). Condition 3 of `make verify` (12 kills at the four points, 32,762 events, equal state) passed.
- `make check` passed (including 200 seeds of the simulation).
- `make verify` passed in every item: 4, 6 (3 restarts), 5, orderly shutdown, 3, 9 (default log level, 28 seconds, 11 MB), 8, 7. The whole log of this run has 0 `event` lines.
- `live-test.sh` was run in a throw-away container (port 55435) in both modes, streaming and polling, and passed. A copy of the script without only the line `unset DATABASE_URL` was used. The lab database (55432) was not used.

### What was done differently from the spec

- 3.2 of the spec said "the simulation installs a `Probe` implementation that aborts the run", but this was not done. Step 5 made the aborts of the simulation be given as a number of calls, and this way covers the gaps between all calls, including the four points. `Probe` is used only for fault injection on the real system.

### What is left

- `smoke.sh` is tied to the lab database (`docker compose exec`) and was not run. The script did not change, and what it uses, `--crash-at after-sink` and exit code 86, was verified in condition 3 of `verify`.
- The effect of the changed log level on the throughput was not measured (`make bench` was not run again). The values in `measurement.md` are from before this change.
- The exit call of the polling mode is still in `apps/cdc`. It goes away in Phase 4 together with the polling mode.

## Step 7: property tests of the decoder (2026-12-19)

### Choice of the library

`proptest` 1.x was added as a development dependency (default features off, only `std` on).

| Candidate | Judgement |
|---|---|
| `proptest` | Chosen. It goes into `cargo test` on the stable toolchain, so `make check` and CI run it as they are. It shrinks a failing input to a minimal case, and keeps the case in a file to check it first at the next run |
| `quickcheck` | Weak at combining and shrinking structured input (sequences of messages whose meaning depends on the state) |
| `cargo-fuzz` (libFuzzer) | It looks for inputs by following the execution paths and so is strong at deep defects. It needs the nightly toolchain and a separate run, so it cannot go into the basic checks. Not added this time |

### What was implemented

Four properties were put into `crates/source-postgres/src/pgoutput_properties.rs`. The number of cases is 2,000 per property and is changed with `PROPTEST_CASES`.

| Property | Content |
|---|---|
| `random_bytes_never_panic` | Gives a decoder in an arbitrary state arbitrary bytes. It does not abort |
| `follows_the_protocol` | Gives well-formed messages in arbitrary order. The decoder's answer equals, message by message, that of a model in which the protocol is written down separately. Messages at a place that is not allowed (nested BEGIN, a row outside a transaction, an unknown table, a tuple with another number of columns) must be errors, and a row must carry the last known definition of its table |
| `wrong_length_is_an_error` | A message cut at an arbitrary place, or with bytes appended, is refused |
| `a_refused_message_changes_nothing` | Changes a few bytes of a message. The decoder does not abort, and when it refuses, its state is as it was |

For this, `Debug`, `Clone` and `PartialEq` were added to `Decoder`.

### Defect the property tests found (1, fixed)

**A refused message changed the state.** The decoder changed its state while parsing the message, and checked only at the end whether bytes were left. So a `Begin` with bytes appended returned an error and yet put the decoder inside a transaction, a `Relation` changed the cache, and a `Commit` closed the transaction. The minimal case is `Begin(0)` followed by one byte `0`. The order was changed so that a message is read to its end and checked before it is applied (`Parsed`).

On the present execution path an error of the decoder ends the run, so this state is not used. No damage showed, but it was a defect that would have led to wrong results as soon as there were a path that goes on using the decoder after an error. The failing case is stored in `crates/source-postgres/proptest-regressions/pgoutput_properties.txt` and goes into the repository.

### Results of the verification

- Completion condition 8: after the fix there is no failure in 200,000 cases per property (`PROPTEST_CASES=200000`, release build, 18 seconds).
- Seven errors put into the decoder on purpose (one at a time, then undone). All were detected.

| Error put in | Property that detected it |
|---|---|
| The number of columns of a tuple is not checked | `wrong_length_is_an_error` |
| An unchanged TOAST value is read as NULL | `follows_the_protocol` |
| The old tuple of an UPDATE is dropped | `follows_the_protocol` |
| A nested BEGIN is accepted | `follows_the_protocol` |
| The length of a text is trusted without a check (access out of range) | `wrong_length_is_an_error` |
| The definition is not changed when a Relation is received again | `follows_the_protocol` |
| Left-over bytes are accepted | `wrong_length_is_an_error` |

- `make check` passed. `make verify` passed in every item: 4, 6 (3 restarts), 5, orderly shutdown, 3 (32,766 events), 9 (28 seconds, 11 MB), 8, 7.
- `make bench` (release, once): streaming latency p50 5.3 ms, p95 7.8 ms. 20,000 single-row transactions 0.29 seconds, a transaction of 200,000 rows 1.94 seconds. This is the same range as the values in `measurement.md` (0.28 seconds, 2.02 seconds). As it is a single run, `measurement.md` was not changed.

### What is left

- Fuzzing that follows the execution paths (`cargo-fuzz`) was not done.
- The model covers only the six kinds of messages of pgoutput protocol 1. Type, Truncate, Origin and the streaming messages are refused by the decoder as "unsupported tag" and are dealt with in Phase 5. The model is to be widened then too.
- Begin and Commit, which the replication client (`pgwire-replication`) interprets before it hands them over, and the parsing code of that crate are not covered by these tests.

## Review of the completion conditions of Phase 3 (2026-12-19)

| No. | Condition | Result | Basis |
|---:|---|---|---|
| 1 | The behaviour is the same as v0.2 | met | `make check` and `make verify` passed after every Step. What was changed on purpose: the 2 defect fixes of Step 5, the log level of Step 6, the decoder fix of Step 7 |
| 2 | Direction of the dependencies | met | `scripts/check-deps.sh` |
| 3 | The throughput did not fall | met | `make bench` of Step 3 and Step 7. Step 7 is a single run |
| 4 | The checker detects errors | met | 9 unit tests of `cdc-testkit` |
| 5 | The execution is deterministic | met | `a_seed_repeats_exactly` |
| 6 | The invariants hold in the simulation | met | 0 violations in 100,000 seeds. `make check` 200, CI 20,000 |
| 7 | Crash points as an interface | met | The check for exit calls in `check-deps.sh`, condition 3 of `verify` |
| 8 | The decoder does not stop on malformed input | met | Four properties, 200,000 cases |

What is not verified: whether the CI job `sim` and the new dependency (`proptest`) run in GitHub's environment will be known after the push. `smoke.sh` was not run during Phase 3 (it is tied to the lab database).
