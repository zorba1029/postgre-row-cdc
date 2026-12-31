# pg-row-cdc development log — Phase 4 (v0.4: source and sink separated, verifier, load generator)

English | [한국어](dev-log-v0.4-kr.md)

This is the record of Phase 4, step by step. The definition of the steps is in section 9 of [v0.4-spec.md](v0.4-spec.md), the place of the phase in section 9 of [pg-row-dev-plan-spec.md](pg-row-dev-plan-spec.md). Each entry records what was implemented, the results of the verification, facts that were established, and what remains. The newest step is at the bottom. The branch is `v0.4-separation`.

| Step | Content | State | Date |
|---:|---|---|---|
| 1 | The spec of Phase 4 settled | done | 2026-12-19 |
| 2 | `verifier`: comparison of the final state | done | 2026-12-19 |
| 3 | Connections separated, sink instance, polling mode removed | done | 2026-12-19 |
| 4 | The sink contract applied: start state, generation number, advisory lock removed, idle advance measured | done | 2026-12-19 |
| 5 | Experiment of the Kafka contract | planned | |
| 6 | Accounts separated and privileges reduced | planned | |
| 7 | Time limits of calls, liveness check | planned | |
| 8 | Load generator | planned | |
| 9 | `verifier`: comparison event by event, comparison with the journal | planned | |
| 10 | Fault injection rebuilt, network faults | planned | |
| 11 | Measurements run again | planned | |


## Step 1: the spec of Phase 4 (done 2026-12-19)

### Facts established before the spec was written

What section 10 of the plan spec had left undecided was tried in a temporary container (PostgreSQL 17, `postgres:17-alpine`).

- `test_decoding` is contained in this image. A slot can be created and read with an SQL function (`pg_logical_slot_peek_changes`).
- What an account with only `LOGIN REPLICATION` can do: call the SQL function above, `START_REPLICATION` (pgoutput), query `pg_replication_slots` and `pg_current_wal_lsn()`, `IDENTIFY_SYSTEM`, `pg_control_system()`. What it cannot do: query tables (`permission denied for table orders`).
- The position in the COMMIT line of `test_decoding` differs from the engine's `commit_lsn`. For the same transaction (xid 743) it was `0/198D370` in `test_decoding` and `0/198D340` in the engine. The former appears to be the end of the commit record, the latter its start. The transaction number is the same on both sides. The key of the comparison was therefore set to `(xid, index)`.
- A transaction that was rolled back is not in the output of `test_decoding` either.
- `test_decoding` escapes a single quote by writing it twice (`'a''b'`) and writes NULL as `null`. With `REPLICA IDENTITY FULL` a DELETE carries the whole old row.

### Independent review of the draft (2026-12-19)

The first version of the draft was reviewed separately from two points of view: one was the behaviour of PostgreSQL and missing fault cases, the other the agreement with the plan and the code and whether the completion conditions can be checked. The review consisted of reading documents and code; nothing was run. How each remark was handled is in section 10 of the spec.

What was wrong in the first version of the draft:

- The limit that measured the silence of the source by time. The engine reports its status every second, so a healthy source that is idle sends nothing. False restarts would have occurred.
- The judgement that the exclusiveness of the slot alone can limit the runs to one. It does not guarantee that there is one writer to the sink.
- The statement that removing the polling mode removes the reference path. No script uses polling as a reference. The real problem is that the SQL of the verdict (`sql/state-check.sql`) is a join within one database.
- The conflict between the new start check and the `Append` mode of the simulation was not seen. `committed()` in `world.rs` writes the checkpoint only for `Transactional`. Without a correction half of the seeds would end with a fatal error.
- The intention to test TOAST with repeated characters. They are compressed and are not stored externally.

What was not verified (to be verified in the step concerned):

- Whether the replication client (`pgwire_replication`) supports a status report that requests a reply. Step 7.
- How long the server takes to clean up the connection of a killed process. The 30 seconds of retrying while the slot is in use are an assumption. Step 4.
- What the server does when streaming is requested from a future position after the source was set back to the past. The statement rests on the reviewer's knowledge and was not run. Step 4.

### Decisions (2026-12-19)

All 10 items of section 7 of the spec were decided as proposed. Six things differ from the plan.

- The polling mode is removed in Step 3, which separates the connections. The comparison with polling in `bench.sh` disappears, and the existing figures stay in `measurement.md`.
- Order of the steps: the comparison of the final state by `verifier` is Step 2, the experiment of the Kafka contract is Step 5.
- The time limits of calls and the liveness check are put into this phase (Step 7).
- The identifier of the source, the timeline and the end of the WAL are put into the start check.
- The means that limit the runs to one are the slot and the generation number of the sink. The advisory lock is removed.
- A column `origin` is added to `orders` for the markers of the load.

What was put into the plan spec: the list of steps of Phase 4, Step 5 of Phase 8 (an investigation of resuming after a failover of the source and of high availability of the engine), the privileges of `cdc` in 6.1, the time of the lack of disk space in section 8, the undecided items in section 10.

### What remains

- `CLAUDE.md` names Phase 3 as the current phase. It is corrected on the branch `v0.4-separation` after Step 2, where the code changes.
- The docx (`pg-row-cdc-plan.docx`) does not contain the plan change of 2026-12-19 and Phases 3 and 4.

## Step 2: verifier, comparison of the final state (done 2026-12-19)

### Implementation

- `apps/verifier` was added. `verifier state` rebuilds the table from the stored events and compares it with the source table. The exit code is 0 for a match, 1 for a mismatch, 2 when no comparison is possible. On stdout it gives one line of result (`state source_rows=… events=… rebuilt_rows=… missing=… extra=… different=…`) and up to five examples of each kind.
- It takes three separate connections: `VERIFIER_SOURCE_URL` (the source table), `VERIFIER_SINK_URL` (the events), `VERIFIER_WORK_URL` (the work database). For now all three get `DATABASE_URL` and point to the same database. They part in Step 3.
- Method: the rows of the source and the events are moved into the work database with COPY (they are not accumulated in the program's memory), the text values of the events are turned back into the source's column types with `jsonb_populate_record` in the work database to make the rebuilt table, and then the two are compared by primary key. The list of columns, their types and the primary key are read from the catalog of the source, so nothing has to be changed when a column is added to `orders`.
- The rebuilding is a set operation. One event touches the key of the before row (absent afterwards) and then the key of the after row (present afterwards), and for each key the last touch determines whether the row exists and what it contains. This also holds for an UPDATE that changes the primary key. The former `state-check.sql` used "the last event of each id" and is wrong in that case.
- The tables of the work database are in the schema `verifier_work` and are made anew at each run. Mismatches stay in `verifier_work.differences`.
- `verifier` does not depend on `cdc-core`, `cdc-engine`, `source-postgres`, `sink-postgres` or `pgwire-replication`. `scripts/check-deps.sh` checks this.
- The verdict of `scripts/verify.sh` and `scripts/bench.sh` was changed to `verifier state`, and `sql/state-check.sql` was removed.
- `scripts/verifier-check.sh` and `make verifier-check` were added. They damage events on purpose in a temporary container (port 55438) and see whether the damage is detected. They were put into the job `verify` of CI.
- The workspace version was raised to 0.4.0.

### What differs from the spec

- 3.7 of the spec said "compute a hash for each row on both sides and compare by primary key". The implementation copies the whole rows of the source into the work database and compares within one database. When there is a mismatch it can show the values of both sides as they are, and differences between the settings of the two servers do not interfere with the text representation. The cost of reading the whole source table once is the same as with hashes; the amount moved over the network is larger.

### Verification

| Check | Result |
|---|---|
| `make check` | passed, including the dependency rule of `verifier` |
| `make verifier-check` | passed. No damage → 0. A value of the last event changed → `different=1`. The last DELETE removed → `extra=1`. An INSERT removed → `missing=1`. The last UPDATE removed → `different=1`. No connection → code 2 |
| `make verify` (defaults: 1 million rows, 12 rounds) | ALL PASS. Condition 3: 12 kills, 32,760 events. Condition 9: 29 seconds, 12 MB |

The test data contain NULL, values with quotes and commas, and random values of a size that is stored externally.

### What was not run

- `make bench`. Only the one line of the verdict changed. It is run again in Step 11.
- CI. It is verified on GitHub after the push.

### What remains

- The logic of the rebuilding handles an UPDATE that changes the primary key, but the test data have none. `orders.id` is `GENERATED ALWAYS`, so it cannot be made with the present schema. The load generator of Step 8 covers it.
- `verifier` does not check whether writing has stopped and whether the engine has caught up. The calling script guarantees that. It is put in when Step 9 deals with the end of the compared range.

## Step 3: connections separated, sink instance, polling mode removed (done 2026-12-19)

### Implementation

- The connection settings were separated. `DATABASE_URL` was removed.

| Variable | Used by | Default (the lab) |
|---|---|---|
| `CDC_SOURCE_URL` | `cdc`, `cdc tap` | `127.0.0.1:55432/row_lab` |
| `CDC_SINK_URL` | `cdc`, `cdc inspect`, `cdc setup` | `127.0.0.1:55436/row_sink` |
| `CDC_SOURCE_ADMIN_URL` | `cdc setup`, `producer` | `127.0.0.1:55432/row_lab` |
| `VERIFIER_SOURCE_URL`, `VERIFIER_SINK_URL` | `verifier` | the source and the sink above |
| `VERIFIER_WORK_URL` | `verifier` | `127.0.0.1:55436/row_verify` |

- `cdc setup` creates the table, the publication and the slot in the source and `row_events` and `row_checkpoint` in the sink. The source has no tables of the engine.
- When the URLs of the source and the sink point to the same database of the same server, `cdc` and `cdc setup` refuse. Host, port and database name are compared; the user is not looked at. Aliases of a host (`localhost` and `127.0.0.1`) are not recognised as the same. Step 4 strengthens this with the identifier of the server.
- `PgConnector` keeps one SQL connection for the start check to the source and one to the sink. `connect` was added to `sink-postgres`.
- `cdc tap` uses the source only. It starts from the position of the slot and does not read the checkpoint of the sink. `cdc inspect` uses the sink only.
- The polling mode was removed: `apps/cdc/src/polling.rs`, `--mode`, `--crash-after-sink` of v0.1, `MODE` of the Makefile.
- Compose: the services `source` (55432) and `sink` (55436). `SOURCE_PORT` and `SINK_PORT` change the ports, and `smoke.sh` and `live-test.sh` read the same variables. The work database `row_verify` of `verifier` is created in the sink server (`sql/sink-instance.sql`).
- `scripts/pair.sh`: the common part that starts a temporary pair of source and sink. Used by `verify.sh` (55433, 55443), `bench.sh` (55434, 55444) and `verifier-check.sh` (55438, 55448).
- `verify.sh`: the lock that blocks the sink and the termination of the sink connection are done in the sink server. "Restart only the sink server" was added to condition 6 (4 restarts). It checks that the source has no `row_events` and `row_checkpoint`.
- `bench.sh`: the comparison with polling was removed. For the latency the commit times of the sink are brought to the source and compared with the commit times of the source. The growth of the source's WAL in the idle period is reported too.

### What differs from the spec

- 3.1 of the spec said that `cdc tap` uses a temporary slot. The implementation reads the main slot, as it does now. A temporary slot shows only changes after its creation, so `--once` (show everything that is already there and end) would lose its meaning. Because it reads the main slot, `tap` cannot be used while `cdc` is running. This is the same as before.

### Verification

| Check | Result |
|---|---|
| `make check` | passed |
| `make verifier-check` | passed |
| `make verify` (defaults) | ALL PASS. Condition 6: 4 restarts (walsender, sink connection, source restarted, sink restarted). Condition 3: 32,775 events. Condition 9: 30 seconds, 12 MB. No tables of the engine in the source |
| `smoke.sh`, `live-test.sh` | passed. Run in a separate Compose project (ports 55452, 55456) |
| `bench.sh`, shortened run (`LAT_N=40 IDLE_SECS=15 SMALL_TX=2000 BIG_ROWS=20000`) | ran to the end. Latency p50 5.7 ms / p95 9.4 ms. Growth of the source's WAL in 15 idle seconds: 56 bytes. The figures are recorded in Step 11 |
| URLs that point to the same database | refused |

### Facts established

- After the separation the source's WAL grew by 56 bytes in 15 idle seconds. With one database, the idle advance made the WAL of a sink transaction about every 10 seconds (plan spec 3.1). The comparison with no engine running is made in Step 4.

### Mistakes

- `tap --once` was run once without the connection variables and connected to the source of the lab (55432). `tap` only reads and does not report a position (`reported_flush=0/0`), so the slot and the data did not change. The run was against the rule that the lab is not touched.

### What remains

- The name of the lab's Compose service changed from `db` to `source`. If the old container (`postgres-row-cdc-db-1`) uses 55432, `make up` fails with a port conflict. `docker compose down --remove-orphans` has to be run once. The data of the old container are lost.
- The README and `CLAUDE.md` still describe the former arrangement (one database, polling mode, `DATABASE_URL`). They are corrected together at the end of the phase.
- The advisory lock is unchanged. It is removed in Step 4.

## Step 4: the sink contract applied (done 2026-12-19)

### Implementation

- `cdc-core`: the sink contract S1–S6 was written as documentation comments of the trait `Sink`. The start state was widened: `StartState` has the identifier of the source (`SourceId`) and the timeline, `SinkState` (not initialised, or initialised {source, timeline, checkpoint}), and `SlotState` the server process that reads the slot. `SourceId` is a value that the engine only compares for equality.
- `start_check` of `cdc-engine` returns the start position. The position is always the checkpoint recorded by the sink. It refuses in seven cases: no slot, an invalidated slot, a sink that is not initialised, another source, another timeline, a slot ahead of the checkpoint, a checkpoint beyond the end of the source's WAL.
- When the slot is in use it looks again every second, waits for up to 30 seconds and then ends with a fatal error.
- Generation number (S6): `row_checkpoint.generation`. `PgSink` raises the number when it opens, and updates the checkpoint in a commit only if the number is its own. When no row was updated it rolls back the sink transaction and ends with a fatal error (`superseded`).
- Initialisation of the sink: `cdc setup` writes the identifier of the source (system_identifier of `pg_control_system()` and the database name), the timeline (`pg_control_checkpoint()`) and the current position of the slot into `row_checkpoint`. If it is already there it is left as it is. When the slot existed before and only the sink is newly initialised, a warning is logged.
- The advisory lock was removed (`source-postgres`, `apps/cdc`). The engine's SQL against the source consists of queries only.
- The check for the same database was strengthened: the start check reads the identifier of the sink server and refuses when it equals that of the source. Aliases of the host in the URL cannot get around it.
- Test crate: the `Append` mode records the position. It is recorded in a separate step after the events are stored; between the two the process can die or the recording can fail. Both modes respect the generation number. Added were six things that come from outside (`Disaster`: slot invalidated, sink replaced, another source, timeline changed, source set back, slot taken by another engine), the case that another engine opens the sink during the run (`rival_at`), and the fault that the connection of the previous process is still there and the slot appears to be in use for a while (`slot_busy`).

### Defect of the engine found by the simulation

- When the slot was held by another engine and connecting failed intermittently, the engine did not end. The start time of the 30-second wait was taken anew in each life, so every time a query failed with a transient error and the engine restarted, the wait began again. It showed as "no progress" in 4 of 200 seeds. It was fixed by keeping the start time of the wait across restarts. This is the same kind of problem as "two processes take the slot in turn and retry without end", which the review had pointed out.
- At first "the slot is in use for a while" was modelled by the number of queries. With the restart backoff (up to 30 seconds) in between, the time exceeded 30 seconds although the number was small, and normal runs were refused. This was an error of the model, not of the engine, and it was changed to virtual time.

### What differs from the spec

- S5 in 3.2 of the spec said that the start state includes the generation number. The engine does not use the generation number, so it was not put into `SinkState`. The number exists only inside the sink implementation.
- 3.3 of the spec said that the timeline is read from `IDENTIFY_SYSTEM`. The implementation reads it from `pg_control_checkpoint()`, because the connection for the start check is an ordinary SQL connection and not a replication connection. This value is the timeline at the time of the last checkpoint.

### Verification

| Check | Result |
|---|---|
| `make check` | passed. The unit tests of the start check cover the seven refusals |
| `make sim SEEDS=50000` | 0 violations |
| Mutation test (2,000 seeds) | comparison of the source identifier removed → 81 failures. Comparison of the timeline removed → 71. Comparison of the end of the WAL removed → 55. No waiting for a slot in use → 69 |
| `verify.sh` (`ROUNDS=6 BIG_ROWS=100000`) | ALL PASS, including the new conditions `match`, `one`, `i7` |
| `make verifier-check` | passed |

What the new conditions contain:

- `match`: an empty sink, a sink of another source, another timeline, a source that was set back, and the source itself given as the sink are each refused, without a retry. The first four are states made by changing `row_checkpoint` of the sink. The source was not really set back or promoted.
- `one`: the second `cdc` ends after 30 seconds with "in use by another connection". A restart directly after `kill -9` succeeds. When the generation number is raised during the run, the next commit ends with `superseded` and there is no retry.
- `i7`: on a source fixed at `autovacuum=off`, `checkpoint_timeout=30s`, after the server had settled, the growth of the WAL in 45 seconds was 0 bytes without the engine and 0 bytes with it. The slot advanced in that period.

### Facts established

- The mutation "start from the position of the slot instead of the checkpoint" is not detected by the simulation. The position of the slot is at or below the checkpoint, so events already stored are only received again, and the invariant (at-least-once) is not violated. It is not a gap in the detection.
- Advancing the slot does not make WAL in the source (`i7`).

### What was not run

- `make verify` with its defaults (1 million rows, 12 rounds) was not run in this step. Only the shortened run was made.
- A test in which the source is really set back or promoted. Step 10 deals with it.
- How long the server takes to clean up the connection of a killed process was not measured. Only that a start directly after `kill -9` in `one` succeeded was verified. The 30 seconds are still an assumption.

### What remains

- When the WAL newly written after the source was set back goes beyond the checkpoint, the check of the end of the WAL cannot tell. It is a limit to be put into section 6 of the spec.
- There is no command that initialises an initialised sink again. `row_events` and `row_checkpoint` have to be emptied and `cdc setup` run again.

---

## Step 5: experiment of the Kafka contract (done 2026-12-19)

The results and the constraints handed to Phase 6 are in `kafka-contract-report.md`. Here it is recorded what was made, what was fixed, and the verification.

### Implementation

- `experiments/kafka-contract/`: a separate workspace outside the root workspace. It refers to `cdc-core` and `cdc-engine` by path and uses rdkafka 0.40. It does not affect `make check` and `Cargo.lock` of the root.
- A deterministic generator source, `KafkaSink`, `KafkaConnector`, a checker that reads the topic from the beginning, the scenario script `run.sh`. It is run with `make kafka-contract` and takes about 25 minutes. The broker is a throw-away container on port 55492.

### Contract and code changed by the experiment

| Where | Change |
|---|---|
| `port.rs` of `cdc-core` | the wording of S6. Two rules of `Connector::open`: a sink opened before is opened again only while it is still the newest. A sink that cannot discard duplicates by key compares the position again after it has become the only writer |
| `sink-postgres` | `PgSink::connect` takes the generation number received before. The `UPDATE` that raises the generation number has the comparison with that number as its condition. If it differs: the fatal error `superseded` |
| `apps/cdc` | `PgConnector` remembers the generation number of the sink it opened and compares it in `inspect` and `open` |
| `cdc-testkit` | the violation `TookSinkBack`. The fault `superseded_unclear` (the commit of a superseded sink fails with a transient error). The comparison in `FakeConnector` and `MemorySink::open` |
| `scripts/verify.sh` | added to the condition `one`: a pipeline that was superseded while there was nothing to commit does not take the sink back when it restarts for another reason, but ends |
| `v0.4-spec.md` | S6 and the rules of `open` in 3.2, section 11 (corrections after it was settled) |

The implementation of Step 4 had this gap. A superseded pipeline learned of it only when it committed. If it was superseded while idle and then restarted because its connection was cut, it opened the sink again and raised the generation number, and as a result the new pipeline was superseded.

### Verification

| Check | Result |
|---|---|
| `make check` | passed |
| `make sim SEEDS=50000` | 0 violations |
| Mutation test (5,000 seeds) | the comparisons of `inspect` and `open` both removed → 344 failures. Only the comparison of `open` removed → 4. Only the comparison of `inspect` removed → 0 |
| `make kafka-contract` | all scenarios passed with 1 and 3 partitions |
| `verify.sh` (`ROUNDS=6 BIG_ROWS=100000`) | ALL PASS, including the new check of `one` |

### Facts established

- The mutation that removes only the comparison of `inspect` is not detected. The comparison of `open` makes the verdict; that of `inspect` serves to end before the source is opened. It is not a gap in the detection.
- The error the broker gives to a superseded producer differed from run to run (`_FENCED`, `InvalidProducerEpoch`, `Unknown broker error`). The last one was an `IllegalStateException` in the state `PREPARE_EPOCH_FENCE` in the broker's log.
- `commit_transaction` of rdkafka 0.40 takes about 105 ms when there are messages that have not been delivered.

### Mistakes

- A new topic was read directly after its creation, and `setup` failed with `NotLeaderForPartition` (once, with 3 partitions). `setup` now tries again, for transient errors only.
- In one complete run the third case of the cost measurement failed. The error output was discarded in that part, so the cause could not be established. Directly afterwards the container runtime stopped answering, and in the complete run after the runtime was restarted it passed. If it occurs again, that part of `run.sh` will be changed to keep the error output.
- The throughput was computed including the time for connecting and initialising. It was corrected to the time from the first event to the last commit.

### What remains

- The simulation lacks the case that a call that was given up completes later. It is put in in Step 7.
- The constraints in section 6 of the report (transaction timeout, batch limit, how to read the position) are input for Phase 6.

---

## Step 6: accounts separated and privileges reduced, `setup` split (done 2026-12-19)

### Implementation

- `cdc setup source`: creates the table, the publication, the slot and two accounts over the administrator connection (`CDC_SOURCE_ADMIN_URL`).
  - `cdc_replicator`: `LOGIN REPLICATION`. It has no privileges on tables. Used by the pipeline and `cdc tap`.
  - `cdc_verifier`: `LOGIN REPLICATION` and `SELECT` on `public.orders`.
  - The passwords are read from `CDC_REPLICATOR_PASSWORD` and `CDC_VERIFIER_PASSWORD`; without them the values of the lab are used. Accounts that already exist are not changed.
- `cdc setup sink`: reads the identifier, the timeline and the slot position of the source with the replication account and initialises the sink. It does not use the administrator connection.
- `cdc setup` does the two one after the other.
- The default connections and the scripts (`pair.sh`, `smoke.sh`, `live-test.sh`) were changed. `cdc` connects to the source as `cdc_replicator`, `verifier` as `cdc_verifier`. The administrator connection is used only by `setup source`, `producer` and `psql` in the scripts.
- The check `role` was put into `verify.sh`.

### Results of testing the assumptions made before the spec was written (PostgreSQL 17, throw-away container)

With an account that has only `LOGIN REPLICATION`:

| Action | Result |
|---|---|
| `pg_control_system()`, `pg_control_checkpoint()`, `pg_replication_slots`, `pg_current_wal_lsn()` | possible. All queries the start check needs are possible |
| Querying and inserting into `public.orders` | refused (`permission denied for table orders`) |
| Creating a table in the schema `public` | refused |
| Creating a temporary table | possible |
| Creating, advancing and dropping slots | possible |

The last two rows were put into section 6 of the spec as limits.

### Verification

| Check | Result |
|---|---|
| `make check` | passed |
| `verify.sh` (`ROUNDS=6 BIG_ROWS=100000`, without `i7`) | ALL PASS. In all conditions the pipeline connected as `cdc_replicator` (condition 2) |
| `role` | the account of the running replication connection is `cdc_replicator`. The server refuses that account querying, inserting, updating, deleting and creating tables. `cdc_verifier` can only query. The two accounts own no objects (condition 1), and their only attribute is `REPLICATION` |
| `make verifier-check` | ALL PASS |
| `make smoke`, `make live` | passed (the lab database) |

### Mistakes

- To run `smoke` and `live` in throw-away containers on other ports, `make smoke` was run with `SOURCE_PORT` and `SINK_PORT` given. `make smoke` runs `make up` first, so the containers of the lab were created anew with the changed ports. The containers of the lab have no volume, and the data in them (orders, slot, events) were lost. The ports were set back, the containers created again, and `smoke` and `live` run on the lab database, which was left in an initialised state.
- To be corrected: `SOURCE_PORT` and `SINK_PORT` make the containers of the same Compose project be created anew. To start another lab on other ports the project name must differ too. It is dealt with when the scripts are rebuilt in Step 10.

### What was not run

- `i7` (3 minutes) was not run again in this step. Only the accounts changed, and it passed in the run of Step 5.
- `make bench`. It is run in Step 11.

### What remains

- The account of the sink is still the administrator.
- "`cdc setup` reports a slot of `verifier` that is left over" from 3.7 of the spec is put in in Step 9, where `verifier` begins to use a slot.

---

## Step 7: time limits of calls, liveness check (done 2026-12-19)

### Implementation

| Where | Content |
|---|---|
| `cdc-engine` Sink Actor | limits each call of `write`, `commit`, `discard` and `close` of the sink to 30 seconds. Beyond that it is a transient error |
| `cdc-engine` Supervisor | limits reading the start state and `open` to 10 seconds. When it restarts it logs the difference between the checkpoint and the end of the WAL (`behind_bytes`) as a warning |
| `cdc-engine` Receiver Actor | when `next` gives nothing for `Source::silence_limit` it ends with a transient error. The time in which the source was not read because the channel was full is not counted |
| `cdc-core` | `Source::silence_limit`. A rule of `Connector::open`: an opening whose answer was lost must be recognised as its own |
| `source-postgres` | reads `wal_sender_timeout` and reports that value as the limit. It keeps the client from reporting first while idle, so that the server sends a keepalive that requests a reply |
| `sink-postgres`, `apps/cdc` | `row_checkpoint.owner`. The sink is opened with a name chosen by each process. The previous holder that is allowed is anyone before the first attempt, itself and the holder at that time after the first attempt, and only itself after it knows of a success |
| `cdc-testkit` | five faults: a `write` that does not return, a `commit` that does not return (before storing, after storing, storing after it was given up), a silent source, a connection attempt that does not return, an opening whose answer was lost. The delay of the sink was raised to 1–25 seconds (longer than the source's silence limit of 10 seconds) |

### Grounds for the method of the liveness check

- The source code of pgwire-replication 0.5 was read. It has no function to send a status report that requests a reply from the client, and no TCP keepalive setting. The library answers at once to a keepalive with which the server requests a reply.
- While idle, the library reports by itself every `idle_wakeup_interval` (default 10 seconds). The server then hears from it continuously and does not ask. This interval was raised to 24 hours so that the server asks. The report when the position has risen (within 1 second) is unchanged.
- That the connection to the server is kept while the channel is full was verified by condition 5 (the sink blocked for 15 seconds, `wal_sender_timeout=5s`), which still passes.

### Step 5's defect

When the call that opens the sink succeeded in the server and only the answer was lost, the generation number that the implementation of Step 5 remembered was the old value, and the next attempt ended with `superseded`. With the time limits this case was put into the model (`open_unconfirmed`), and the comparison was changed to one of names. The mutation "allow only the holder before the first attempt" fails in 1,558 of 3,000 seeds.

### Verification

| Check | Result |
|---|---|
| `make check` | passed. Two engine tests added: a slow sink is not taken for a dead source; a silent source, a sink that does not answer and a connection attempt are given up |
| `make sim SEEDS=50000` | 0 violations, including the new faults |
| Mutation test (3,000 seeds) | limit of sink calls removed → 292 failures. Silence limit removed → 122. Limit of connecting removed → 1,315 |
| The mutation "count the time in which the channel is full as silence too" | the simulation does not detect it (an unnecessary restart does not violate an invariant). The engine test `a_slow_sink_is_not_taken_for_a_dead_source` detects it |
| `verify.sh` `hang` | when the source container is frozen (`docker pause`) it is noticed after 10 seconds, when the sink is frozen after 30 seconds. While frozen, the restarts repeat and the process does not end. When released it catches up and the final state matches |
| `verify.sh` `quiet` | on an idle source (`wal_sender_timeout=10s`) there is no restart in 600 seconds and the same connection is kept. Meanwhile the server's `reply_time` advanced |
| `verify.sh`, complete (`ROUNDS=6 BIG_ROWS=100000`) | ALL PASS: 4 6 5 stop 3 9 match one 8 7 hang quiet i7 |

### Mistakes

- The script of the mutation test put the original file back with `mv`, so its modification time went back to the past; cargo did not notice the change, and the "baseline" run was made with the mutated binary (it appeared as 2,192 failures). The script was corrected to renew the modification time after putting the file back, and the baseline and the mutations were run again.

### Effect on the Kafka experiment (verified at the end of the phase)

The engine's limit of 30 seconds changed the case "no topic" of the Kafka experiment. Before, the client gave a fatal error after about 32 seconds; now the engine gives up `commit` at 30 seconds and repeats restarts for a transient error (observed up to 7 restarts). It means that the time in which a sink decides by itself that it failed must be shorter than the engine's limit of a call. The client setting `topic.metadata.propagation.max.ms` of the experiment was lowered to 10 seconds, but while it was being run again the container runtime stopped answering, and the result could not be verified. The results of the error classification in the report were obtained with the engine of Step 5. In the verification at the end of the phase (2026-12-19) `ONLY=errors` was run again: "no topic" ends with a fatal error after 13 seconds without a restart, and the other four cases passed too.

The container runtime (OrbStack) stopped twice on this day, both times directly after a `sleep` of the machine was recorded in its log. Long runs are wrapped in `caffeinate -i`.

### What was not run

- The error classification scenario of the Kafka experiment (above).
- The case that only one direction is cut by a proxy. It is done in Step 10.
- For the behaviour on a server with `wal_sender_timeout=0`, only the warning was put into the code; it was not run.

### What remains

- The liveness check looks at the receiving direction only. It was put into section 6 of the spec as a limit.
- The time limits (30 seconds, 10 seconds) are constants. They become settings in Phase 8.

---

## Step 8: the load generator (done 2026-12-19)

### Implementation

| Where | Content |
|---|---|
| `apps/producer/src/plan.rs` | makes the sequence of transactions of each session from the seed. It does not look at the database. Rows are referred to by keys that the session chose itself, and a statement whose row does not exist changes nothing, so no statement depends on the result of an earlier one |
| `apps/producer/src/load.rs` | runs the plan with one connection for each session. It writes the SQL to `session-N.sql` before sending it, and after the end the outcome to the journal file (JSON lines). The outcome is `committed`, `rolled_back` or `unknown` (the connection was cut during the commit). For each statement it records the number, the kind, whether it was partially rolled back, and the number of changed rows |
| `producer load` | `--seed --run --sessions --transactions --big-rows --two-phase --journal --sql-log --plan-only`. `demo` and `create` are unchanged |
| `sql/source.sql` | the column `orders.origin`. `id` is `GENERATED BY DEFAULT` |
| `scripts/verify.sh` `load` | runs the same seed on two new sources and looks whether the SQL is the same (condition 9). The second run is made together with the pipeline; the comparison of the final state, the number of markers and the paths the server really took are verified |

What the load consists of: INSERT (several rows), `ON CONFLICT` on shared rows, UPDATE, UPDATEs that leave a long value alone and that change it, DELETE, INSERT with the same key after a deletion, change of the primary key, several UPDATEs of the same row, COPY, SAVEPOINT and partial rollback (also nested), 70 subtransactions, transactions that wait while open, INSERT of tens of thousands of rows, transactions that change only a table outside the publication, rollback (12%), two-phase commit and two-phase rollback.

### What differs from the spec

- The run number (`--run`) was added to the marker. It was written into section 11 of the spec.
- There are 4 shared rows. With 12 at first, there was not a single deadlock in 4 of 8 seeds (4 in total), because an UPDATE takes no lock when the row does not exist. A step that changes two shared rows in an order chosen by the session, 50 ms apart, was added and the rows were reduced to 4, which gave 8–37 for each seed (`deadlock_timeout=100ms`).

### Verification

| Check | Result |
|---|---|
| `make check` | passed. 5 unit tests of the plan: the same settings give the same SQL, the marker is the first statement, statement number and `origin` agree, all shapes occur, long values are random |
| `verify.sh` `load` (seed 1, 6 sessions, 300 for each session) | the SQL of the two runs is the same. 1,500 committed, 300 rolled back (22 of them ended by the server), 0 with unknown outcome. 518,027 events, the final state matches, 0 restarts. 532 transactions that the server spilled to disk, 588 long values left in the table. The number of transactions recorded as committed equals the number of markers in the sink, and there are no duplicates |
| `verify.sh` `4 3` | passed (after the change of `source.sql`) |
| `make verifier-check` | ALL PASS |

### What was not run

- The complete `verify.sh`, and `make smoke`, `make live`. This step did not change the engine, and the code of `producer demo` and `create` is unchanged. The lab database does not have the column `origin` yet; it is created by the next `cdc setup`.
- The load under faults. It is done in Step 10.

### What remains

- The comparison of the journal with the sink by statement (that the markers of partially rolled back statements are absent) is done by `verifier` in Step 9. The marker check of this step is by transaction.
- The order of execution between sessions is not reproduced. Which transactions end in a deadlock can differ from run to run.

---

## Step 9: `verifier`, comparison event by event and comparison with the journal (done 2026-12-19)

### Implementation

| Where | Content |
|---|---|
| `apps/verifier/src/decoding.rs` | the parser of the output of `test_decoding`. It does not use code of the engine. It handles quotes, `null` and the string `'null'`, type names with brackets, quoted column names, and the mark of an unchanged TOAST value (filled in from the old row) |
| `apps/verifier/src/events.rs` | `reference start` creates the slot `verifier_reference` while nothing is written. `events` reads the slot without consuming it, stores the result in the work database, then advances the slot, and matches it with the events of the sink by `(xid, index within the transaction)`. Result: `missing`, `extra`, `different`, `misordered` |
| `apps/verifier/src/journal.rs` | `journal FILE...`. Result: `missing`, `duplicated`, `rolled_back_present`, `undone_present`, `statement_rows`, `unrecorded` |
| `apps/cdc` | `setup source` warns about a slot of `verifier` that is left over and the size of the WAL it holds |
| `scripts/verify.sh` `load` | makes the comparison event by event and the comparison with the journal in addition to that of the final state |
| `scripts/verifier-check.sh` | 13 kinds of damage detected by the two comparisons, and the removal of the slot |

### What was learned by running it

- `test_decoding` does not print columns that are NULL in the old row of an UPDATE or DELETE. In the first run every UPDATE whose `note` was NULL came out as "different". The before row is now compared after the NULL columns are removed on both sides. A column with a value that changed to NULL is still detected. It was put into section 6 of the spec as a limit.
- The checkpoint of `cdc --once` can fall short of the end of the WAL (records after the last commit). For a comparison while the pipeline is stopped, `--wait 0` (compare up to the position of the sink) was added.

### Verification

| Check | Result |
|---|---|
| `make check` | passed. 14 unit tests of `verifier` |
| `verify.sh` `load` | 1,428 transactions, 518,119 events: 0 mismatches event by event, 0 mismatches of the order. 1,717 journal entries (1,428 committed, 289 rolled back): all six kinds 0. No reference slot after the comparison |
| `make verifier-check`, event by event | an event removed → `missing=1`. A value of after changed, a value of before changed → `different=1`. The indexes of two events exchanged → `different=2`. An event that does not exist added, a transaction that does not exist added → `extra=1`. The position of a transaction moved → `misordered>0` |
| `make verifier-check`, journal | a whole committed transaction removed → `missing=1`. The same marker added → `duplicated=1`. A rolled back marker added → `rolled_back_present=1`. The marker of a partially rolled back statement added → `undone_present=1`. One row of a statement removed → `statement_rows=1`. A marker that is not in the journal added → `unrecorded=1` |
| `make verifier-check`, slot | when the comparison is finished there is no slot. `events` without a slot ends without a verdict with code 2. `cdc setup source` reports the slot that is left over |
| `verify.sh` `4 3` | passed |

### What was not run

- The case that `verifier` dies after it stored the reference and before it advanced the slot. The code makes the next run first move the slot to the stored position, but that path was not run.
- The complete `verify.sh`. The code of the engine did not change.

### What remains

- The reference and the engine share the server's logical decoding and the rule "fill in an unchanged TOAST value from the old row". An error in that part is not seen by the comparison event by event; the comparison of the final state and the comparison with the journal see it.
- `verifier` reads the finished position of the sink from `row_checkpoint`. The SQL that reads the sink is gathered in the module `sink` of `events.rs` and one statement of `journal.rs`. This is the place to change for Kafka in Phase 6.

---

## Step 10: fault injection in the real system (done 2026-12-19)

### Implementation

| Where | Content |
|---|---|
| `scripts/faults.sh`, `make faults` | gives the faults one after another while the load generator keeps writing, and makes the three comparisons at the end. The engine connects to the source and the sink through Toxiproxy; the load generator and `verifier` connect directly. About 12 minutes |
| `scripts/pair.sh` | starting and removing the proxy, functions that set and remove faults (`proxy_start`, `toxic`, `heal`) |
| `apps/producer` | when the answer to a commit was lost it also judges by the kind of the error (SQLSTATE 08, 57, no code). A two-phase transaction left only prepared is rolled back over a new connection. `--pause-ms` |
| `apps/cdc`, connector | when it cannot connect to the sink it logs the difference between the confirmed position of the source's slot and the end of the WAL as a warning |
| `cdc-engine` Receiver Actor | a source that ends the stream is a transient error. `Source::close` is limited to 15 seconds |
| `Makefile`, `compose.yaml`, `smoke.sh`, `live-test.sh` | a lab on other ports becomes a separate Compose project |
| CI | the job `faults` |

Order of the faults: the engine ended at four points (`--crash-at`) and restarted directly after `kill -9`, the walsender terminated, the source restarted (with a transaction open that has written to the table), the sink restarted, the sink cut off for 60 seconds, and then for the source side and the sink side each: no answer in both directions, no answer only in the direction the engine sends, no answer only in the direction the server sends, 300 ms of delay, a bandwidth limit of 20 kB/s, connections reset. For each fault it is verified that the engine noticed it (the number of restarts rises) and that after the fault is removed the sink reaches the end of the WAL as it was then.

The rows "refusal" (slot invalidated, slot ahead, sink that does not match, source set back, second engine) are already verified by `7`, `8`, `match` and `one` of `verify.sh`. They were not put into this script.

### What was learned by running it

- While the sink could not be reached, the warning of Step 7 ("the source keeps the WAL") did not appear, because it comes after the checkpoint of the sink has been read. The first run passed because it counted a line that had appeared earlier; when it was corrected to count only the lines of the period of the disconnection, it failed. The connector now reads the slot of the source and logs it.
- There was a run in which, by chance, the sessions of the load had 0 open transactions at the moment the source was restarted. One transaction that has written to the table is now kept open on purpose, and it is verified that its row is not in the sink.

### Verification

| Check | Result |
|---|---|
| `make faults`, 3 times in a row (final code) | all passed. In each run the load ran 21–23 times, about 10,100–11,100 transactions, about 150,000–160,000 events, 15 restarts of the engine. Final state, event by event and journal: 0 mismatches in all comparisons. 0 transactions with unknown outcome |
| `make check`, `make sim` | passed (after the change of the engine) |
| `verify.sh` `4 6 5 stop 3` | passed (after the change of the engine) |
| `make up` on other ports | the containers of the default lab are unchanged (IDs and start times compared) |

### One failure whose cause was not found

In one complete run before the engine was changed, the engine's log stopped for 20 seconds after the walsender was terminated (no restart and no storing). The process was alive. At that time the log was at level `info` and the logs were deleted on failure, so it is not known where it stopped. The same part was run 5 more times without reproducing it; in the normal case the engine restarts as soon as it receives the server's termination error (57P01). A review of the code found one path that can stop without a log line (`Source::close` has no time limit), and it was fixed, but there is no evidence that it was the cause of this failure. Since then the script switches on the engine's debug log and keeps it in `target/faults-logs` on failure.

### Mistakes

- Repeated runs were each wrapped in their own `caffeinate`, and in the gap between runs the machine went into idle sleep and the container runtime stood still for two and a half hours. Long runs are wrapped as a whole in one `caffeinate -i`.
- The cause that recreated the lab database in Step 6 (the same Compose project although other ports are given) was fixed in this step.

### What was not run

- The complete `verify.sh` was not run again in this step after the change of the engine. It was run in the verification at the end of the phase (below).
- The path "outcome unknown" of the load generator (connection cut during the commit) did not occur once in the 3 runs. The code exists but has never really been taken.
- The CI job `faults` has not been run on GitHub.

---

## Step 11: the measurements run again (done 2026-12-19)

### Implementation

| Where | Content |
|---|---|
| `scripts/bench.sh` | `RTT_MS`: only the engine goes through Toxiproxy, and each proxy adds half of the round trip in each direction. `RTT_MS=1` goes through the proxy only, with delay 0. The waits for the start and for the latency sample were changed from a fixed time to checking a condition (with a delay the start takes more than 2 seconds) |
| `notes/measurement.md` | the section of v0.4 was added at the front. The measurements of v0.2 stay behind it as they are |

### Results

| Item | Direct (2 runs) | Proxy, delay 0 | Round trip +2 ms | Round trip +20 ms |
|---|---:|---:|---:|---:|
| Latency p50 / p95 (ms) | 6.7 / 11.2, 5.1 / 8.6 | 6.1 / 9.5 | 27.5 / 33.3 | 150.0 / 197.1 |
| 20,000 single-row transactions (rows/s) | 60,606, 58,824 | 60,606 | 13,889 | 3,484 |
| Transaction of 200,000 rows (rows/s) | 80,000, 79,365 | 78,125 | 32,733 | 13,396 |
| Maximum RSS (MB) | 9 | 9 | 9 | 9 |

- The values of the separated arrangement are at the same level as v0.2.
- With a round trip time, the latency of one event grows by about 7 round trips. The reason is the number of round trips a sink transaction takes. The work of reducing them (sending statements in a pipeline, the size of INSERT batches) is left as an item of Phase 8.
- Memory does not depend on the delay.

### What was not run

- Only the direct connection was measured twice; the others were measured once each.
- No measurements were made on a network with loss and jitter, or with large rows.

---

## End of Phase 4 (2026-12-19)

### Final verification

Run in one go on the code up to Step 11.

| Check | Result |
|---|---|
| `make check` | passed |
| `make sim SEEDS=50000` | 0 violations |
| `make verifier-check` | passed (20 kinds of damage detected by the comparison concerned, removal of the slot, warning of setup) |
| `make verify BIG_ROWS=100000 ROUNDS=6` | all passed: `4 6 5 stop 3 9 match one 8 7 hang quiet load i7`. `quiet` is 600 seconds. `load`: 503,660 events, 0 mismatches in the three comparisons |
| `make faults` | passed 3 times in a row in Step 10 (after the change of the engine, the same code) |
| Kafka experiment `ONLY=errors` | the five cases passed |

### Completion conditions (`v0.4-spec.md` section 5)

| Number | Condition | Where it was verified |
|---:|---|---|
| 1, 2 | the source has no objects of the engine, and the engine works without write privileges | `separation` and `role` of `verify` |
| 3 | no WAL is made in the source while idle | `i7` of `verify` |
| 4 | states that do not match are refused | `match`, `8`, `7` of `verify`. Simulation |
| 5 | it does not hang on a peer that does not answer | `hang`, `quiet` of `verify`. `net` of `faults`. Simulation |
| 6 | the runs are limited to one | `one` of `verify` |
| 7 | each comparison of `verifier` detects errors | `verifier-check` |
| 8 | the comparisons pass under load and faults | `faults` |
| 9 | the load is reproducible | `load` of `verify` |
| 10 | the verification of Phase 3 still holds | `make check`, `make sim` |
| 11, 12 | the experiment of the Kafka contract and the report | `make kafka-contract`, `kafka-contract-report.md` |
| 13 | the measurements were made again | `measurement.md` |

### What remains

- The cause of the one failure of Step 10 (no reaction for 20 seconds after the walsender was terminated) was not found. It did not appear again in the 3 complete runs after it and in this verification. If it appears again it is examined with the debug log in `target/faults-logs`.
- Of the Kafka experiment only `errors` was run again. The other questions have not been run again since the run after Step 5 (run by the user, all passed).
- The path on which `verifier` dies after it stored the reference changes and before it advanced the slot has not been run.
- The path "outcome unknown" of the load generator has never been taken in a real run.
- The CI job `faults` and the other changed jobs have not been run on GitHub (the commits since Step 2 have not been pushed).
- The drop in throughput with the round trip time (3,484 rows per second at a round trip of 20 ms) was only measured. It is an item of Phase 8.
- The README and `CLAUDE.md` were corrected to the state of this phase. `pg-row-cdc-plan.docx` was not corrected.
