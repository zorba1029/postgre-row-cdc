# v0.7 (Phase 7) development log

English | [한국어](dev-log-v0.7-kr.md)

The spec is `v0.7-spec.md`. For each finished Step this records what was done, what differs from the spec, what was verified, what was not run, and mistakes. The result lines are in `results-v0.7.md`.

## Step 1: the spec settled, and the precheck (2026-12-21)

The spec was written and its 15 decisions were settled as proposed. After that PostgreSQL was asked, and two things were changed. The code did not change.

### What was done

- `notes/v0.7-spec.md`.
- `experiments/snapshot-precheck` (`run.sh`, `check.py`) and `make snapshot-precheck`. It starts one throw-away server and runs seven parts (`basic boundary relation ddl types chunks wal`). It uses no port of the host.

### What the precheck changed

- **There are transactions whose commit position is exactly `S`.** The draft took it that there are none. They appeared in 9 of 80 snapshots under load. The rule ("discard what is before `S`") is still right, but if the position of the snapshot events is `S`, the stream events of that transaction come before the rows of the snapshot in the order of the keys. The position was changed to `S − 1` (3.6, decision 13).
- **DDL after the snapshot and before the table is read.** When a rewriting `ALTER TABLE` or a TRUNCATE commits in between, the snapshot reads that table as 0 rows, without an error. The draft did not have this case. It was decided to hold `ACCESS SHARE` from before the snapshot is made (3.1, decision 16). The price is that DDL on that table waits during the snapshot.

### What was verified

- P1–P5 and P7–P12 of chapter 8 of the spec. `ALL PASS` on PostgreSQL 15.20, 16.16, 17.12, 18.7, 19.0.
- Whether the boundary check tells a wrong rule: with one transaction left out it came out as wrong 73 times in 80, with one added all 80 times.

### What was not run

- P6: `connect_gated` and `simple_query` of `pgwire-replication` were read in the source code and not called. This is done in Step 3.
- The time of parallel reading, large tables, how far the source's cleanup is held back during a snapshot.
- The existing checks other than `make check`. This Step did not change the code of the pipeline.

### Mistakes

- The first version of the script gave several statements to `psql -c`. They ran as one transaction, so the creation of the slot was refused, and `PASS` came out with 0 items to check. It was changed to give the statements on standard input, and to fail with 0 items.
- The first version of the boundary check replayed the changes by overwriting with values. When one change was missing, a later change covered it and the result was the same. It was changed to check also that an INSERT applies only to a row that is absent, an UPDATE only to a row that is there and by one step only, and a DELETE only to a row that is there. The "equal" from before that is no evidence.
- A judgement that matched the text of an error failed on PostgreSQL 15. The text differs by version. It was changed to look only at whether an error occurred.
- 3.2 of the draft said "we take it that the commit position cannot be exactly `S`". This was an inference about the server's behaviour, and running it showed that it was wrong.

## Step 2: the model, the progress, the engine's snapshot phase, the simulation (2026-12-21)

The model of the snapshot and the engine were built and checked with in-memory implementations. **There is no code yet that reads tables on a real server.** The behaviour of the `cdc` executable is unchanged.

### What was done

- `cdc-core`: `Read`, `SnapshotBegin`, `SnapshotEnd` in `Op`. `RowEvent.index` became `u64`. `snapshot.rs`: the progress (`Progress`, `Chunks`, `TableProgress`), its changes (`Advance`) and the function that applies a change (`advance`), the interface of the snapshot source (`Snapshot`: `tables`, `create_slot`, `start`, `next`, `close`), a piece that was read (`Piece`). `Sink::advance`, the state per table in `SinkState`, `Connector::open_snapshot`.
- `cdc-engine`: `snapshot.rs` (the snapshot phase). The start check distinguishes "first start", "there is a slot and no recorded position" and "there are unfinished tables". The Sink Actor does not deliver events of commits that are before the table's `from`. The settings `Settings.snapshot` (`Initial`, `Never`) and `Settings.snapshot_start` (default 5 minutes).
- `cdc-json`: `READ`, `SNAPSHOT_BEGIN`, `SNAPSHOT_END`. Still format 2.
- `cdc-testkit`: an in-memory snapshot source (`FakeSnapshot`: the answer to the slot's creation lost, the connection lost while reading, the order of the chunks shuffled), `MemorySink::advance`, the snapshot checks of the checker, three start states of the simulation (slot and position, slot only, nothing).
- Changed only so that it compiles: `sink-postgres`, `sink-kafka` (the names of the new `Op`, the progress is an empty list), the two Connectors of `apps/cdc` (`NoSnapshot`), `experiments/kafka-contract`.

### What differs from the spec, and what was not in it

Written in 3.6 and 3.7 of the spec as "(changed after it was settled, Step 2)".

1. **The finished chunks are a set.** The draft said only "finished chunks", which could be read as a count. Chunks do not arrive in the order of their numbers.
2. **A record that is `done` also has a next sequence number.** The engine numbers from the largest number in all records with the same `S`.
3. **The snapshot phase works with the progress read after the sink was opened.** If it worked with the state `inspect` read, a store applied in between (S2) would make it write finished chunks again or use numbers again that were already used.
4. **A sink that cannot store events and progress in one transaction takes no snapshot.** The default implementation of `Sink::advance` refuses. The `Append` kind of the simulation (a log) is this case.
5. **A sink that skips transactions before the checkpoint does not apply that rule to snapshot events.** `sink-kafka` in Step 7 has to observe this.
6. **A checkpoint of 0 means "no recorded position".** The condition for a missing slot to be the "first" start is that the checkpoint is 0 and every record is `pending`. When there is a slot and the checkpoint is 0, the slot's confirmed position is recorded (a run that died after creating the slot and before recording it).
7. One piece (a marker or a whole chunk) is one sink transaction. A chunk is delivered at once.
8. Time limits: creating the slot and starting the snapshot have `snapshot_start`, waiting for one piece 300 seconds, the list of tables and closing 10 seconds. The latter two are constants and are looked at again in Step 4.
9. When the snapshot phase ends, the start state is read again and the stream begins. When a snapshot is asked for twice in the same life, it ends with a transient error.

### What was verified

The result lines are in `results-v0.7.md`.

- Condition 2: `make sim` (seeds 1–5,000) 0 failures. The same seed gives the same record (`a_seed_repeats_exactly`).
- Whether the simulation really passes through the cases of a snapshot: in 400 seeds, 99 snapshots, 74 taken again, 62 continued, 30 lost connections, 67 process ends, 14 commit positions equal to `S`, 84 with changes left out, 22 tables without a record, 184 slot creations (22 with the answer lost). There is a test with lower limits on these numbers.
- Whether the checker tells wrong implementations (four mutations, each undone):

  | Mutation | Failed seeds | Violation |
  |---|---:|---|
  | Nothing is left out | 337 of 1,500 | `Unknown` |
  | Leaves out by `<=` instead of `<` | 64 of 1,500 | `Missing` |
  | The sequence numbers start from the beginning in each run | 298 of 1,500 | `Conflict`, `Snapshot` |
  | Works with the progress from before the sink was opened | 60 of 3,000 | `Conflict`, `Snapshot` (a chunk twice) |

- Of condition 1, run on this machine: `make check`, `make verifier-check`, `make kafka-sink`, `make faults`. The bytes of the existing events are checked by the test `the_stored_bytes_stay_the_same` of `cdc-json` (not changed, and passed).

### What was not run

- `make verify`, `make kafka-faults`: not run on this machine. They are left to the CI of this commit.
- Everything about snapshots on a real server (from Step 3 on). `CDC_SNAPSHOT` is not read yet.
- The mutations were run on the code before the return type of `Connector::open_snapshot` was changed to a struct (`Opened`). The changes after that are of form only, and `make sim` was run after them.
- The sequence numbers when several tables have different `S` were seen only in unit tests and in the simulation (snapshots taken again).

### The CI of the Step 1 commit failed

In CI run 50757684259 of `a87cf54` (a commit that changed only documents and the precheck script) `kafka-faults` failed. The other five jobs passed.

- Fact: after the load and the fault injection had ended, `verifier events` reported that of 229,710 changes of the source **1 is not in Kafka**. The missing one is the fourth event of xid 7827 (an INSERT into `public.load_r7_s1_log`). It is the first record written after that table's topic was created. The pipeline's log says that it stored the transaction with `events=6 written=6`, and the Kafka transaction was committed without an error. The later records of that topic are there. It was the run (run 7) that was catching up with the backlog after the broker had been unreachable for 60 seconds.
- It has nothing to do with the changes of this Step (that commit has no code change of the pipeline). It is in the code or the checks of Phase 6, or in the behaviour of Kafka and its client. It did not appear in the CI and the local runs of Phase 6.
- **The cause is not known.** The CI record has no log files of the broker, so it cannot be told whether the record was not written to the broker, whether it was written but did not get a commit marker (looks like an aborted transaction), or whether `verifier kafka` could not read it. Nor can it be known whether it is among the 689 "uncommitted records" that `verifier kafka` counted (only the count remains).
- At-least-once may have been broken, so this is not passed over. To do next: make a failed run leave the broker's log (the producer number of each batch, the transaction markers), and repeat the same part (`down`) to reproduce it.

### Mistakes

- `.await` was called in `MemorySink` while holding a lock (a compile error showed it).
- The first run of the simulation failed. The cause was not the engine but the simulation: the judgement "caught up" did not look at the snapshot, the time limit for starting a snapshot (5 minutes) used up all of the 4 virtual hours, and the loss of the connection was drawn at every call, so a table with chunks of 1 row could not finish.
- The first run of mutation 4 reported nothing, because the in-memory sink received a change that did not fit and panicked. It was changed to check the change first and return an error.
- The lower limit of a passing criterion was written as 100 by guess, and it failed at 99. It was set again from the measured value with a margin.

## After Step 2: the CI failure of `sim`, and the evidence of `kafka-faults` (2026-12-22)

### `sim` failed (the CI of `b404170`)

- Fact: 8 of the seeds 1,040,000–1,059,999 ended with "made no progress". There is no violation of an invariant. All 8 are seeds that start with a snapshot. They did not appear in the 5,000 local seeds.
- Cause: the engine did not stop; the limit of the simulation (4 hours of virtual time) was too short. The same 8 seeds all passed with 40 hours and with 400 hours, and the records (20–59 snapshots, 11–32 failed commits) were the same in both cases. With the densest faults one in ten commits of the sink fails, one start needs three connections, about half of the connections fail or hang, and each time it waits up to 30 seconds.
- What was fixed: the limit was set to 96 hours. It can be changed with `SIM_PATIENCE_HOURS` (used to tell a slow seed from one that never ends).
- Verified: 0 failures in the 20,000 seeds of the range in which CI failed and in 100,000 other seeds. `make check` passed.
- Mistake: in Step 2 the same kind of failure was fixed twice without looking at the time limit itself, and the passing of 5,000 seeds was taken as the basis. A failure rate of 0.04% does not show with that number.
- What is left: as the limit was raised, a defect of the kind "progress is far too slow" is not shown by this check. That the cost of starting the snapshot phase (three connections) is high when connection failures are dense is looked at again in Step 5 (interruption and going on).

### The missing event of `kafka-faults`: not reproduced

- `make kafka-faults ONLY=down` was repeated 7 times and passed every time (12 were planned; it was stopped at 7). `kafka-faults` also passed in the CI of `b404170`. The cause is still not known.
- A failed run now leaves what the broker holds (`broker_evidence` of `scripts/broker.sh`, `fail` of `kafka-faults.sh`): the broker's output, the transactions the coordinator recorded (with the list of partitions of each transaction), and the batches of the topics of the tables whose events differ (producer number, transaction markers, records). They are `broker.out` and `broker.dump.gz` in `target/kafka-faults-logs` and go into the CI artifact.
- What was verified: after writing in transactions to a throw-away broker, this function left the transaction records and the batches. **It has never actually worked in a failed `kafka-faults` run.**


## Step 3: the first start on PostgreSQL — slot, temporary slot, reading, the development sink, `verifier` (2026-12-22)

When `cdc` is started for the first time on a source without a slot, it reads the tables of the publication, delivers them as `READ`, and then goes on with the stream. This is with the PostgreSQL sink and one worker. The behaviour when the slot was created first (`cdc setup`) is unchanged.

### What was done

- `PgSnapshot` in `source-postgres` (`snapshot.rs`): creates the main slot with a replication command (it exports no snapshot). It takes the snapshot of a temporary slot, puts it into the reading transaction, and reads the tables in chunks of page ranges (`ctid`, 512 pages by default, `CDC_SNAPSHOT_CHUNK_BLOCKS`) with `COPY … TO STDOUT`. The Relation is made from the catalog (a domain as its base type; dropped columns and generated columns are left out). It does not start when the publication has something that is not a plain table, a parent of inheritance, a row filter, a column list, or the setting that publishes generated columns.
- `sink-postgres`: the table of the progress `row_snapshots`, `Sink::advance` (checks the generation; events and progress in one transaction). `row_events.event_index` became `bigint` (`cdc setup sink` changes an existing table).
- `apps/cdc`: `PgConnector` uses `PgSnapshot`. `cdc setup source --no-slot`, the settings `CDC_SNAPSHOT=initial|never` and `CDC_SNAPSHOT_CHUNK_BLOCKS`. `setup source` and `producer load` grant `cdc_replicator` `SELECT` on the tables of the publication (decision 3).
- `verifier`: the new check `snapshot`. `state` starts from the `READ` after the last `SNAPSHOT_BEGIN`. `journal` counts marker rows found in `READ`, and has `split` and `--before-snapshot`. `state` and `schemas` leave generated columns out of the comparison.
- `scripts/snapshot.sh` and `make snapshot`: `rows` (the four identities and all types, 18,600 rows), `never`, `ddl` (a table rewritten between the snapshot and the lock), `load` (load before the slot, during the snapshot and after it), `i7` (what the first start writes to the source).
- KafkaConnector is still `NoSnapshot` (Step 7).

### What differs from the spec, and what was not in it

Written at the place in the spec as "(changed after it was settled, Step 3)". **1 changes decision 16, which had been settled.**

1. **The order of the locks (decision 16).** The settled order was "a lock connection takes `ACCESS SHARE`, and the snapshot comes after it". In a first start under load this order got stuck: creating the temporary slot waits for the transactions in progress to end (pid 105 for the transaction of pid 97), that transaction waited for `ACCESS EXCLUSIVE` because of a TRUNCATE of the load, and that lock was held by the lock connection, which was doing nothing (pid 104). The slot's wait is not a lock wait, so the server's deadlock detection did not catch it; it hung until the time limit for starting the snapshot (300 seconds), and then the same happened again. The changed order: the snapshot is made first, the reading transaction takes the locks, and the definition of each table as the snapshot sees it is compared with the present one; if they differ, the snapshot is taken again (up to five times). The lock connection was removed. Unlike the method decision 16 had rejected (comparing file numbers after reading), the comparison is made after the lock is taken, so there is no gap between the comparison and the reading.
2. **The list of the publication is read again after the slot was created.** A table that enters the publication after the list was read and before the slot exists gets neither a snapshot nor the stream. This showed when the start came while a session of the load was creating its table. The engine was fixed and a test with the in-memory implementation was added (`a_table_published_while_the_slot_is_created_gets_a_snapshot`). On the code before the fix this test fails (4 records, 5 expected).
3. **The rule of `journal`.** The markers of a run that ended before the slot must not be in the stream, and the rows that remained must be in `READ` (`--before-snapshot`). When one transaction is divided between `READ` and the stream, it is `split`.
4. **Generated columns.** They are not in the Relation of the stream, so they are not read. PostgreSQL 18's "publication that publishes generated columns" is refused.
5. **The setting for tests `CDC_SNAPSHOT_TEST_PAUSE_MS`.** It waits between the snapshot and the lock. The `ddl` check rewrites the table in between. An attempt to make that window with a blocking connection did not work: the pipeline's query of the publication waited as well, behind the waiting `ALTER TABLE`.
6. The account check of `make verify`: the replication account can read the tables of the publication and cannot read a table that is not in it (before: "cannot read any table").

### There are cases in which the source server could not decode the WAL of the slot (cause not known)

- Fact: right after reading began from a main slot that was created while a load was running (DDL, TRUNCATE, two-phase commit, `logical_decoding_work_mem=64kB`), the server's decoding process ended. On PostgreSQL 17.12, `postgres:17-alpine` (aarch64, musl) it was `terminated by signal 7: Bus error`, and after the server had recovered it ended again at the same place (21 times in one run). On `postgres:17` (Debian, glibc, the same 17.12) it was once, without dying, the error `could not map filenumber "base/16384/16943" to relation OID`. This error is not a transient error, so the pipeline ended.
- It has nothing to do with the snapshot code of the pipeline: it occurred with `CDC_SNAPSHOT=never` too (which reads no tables). It has nothing to do with the pipeline either: when the failed server was kept, and the slot copied and read by SQL (`pg_logical_slot_peek_changes`, with both `test_decoding` and `pgoutput`), the same process end occurred.
- Narrowed down (on the one server that was kept): the decoding ends at the COMMIT record of xid 2382 (0/2357430). That transaction wrote to `orders`, `accounts` and a relation with file number 16892, and 16892 is not in `pg_class` as of the end (it was rewritten or truncated afterwards). The consistent point of the slot is 0/22740C8, and at that time one transaction with 31 subtransactions was in progress.
- Frequency: in the experiment with `never`, 17-alpine 2 times in 53 one after another, and 0 times in 30 with four groups at the same time. Debian 0 times in 16 one after another, and 1 time in 10 at the same time (the error above). 16-alpine and 18-alpine 0 times in 4 each. The `load` of `make snapshot` failed with this several times in the earlier runs of this Step, and it did not appear in the last 10. It did not appear either in 16 runs with the statement log on.
- **The cause is not known.** It looks as if the server missed some of the transactions that changed the catalog when it determined the consistent point, but this could not be verified. It could not be told whether it is a defect of PostgreSQL, which statement of this load is needed (subtransactions, two-phase commit, rewriting DDL), or whether it is in 17.12 only.
- There is nothing the pipeline can do. Nobody can read such a slot. In operation the slot has to be dropped and everything done again from the beginning (from the snapshot). Until Phase 6 the slot was created before the load, so this condition was not reached.
- How `make snapshot` handles it: when the pipeline did not catch up in `load` and one of the two texts above is in the source server's log, it says so in a line `NOTE` and does that part again on a new source (up to three times). It does not hide it. **This path was not taken once in the runs after it was added** (the server did not fail in the 10 `load` runs after that).
- What remains to be done: narrow down the conditions of the reproduction to a form that can be reported to PostgreSQL. It will be met again in Step 5 (load during the snapshot).

### The CI of the commit after Step 2 failed (`kafka-sink`, 1 event missing, the second time)

In CI run 50936436462 of `554a53f` `kafka-sink` failed (`load (3)`: 1 of the 186,860 changes of the source is not in Kafka). The other five jobs passed.

- The missing one is the sixth event of xid 928 (an INSERT into `public.load_r1_s1`), and **it is the first record written after that table's topic was created.** The pipeline logged that it stored that transaction with `events=19 written=19`. The 1 event missing in the CI of the Step 1 commit (`kafka-faults`) was the first record of a new topic too. This time it is a run without fault injection.
- Both have the same shape, so it is not chance. All that is known now is: "the first record written in a transaction right after the topic was created is reported as delivered by the client, the transaction is committed, and yet it is not read as a committed record". It still cannot be told whether it was not written to the broker, whether it was written but outside the transaction, or whether `verifier kafka` could not read it: `kafka-sink.sh` leaves no evidence of the broker when it fails (only `kafka-faults.sh` does).
- It was not fixed in this Step. The local `make kafka-sink` passed this time too. **At-least-once is broken, so this has to be dealt with before Phase 7 ends.** To do next: a reproduction that creates many new topics (write the first row to several hundred tables and count for each topic), and `broker_evidence` in the failure path of `kafka-sink.sh`.

### What was verified

The result lines are in `results-v0.7.md`.

- `make check` passed. `make sim` (5,000 seeds) 0 failures (after the engine was fixed).
- The whole of `make snapshot`: five parts passed. Condition 3 (`rows`: seven tables, 18,600 rows, `state` and `snapshot` passed, the 1,836 rows the stream sent again equal their `READ` value by value), condition 5 (`early=0` of `snapshot`, the order `READ UPDATE DELETE` of one row), condition 9 (`i7`: the source's tables and catalog are the same before and after, no transaction ID was used, and 112 bytes of WAL), condition 12 (seven schema versions for seven tables, `schemas` passed).
- `load`: a run of 636 transactions before the slot, a run during the snapshot (446 of 636 in the stream), a run of 642 after it. `state`, `snapshot`, `journal` (`split=0`), `events`, `schemas` passed. After that it passed 8 times and 1 more time.
- `ddl`: when the table was rewritten between the snapshot and the lock, the snapshot was taken again and the 1,000 rows were read with the new type. Mutation (code with the comparison of the definitions turned off): failed ("the snapshot was taken again 0 times").
- `rows never ddl i7` passed on PostgreSQL 18 and 15 (including the query of 18's setting for generated columns).
- Regression: `make verifier-check` (42 lines), the shortened `make verify` (26 lines), `make faults` (10 lines), `make kafka-sink` (34 lines) passed.

### What was not run

- `make kafka-faults`, `make versions`, `make bench`: of what this Step changed, only the grants of `cdc setup source` and the constructor of the `Connector` touch the Kafka path. CI runs `kafka-faults`.
- `make snapshot` on PostgreSQL 16 and 19, `load` on 15 and 18.
- Mutations of `i7` and `never`. Mutations of the checks of `rows` (the judging functions of `verifier snapshot` have unit tests).
- There is no CI job for `make snapshot` (Step 8). Until then this check runs only locally.
- Killing the process during a snapshot and going on was not done on a real server (Step 5). `PgSnapshot` always takes a new snapshot when it is started again.
- A sink in which the record of a dropped table remains: starting the snapshot ends with a fatal error ("does not exist on the source any more"). To be decided in Step 5 or 6.

### Mistakes

- The order of decision 16 was decided after seeing in the precheck (P8) only that "DDL waits when there is a lock". It was not put together with the fact that creating a slot waits for the transactions in progress (seen in the same precheck). The case in which the two waits block each other showed only when a load was run.
- The server's process end was at first taken for a problem of the image (musl), and "it does not occur on Debian" was about to be written. The one case on Debian had been classified as "timeout", and only opening the log showed that it was an error at the same place. It was hidden because the experiment had only three classes, "caught up, restarted, timed out".
- Four groups were run at the same time without noticing that the command to change the container names and ports in the experiment script had been refused, so the four groups disturbed each other for 30 minutes over the same container. Those results were discarded. The ports chosen first (55471–55478) overlapped with the user's environment for manual tests (55472, 55476) and were changed before running.
- `repeated` of `verifier snapshot` counted rows of tables without a key (identity `FULL`, `NOTHING`) as duplicates. `check` of `snapshot.sh` overwrote the journal file with its own output. Both came out when `load` was first run to its end.
- The working table of `verifier` had `event_index` as `integer`, so it overflowed at numbers from 2³² on. In Step 2 only the model was changed and `verifier` was not looked at.

## After Step 3: the missing event in Kafka — cause and fix (2026-12-22)

The cause of "1 event is not in Kafka", which appeared three times in CI, was found and fixed. The sink limits the producer to 1 request at a time, does not commit when there is a record that is reported as delivered without an offset, and does not use a producer again that dropped a transaction. The third fixes a problem the first fix made. This was done before Step 4.

### The third failure and its evidence

In CI run 50974722487 of `4ce99b6` (Step 3) `kafka-faults` failed (1 of the 225,655 changes of the source is missing: the INSERT into `public.load_r24_s0_log` of xid 25982, again the first record of a new topic). The `broker_evidence` added after Step 2 worked for the first time, and its dump pointed to the cause.

- The log of partition 0 of that topic starts with **sequence 1** (partitions 1 and 2 with 0). The missing record is sequence 0 of that partition. The client numbered it and sent it, and it is not in the broker's log.
- The pipeline logged "topic created" at `04:54:57.049`; the broker created the log of partition 0 at `.054`–`.055`. The first record was sent in between.

### Cause

The client's log of a reproduced run (`debug=eos,msg`) shows the sequence as it is.

1. The broker first lists a new topic in the metadata and creates the logs of its partitions one after another afterwards. A Produce request that comes in between is refused with `NOT_LEADER_OR_FOLLOWER`.
2. The client (librdkafka 2.16.0) sends the refused batch A (sequence 0) again and with it also the later batch B (from sequence 1) (the default of `max.in.flight.requests.per.connection` is 5).
3. A is refused again, and B right after it is accepted. The broker takes the first batch of a producer it has no record of in that partition even when the sequence is not 0.
4. As the later batch succeeded, librdkafka takes the earlier one as stored too and reports A as delivered (`rd_kafka_dr_implicit_ack`, in the log `IMPLICITACK … implicitly acked by subsequent batch success`). A is not sent again. There is no error anywhere and the transaction is committed.

In Phase 6 "a record that was once reported as delivered is in the log" was taken as a premise without verifying it. The other parts of the pipeline have nothing to do with it.

### What was fixed

- `sink-kafka`: `max.in.flight.requests.per.connection=1` for the producer. The next request is not sent before the answer to the earlier one has come, so the order of 3 does not arise.
- `sink-kafka`: when the offset of a delivery report is negative (there is no offset given by the broker), that commit ends with a transient error. Every record the broker stored gets an offset; only records that are assumed as in 4 have none (verified in `rd_kafka_msgq_set_metadata` and `rd_kafka_dr_implicit_ack` of librdkafka). When the number of requests at a time is raised again with `CDC_KAFKA_CLIENT`, the result is a restart instead of a loss.
- `sink-kafka`: a producer that dropped (aborted) a transaction is replaced by a new producer before the next transaction. See "The problem the first fix made" below.
- The order of counting the delivery reports was changed: the result is written first and the count raised after it. The side that waits for the count could wake up before the result was written (no problem caused by this has been seen).
- `crates/sink-kafka/tests/new_topics.rs` and `new` of `make kafka-sink`: at each commit it creates the topic of a new table with 64 partitions in the middle of the transaction, writes 256 records and then counts whether all are read. The broker's CPU is limited to 0.25. In the client's log it looks at whether there was at least one refusal (if none, it fails: nothing was checked) and whether `IMPLICITACK` is 0.
- `fail` of `kafka-sink.sh` leaves `broker_evidence` (as in `kafka-faults.sh`).

### The problem the first fix made

In `make kafka-sink` after the requests at a time were set to 1, the contract test `what_was_not_committed_is_not_read` failed: the commit after a dropped transaction ended with `OUT_OF_ORDER_SEQUENCE_NUMBER` ("skipped sequence numbers"). When only that test was run 25 times each, it failed 4 times with 1 request at a time and 0 times with 5.

- The path (client log): with 1 request at a time, a Produce request that has been made waits for the answer to the earlier one. When the transaction is dropped at that moment, librdkafka deletes that request (`Purged in queue`) but does not take back the sequence numbers given to its records. The next transaction of the same producer writes to that partition with sequence 1, and the broker, which expects 0, refuses. `ADVBASE` is applied to records that were in the queue and is not applied to a request that has been made.
- It is not a loss. It is a transient error and a restart is enough. The engine calls `discard` only at the end and does not use that sink again, so the pipeline does not take this path. It was fixed to keep the contract (one can commit after dropping).
- Fix: when `roll_back` really dropped a transaction, this is noted, and the next `begin` opens a new producer (the same `transactional.id`; no position record is written, so the owner stays the same). At the end there is no next `begin`, so there is no cost.
- Verified: 0 failures in 25 runs of the same test.

### What was verified

The result lines are in `results-v0.7.md`. The reproduction was done locally, with the CPU of a warmed-up broker limited to 0.25.

- Before the fix (5 requests at a time): in 30 commits 8, 10 and 1 records were missing, and once 0. The number missing equalled the number of `IMPLICITACK` (the runs with 10 and 1; the run with 8 did not have the client log on). The broker dump had the same shape as in CI (the partition with the loss starts with sequence 4).
- 1 request at a time: 0 missing and 0 `IMPLICITACK` in 60, 40, 30, 30 and 30 commits. Meanwhile there were 4,000–10,000 refusals by the broker in each run.
- Only the offset check (5 requests at a time): at 1 `IMPLICITACK` 1 commit was refused, it was done again, and 0 were missing.
- `make kafka-sink ONLY="contract new"` passed. With the mutation (requests at a time set back to 5) only `new`, three times: failed, passed, failed. **This check depends on a race, so even without the fix it passes about one time in three.**
- Throughput (`make kafka-bench ONLY_BACKLOGS=1`, 1 partition, twice each): 100,000 single-row transactions at 37,313 and 39,525 rows/s with 1 request at a time, 38,314 and 39,062 rows/s with 5. The transaction of 1 million rows 175,746 and 170,648 against 173,310 and 175,746. The difference is smaller than the difference between runs.
- `make check` passed.
- The full runs from before the dropped producer was replaced: `make kafka-sink` failed in `contract` ("The problem the first fix made" above), and `make kafka-faults` passed in six parts.
- Again with the final code: `make kafka-sink` passed in ten parts (`new`: 20 commits, 5,220 records, 0 missing, 4,098 refusals by the broker, 0 `IMPLICITACK`), `make kafka-faults` passed in six parts (including 1 million rows).
- A separate reading of the sources of librdkafka 2.16.0 and Kafka 4.4.0 points to the same path. The broker changes the metadata before it opens the partitions (`BrokerMetadataPublisher`), and accepts any first sequence number of a producer without state (`ProducerAppendInfo`). There is one place in librdkafka that calls `rd_kafka_dr_implicit_ack`, and there is no setting that turns it off. With 1 request at a time a later batch is not sent before the answer to the retry has been processed. This was read; what was verified by running is the reproduction above.

### What was not run

- `make sim`, `make verify`, `make faults`, `make snapshot`, `make versions`: not run, because only `sink-kafka`, its tests and `scripts/kafka-sink.sh` changed. `make check` (including 200 seeds of the simulation) passed.
- The latency part of `make kafka-bench`, and the throughput with 3 partitions. The cost of 1 request at a time was measured only as the throughput of a backlog on 1 partition.
- `new` in CI. It ran only locally, and it is not known how long a broker limited to 0.25 CPU takes on the CI machine. The CI of this commit shows it for the first time.
- Several brokers. The limit of the requests at a time is per broker connection, so whether two connections can have one request each when the leader of a partition moves to another broker was neither read nor run. The offset check remains in that case too.
- `experiments/kafka-contract`. It is the experiment of Phase 4 with its own sink code, and we take it that it has the same defect (it does not check the offset of the delivery report). It was not fixed.
- Reporting it to librdkafka. Its CHANGELOG does not have this problem.

### Mistakes

- **"A record reported as delivered is in the log" was believed in Phase 6 without verifying it.** Only the errors of the delivery reports were counted and the offsets were not looked at. The contract tests and the fault injection all ran on topics that existed already or on a fast broker, and did not take this path.
- **Step 2 and Step 3 were continued without having reproduced the two failures in CI.** The cause was confirmed only after the third failure left a broker dump. The change that leaves the dump (after Step 2) should have been made at the first failure.
- **The first fix made one contract test fail, and this was not found before the full run.** Only `contract new` was run and judged as passed, and that test fails only 4 times in 25. Even when a single setting is changed, all checks of that sink should have been run first.
- **A control run (5 requests at a time) passed once with 0 missing.** With a reproduction that depends on a race, one pass says nothing. Therefore `new` looks not only at "0 missing" but also at the `IMPLICITACK` in the client's log and the number of refusals by the broker.
- **Three runs ended without a result because a newly started broker was limited at once.** They hung at creating the topic, because the reproduction test did not retry transient errors as the pipeline does. The test was fixed, and the broker is run once without a limit before it is limited.
- The separator of the settings in the test was `,`, so `debug=eos,msg` was split. It was changed to `;`.

## Step 4: parallel reading, the runtime, measurement (2026-12-23, 24)

This is the Step of completion conditions 8 (memory) and 14 (measurement). Parallel reading works and passes the checks, but **in the measured configuration it does not make the snapshot faster.** The writing of the sink is the bottleneck.

### What was done

- `PgSnapshot`: N reading connections (`CDC_SNAPSHOT_WORKERS`, default 4) take the same snapshot and the same locks. Table by table, the workers take its chunks in turn, read them and hand them over through a channel of size 1. The engine and the model were not changed (that chunks come out of order is in Step 2).
- The case of a worker that ended without an error (a panic) was closed: when the number of chunks handed over differs from the number of chunks of the table, the end of the table is not handed over and it ends with an error.
- The runtime of `apps/cdc` was changed to a multi-threaded one (decision 11). The rules of `cdc-engine` and the simulation are unchanged.
- The part `wait` in `scripts/snapshot.sh`, `scripts/snapshot-bench.sh` and `make snapshot-bench`, and `crates/source-postgres/examples/snapshot_read.rs`, which only reads, without a sink.

### What differs from the spec

- **The workers' lock procedure (3.1).** The spec had "lock and compare in each worker". When the next worker's lock request is placed behind an `ALTER TABLE` that waits for the first worker's lock, there is a wait the server cannot find out. It is of the same kind as what changed the order of lock and snapshot in Step 3. Now, after all connections are open, the first worker locks, and the others lock at the same time with `NOWAIT`. When that is refused, the snapshot is taken again.
- The comparison of the definitions is made once, in the first worker.

### How the first implementation failed

The other workers had a `lock_timeout` of 5 seconds, and the connections were opened and locked one by one. In `load` of `make snapshot` (a load with DDL), a DDL came in after the first worker had locked and while the next worker was opening its connection, and each time it waited 5 seconds and then took the snapshot again. Four of five times were this wait, and the pipeline restarted once. Nothing was lost, but the check regards a restart as a failure. After the change to the procedure above, `sh scripts/snapshot.sh` passed six times.

### Measurement (`results-v0.7.md`)

One machine, PostgreSQL 17, release build. The table has 2 million rows, 32,787 blocks (two numbers, a text of 64 characters and a time per row).

| Workers | Reading without a sink | The whole pipeline | Maximum RSS |
|---:|---:|---:|---:|
| 1 | 0.71 s | 22.6 s | 37 MB |
| 2 | 0.44 s | 22.7 s | 45 MB |
| 4 | 0.22 s | 22.2 s | 64 MB |
| 8 | 0.14 s | 22.9 s | 91 MB |

- `COPY … TO '/dev/null'` inside the server takes 0.38 seconds.
- Chunk size (4 workers): 64 blocks 24.4 seconds and 18 MB, 512 blocks 22.8 seconds and 62 MB, 4,096 blocks 25.4 seconds and 378 MB. Reading without a sink, 64 blocks are slower than 512 blocks (1.74 seconds against 0.71 seconds with 1 worker).
- The WAL held by the slot at the end of a snapshot (21.9 seconds) during which one row was written every 5 ms was 633,680 bytes. This number is determined by the amount written and the length of the snapshot.
- Condition 8: 10 million rows (163,935 blocks), the sink stopped for 20 seconds, 4 workers. Maximum RSS 63 MB, no restart, 134.9 seconds.
- Before and after the change of the runtime (`make bench`, `make kafka-bench`, twice each): the stream latency p50 on the PostgreSQL path 4.6, 4.7 against 4.9, 4.7 ms, on the Kafka path 9.8, 11.2 against 11.3, 11.2 ms. The throughput is within the difference between runs (transaction of 200,000 rows 95,238 and 98,039 against 84,746 and 94,340 rows/s, 1 million rows on Kafka 173,913 and 174,520 against 194,552 and 192,678). Idle CPU and RSS (1–3 MB more) show no difference either.

**What can be read from it**: one worker reads about 2.8 million rows per second and the PostgreSQL sink writes about 88,000 rows per second. More workers only add memory and connections to the source. The default was kept at the 4 of the spec (2026-12-24, the user's decision). It is measured again in Phase 9, in which the writing of the sink changes.

### What was not run

- The snapshot of the Kafka sink (Step 7). Writing to Kafka is about twice as fast as the PostgreSQL sink, but we take it that it is still slower than the reading of one worker. It was not measured.
- Tables of tens of GB, tables with much wider rows or with much TOAST. The ratio of reading to writing may differ.
- The source and the pipeline on different machines. With a network in the reading, the effect of the number of workers may differ.
- How often the lock wait between workers really occurred under load. A run that passed leaves no logs. The part `wait` makes that situation and looks at it.
- Parallel reading on PostgreSQL 15, 16, 18, 19 (Step 8).

### Regression, and the failure of `make kafka-sink`: `new` did not lift the broker's CPU limit

- `make sim` (5,000 seeds), the shortened `make verify`, `make faults`, `make snapshot`: passed.
- `make kafka-sink` failed three times. The run made together with `make verify` failed in `crash` (`a consumer of everything reads 0 events that were sent, expected 6`), the two runs on their own in `one` (`a superseded pipeline started again 1 times`, and, after it was made to measure the time stopped, `the pipeline was stopped for 52 s`). `crash` alone passed five times, `one` alone three times.
- **The cause is not the code of Step 4 but the part `new`, added "After Step 3".** It limited the broker's CPU to 0.25 and lifted this with `docker update --cpus 0`, but that command leaves the limit as it is (`NanoCpus` stayed 250000000). The eight parts after `new` ran on a broker with 0.25 CPU. One of the broker's tools (JVM) slowed down from 1 second to 15–19 seconds, so the time for which `one` keeps the pipeline stopped became 47–61 seconds. The source's silence limit is 60 seconds, so the pipeline restarted. The consumer of `crash` could not read within 8 seconds.
- The two local runs of commit `db6e406` and its CI passed with the same defect in them. The times of those runs were not kept. We take it that they were close to the limit.
- What was fixed: the limit is set back to the number of CPUs of `docker info`, and after that it is checked whether the value changed. `one` measures the time for which it stopped the pipeline, and fails for that reason when it exceeds 45 seconds. The time of each stage while it is stopped is left in the log. After the fix the whole of `make kafka-sink` passed.
- `make kafka-faults` (the Kafka path after the change of the runtime): six parts passed. The transaction of 1 million rows had a maximum RSS of 87 MB while the broker was stopped for 40 seconds.
- There is no evidence that the change of the runtime changed the Kafka path. This was suspected on seeing the first failure, but in both parts that failed it was time spent outside the pipeline (the broker's tools).

### Mistakes

- **The result of the command that lifts the limit was not checked.** It was assumed that `docker update --cpus 0` lifts the limit, and the parts after it ran on a limited broker for two days. They passed, so it was not noticed. A step that changes the environment has to read the value after the change and check it.
- **A running script was edited.** A part was added to `scripts/snapshot.sh` while it was running, so the shell read other content from the middle on and ended with `command not found`. That run was discarded and done again.
- **In the measurement script a setting carried over to the next run.** In a POSIX shell a variable assignment placed before a function call stays after the call. The setting of 4,096-block chunks stayed for `wal` and `frozen`, so those two parts of the first measurement were not values of the default settings. It was changed to pass the setting as an argument of the function and measured again. Both runs were recorded.
- **The lock time limit was set without measuring.** 5 seconds were long compared with the frequency of DDL under load, and opening the connections one by one widened the time in which a statement can come in between. It showed in the first run of `make snapshot` with 4 workers.
- **The check of parallel reading did not take the parallel path at first.** The test tables were small and each had one chunk. It was run once with `CDC_SNAPSHOT_CHUNK_BLOCKS=2`, but the default run of `make snapshot` still has one chunk per table. A large table is added in Step 5.

## Step 5: interruption and going on, load during the snapshot, fault injection (2026-12-24)

This is the Step of completion conditions 4 (PostgreSQL sink), 6, 7 and 10. The unit of going on is the table, and it worked like that on real servers. The fault injection found two defects, which were fixed: the server went on with a slot creation that had been given up at the time limit.

### What was done

- `--crash-at <point>:<N>`: ends when that point is reached for the Nth time (1 without N). The new point `after-slot`: right after the pipeline created the slot and before it writes the position to the sink. `PgSnapshot` takes a `Probe`.
- The part `crash` of `make snapshot`: it takes the order of the sink transactions from the log of an undisturbed first start, and ends the process at seven points (right after the slot's creation, after `SNAPSHOT_BEGIN`, before and after the commit of a chunk, between tables, before and after the last `SNAPSHOT_END`). After the end it changes every table and starts again. What it checks: the record at the time of the end (done, being read, waiting) is as expected; the finished tables were not read again (the number of `READ` and the log); the changes made in between came once from the stream for the finished tables and from the new snapshot for the others; `state`, `snapshot`, `schemas`.
- `scripts/snapshot-faults.sh` and `make snapshot-faults` (Toxiproxy, ports 55511–55515): writes go on while two tables of 20,000 rows are read one after the other, and the fault is made when the first table is done and the second is being read. The parts are `reader` (a reading connection terminated), `source` (source restarted), `down` (sink cut off for 20 seconds), `two` (a second pipeline), `net` (delay and connection resets, both sides), `long` (an open transaction). The speed to the sink is limited (`RATE`), so that the length of the snapshot does not depend on the machine.
- `load` of `make snapshot`: the chunks were reduced to 8 blocks, so that the tables of the load are read in several chunks (up to 46) by several reading connections. This is what "Mistakes" of Step 4 noted.
- The setting `CDC_SNAPSHOT_START_SECS` (default 300): the limit of waiting for open transactions when a slot or a snapshot is created. It takes the engine's `Settings::snapshot_start` from the environment.

### Defect found: the server went on with a slot creation that had been given up

- **Symptom**: when the first start was made while a transaction was open, the pipeline, after giving up the slot's creation once, ended 30 seconds later with `replication slot row_lab_slot is in use by another connection … another pipeline is running on this slot`. There was no other pipeline.
- **Cause**: `CREATE_REPLICATION_SLOT` waits inside the server for the open transactions to end. That server process does not stop waiting when the client closes the connection. The next start sees the slot that is being created as "in use" and ends with a fatal error after 30 seconds (`SLOT_BUSY_TIMEOUT`). With the default settings this happens when there is a transaction that is open for more than 300 seconds.
- **The first test missed this.** With a transaction of 25 seconds and a limit of 5 seconds the wait was 18 seconds, so it passed. It was noticed by seeing that the log had no line for 17 seconds and reading the debug lines. When the transaction was extended to 60 seconds, it failed.
- **The temporary slot was the same.** When the main slot already exists, creating the temporary slot of the snapshot waits. Each time it was given up, one server process and one slot remained, and in 60 seconds there were 7 (the default of `max_replication_slots` is 10). They all disappear when the transaction ends, but the limit can be reached before that.
- **What was fixed** (`source-postgres`): the server process number of the session is obtained before the slot is created, and when the creation is given up (the call is dropped), that process is ended from another connection (`pg_terminate_backend`, only a walsender of the same role). The names of temporary slots were made not to collide within a process. After the fix it gave up and tried again six times in 60 seconds, and there were at most two slots, the main one and the one being created.
- **What is left**: when the server process could not be ended (the source cannot be connected to at that moment), it ends after 30 seconds with a wrong reason as before. The log has `its server process could not be ended`.

### What differs from the spec

- **When the sink is cut off, the table that was being read is read again from its beginning** (2026-12-24, the user's decision). 3.10 of the spec had "if the reading connection is alive, go on by chunks". An error of the sink leads to a restart by the Supervisor, and the reading connection is opened anew too. To go on by chunks, `PgSnapshot` would have to stay alive across the restart. In `down` the discarded `READ` of a table of 20,000 rows were about 2,800 (what had been read until the cut), and when it was cut twice as in `net`, about 13,900. With a large table and a sink that is often cut off, the snapshot may never end. This was written in chapter 6 of the spec.
- The kill points are seven, not six (before and after the last `SNAPSHOT_END` were separated).

### What was not run

- Interruption and going on with the Kafka sink (Step 7).
- A snapshot over a silent connection (data is dropped while the connection stays open): the reading waits up to 300 seconds for each piece (`READ_TIMEOUT`) and then gives a transient error. This was read in the code and not run.
- Mutation tests of `crash` (whether it fails with code that reads finished tables again or with the leaving out per table turned off). Only the check of the number of slots in `long` was verified by a mutation.
- Faults during the snapshot together with the load of `producer load` (DDL, TRUNCATE, two-phase commit). The load is in `load` of `make snapshot`, the faults together with simple writes in `make snapshot-faults`.
- `make verify`, the whole of `make sim`, `make kafka-faults`: this Step did not change the engine. `make check` (including 200 seeds), `make faults ONLY=crash` and `make kafka-sink ONLY=crash` were run (because `--crash-at` was changed). CI runs the rest.
- PostgreSQL 15, 16, 18, 19 (Step 8). The CI job (Step 8).
- A sink in which the record of a dropped table remains: to be decided in Step 6.

### Mistakes

- **A port was chosen that another lab uses.** 55472 belonged to another Compose lab that was running, and the script discarded the server's start error, so the cause was not visible at once. The ports were moved to 55511–55515 and the start output is now left in the log. That lab was not touched.
- **In the first version of `net` the snapshot ended before the fault was made.** The delay of 10 seconds was longer than the remaining reading. The speed limit was halved, and it now checks that the table is still being read before the connections are reset.
- **A passing `long` was almost believed as it was.** The defect above was found in the log of a run that passed. The number in the test (25 seconds) was smaller than the limit (30 seconds) and hid the defect.


## Step 6: `cdc snapshot` — taking the snapshot of named tables again (2026-12-24)

This is the Step of completion condition 11. It was verified on real servers that `state` is wrong after a column with a default is added and a column is renamed, and right after `cdc snapshot`. When requests were added to the simulation, one defect came out: a table that was asked for again forgot the numbers of the earlier snapshot and used the same keys again.

### What was done

- **`cdc snapshot <schema.table>…`, `cdc snapshot --all`** (`apps/cdc`, `PgConnector::request`). It reads the list of the publication's tables from the source and checks the names, opens the sink (S6), records those tables as `pending`, prints their names to stdout and ends. A pipeline that was running ends as `superseded` at its next commit. The pipeline started next reads only the tables that are `pending` and goes on with the stream from the checkpoint. This path of the engine (reading only the requested tables, leaving out per table) was made in Step 2 and not changed now.
- **Refusals**: a request that names no table (for all there is `--all`), a table that is not in the publication, a sink that is not initialised or belongs to another source, a sink that has never started, a Kafka sink. All are judged before the sink is opened, so a refused request does not end the running pipeline.
- **Withdrawn requests** (`Progress::Withdrawn`, `Advance::Withdrawn`): when there are tables to read, the snapshot phase first reads the list of the publication, withdraws with a warning the requests for tables that are not in it, and reads the rest. Before, `PgSnapshot` gave the fatal error "does not exist on the source any more", and a sink with such a record left in it could not be started again (the last item of "What was not run" in Step 5). A table dropped right after the list was read gives a transient error and is withdrawn at the next attempt.
- **The record of the position of the request** (`row_snapshots.requested_lsn`): the statement that writes the state `pending` also writes the checkpoint of that moment. It is only in the SQL of `sink-postgres` and not in the model of `cdc-core`. The verifier uses it to distinguish "events stored before the request" from "events between the request and the snapshot".
- **`early` of `verifier snapshot`**: it regards as a defect not every stream event before `from`, but those from `requested_lsn` on and before `from`. In a table whose snapshot was taken again the events before the request rightly remain.
- **`verifier events`**: it also reads the end position of the commit record from the COMMIT line of the reference slot, and leaves out of the expected list the changes that ended between a table's request position and its snapshot position (counted as `before_snapshot`). When such a change is in the sink it is `extra`. As only the changes of some tables are left out of a transaction, the places within the transaction are counted again over what remains. On the sink's side `READ` and the markers are left out of the comparison (before, the check would have failed when there was a snapshot within the reference interval, because of rows without an `xid`. There was no such run).
- **Simulation** (`cdc-testkit`): the model of `cdc snapshot` is another process that opens the sink and applies `Advance::Requested` to some tables (`Plan::rival_requests`). For each table the checker makes, from the order of requests and completions (`Mark`), the intervals that have to be delivered, `[slot, X1) ∪ [S1, X2) ∪ … ∪ [Sn, ∞)`. The new test `snapshots_are_asked_for_again` counts whether the seeds really take this path.
- **The part `again` of `make snapshot`** ("What was verified" below).
- `sql/sink.sql`: the check constraints of `row_snapshots` were given names; in a sink from up to Step 5 the unnamed constraints are dropped and made anew. The column `requested_lsn` is added.

### Defect found: a table that was asked for again used the same keys again

- **Symptom**: in the first simulation with requests 3 of 200 seeds (129, 136, 181) failed. The sink received another event with the same key (`Conflict`), and the checker reported that the same row is twice in one snapshot.
- **Cause**: `Advance::Requested`, when it set the record back to `Pending`, discarded the position and the next sequence number of the earlier snapshot. When the new snapshot is made at the same position `S` as before, the numbers start again from 2³² and the keys equal those of the `READ` of the earlier snapshot. The development sink has `ON CONFLICT DO NOTHING`, so the new rows are silently discarded.
- **Does it happen on a real server**: on a PostgreSQL primary, WAL (the record of running transactions) is written whenever a slot is created, so we take it that the `S` of two snapshots do not become equal. All that was verified is that in `again` of `make snapshot` the positions of consecutive snapshots differed every time. As settled in 3.6, the engine does not rely on that fact.
- **What was fixed**: `Progress::Pending { last: Option<(Lsn, u64)> }`. A table that is asked for again has the position and the next number of its earlier snapshot, and in a new snapshot at the same position the engine numbers from there. `row_snapshots` can now have `snapshot_lsn` and `next_index` in a `pending` row too (3.7 of the spec).
- After the fix 5,000 seeds passed, and in 11 of 400 seeds the new snapshot was made at the same position as the earlier one.

### What differs from the spec

- `cdc snapshot` without a table is refused. For all there is `--all` (2026-12-24, the user's decision). 3.5 of the spec only gave the form of the arguments.
- Requests for tables that are gone are withdrawn (the same day, the user's decision). The state `withdrawn` was added (3.5, 3.7).
- `pending` holds the position and the number of the earlier snapshot (3.7), because of the defect above.
- `requested_lsn` (3.5, 3.7) and the two checks of `verifier` (3.9). The spec had for `events` "what is before `from` must not be delivered", but in a table whose snapshot was taken again, what is before the request must be in the sink.

### What was verified (`results-v0.7.md`)

- `make sim` (5,000 seeds): 0 failures. Of 400 seeds, 77 have a request, 22 two or more, 40 have changes stored before the request, 63 have changes between the request and the snapshot, 32 asked again for an unfinished table, 5 had withdrawn requests.
- `make snapshot ONLY=again`:
  - Condition 11: after `ADD COLUMN … DEFAULT` and `RENAME COLUMN`, `state` failed with a difference of 17,640 rows. After `cdc snapshot public.orders accounts` the next start read only 2 of the 7 tables (the number of `READ` of the others is unchanged) and `state` passed.
  - The boundary: the events of one row were `READ:created UPDATE:a READ:b UPDATE:c`. The change before the request remains, the change between the request and the snapshot is only in the new `READ`, and the change after the snapshot came from the stream. `events` counted the 5 changes between the request and the snapshot as `before_snapshot=5` and had no difference. The 3 changes, in the same transactions, of a table that was not asked for were in the stream.
  - A table put into the publication later: 2 changes were delivered, one warning was logged, and `state` failed. After `cdc snapshot` 103 rows were read and it passed.
  - Killed after the first chunk of the repeated snapshot (`--crash-at after-sink:2`): the next start read that table from its beginning.
  - `--all`: 8 tables were read again.
  - A table dropped after it was asked for: the request was withdrawn, the other table of the same request was read, and it went on.
  - Eight kinds of refusal: the pipeline stayed alive, and the sink's `generation` and record were unchanged.
  - `sql/sink.sql` run twice on a `row_snapshots` of the form Step 5 made: the 3 records remained and the constraints were replaced by the three new ones.
- **Mutation**: `again` was run with code in which the engine does not discard the changes from before the snapshot. `verifier events` failed with `extra=5 different=3`, and in a copy of the script without that check `verifier snapshot` failed with 5 `early`. The code was put back.
- Regression (one after another): `make check`, the whole of `make snapshot` (`ALL PASS: rows never ddl wait load i7 crash again`), `make snapshot-faults`, `make verifier-check`, `make kafka-sink ONLY="multi load"` (`verifier events` was changed, and the copy of Kafka has no `row_snapshots`), the shortened `make verify`. All passed.
- The CI of the Step 5 commit (`8dcb89f`) (51599609621): six jobs passed.

### What was not run

- **Things that happen at the same time as a request.** `again` makes the request, the changes and the start one after another. A request while the load (`producer load`) runs, and faults during a repeated snapshot (the cases of `make snapshot-faults`), were not run. A repeated snapshot reads with the same code as the first one, so we take it that the results of Step 5 apply, but what was verified is a single kill point (`after-sink:2`).
- **A renamed table.** `verifier events` looks for a table by the name written in `row_snapshots`. For a table renamed after the request that comparison would not be able to leave out the "changes in between" and would report them as `missing`. Not run.
- **A table with the same OID after a withdrawn request.** The case in which the OID of a dropped table is later used for another table (after the OIDs have wrapped around) was not dealt with. For a table that was taken out of the publication and put in again, events are delivered while it stays `withdrawn`, and if the existing rows are needed it has to be asked for again. Not run.
- **The case of two snapshots at the same position** could not be made on a real server (the defect above). It was verified only in the simulation.
- The migration by `sql/sink.sql` was run by putting 3 records into an empty database of the Step 5 form. Putting the new binary on a sink that took a real snapshot with the Step 5 binary was not run.
- `make faults`, `make kafka-faults`, the other parts of `make kafka-sink`, the CI amount of `make sim` (20,000): CI runs them.
- `cdc snapshot` on a Kafka sink (Step 7; refused for now), PostgreSQL 15, 16, 18, 19 and the CI job (Step 8).

### Mistakes

- **`again` was about to be written without changing `early` of `verifier snapshot`.** That the events from before the request remain in a table whose snapshot is taken again was in the design, but that the check regards them as a defect was noticed only on reading its SQL. The sink now records the position of the request, so that the interval was made exact instead of the check being loosened.
- **The first version of `verifier events` was "may be there or not".** After the position of the request was recorded, it was changed to "what is before the request must be there, what is in between must not". With the first version `events` would not have caught the mutation above.
- **`again` passed on its first run.** Passing alone does not tell what the check catches, so the mutation was run. There is only one mutation (leaving out per table). Mutations that read tables that were not asked for, or that ignore withdrawn requests, were not run.

## After Step 6: the CI failure of `sim` — a request between the start check and the opening (2026-12-25)

In the CI (51613189494) of the Step 6 commit (`4c6a5d1`) `sim` failed (3 of 20,000 seeds). The other five jobs passed. These cases were not among the 5,000 local seeds. There are two causes, and one is a defect of the engine.

### Defect: a request that came after the start state was read and before the sink was opened (seed 1163813)

- **Symptom**: changes committed between the request and the snapshot were in the sink (`Unknown { key: (17123735, 5) }` and others, 5 in all; the snapshot of that table was made at 17123965).
- **Cause**: after the pipeline had read the start state (`inspect`) and decided for "stream", and before it opened the sink, another process asked for a table. The pipeline opened the sink after that, so it is the newest owner, and without knowing of the request it began the stream and delivered changes of the requested table. When the next start reads that table, those changes remain as events from before the snapshot. In practice this is the case of running `cdc snapshot` at the moment when the pipeline starts or restarts.
- **What was fixed** (`supervisor.rs` of `cdc-engine`): after the source and the sink are opened for the stream, the start state is read once more, and when the record of snapshots differs from the one at the start check, it ends with a transient error and starts again. After the sink is opened there is no other writer, so the record read then is the record for the duration of the stream. The snapshot phase has used the record from after the opening since Step 2, for the same reason. Each start has one more query that reads the start state.

### Not a defect: a pipeline that has nothing to do does not know that it was superseded (seeds 1175831, 1179333)

- All changes of the source had been stored when the table was asked for. The pipeline had nothing to commit, so it did not go to the sink, and went on running without knowing that it was superseded (`superseded`). The simulation judged this as "no progress".
- This is the existing behaviour of S6: a pipeline that was superseded ends at its next commit. Before Step 6 this state was "everything delivered", so it did not show. Now the requested table stays unread.
- **What it means on a real server**: while the source's WAL does not move at all, a running pipeline does not end after `cdc snapshot`. That pipeline also holds the slot, so a new pipeline ends after 30 seconds with "another pipeline is running on this slot". The operator has to stop the earlier one. `again` of `make snapshot` made changes after every request, so it did not pass through this case.
- The simulation was changed not to count this case (there was a request and nothing to commit) as a failure. The behaviour was not changed. Making it check the ownership periodically also when idle (for example a commit with the same position every 10 seconds) changes the idle cost of both sinks, so it is decided separately. It was written in chapter 6 of the spec.

### What was verified

- The three seeds that failed pass. `make sim` with 60,000 seeds (CI's range 1160000–1179999, 1–20000, 2000000–2019999): 0 failures.
- The test `the_batch_limit_closes_a_commit_at_a_transaction_boundary` of `cdc-testkit` failed with this change. Reading the start state once more changed the order of the fake sink's delays, and the middle limit, 30, was larger than what piles up with that seed (about 10 rows), so it closed nothing. The limit was changed to 8. What the test checks is the same.
- The test `a_sink_that_does_not_compare_its_position_is_caught` failed with the same change too (the seeds in which the careless sink was detected went from 4 in 300 to 1; the criterion is 3). The detection did not become weaker; the order of the random numbers changed, and so did the seeds that reach the case: the same seeds gave 4 (3, 44, 205, 297) with the code before the fix and 1 (61) with the fixed code. It had depended on a number close to the criterion, so the frequency of commits that are given up in that test was raised from one in 20 to one in 4 (30 of 300; criterion 10).
- Regression: `make check`, `make snapshot ONLY="rows again crash"`, `make faults ONLY=crash`, `make kafka-sink ONLY="crash one"` passed (each start now reads the start state once more, so parts that pass through the start and restart of both sinks were chosen). After the two tests were changed, CI's range of seeds was run again: 0 failures.

### What was not run

- A request between the start check and the opening was not made on a real server. It was verified only with the seeds of the simulation.
- `make verify`, `make kafka-faults`, `make snapshot-faults`, the other parts of `make snapshot`: CI runs the first two. `snapshot-faults` is not in CI and was not run after this change.
- Making an idle pipeline notice that it was superseded (above).

### Mistakes

- **In Step 6 `make sim` was run with only 5,000 seeds before the commit.** CI runs another 20,000 each time, and the case of a request coming between the start check and the opening was one in 20,000. In a Step that changes the engine or adds a new kind of event to the simulation, at least CI's amount has to be run before the commit.
- **The criterion of a test that counts coverage was too close to the actual number** (criterion 3 with 4). It could break at every change that alters the order of the random numbers.

## Step 7: snapshots of the Kafka sink, `verifier kafka`, `verifier-check` (2026-12-25)

This is the Step of the Kafka side of completion condition 4, and of 13. On a Kafka sink started for the first time without a slot while a load went on, `state`, `snapshot`, `events`, `journal` and `schemas` passed, and `verifier-check` detected nine kinds of damage to snapshots. The engine and the simulation were not changed.

### What was done

- **The record of the progress** (`progress.rs` of `sink-kafka`, `KafkaSink::advance`): one record per table is written to the compacted topic `<prefix>.snapshots`. The key is the table's OID as a decimal string, the value JSON (`relation_oid`, `schema`, `table`, `state`, `snapshot_lsn`, `chunks`, `next_index`, `requested_lsn`). The Kafka transaction that stores the progress contains the events written so far, the records of the tables whose state changed, and a position record with the same position. As a position record is written with it, the path that checks the ownership after a failed commit (S6) is the same as for a commit of the stream.
- **Reading**: when the sink is opened, after the producer was obtained (when there is no other writer any more), the topic is read from beginning to end and the newest record of each table is taken. `KafkaConnector::inspect` reads with the same function (`sink_kafka::snapshots`), at the same time as the position record. `cdc setup sink` creates the topic. In a sink that was initialised before, it is created at the first record.
- **The position of the request**: the transaction that records the request writes the position of that moment as `requested_lsn`. When a table that is already `pending` is asked for again, it is written again (as in the SQL of the development sink).
- **Snapshot events**: the key of a `READ` is the row's identity. The two markers are copied to every partition like TRUNCATE. The rule that skips transactions before the checkpoint (`floor`) is not applied to snapshot events (3.7 of the spec).
- **`apps/cdc`**: `KafkaConnector` opens `PgSnapshot` instead of `NoSnapshot` (`open_snapshot`) and takes `CDC_SNAPSHOT_CHUNK_BLOCKS`, `CDC_SNAPSHOT_WORKERS` and the pause settings for tests. `cdc snapshot` takes a Kafka sink (`KafkaConnector::request`). The judgement of refusals and the check of the table names were moved to `may_ask` and `asked` in `connector.rs`, which both connectors use. The refusal "a Kafka sink does not take snapshots yet" was removed.
- **`verifier kafka`**: reads the sequence number of an event as `u64` (before it was `u32`, so every snapshot event would have been `malformed`). It counts as `snapshot_copies` whether the markers are in every partition. `ahead` is applied to stream events only. It copies the newest record of each table in `<prefix>.snapshots` to `row_snapshots` of the copy. Records that cannot be read and records whose key is not the OID of their table are `malformed`. `event_index` of the copy is `bigint`.
- **`snapshot` of `make kafka-sink`**: with topics of 3 partitions, (1) after run 1 of the load, and while run 2 goes on, the first start is made without a slot, and run 3 is compared event by event with the reference slot. (2) With a pipeline running, `cdc snapshot public.orders accounts` is asked for, the next pipeline is ended after its first chunk (`--crash-at after-sink:2`), and the one after it reads the two tables again. (3) One `SNAPSHOT_END` is written once more to one partition only.
- **`snapshot` of `make kafka-faults`**: after the checks at the end, 100,000 rows are inserted and `cdc snapshot --all` is asked for. With the bandwidth to the broker reduced to 100 kB/s the pipeline is ended with `kill -9` in the middle of the reading, and after it was started again the broker is restarted in the middle of the reading. Both faults are made after checking in the log that "the snapshot has not ended yet".
- **The snapshot damage of `make verifier-check`**: nine kinds are made in a development sink started for the first time from a source without a slot. A `READ` deleted (`gaps`, `missing=1` of `state`), the same row twice (`repeated`), a `SNAPSHOT_END` deleted (`mismatch`), a `SNAPSHOT_BEGIN` deleted (`unpaired`), a change from before the snapshot inserted (`early`), a `READ` that points to a transaction (`stray`), a `READ` outside the markers (`stray`), the progress set to `copying` (`mismatch`), another position in the progress (`mismatch`).
- **The `READ` of an attempt that was given up** (settled in the plan): they stay in Kafka. Records whose transaction was committed cannot be taken back, and tombstones are the work of Phase 10. What is valid is what comes after the last `SNAPSHOT_BEGIN`. This was written in chapter 6 of the spec.

### What differs from the spec or the plan

- **The snapshot topic is read as a whole, not searched from its end.** 3.7 of the spec said "in the same way as the position record". The position record has one key, so reading a few from the end is enough, but the progress needs the newest record of each table. One record is added for each chunk, so the segments were set to 16MB as in the position topic.
- **The damage of `verifier-check` is made in the development sink only.** The plan was "the PostgreSQL sink and the Kafka copy". The copy has tables of the same shape, read by the same checking code, so the same nine kinds were not repeated. The damage that arises in Kafka only (a marker in one partition only) is made by `snapshot` of `make kafka-sink`, and it is checked that both `verifier kafka` (`snapshot_copies=1`) and `verifier snapshot` on the copy (`unpaired=1 stray=1`) report it.
- **The simulation was not changed.** The in-memory sink that works like Kafka (`TransactionalLog`) has taken snapshots since Step 2 and requests since Step 6 (`mode.atomic()`). The `floor` exception of the real sink is checked by the contract test on a broker.
- **The damage of a deleted `SNAPSHOT_END` gives only `mismatch`, not `gaps`.** When the deleted marker is the last number of its position, no number is missing. It is detected as a record that is `done` without an end.

### What was verified

The result lines are under Step 7 of `notes/results-v0.7.md`.

- **The contract test on a broker** (`the_record_of_snapshots_is_stored_with_its_events`, the 11th scenario): a request is recorded with the position of that moment. The markers and the record of a dropped transaction do not remain. The events of a snapshot (0x300) made before the position (0x480) are written. A change that cannot come from the record is refused with an error that is not transient. The next sink reads `copying` and the finished chunks. The markers are in three partitions, one each, and a `READ` is in the partition of its key. The order of one row is `INSERT`, `READ`, `UPDATE`.
- **Mutation**: when `floor` is applied to snapshot events too, this test fails (0 `READ`). The code was put back.
- **Condition 4 (Kafka)**: run 1 (before the slot), run 2 (during the snapshot), run 3 (after it). In five runs 28 tables, `READ` of about 240,000–390,000 rows, up to about 400–560 chunks for one table. All 12 kinds of `verifier kafka` were 0, and `state`, `snapshot`, `journal` (runs 1 and 2 with `--before-snapshot`), `events` and `schemas` passed. The transactions of run 2 were on both sides of the snapshot.
- **`cdc snapshot` (Kafka)**: the running pipeline ended as `superseded`. Right after the request the two records of the topic are `pending` and `requested_lsn` is the position of that moment. The record after the pipeline that ended after its first chunk is one `copying` and one `pending`. The next start read the two tables. The 5 changes between the request and the snapshot are counted by `events` as `before_snapshot=5` and are not in the sink. The records of one row are in its partition in the order `INSERT:1 READ:0 UPDATE:9` (the change after the request is only in the `READ`).
- **Faults (Kafka)**: in the full run, after `kill -9` and a broker restart while 236 tables (about 1.2 million rows) were being read again, `verifier kafka`, `snapshot` (all 236 `done`, `reads=1198039`) and `state` passed. 1 snapshot that was given up remained (a marker with a beginning and no end). The broker restart passed without a restart of the pipeline (the client connected again). A run of that part alone (12 tables) was the same.
- **`verifier-check`**: detected all nine kinds of snapshot damage, and passed after they were restored.
- **Regression**: `make check`, `make sim SEEDS=20000` (0 failures), `make verifier-check`, `make snapshot`, `make kafka-sink`, `make kafka-faults`.
- **After the regression the load of the part `snapshot` was reduced** (from 6 sessions, 300 and 20,000 rows to 4, 200 and 5,000 rows as in `make snapshot`), because the CI job `kafka-sink` comes close to its limit (45 minutes). With the reduced load only that part was run again, and it passed (7 minutes, 20 tables, 32,519 `READ`, up to 50 chunks for one table). The limit of the two Kafka jobs was raised to 60 minutes. The whole of `make kafka-sink` was not run again after the reduction.

### What was not run

- The seven interruption points of the first start (`crash` of `make snapshot`) were not run on Kafka. On Kafka only two were done, `after-sink:2` of a repeated snapshot and `kill -9`.
- The case of asking for the same table again before it was read, and the case of a requested table that is no longer in the publication (`withdrawn`), were not made on a real Kafka. The path of the engine is the same, and the unit tests check the format of the record.
- Reading the snapshot topic after it was really compacted. This relies on Kafka's guarantee that the newest record of each key remains after compaction.
- The memory of the Kafka sink with a large table (condition 8 was measured on the development sink), a measurement of the time of a snapshot into Kafka.
- `make verify`, `make faults`, `make snapshot-faults`: the only thing that changed on the PostgreSQL path is that the judgement of `PgConnector::request` was moved into functions. CI runs the first two.
- Several brokers and replication (left since Phase 6).

### Mistakes

- **The part added to existing scripts collided with names in them three times.** The function `ended` (it existed already with another meaning), the variable `at` (used by `caught_up`), the variable `rc` (the damage check left it at 1 and the retry loop read it). Shell functions share their variables. All three were faults of the check and not of what it checks, and each cost one run (about 15 minutes). Before adding a part, the names to be used have to be looked for in the script.
- **A restart that is by design was judged as a failure.** When the DDL of the load invalidates the snapshot five times in a row, the first start starts again with a transient error (Step 3). The first check demanded that the number of restarts be 0. Now only restarts for that reason are allowed, and their number is written in the result line.
- **A check of the script was tied to a number in the log** ("each of the 5 times"). The number of attempts is a constant of the code. It was changed to a part of the text without the constant.

## After Step 7: the CI failures of `kafka-sink` and `kafka-faults` — a request while the pipeline commits (2026-12-25)

In the commit of Step 7 (`a476d04`) the two Kafka jobs of CI failed. Both failed in the part `snapshot` added in Step 7; one is a defect, the other a fault of the check.

### Defect: `cdc snapshot` fails when the pipeline commits after the position was read and before the sink is opened

`KafkaConnector::request` reads the start state (`inspect`) and opens the sink. Opening a Kafka sink reads the position again after obtaining the producer, compares it with the position `inspect` saw, and gives a transient error when they differ ("the sink's position moved from … to … before this sink was opened"). In the pipeline this error leads to a restart, but `cdc snapshot` is a command that runs once and ends, so it ended with an error. In CI one advance of the position while the source was quiet (idle advance) came in between (from 0/8F669C0 to 0/8F66A00).

What was fixed: when the opening fails with a transient error, the start state is read again and the sink opened again (`REQUEST_ATTEMPTS`, up to 5 times). An opening that failed has obtained the producer too, so the pipeline that was running cannot commit after it, and the position read next stays as it is. Opening the development sink does not compare the position, so `PgConnector::request` does not have this case.

The case that is left: a pipeline whose producer was taken away starts again with a transient error and not as `superseded`, because before the request is committed the owner of the sink is still itself (after about 1 second). When that restart opens the sink before the request is committed, it takes the producer away from the request. The request either wins within its number of attempts or ends with an error. A request that ended with an error has recorded nothing, so it can be run again.

### Fault of the check: run 2 ended before the slot

`snapshot` of `make kafka-sink` makes the first start while run 2 of the load goes on. After the regression the load had been reduced (4 sessions, 200), and with the pause of 20 ms between transactions run 2 takes about 4 seconds. In CI opening the Kafka sink and creating the slot took longer than that, so the whole of run 2 was before the snapshot (`0 of 635 transactions in the stream`). The pause was raised to 100 ms (`SNAP_PAUSE_MS`). Running the reduced load once locally could not show how much margin there is on a slow machine.

### What was verified

- **Reproduction**: in `snapshot` of `make kafka-faults` the source is now written to all the time while the request is made. With code that does not open again (`REQUEST_ATTEMPTS = 1`) the request failed with the same error. With the fixed code it passed, and the request opened the sink 2 times (the number is written in the result line).
- `make kafka-sink ONLY="snapshot"`: with a pause of 100 ms, 542 of the 635 of run 2 were in the stream.
- `make check`.

### What was not run

- The case in which the restart of the pipeline whose producer was taken away opens the sink before the request was not made.
- CI runs the whole of `make kafka-sink` and `make kafka-faults`.

## After Step 7: review of the snapshot code of the Kafka sink (2026-12-25)

The code of Step 7 and the fix above were given to read to an agent that had not written them (reading only, nothing run). It found two things, and both were fixed. In the other areas (whether the record of the progress and the events are in one transaction, whether the state in memory changes only after the commit, whether the `floor` exception makes duplicates, how the end of a topic is judged, `verifier kafka`) nothing was found.

### Defect: the commit of the request was outside the range that is tried again

The fix above repeated only the opening of the sink. A pipeline whose producer was taken away sees its own name in the sink until the request is committed, so it starts again with a transient error. When the moment at which that pipeline obtains the producer is between the opening of the request (the owner record) and the commit of the request, the pipeline sees another owner and ends as `superseded`, and the request has lost its producer and fails to commit. The result is a state in which the request is not recorded and no pipeline is running. This was worse than what is written in "The case that is left" above. It can be run again, but the operator learns of it only from one line of error.

What was fixed: the opening and the recording of the request are tried again together. After the request has opened the sink once, the owner of the sink is the request itself, so opening again is allowed.

### What may be a defect: a topic the broker reported with an error was read as a topic that does not exist

The function that asks for the end of a topic (`ends` in `reader.rs`) answered "does not exist" for a topic with an error in its metadata. A missing snapshot topic means "there is no record of snapshots" (a sink initialised before snapshots), so when the broker answers with an error for that topic right after a restart, the pipeline could go on to the stream without reading the tables that are `pending`. Whether a real broker answers with such an error for a topic that exists could not be verified. An error other than "unknown topic" was changed into a transient error.

### What was verified

It was run in a separate working tree (so as not to change the executables of the runs per PostgreSQL version while those were going on).

- `make check`.
- `make kafka-faults ONLY="snapshot"`: passed. The request opened the sink 2 times.
- `make kafka-sink ONLY="contract new setup events crash snapshot"`: passed.
- CI (temporary branch `v0.7-step7-review`, run 51652559743): six jobs passed.

### What was not run

- There is no test that makes the order of either case. The first depends on the order of three processes, and for the second no way was found to make the broker answer with that error. The fixed code is on a path the existing checks pass through.

### Mistakes

- **While fixing the CI failure, the next stage of the same race was written down as "the case that is left" and passed over.** The consequence was not followed to its end, so only "the request ends with an error" was written; that the pipeline ends as well was found by the review.
- **The snapshot damage of `verifier-check` was written as ten kinds.** There are nine (two checks without damage were counted instead of being left out). The commit message of Step 7 still says ten. The documents were corrected.

## Step 8: PostgreSQL 15–19, CI, documents (2026-12-25)

This is the Step of completion conditions 15 and 16. `make versions` now runs the snapshot check too for each version, and CI has a job `snapshot`. On the five versions all four checks (20 in all) passed. In the first run two versions failed, and both were faults of the check script.

### What was done

- `scripts/versions.sh`: `snapshot` (`make snapshot`) was added to the list of checks.
- CI: the seventh job `snapshot` (`make snapshot`, limit 40 minutes, leaves `target/snapshot-logs` when it fails).
- The README, `CLAUDE.md`, the spec and the plan were brought to the state after the end of Phase 7. One agent looked for the differences between the documents and the code (reading only). Rule 5 of chapter 1 and 3.5 of the spec still said "if the connection is alive, from after the finished chunks" (changed in Step 5).

### Two faults of the checks

- **PostgreSQL 19 writes the position `0/0` as `0/00000000`.** `rows` of `snapshot.sh` compared the position of the sink with the string `0/0`. It was changed so that the server compares (`end_lsn = '0/0'`). PostgreSQL 19 changed the output format of `pg_lsn`; the pipeline handles positions as numbers, so it is not affected. The same comparison in `kafka-sink.sh` reads the output of `verifier kafka position` (the pipeline's format), so it stays as it is.
- **`i7` sometimes measured the WAL written by the first start as 6,176 bytes** (the first run on PostgreSQL 16, and 3 of 10 repetitions after it). The start of the measurement was taken from `pg_current_wal_lsn()` (the written position), and that position can be in the middle of a record written by the statements before. Reading the range with `pg_waldump` showed that what was really written was two `RUNNING_XACTS` (112 bytes), and the rest was the remainder of an earlier record that continued over a page (`first record is after 0/21AE000, at 0/21AF7B0, skipping over 6064 bytes`). The start and the end were changed to `pg_current_wal_insert_lsn()` (the position at which the next record goes in), and the kinds and number of the records are now written in the result line. The measured value of condition 9 (112 bytes, two slots) did not change.

### What was verified

- `make versions` (the whole, 2 hours 1 minute): on 15, 16, 17, 18, 19 `verifier-check`, the shortened `verify`, `faults` and `snapshot` all passed. About 24 minutes for one version.
- `i7` alone ten times on PostgreSQL 16: after the fix it passed all 10 times (`112 bytes of WAL (two slots created: Standby:RUNNING_XACTS x2)`). Before the fix it failed in the first run of `make versions`, and in 3 of 10 repetitions of `i7` alone.
- CI: six jobs passed on `685a148` and on the changes of the review (`227b063`, a temporary branch). The first run that contained the job `snapshot` (the commit of this Step) failed in that job ("After Step 8" below), and with the fix, `11d8e86`, seven jobs passed.

### Completion conditions

| # | Condition | Step that verified it |
|---:|---|---|
| 1 | The path that uses no snapshot | the regression of every Step and CI. The shortened `verify` and `faults` on five versions in this Step |
| 2 | Simulation | 2, 6, 7 (20,000 seeds) |
| 3, 5, 9, 12 | Existing rows, order, what is written to the source, schema versions | 3. Five versions in this Step |
| 4 | Updates and deletes during the snapshot, both sinks | 5 (development sink), 7 (Kafka) |
| 6, 7, 10 | No duplicates, position, going on | 5 |
| 8, 14 | Memory, measurement | 4 |
| 11 | Repeated snapshot | 6, 7 (Kafka) |
| 13 | Detection of damage | 7 |
| 15 | PostgreSQL 15–19 | 8 |
| 16 | CI | 8 |

### What was not run

- The Kafka path (`make kafka-sink`, `make kafka-faults`) was run on PostgreSQL 17 only. `make versions` has no Kafka check.
- `make snapshot-faults` and `make snapshot-bench` were run on 17 only, in Steps 5 and 4.
- `make verify` at its full length (1 million rows, 10 minutes idle) was not run in Phase 7. CI and this Step ran the shortened one.
- Combinations in which the source and the sink have different versions.

### Mistakes

- **A check relied on the server's output format** (`0/0`). This did not show before it was run on five versions.
- **There was a check with a wrong reference point of its measurement since Step 3.** Its margin (4,096 bytes) was large, so it mostly passed, and the occasional failure came out for the first time when several versions were run in this Step. The "112 bytes" of Step 3 was the right value, but the passing of that check did not confirm that value.

## After Step 8: the first run of the CI job `snapshot` failed (2026-12-25)

In the commit of Step 8 (`e9a2c9c`) the new job `snapshot` failed in `again` (`the record of snapshots (tables, done, positions) is: 7 2 1`). The other six jobs passed. It is a fault of the check.

`caught_up` of `snapshot.sh` waits until the position of the sink reaches the end of the source's WAL. The first start records the position of the slot in the sink before it reads the tables, so when the source is quiet that condition is already true while the tables are being read. The first start of `again` did not wait for `snapshot done` and read the record right after `caught_up`. In CI this was when two of the seven tables were done. The starts that read the tables asked for again (four places in the same part, one in `crash`) used the same condition: the position of a sink that is in use is already there.

What was fixed: `caught_up` also demands that there is no table that is `pending` or `copying`.

### What was verified

- `make snapshot`: passed.
- It was reproduced by delaying the first start (`CDC_SNAPSHOT_TEST_PAUSE_MS=3000 make snapshot ONLY=again`). The script before the fix fails (it is in the middle of the snapshot, so the temporary slot is still there), and the fixed script passes.

### Mistakes

- **A check that had passed dozens of times locally did not have the condition it has to wait for.** On a fast machine the seven tables are done within 1 second, so the snapshot had ended before the first look of `caught_up`. When `again` was written in Step 6, it was not checked why the other parts first wait for `snapshot done`. It showed in the first run as a CI job: running it on a slow machine was the way to find this kind of fault, and it should have been put into CI in Step 6.

## After the PR of Phase 7: one of two CI runs of the same commit failed (2026-12-25)

For the commit that opened PR #9 (`0455842`, which changed only one line of the record of results) CI ran twice (push and pull_request). On the pull_request side seven jobs passed; on the push side `kafka-faults` and `snapshot` failed. Both came not from the code of this Phase but from the behaviour of the servers, and one shows a defect that has been there since Phase 6.

### Defect (not fixed): a broker that was killed came up again and completed a transaction without its markers

At the moment when `servers` of `kafka-faults` `kill`ed the broker, a commit of the pipeline was in progress. The `verifier kafka` at the end reported `duplicated=22 position_back=1`. The order was verified from the broker's log and the dump of `__transaction_state` (left by the failed job).

1. 22:15:26.525: the coordinator recorded that transaction as `PrepareCommit` (it was decided to commit). Right after that the broker died.
2. 22:15:44.615: the log of the broker that came up again. `Couldn't find leader endpoint for partitions Set(faults.public.load_r3_s1-1, faults.public.orders-0, faults.checkpoint-0) while trying to send transaction markers for pg-row-cdc.faults, these partitions are likely deleted already and hence can be skipped`. The broker had not read all its metadata yet, so it did not find the leaders of the partitions, took those partitions for deleted, and recorded the transaction as `CompleteCommit` **without writing the markers** (22:15:44.618).
3. In the three partitions the records of that transaction remained unfinished. A consumer that reads only committed records stops there.
4. 22:15:50: the pipeline, which had not received the answer to its commit, started again. The position it read from the position topic was the one before that transaction (0/1FC5400). The position the opening read again after obtaining the producer was the same. The opening relies on "when the producer has been obtained, the transaction before it is finished" (v0.6-spec, P2), but here it was finished only at the coordinator.
5. The new producer (the same producer ID) wrote the owner record and the transactions received again, and committed. Its marker also finished the earlier records that had remained in the same partitions (a partition sees one open transaction per producer ID). So the earlier position record (0/1FC60A8) appeared as committed before the new owner record (0/1FC5400), and 22 events are there twice.

No event was lost. But when, in the same state, the next transaction ends not with a commit but with an abort, the records that had remained are aborted in that partition only. The partition of the position record and the partitions of the events can have different outcomes, and with some combinations events are lost. In this run the same log line was there once at 22:15:17 too (a restart of the broker); that time the pipeline did not start again and committed the next transaction, so it left no trace.

**Why it was not fixed.** The client can notice that a marker is missing (the end it read when opening and the offset of its own first record differ). But there are only two things it can do after noticing, and neither is right: if it aborts its own transaction, the remaining position record is aborted too, so the position is right but the events are still written twice; if it commits, it is as now. There is no way to write the marker in the broker's place. It comes from the condition of Phase 6 of one broker without replication (chapter 6 of `v0.6-spec.md`); with several brokers the coordinator and the leader of the partition do not die together. It was written in chapter 6 of `v0.6-spec.md` and chapter 6 of `v0.7-spec.md`. The check was not loosened: when this case comes again, `kafka-faults` fails.

Frequency so far: the first among the `kafka-faults` runs of CI since Phase 6. It has never appeared locally.

### PostgreSQL: the case in which the WAL of the slot cannot be decoded came four times in a row

`load` of the job `snapshot` failed four times in a row with `could not map filenumber "base/16384/…" to relation OID` (the limit of the number of times it is run again). It is an error the pipeline's stream received from the server. It is the same error that Step 3 recorded as "a few times in 100 with a slot created during load and DDL", and the cause is still not known. But "a few times" was a local figure. The load is determined by its seed and is the same every time, and we take it that on a slow machine the slot was created at the same point every time, so the same result was repeated (the other run of the same commit passed at the first attempt). Each further attempt now delays the first start by one more second. Whether this makes it less frequent will be known only when more CI runs have accumulated.

When this error occurs on a real source, the pipeline cannot go on with that slot. It was written in chapter 6 of `v0.7-spec.md`.

### What was verified

- The order above was read in the broker's log, the transaction records and the pipeline's log (`kafka-faults-logs` of run 51676295041).
- It was not reproduced. `servers` already kills the broker in the middle of a commit, and for the markers to be missing the coordinator has to process that transaction before the broker that came up again has read its metadata.

### Addition: in one of the two runs of `e255a1c` `snapshot` failed again (a fault of the check)

`FAIL  load: the pipeline restarted`. The DDL of the load invalidated the snapshot five times in a row, and the first start started again as designed. When the same check of `kafka-sink.sh` was changed in Step 7 (the second of that Step's "Mistakes"), it was not seen that the same demand (0 restarts) remained in `load` of `snapshot.sh`. Only restarts for that reason are allowed now, and their number is written in the result line. `make snapshot ONLY=load` passed.

The new CI job `snapshot` has run six times so far and failed three times. Of the three, two were faults of the check (the waiting of `again`, the judgement of restarts in `load`) and one was the decoding error of the source server. Both faults of the check were orders of events that do not occur on the fast local machine.
