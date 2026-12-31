# v0.9 (Phase 9) development log

English | [한국어](dev-log-v0.9-kr.md)

The spec is `v0.9-spec.md`. For each finished step this records what was done, what differs from the spec, what was verified, what was not run, and mistakes. The result lines are in `results-v0.9.md`.

## Step 1: the spec settled, prechecks, fixes left over from Phase 8 (2026-12-25)

### What was done

- `notes/v0.9-spec.md`. The 12 decisions were made as proposed. The three that take the machine and time (place and length of the long run, place of the measurements) were asked separately and decided: on this machine, 72 hours in total, resumable.
- **A superseded pipeline ends also when it cannot reach the source** (`failover-report.md` 6.3). `inspect` of the two connectors (`apps/cdc/src/connector.rs`, `kafka.rs`) checks the owner of the sink before it connects to the source. Before, connecting to the source came first, so a process whose way to the source was cut only gave up reading the start state every 10 seconds and did not learn that it had been superseded.
  - The warning that reports the WAL held by the source when the sink could not be connected to (`the source keeps the WAL`) needs a connection to the source. Because the order changed, the connection to the source is tried at that point in this case.
- **The disconnection of the source was put into the simulation** (`cdc-testkit`). `Plan::cut_at`: from that call to the end of that life all calls to the source (stream, snapshot, connecting) fail with a transient error, while the sink answers. In one of four seeds it is placed within 30 calls before or after the time at which another pipeline opens the sink. The property: a pipeline that was superseded after it opened the sink and cannot reach the source ends as `superseded` (if it had already caught up, it simply ends). The order in the fake connector was made the same as in the real ones (check of the owner, then the source).
- **The error text of `cdc snapshot`** (`failover-report.md` 4.1). `may_ask` refused "the position is 0" and "there is no slot" with one sentence; the two were separated. When the sink has a position and there is no slot, it says "there is no slot and the sink has a position. A snapshot cannot continue it either. A new sink is needed". The text for a sink that never started is unchanged (`snapshot.sh`, `kafka-sink.sh` and `ops.sh` read it).

- **Prechecks Q1, Q2, Q3 and Q5** were run and their results written into 8.1 of the spec. Q2, Q3 and Q5 were run side by side by three agents, each with its own containers and ports; the scripts and the reports in English are in `experiments/v09-precheck/`. Q4 and Q6 are answered by the run of Step 6.

### What differs from the spec

- The two fixes: nothing.
- The prechecks changed the design in two places (the spec was corrected).
  - 3.5: when two of three combined brokers are taken down, the controller quorum is lost with them, so `NotEnoughReplicas` does not appear and requests time out. The expectation of that run was corrected, and a run that takes down one broker with a topic of `min.insync.replicas=3` was added.
  - 3.6: with a PostgreSQL sink whose data and WAL are on one file system, a full disk does not make the commit fail; the server goes down with a PANIC. The expectation was split into two cases.

### What was verified

- With the fake connector as it was before the order was changed, the new property was violated in 131 of 2,000 seeds (all: "it did not end and went on until the stop request"). After the change 20,000 seeds passed.
- `make check`, `make sim` (5,000 seeds).
- Real servers: `experiments/failover/run.sh cut` (the network of the first process to the source is cut with Toxiproxy and the second one started, `wal_sender_timeout=10s`, twice). The first process ended as `superseded` 0.5–0.8 seconds after it lost the stream (exit code 1). In the same run of Phase 8 it did not end (`superseded_s=never ended_by_itself=no`).
- The unit test of `may_ask` (three cases).
- Real servers: `experiments/failover/run.sh resnap`. On the promoted server (no slot), `cdc snapshot --all` after the timeline record of the sink was corrected by hand is refused with the new text. The results of the other steps are the same as in the run of Phase 8 (`ALL PASS`).

- The scripts of the prechecks were only looked through for what they run and for content that must not be put into the repository; they were not run again. The result lines in the reports come from the agents' runs. It was verified that their containers were gone afterwards.

### What was not run

- Of the prechecks: there is no run in which this project's pipeline (librdkafka, tokio-postgres) was connected to three brokers or to a full disk (the work of Step 4 and Step 5). Releases other than PostgreSQL 17, and an arrangement in which Debezium is given an existing publication and a replication role, were not run either.
- `cut` was not run with the Kafka sink (the experiment uses the PostgreSQL sink only). The order in the Kafka connector was changed in the code only; the Kafka-like sink of the simulation uses the same fake connector.
- `cut` with `wal_sender_timeout=60s`.

### Mistakes

- When the new property was first put into the simulation, 3 of 5,000 seeds failed. It was not a defect of the pipeline: a pipeline that is superseded in the middle of a large transaction first stores the rows that are in the mailbox and learns of it at the commit. The stop request of that life was placed 300 calls after the disconnection, and it came before that. It was moved back to 3,000 calls.

## Step 2: measurement by stage and the report (2026-12-25)

### What was done

- **Stage times** (`cdc_core::Stage`, `Measured::Stage`, `cdc_core::Stages`). With `Settings::stage_times` (`CDC_STAGE_TIMES=1`, `pipeline.stage_times`; off by default) the two actors of the engine measure the time of each thing they wait for (`source`, `mailbox`, `write`, `commit`, `drain`, `close`, `prepare`, `shut`; `tokio::time`), and the source and the two sinks measure the parts inside (`decode`, `encode`, `exchange`, `finish`; `std::time::Instant`). When it is off no clock is read.
- **Where it is given out.** `cdc_stage_seconds_total{stage}` and `cdc_stage_measurements_total{stage}` of `/metrics` (only when something was measured), and one log line `stages` when a phase is left and at the end (`Counting::lap` of `apps/cdc/src/admin.rs`).
- **`make stages`** (`scripts/stages.sh`): four loads, two sinks, round trip times 0 and 20 ms. `PROFILE=seconds` samples each run with `/usr/bin/sample`, and `STAGE_TIMES=0` gives only the time of a run without the measurement.
- **`make online-bench`** (`scripts/online-bench.sh`): the time and memory of `verifier state --online` on a large table and how long `xmin` is held.
- **Report**: "Where the time goes" of `measurement.md`.
- `scripts/broker.sh` also removes the anonymous volume when it removes the broker (`docker rm -f -v`; reported by precheck Q2).

### What differs from the spec

- **There are twelve stages, not five.** The five of 3.2 (receiving and parsing, waiting for the channel, encoding, writing to the sink, commit) did not account for all the time of the actors. In the first run only 39% was accounted for with the snapshot of the Kafka sink, and 55% with the single-row load. What was missing was not work but the beginning and the end: the preparation of the snapshot (the time for opening the sink, creating the slot and taking the snapshot), the time for closing the sink, the time in which the receiving side stops reading and waits for the sink side, and the time for closing the source (up to 1 second, because the client reports the last position at its own interval). These were added as stages, and they are left out when throughput is looked at.
- **"Time waited and time worked" of `Source::next` were not separated.** Only parsing (`decode`) is measured separately, and the rest counts as time waited for the source. The receiving side was not the bottleneck with any load, so there was no reason to divide it further.
- **The engine's stages are measured by the engine with `tokio::time`** (decision 5 says "the source and the sinks measure with the wall clock"). Only the actor knows the time an actor waited. In the simulation the measurement is not switched on.
- **The in-memory implementations of the simulation hand over nothing, instead of handing over 0** (`Stages` is empty).
- **The cost of the measurement when it is on (condition 4) is within the error with `make bench`, but with the single-row backlog of `make kafka-bench` the side with it on was slower in all five pairs** (0.07–0.83 seconds). It is recorded under "What was not run" below. The wording of condition 4 (`make bench`) is met.
- **The conclusion of decision 6: no lighter comparison is made.** The full comparison of 10 million rows took 58.3 seconds, and `verifier` used 9 MB of memory.
- **The subject of Step 3** is none of the four candidates of 3.3 but the default of an existing setting (`CDC_SINK_INSERT_ROWS`). Its purpose is the same as that of the second candidate of 3.3 (sending on without waiting for the answer).

### What was verified

- In all 16 runs of `make stages` the sum of the stages is 90–99% of the time of the receiving side and 97–101% of the time of the sink side.
- `make check`, `make sim` (5,000 seeds) passed.
- A unit test of `admin.rs`: the order of `cdc_core::Stage` and the names of `cdc_telemetry::STAGES` agree.
- With the measurement on and off: `make bench` three times each, `make kafka-bench` three times each and twice each with a large backlog, `cdc --once` twice each.
- Six CPU profiles (two sinks × large transaction, wide rows, snapshot).
- `make online-bench`: 10 million rows, `missing=0 extra=0 different=0`.

### What was not run

- **The cause why the single-row backlog becomes slower with the measurement on in the continuous run of the Kafka path.** The code of the stages has only a few clock reads and two atomic additions for each row, and there is no difference with `cdc --once` of the same load and with the large transaction. It was not searched for further. The measurement is off by default.
- Each combination was run only once. The round trip times are 0 and 20 ms only.
- The simulation with the stage measurement on, other PostgreSQL releases, several partitions in Kafka.
- Following the call trees of the profiles to divide allocations and copies by caller.
- After the changes of this step the existing checks that use a database (`make verify`, `make faults`, `make snapshot`, `make ops`, `make kafka-sink`, `make kafka-faults`) were not run locally. The only change on the path with the measurement off is that `begin()` returns `None`. CI runs them.

### Mistakes

- At first there were only four stages (source, mailbox, write, commit), and it was assumed that "the sum accounts for the time". A small run of the PostgreSQL sink, where only 7–8% was accounted for, showed that this was wrong: 5,000 events were stored in 0.08 seconds and closing the source took 0.94 seconds.
- In the meantime the stable Rust of this machine changed to 1.101.0, and `make sim` once ended without finding the compiler. It was run again and passed. All measurements were built with 1.101.0.
- The cost of the measurement was measured on the PostgreSQL path only and was about to be recorded as "no difference". When a profile showed the clock at up to 18% of the CPU, the Kafka path was measured too, and there a difference appeared.

## Step 3: improving the bottleneck (2026-12-25 – 26)

### What was done

- **The default of the number of rows the PostgreSQL sink sends at once was raised from 500 to 2,000** (`sink_postgres::INSERT_ROWS`, `CDC_SINK_INSERT_ROWS`). The structure of the code is unchanged: when that many have gathered, they are sent as one INSERT, and the next is sent after the answer.
- In `measurement.md` a table of four values (500, 1,000, 2,000, 5,000) and the reason for choosing 2,000. In the operator's document the advice to raise it where the round trip is long.
- **Trying the start of a container again** (`pg_run` of `scripts/pair.sh`, `broker_start` of `scripts/broker.sh`). In one of the two CI runs for the commit of Step 2, `ops` failed: another connection of the runner was using the broker's host port 55534 (`failed to bind host port 127.0.0.1:55534/tcp: address already in use`). The ports of this project (554xx–556xx) are within the range that Linux uses as local ports of outgoing connections (32768–60999). When the start fails it is tried again after 3 seconds (up to five times).

### What differs from the spec

- None of the four candidates of 3.3 was implemented; the default of a setting was changed instead. It saves the same time as the second candidate (sending on without waiting for the answer), and in the rules for the limit of memory and for the moment at which an error is known (as much as is sent at once) only the value changes.
- `COPY` and the encoding (not going through `serde_json::Value`) were not done, following decision 4 (one stage). The grounds were left in "Step 3: what to do" of `measurement.md`: without a round trip time, what remains on the PostgreSQL path is the server's INSERT (the subject of COPY), and what remains on the Kafka path is the encoding. It is moved to what remains in section 6 (in the document work of Step 8).

### What was verified

- The criterion for adopting it: with a round trip of 20 ms the large transaction is 2.7 times as fast, without a round trip time +26% (the target load +20% or more). No other load went down by more than 5% (the single-row load without delay was left out of the verdict, because two runs with the same value differed by 27%).
- Memory: the maximum RSS of `make bench` is 17 MB (single rows, large transaction; 16–17 MB also at 20 ms), and the snapshot with a paused sink (`make snapshot-bench ONLY=frozen`, 2 million rows) 70 MB, below the limit of 300 MB.
- `make check`, `make sim SEEDS=20000`, `make verify` (shortened run), `make faults`, `make snapshot`, `make ops`, `make verifier-check` passed.
- CI of the commit of Step 2 (`21c5670`): of the two runs, one passed with all eight jobs, in the other only `ops` failed because of the port problem above.

### What was not run

- `make kafka-sink` and `make kafka-faults` were not run locally (they do not use the PostgreSQL sink). CI runs them.
- The memory of a run that receives the stream of a large transaction with a paused sink was not measured separately (`hang` of `make verify` looks at the behaviour with a paused sink but does not measure RSS). The rows held at once are 2,000 and the channel is 1,024.
- The value with rows larger than the wide rows (about 700 bytes each). When a row has tens of kB, 2,000 rows are tens of MB: this was written into the operator's document.
- PostgreSQL 15, 16, 18, 19 (`make versions` of Step 8).
- Trying again because of a port was not run in a situation in which the port was really in use. Only the normal path was taken (`make kafka-cluster ONLY=leader KILLS=1` and later runs).

### Mistakes

- None.

## Step 4: three brokers (2026-12-26)

### What was done

- **`scripts/cluster.sh`**: a shared file that starts three nodes of Kafka 4.4.0 (KRaft, each controller and broker) with `docker run`. The default of the topics is replication 3 and `min.insync.replicas=2`, and the transaction state topic is the same. It has functions to kill a node and start it again, and to ask for the leader of a partition, the transaction coordinator (the leader of the partition of `__transaction_state`), and whether the cluster is whole (`in_sync`: three brokers are registered and no partition lacks replicas).
- **`scripts/kafka-cluster.sh` (`make kafka-cluster`)**: does six parts one after another while the load (`producer load`, with DDL and two-phase commit) runs without a pause. At the end it runs `verifier kafka` and the four comparisons (`state`, `events`, `journal`, `schemas`), and after that the snapshot part.

  | Part | What was done | What the pipeline did (run 4) |
  |---|---|---|
  | `leader` | the partition leader of the topic `orders` killed and started again, 3 times. While the node is away one new table is created | it went on. 2 restarts: a new topic could not be created (`creating a topic: … OperationTimedOut`) |
  | `coordinator` | the transaction coordinator of the pipeline in the same way, 3 times | it went on. 4 restarts (for the same reason) |
  | `two` | two of three are down for 45 seconds. Once more after the node that remains was restarted directly before | it did not end and tried again (`asking for the end of a partition: … OperationTimedOut`, `the sink did not answer commit within 30 s`). When they came back it went on |
  | `minisr` | `min.insync.replicas` raised to 3 and the leader taken down | it did not end and tried again. The reason differed from run to run: a commit that timed out, `OffsetNotAvailable` when opening again, a timeout of `asking for a topic`. When the node came back it went on |
  | `rolling` | the three nodes stopped and started in turn, 3 times | it went on. 3 restarts (`InvalidReplicationFactor`: a new topic) |
  | `snapshot` | after `cdc snapshot --all` the leader is killed while tables are being read | it read 330 tables again. 1 restart |

- **Three defects fixed** (`crates/sink-kafka`). None of them appears with one broker.
  1. **The sink could not be opened while one broker was away.** The reading in the stage that opens the sink (`read` of `reader.rs`) took the client's notice `BrokerTransportFailure` (the connection to one broker was lost) for an error and gave up reading, although the client goes on reading from the remaining brokers. In the first run there were 15 restarts in 3 kills of the leader, 14 of them for this reason, and the sink was not opened until the broker came back. `BrokerTransportFailure`, `AllBrokersDown` and `Resolve` are passed over and left to the time limit of the reading.
  2. **The process ended on "Unknown topic or partition" inside a transaction.** The request that adds a partition of a topic just created to the transaction was refused by a coordinator that had just come back, because it did not know the topic yet (300 ms after the topic was created). This code was classified as a permanent error. All topics the sink writes to are ones that it asked the broker for or created, so inside a transaction and in a commit it is classified as a transient error (`failed_for_listed`, the classification already used since Phase 7 where the end of a partition is asked for).
  3. **The process ended on "Invalid replication factor" for a new topic.** When a new table appears while one broker is down, a topic with replication 3 cannot be created with two brokers. In a sink that is writing it is classified as a transient error (the sink's own topics were created with the same replication, so the cluster had that number of brokers). In `cdc setup sink` it remains fatal: it means that the setting is larger than the cluster. The replication was put into the error text.
- **A ninth job `kafka-cluster` in CI** (`make kafka-cluster KILLS=1 ROLLS=1`: each fault once).
- `kafka-cluster.sh` and `disk-full.sh` use binaries built before with `BIN=dir` (so that `target/debug` can be built again during a long run).

### Completion condition 7: error codes whose classification was corrected

| Code | Where | Before | After |
|---|---|---|---|
| `BrokerTransportFailure`, `AllBrokersDown`, `Resolve` | reading when the sink is opened | reading given up (transient error, restart) | passed over, reading goes on |
| `UNKNOWN_TOPIC_OR_PART` (`UnknownTopic`, `UnknownPartition`) | writing inside a transaction, and commit | fatal | transient |
| `InvalidReplicationFactor` | when a sink that is writing creates the topic of a table | fatal | transient |

All other errors that the pipeline saw while leaders and coordinators changed were already classified as transient: `OperationTimedOut`, `OffsetNotAvailable`, `CONCURRENT_TRANSACTIONS`, `DestroyBroker`, and the engine giving up a sink call at its time limit (30 seconds). `NotLeaderOrFollower`, `NOT_ENOUGH_REPLICAS` and `COORDINATOR_LOAD_IN_PROGRESS` did not appear as the reason of a restart: the client (librdkafka) sends again internally (`NOT_ENOUGH_REPLICAS` has 0 lines in the log of the run with only `minisr`; `Coordinator load in progress: retrying` is seen as a warning line of the client).

### Completion condition 8: the broker defect of Phase 7

The defect in which a killed broker recorded a transaction as complete without its markers (one broker, no replication, once in CI) **did not appear on three brokers.** In the runs that got to the comparison at the end, brokers were killed 43 times (run 4: 13 times, repetition 2: 15 times the leader and 15 times the coordinator). All were under load, and `duplicated` and `position_back` of `verifier kafka` were 0. With the 1 of the separate run of the `min.insync.replicas=3` part it is 44.

What this number says is limited. On one broker too this defect appeared once in dozens of runs, so 0 in 44 is no ground for "it does not happen on three". From the cause (a broker that was started again cannot find the leaders of the partitions yet and takes them for deleted) it is only presumed that a cluster with replication does not have the same path, because another broker takes over the leadership. The documents are corrected to "a defect seen on one broker without replication. On three it did not appear in 44 kills". The long run of Step 6 kills one broker in each cycle, so the number grows.

### What differs from the spec

- **The first line of 3.5 ("the flow of `make kafka-sink` on three brokers") does not mean that that script was run on three.** What `kafka-cluster.sh` does on three is the initialisation of the sink, the load with DDL, the four comparisons and the snapshot (`cdc snapshot --all`). The contract tests, the crash points, the batch limit, the new topics on a slow broker and the detection of damage of `make kafka-sink` ran on one broker only.
- **With `min.insync.replicas=3` the pipeline does not see `NOT_ENOUGH_REPLICAS`.** 3.5 said "the broker refuses with `NOT_ENOUGH_REPLICAS`. The commit fails". The broker does answer that, but the client sends again, so to the pipeline it looks like a commit that exceeded the time limit of a sink call (30 seconds), and when opening again the answer is that the end of the partition cannot be known (`OffsetNotAvailable`: replicas are lacking and the high watermark cannot advance). The result (it waits, and goes on when the broker comes back) is the same. The setting was changed as the default of the brokers, not for each topic (`--entity-default`).
- **The second case of "two brokers are taken down"** (the node that remains was restarted directly before): in the precheck (Q2) this is the case in which the Java producer waited silently for more than 7 minutes. The pipeline, which uses librdkafka, gave up a call once or twice in 45 seconds and restarted: it does not wait silently.
- **While one broker is away the topic of a new table cannot be created** (Kafka's rule). This was not in 3.5. The pipeline waits at the change of that table with repeated restarts, and meanwhile the changes of the other tables are not delivered either (because commits follow the order of the source transactions). It was written into the operator's document. A way to create the topic with fewer brokers than the replication (naming the replica assignment) was not put in.
- `rolling` is `docker restart -t 30` (an orderly end), not a kill.

### What was verified

- The complete `make kafka-cluster` passed (run 4, about 32 minutes). The three runs before it failed because of the three defects above (and one defect of the script); each time one was fixed the next appeared.
- A run with 30 kills passed (repetition 2).
- `cargo test -p sink-kafka` (one unit test of the classification added), `cargo clippy --workspace --all-targets -- -D warnings`.
- After the fixes `make check`, `make kafka-sink` (49 PASS lines) and `make kafka-faults BIG_ROWS=100000` (17 PASS lines) passed. `make sim` was not run: the engine was not changed (only the 200 seeds of `make check`).

### What was not run

- A cluster with controllers and brokers separated, five brokers, several availability zones, `unclean.leader.election.enable=true`, rack awareness.
- A network partition (the brokers cannot reach each other but can reach the client). Only processes were ended, without a proxy.
- TLS and SASL on three brokers (`make ops ONLY=ktls` is one broker).
- The **first start** of a snapshot during a broker fault (only reading again was done).
- Defects 2 and 3 were fixed after they appeared in a run. Whether the same situation occurred again in the runs after the fix is verified for defect 3 only (3 restarts with `InvalidReplicationFactor` in `rolling` of run 4, and it did not end). Defect 2 (the coordinator does not know a new topic) depends on the timing, and it was not verified whether that answer came in run 4 and repetition 2. The unit test looks at the classification only.
- `verifier kafka` makes a new consumer for each topic. With 773 topics it took about 17 minutes: the comparison of a sink with many tables is slow. It was not fixed.

### Mistakes

- When `min.insync.replicas` was to be set back, the attempt was to delete the setting of the broker default. Kafka 4.x does not allow deleting `min.insync.replicas` at cluster level when ELR (eligible leader replicas) is on: it is set to 2 again.
- In the first attempt of the repetition run the heap of the brokers (512 MB) was not enough. Each run of the load makes eight tables, and each table a topic (3 partitions, replication 3), so after 101 runs there were 713 topics. It is a limit of the test environment and not a defect of the pipeline, but a run of 49 minutes ended without a comparison. The relation between the number of partitions and the heap was written into the operator's document.
- The log directory of a failed run (`target/kafka-cluster-logs`) is deleted by the next run. When the logs of run 4 were wanted to see what the broker answered in `minisr`, they were already gone, so only that part was run again.

## Step 5: lack of disk space (2026-12-26)

### What was done

- **`scripts/disk-full.sh` (`make disk-full`).** The data of a server are put on a tmpfs of a fixed size, a file filled with 0 leaves only a few MB, and the load fills the rest. Emptying that file is what an operator does to make space. So that the tmpfs stays when the server ends, the first process of the container is a shell that runs the server again (the method of precheck Q3). Six parts:

  | Part | What becomes full | What the server did | What the pipeline did |
  |---|---|---|---|
  | `slot` | the source's WAL, `max_slot_wal_keep_size=32MB` | it invalidated the slot | `cdc status --max-lag-bytes` warned before that (exit code 1). A start after it is refused |
  | `wal` | the source's WAL, no limit | it ended with `PANIC: could not write to file "pg_wal/xlogtemp…"` | `cdc status` warned before that. A pipeline started while the server was away only kept trying (it does not end). When space was made and the server started again it stored everything, and the WAL of the slot went from 54 MB to 0 MB |
  | `sink` | the sink's data and WAL (one file system) | `ERROR: could not extend file …: No space left on device` (53100). The server stayed up | it repeated restarts. When there was space it went on |
  | `sinkdata` | the sink's data (WAL on another file system) | the same | the same |
  | `sinkwal` | the file system of the sink's WAL | it ended with `PANIC` | it tried the lost connection again. When space was made and the server started again it went on |
  | `broker` | the broker's log directory | the broker ended | it tried again. When space was made and the broker started again it went on |

  After there is space, the comparison is made with `verifier state` (for Kafka after `verifier kafka`): `missing=0 extra=0 different=0` in all six parts, and `duplicated=0` for Kafka.
- **SQLSTATE 53100 (disk_full) was classified as a transient error** (`transient_state` of `sink-postgres` and `source-postgres`). Before the fix the pipeline ended when the data disk of the sink was full: this was verified by running the same part with the binary from before the fix (`results-v0.9.md`). The `PANIC` that a server unable to write its WAL sends just before it ends comes with the same code.
- The cases that the disk of the source's WAL, of a PostgreSQL sink and of a broker is full were added to the procedures of the operator's document (section 5).

### What differs from the spec

- **3.6 said "when data and WAL are on one file system the sink server goes down with a PANIC", but in this run the error that a table file could not be extended (53100) came first, and the server stayed up.** Which comes first depends on whether the remaining space runs out when a new WAL segment is made or when a table is extended. `one` of the precheck (Q3) was a case in which a large transaction was put into a server without a slot and the WAL filled up first. The case in which the server ends was made with a part that fills the file system of the WAL separately (`sinkwal`). The sink therefore has three cases, not two.
- `slot` does not fill the disk: the meaning of that setting is that the limit (`max_slot_wal_keep_size`) comes before the disk.
- The amount of WAL that gathers in the source was recorded as `behind_bytes` of `the source keeps the WAL` (4–6 MB). It is small because the load was put in one transaction at a time after the sink had followed: the length of the outage and the amount of writing determine how much gathers.

### What was verified

- The complete `make disk-full` passed (6 minutes 42 seconds). The three failed runs were problems of the script (Mistakes).
- `cargo test -p sink-postgres -p source-postgres` (one unit test of the classification added), `cargo clippy --workspace --all-targets -- -D warnings`.

### What was not run

- A real disk. A tmpfs gives the same error when it is full (`ENOSPC`), but the process of becoming slower and then full, and the reserved space of a file system, are different.
- The case that only the data directory of the source is full (WAL on another file system). The precheck (`data` of Q3) saw that writes of the application are refused with 53100 and the server stays up. The pipeline does not write to the source, so it is expected to go on reading, but this was not run.
- The case that the disk of only one of three Kafka brokers is full (considered the same as "one broker is away" of Step 4), several log directories (JBOD).
- The case that the sink's disk becomes full while a snapshot is read.
- PostgreSQL 15, 16, 18, 19. It was not put into CI (decision 9).

### Mistakes

- The first verdict of the part `wal` looked whether the size of `pg_wal` had gone down. The server also keeps segments it has no use for, up to `min_wal_size` (80 MB), and uses them again, so the size does not go down. It was corrected to the amount held by the slot (`pg_current_wal_lsn() - restart_lsn`).
- When `sinkwal` was added, the data disk of the sink was given 400 MB, and the work database of the comparing `verifier` (in the same server) did not fit. It was a failure of the checking side, not of the pipeline.
- The classification of 53100 was corrected first, before the failure had been verified with a run from before the correction. The build from before the correction was still in `target/debug`, so the failure could be verified with a copy of it.


## Step 6: the long run (2026-12-26)

The 6-hour run passed: 14 cycles, 21,939 seconds, the comparisons of all cycles passed, 0 lost and duplicated. The 72-hour run was not made in this phase and was moved to the end of Phase 10 ("72-hour run moved to Phase 10" at the end of this log).

### What was done

- **`scripts/soak.sh` (`make soak`).** Two pipelines read one source with one slot each: A is a PostgreSQL sink, B a Kafka sink on three brokers (3 partitions, replication 3). Both connect to the source through Toxiproxy, and A also to the sink.
- **One cycle.** While the load runs (`producer load`: 4 sessions, DDL, two-phase commit, eight new tables in each run), in this order: a comparison while the source is written to (both sinks), a restart of the source, a restart of the PostgreSQL sink, a kill of the broker that is a partition leader (started again after 30 seconds), a slow network (200 ms, 30 seconds), the way to the source cut (40 seconds), the way to the sink cut (40 seconds), a comparison while the source is written to. Between the faults there are 60 seconds in which only the load runs. When the load has ended, it waits until both sinks have reached the end of the source, records the resources in one line (`RESOURCE`), and makes all comparisons on both sinks: `state`, `journal`, `schemas`, `snapshot`, and for Kafka the same after `verifier kafka`. `events` (the comparison change by change) is made on one sink in each cycle (the reference slot can be read only once; A in odd cycles, B in even ones).
- **The life of a sink is six cycles.** After that everything is thrown away, and it begins again from the first start (snapshot) on a source with a load written before the slot. In the first two cycles of a life both pipelines are ended with `kill -9`, and at the end of the cycle one table is requested again with `cdc snapshot public.orders` (while writing goes on). In the other four cycles the processes are left as they are, so that the memory and the number of file descriptors of one process can be seen over several cycles.
- **Resuming.** The results of the cycles are appended to `target/soak/results`, and a run that is started again goes on with the cycle of the next number on new sinks. It ends when the times of the passed cycles add up to `HOURS`. When a wait of 1 second took more than 60 seconds (the machine slept), the cycle is recorded as `INTERRUPTED` and not counted. When the source server could not decode the WAL of the slot (a known defect), this is recorded as `NOTE` and the cycle is made again. At a cycle whose comparison failed it stops, leaves the containers and the logs, and does not start again before they are removed with `CLEAN=1`.
- **The query of `verifier state` was corrected.** In the query that copies the events into the work database, the part that computes for each schema version "the columns that a later version does not have" (`gone`) was run again for each event (the planner had moved the CTE into the join). This work grows with number of events × number of versions; in the second cycle of the first 6-hour attempt the copy took 9 minutes and later about 15 minutes. With `MATERIALIZED` it is computed only once: 6.3 seconds on the same sink with 1.44 million events and 3,118 versions. The result is the same. No check before had compared a sink in which this much DDL had gathered.

### 6-hour run: the verdict

| Verdict (3.7) | Result |
|---|---|
| The comparisons of all cycles pass | all 14 cycles. The load ran 34 times (2–3 times in each cycle), and the 427,903 committed markers of the journal were there once each |
| 0 lost, 0 duplicated | every `state` had `missing=0 extra=0 different=0`. `duplicated=0 position_back=0` of `verifier kafka` (14 kills of a broker) |
| Comparison while the source is written to | 56 (twice on each of two sinks in every cycle), all matched. Not made (exit code 2): 0 |
| RSS and the number of file descriptors do not grow | in the cycles that leave the processes, at a process age of 1,204 → 2,969 → 4,835 → 6,771 seconds, A stayed at RSS 19 MB and 17 file descriptors, and B had 23, 26, 21, 21 MB and 38–39. The second life is the same (A 18–19 MB and 17, B 21 MB and 38–39) |
| The WAL of the slots comes back in each cycle | after both sinks reached the end, both slots had 0 MB in 12 of the 14 cycles, in one cycle both 2 MB, in one cycle A 7 MB. The criterion of the script is less than 8 MB (half a WAL segment) |
| The two known defects | the source unable to decode the WAL of a slot: 0 times; markers missing in the broker: 0 times |

At the end of one life of the sinks (six cycles) the PostgreSQL sink had 4.0 GB (2.28 million events), the three brokers together 4.6 GB (135 topics), the source 0.85 GB. A cycle took 21–34 minutes (the comparison takes longer as the sinks grow).

Added to completion condition 8: missing markers did not appear in the 14 kills of a broker in this run either. Together with the 44 of Step 4 it is 58, and the conclusion is unchanged (this number does not allow the statement that it does not happen on three brokers).

### What differs from the spec

- **The two pipelines have the same publication and differ only in the slot** (3.7 says "slot and publication differ"). The load generator adds new tables to one publication, so with two publications one pipeline would not receive the new tables. Of the pair of names of a process (`CDC_SLOT`, `CDC_PUBLICATION`) only the slot was changed.
- **A new snapshot is requested only in the first two cycles of a life.** The request ends the running pipeline, so if it were made in every cycle the life of the process in which leaks are looked for would shrink to one cycle. The kills of the pipelines were put into the same cycles.
- **The comparison for leaks is not "the first and the last hour" but the `RESOURCE` lines of the four cycles that leave the processes.** The longest life of a process is about 1.9 hours (the last four of the six cycles of a life). A person reads and compares them: what the script counts as a failure is only the comparisons and the WAL of the slots (8 MB or more).
- **The life of a sink (N) was determined not by the disk but by the time of the comparison and the number of topics** (3.7 says "N is determined by the disk"). At the end of six cycles the disk has room with 4–5 GB, but `verifier kafka` takes more than 1 second a topic, and the heap of the brokers fills with the number of topics (Step 4). The runs of the load were made long (4,000 transactions a session, about 9 minutes), which keeps the new tables of a cycle at 16–24.
- **A cycle is 21–34 minutes, not 30 minutes.**

### What was verified

- Short test: `CYCLES=2 EPOCH=2 HARD=1 GAP=5 LOAD_TX=1200`, two cycles passed (`results-v0.9.md`).
- 6-hour run: the table above. The whole record is in `results-v0.9.md`.
- After the query was corrected, `cargo test -p verifier`, `make verifier-check` (62 PASS lines). The nine jobs of CI (commit `87ca2a7`).

### What was not run

- **The 72-hour run (decision 3) was not made.** It was started after Steps 7 and 8, stopped after 4 hours, and moved to the end of Phase 10 (end of this log). The record of the 6-hour run is not counted in the total of the 72 hours.
- A cycle cut by sleep (`INTERRUPTED`) and a cycle with the decoding defect (`NOTE`) did not occur in the 6-hour run. `INTERRUPTED` was seen only in a test in which the run was ended from outside, and the branch for a clock that jumped has never been run.
- The order of the faults is the same in every cycle. Changing order and timing was left to `make faults`, `make kafka-faults` and `make kafka-cluster`.
- Taking down two brokers or more, and lack of disk space, are not in this run (the checks of Steps 4 and 5).
- It was not run with a release build (a copy of the debug build).

### Mistakes

- In the first test B was reported as "ended": `start_b` ran a shell function in the background, so `$!` was the PID of the subshell and not of `cdc`, and `cdc` stayed after the script had ended and held the admin port. It was corrected to run the binary directly.
- The script was written on the assumption that `producer load` had an option (`--stop-file`) that it does not have. The load finishes a run, and a stop is looked for only between runs.
- In the second test the runs of the load were short (150 transactions a session), 191 tables were made in one cycle, and the Kafka comparison of the second cycle did not finish, so it was stopped. It was changed to longer runs.
- The first 6-hour attempt was stopped in the second cycle (the `verifier` query above). In the short test the sinks were small, so this time did not show: the test was not used to estimate the comparison time of the cycles up to the end of a life.

## Step 7: the comparison with Debezium (2026-12-26)

The report is `debezium-comparison.md`. In latency, start, memory, snapshot and large transactions `cdc` is ahead; in the throughput of single-row transactions Debezium with larger batches and compression (at-least-once) is 1.8 times as fast as `cdc`. In three of five kills the exactly-once configuration of Debezium did not write one tombstone to the topic.

### What was done

- **`experiments/debezium-compare`** (outside the workspace, not in CI). `run.sh` starts a source (PostgreSQL 17), one broker (Kafka 4.4.0) and a Kafka Connect worker with Debezium 3.8.0.Final, and puts four subjects (`cdc`, `dbz`, `dbz-tuned`, `dbz-eos`) one at a time through the same measurements: latency, idle CPU, start, single-row backlog, large transaction, initial snapshot, kill. What measures is `dbz-probe` (a consumer that reads only committed records with rdkafka), and all times are from the clock of the host.
- **Runs**: everything twice, Debezium with a heap of 1 GB, the snapshot of `cdc` with one reading connection, backlogs ten times as large (500,000 single-row transactions, a transaction of 5 million rows), the kill with exactly-once three more times with tombstones left on and three times with them off.
- **The consumer of the kill was corrected.** When the expected records did not all come it waited until the time limit (1 hour). When it has reached the end, has received records and no more come for 60 seconds, it now stops and gives `missing=N` as the result, and the script records that measurement as `FAIL`.

### The main results

| Item | `cdc` | Debezium default | Tuned | exactly-once |
|---|---:|---:|---:|---:|
| Latency p50 (ms) | 7 | 475–487 | 64–66 | 411–439 |
| Start (s) | 2.2–2.6 | 11.3 | 10.8–11.2 | 11.4–11.5 |
| 500,000 single-row transactions, rows/s without the start | 115,473 | 123,152 | 203,252 | 93,109 |
| Transaction of 5 million rows, rows/s without the start | 232,774 | 132,696 | 207,727 | 111,358 |
| Snapshot of 10 million rows (s) | 24.7–24.9 | 72.6 | 37.5–38.7 | 82.5–84.0 |
| Memory | RSS 16–93 MB | container 2.0–2.7 GB | 1.8–2.6 GB | 2.0–2.6 GB |
| Records written twice after a kill | 0 | 116,648–118,769 | 120,412–120,547 | 0 |
| Records that did not come after a kill | 0 | 0 | 0 | 1 in three of five |

- **With single-row transactions the tuned Debezium is faster.** `cdc` commits one Kafka transaction every 1,000 rows or 50 ms. It is faster than the exactly-once configuration, which gives the same guarantee, equal to the default at-least-once, whose guarantee is weaker, and slower than the tuned values. Completion condition 11 is the report, not which figures are better.
- **The tombstone of exactly-once.** In all three cases with something missing, all 60,000 DELETE events are there and there are 59,999 tombstones. In the two whose logs were looked at, the last record of the last Kafka transaction committed before the worker died is the DELETE event of that key. With `tombstones.on.delete=false` nothing was missing in all three. The cause was not verified in Debezium's code: an explanation that fits the observation is that the DELETE event and its tombstone fell into different poll batches.

### What differs from the spec

- **There were no "tuning values recommended by the documentation"** (3.8). The documentation of Debezium 3.8 recommends no figures for throughput. The tuned values were chosen by this measurement (batch and queue four times as large, poll interval 50 ms, producer batch of 262,144 bytes and `lz4`), and the report says so.
- **The comparison with incremental snapshots was not made** (3.9 said it would be done in 3.8). Only Debezium's initial snapshot was measured. The second judgement of Step 8 was made with measurements of `cdc` only.
- The measured items are those of `make kafka-bench` plus the snapshot and the kill, and the measuring program was written separately (`dbz-probe`): Debezium's records have another shape than those of `cdc`, so the consumer of `kafka-bench.sh` cannot be used.

### What was verified

- All result lines and the records seen in the logs of the two runs are in `results-v0.9.md` (Step 7).
- The items measured twice with the same values are close in the two complete runs (latency p50 of `cdc` 7.2 and 7.5 ms, snapshot 24.67 and 24.90 seconds). The exception is the backlog of 500,000 rows with the Debezium default (26.2 and 16.2 seconds).

### What was not run

- A comparison with three brokers, several partitions, several tables, wide rows, or an added round trip time.
- Debezium with several snapshot threads, incremental snapshots, Debezium Server, the Avro converter.
- Searching Debezium's code for the cause of what was missing with exactly-once, and reporting it to Debezium.
- Runs with other times of the kill (there is only one: at half of the load).

### Mistakes

- In the kill with exactly-once of the first run, the consumer was believed to hang. Reading the topic separately showed that one record was missing. Meanwhile the consumer had waited about 58 minutes for its time limit: a way to give records that do not come as a result had not been provided from the beginning.
- In the second run the waiting consumer was ended to shorten the same wait, and so that measurement has no result line (the lines read separately are in the record).
- The WAL of the source in the idle period (294 kB and 1 kB) was nearly read as a difference between the subjects. The automatic ANALYZE that runs 30 seconds after the server came up had overlapped with the period. It was left out of the comparison.

## Step 8: what is judged again, runs on each version, documents (2026-12-26)

For all three items the judgement was not to implement them. The grounds are the measurements below, and the conclusions were written into section 10 of the plan.

### What was done

- **`experiments/v09-rejudge/run.sh`** (not in CI). It measures two things with a release build and the PostgreSQL sink. One: the time from the commit of one large transaction (1 million rows, 5 million rows) until its first row reaches the pipeline and until all is stored, the maximum RSS of the pipeline, and what the source server spills to disk (`pg_stat_replication_slots`). The other: during a first start (snapshot) of 10 million rows, 500 and 2,000 rows a second are written to another table, and the WAL held by the slot when the snapshot ends and the time to catch up with it are measured.
- **Three judgements** (below).
- **Documents.** Section 10 (three lines) and section 11 (parallel pipelines) of the plan, two "(changed after it was settled)" and three lines of section 6 in the spec, three limits in section 9 of `operations.md`, the README, `CLAUDE.md`.

### Judgements

**1. Streaming of transactions in progress: not implemented.**

| Transaction | Time to write it | First row after the commit | All stored after the commit | Maximum RSS of the pipeline | Spilled to disk in the source |
|---|---:|---:|---:|---:|---:|
| 1 million rows (57 MB) | 0.89 s | 0.57 s | 10.64 s | 17 MB | 160 MB |
| 5 million rows (287 MB) | 4.61 s | 1.16 s | 50.52 s | 17 MB | 801 MB |

- The memory of the pipeline does not grow with the size of the transaction. Streaming would gain nothing here.
- The latency after the commit is almost entirely the time the sink takes to write (about 94,000–99,000 rows a second). Until the server has decoded and sent the first row it takes 0.6–1.2 seconds. To reduce this latency by streaming, the sink would have to receive the changes before the commit and make them visible at the commit: the PostgreSQL sink would need a place to hold them back, Kafka a Kafka transaction as long as the source transaction, and the sink contract (S1–S6) and the premise of the position rule ("complete transactions that come in commit order") would change. The grounds in 3.9 of `v0.5-spec.md` still hold.
- The cost that remains without streaming is the disk of the source: about 2.8 times the size of the table was spilled (`logical_decoding_work_mem` 64 MB). It was written into the operator's document.
- Condition for looking at it again: when there is a use in which transactions of tens of millions of rows are usual and a latency of several minutes after the commit is not acceptable.

**2. The stream during a snapshot: left as it is (the stream starts after the snapshot has ended).**

| Writing during the snapshot | Snapshot | Transactions committed meanwhile | WAL of the slot at the end | Catching up |
|---|---:|---:|---:|---:|
| 500 a second | 110.2 s | 54,814 | 11.0 MB | 0.9 s |
| 2,000 a second | 119.8 s | 240,052 | 47.6 MB | 5.3 s |

- The WAL held is the time of the snapshot × the speed at which the source writes WAL, and the time to catch up was about 4% of the snapshot (2,000 a second). At this ratio, all that running the stream together with the snapshot would gain is to deliver the changes made during the snapshot that much earlier.
- To run them together, the sink would have to decide the order in which rows of the snapshot and changes of the stream meet at the same row (what Debezium's incremental snapshot does). The present rule (for each table, discard what committed before the position of the snapshot) assumes that the stream comes after the snapshot.
- The limit is proportional to the size: at the same throughput (about 87,000 rows a second) the snapshot of a table of 1 billion rows takes about 3.2 hours, and on a source with 2,000 a second it holds about 4.6 GB (an estimate extended from the figures above, not measured). If `max_slot_wal_keep_size` is smaller than that, the slot is invalidated. It was written into the operator's document.
- The comparison with Debezium's incremental snapshot that 3.9 spoke of was not made (Step 7).
- Condition for looking at it again: when, with a table whose snapshot takes several hours, the changes made meanwhile cannot wait, or the disk of the source cannot take the WAL that is held.

**3. A source transaction that outlasts the Kafka transaction timeout: not split.**

| Load (`measurement.md`, Kafka sink) | Throughput (rows/s) | Rows that fit in 15 minutes |
|---|---:|---:|
| Large transaction, no round trip | 354,351 | about 319 million |
| Large transaction, round trip 20 ms | 98,733 | about 89 million |
| Wide rows, no round trip | about 120,000 | about 108 million |
| Wide rows, round trip 20 ms | about 26,600 | about 24 million |

- With the transaction of 5 million rows of Step 7 (232,774 rows a second) it is about 209 million rows. What the timeout measures is not the time the transaction was open in the source but the time the pipeline takes to write it to Kafka (the server sends it after the commit).
- If it were split, a `read_committed` consumer would see a part of a source transaction, and at a restart the first part would be written again (decision 6 of `v0.6-spec.md`). The absence of duplicates is not given up for one transaction of more than tens of millions of rows.
- The limit remains that a transaction beyond it does not get through and the pipeline repeats at the same place. An estimate of the number of rows was written into the operator's document.
- Condition for looking at it again: a source that really has transactions of more than the rows above. The candidate then is not splitting but reporting that transaction alone and stopping.

### What differs from the spec

- 3.9 named "the measurement of the large transaction of 3.2" as the material of the first judgement, but `make stages` does not measure the latency after the commit and what the source spills to disk. A separate script was written.
- The second judgement was made without a comparison with Debezium's incremental snapshot.

### What was verified

- The measurements of the three judgements: `results-v0.9.md` (Step 8, the result lines of `experiments/v09-rejudge/run.sh`).
- `make versions`: `verifier-check`, the shortened `verify`, `faults`, `snapshot` and `ops` passed on each of PostgreSQL 15–19 (25 in all, about 2 hours 55 minutes).
- `PG_VERSION=15 make disk-full`, `PG_VERSION=19 make disk-full`: the six parts passed (14 PASS lines each). Step 5 had run it on 17 only.
- The nine jobs of CI (commit `c3ba0f8`, two runs).

### What was not run

- `make kafka-cluster`, `make kafka-sink` and `make kafka-faults` were run on PostgreSQL 17 only (CI and Step 4). What `make versions` runs on each version is the five above.
- `make disk-full` was not run on PostgreSQL 16 and 18.
- The measurements for the judgements were made once each and with the PostgreSQL sink only. Writing during the snapshot has two rates, 500 and 2,000 a second.
- The 72-hour run (Step 6) was started after this entry and stopped (end of this log).

### Mistakes

- `make versions` goes through the versions one after another (about 3 hours). The scripts use fixed ports, container names and log places, so the versions cannot be run at the same time. If each run took a range of ports, two or three sets could run together: this was not done in this phase.

## 72-hour run moved to Phase 10 (2026-12-26)

### What was done

- The 72-hour run was started at 2026-12-26 18:59:52 and stopped at 23:01. By then 9 cycles had passed (13,464 seconds, 0 lost and duplicated, 0 interrupted cycles). The record is in `results-v0.9.md`.
- The long run was moved to the last step of Phase 10 (Phase 10 in section 9 of the plan, condition 10 in section 5 and section 6 of `v0.9-spec.md`).
- `node_start` of `scripts/cluster.sh` and the restart of the broker in `scripts/kafka-faults.sh` try `docker start` again, up to five times. In CI a broker once could not start again because its host port was in use for a while (run 51931413482 of commit `4b713d0`, `kafka-cluster`).

### What differs from the spec

- **Completion condition 10 (the 72 hours of decision 3) was not met in this phase.** This is the user's decision. There are three reasons. (1) A long run verifies the code as it is at that time; when the code of the pipeline changes in Phase 10, it cannot be used as grounds for v1.0 and has to be made again. (2) During the three days of the run no other checks and measurements can be run on this machine, and the implementation of Phase 10 would be delayed by that much. (3) The 6-hour run passed, and there was no failure in the 9 cycles until it was stopped either.
- What this phase can say about a long run goes as far as the result of the 6-hour run (14 cycles, 21,939 seconds). What accumulates over days (memory, file descriptors, the number of topics in the broker, the container runtime: Q6) was not verified.

### What was verified

- After stopping, the containers and the record directory of the long run were removed with `RESET=1 CLEAN=1` (after the record had been copied to `results-v0.9.md`). The containers of the other lab are unchanged.
- The two corrected scripts with `sh -n`. The jobs `kafka-cluster` and `kafka-faults` of CI (this commit).

### What was not run

- The 72-hour run.
- That the corrected retry really gets past a port conflict was not seen: no conflict was made on purpose.

### Mistakes

- When the spec proposed the order with the 72-hour run at the end of Phase 9, it was not considered that the run has to be made again if a later phase changes the code. The user pointed it out.

## The start check while a commit that Kafka accepted cannot be read yet (2026-12-27)

In the CI of commit `91bfa96`, which changed only one line of a document, each of the two runs failed in one job. The code is the same as `2999c76`, which passed. One was a new defect and was fixed; the other was a known defect that appeared again.

### Defect 1 (fixed): the wrong verdict that the slot was ahead of the sink

`minisr` of `kafka-cluster` (run 51961757779). The pipeline ended with this error: `replication slot row_lab_slot is at 0/5097628, ahead of the sink checkpoint 0/50974F0`.

What happened (from the logs of the pipeline and the brokers):

1. At 14:42:21 `min.insync.replicas=3` took effect, and at about 14:42:30 the leader of the partition (node 1) was killed. At that time the records of the transaction with position 0/5097628 had been written to three replicas, and the commit request was on its way.
2. At 14:42:40.8 the two remaining brokers took over the transaction coordinator, and at 14:42:41.3 the commit was answered. The coordinator answers when it has recorded the commit in its own topic (`__transaction_state`); the markers that make the records readable are written to each partition after that. The partition had two replicas in sync and three were required, so the markers could not be written and waited.
3. The pipeline had received the answer and reported 0/5097628 to the source (I5: the position the sink has made durable). In Kafka's meaning this commit is decided and is not lost.
4. The next transaction was not accepted by the brokers and was given up after 30 seconds (14:43:11.5), and the pipeline restarted. The start check read the position of the sink as a consumer of committed records, and since records without markers are not visible, it got the position before that, 0/50974F0. The slot was ahead of it, so the verdict was "acknowledged but not stored", and the process ended.

No data was lost. What is wrong is the verdict: a temporary state was taken for a fatal error. In operation it goes on when it is started again after the broker has come back, but until then it ends each time it is started.

It did not appear when `minisr` was run several times in Step 4, because the commit request has to be on its way at the moment the broker is killed.

### What was fixed

- `sink_kafka::unsettled` (`reader.rs`): asks for the end of the position topic with a consumer that reads only what is committed and with one that reads everything. If the latter is larger, it answers that there are records of a transaction that has not ended (it is open, or its commit was accepted and has no markers).
- `KafkaConnector::inspect` (`apps/cdc/src/kafka.rs`): when the confirmed position of the slot is ahead of the position it read, it asks `unsettled`. If true, the start is given up with a transient error (`a transaction of the sink has not ended`; the engine starts again with a backoff). If false, it reads the position again and judges by that. The order matters: the ends have to be asked first and the position read after that, so that the verdict is not based on the old position when the markers are written while it asks.
- The start check of the engine was not changed. The rule of the verdict is the same, and what "the position that was read" means in Kafka is the connector's concern. The other place that reads the position (opening the sink) reads it after the producer is opened and starts again with a transient error if it differs from the start position, so there was nothing to fix.
- Reproduction: `crates/sink-kafka/tests/unsettled.rs` and the new part `unsettled` of `make kafka-cluster`. A second pipeline with its own slot and sink (prefix `unsettled`) is set up and stopped, one broker is killed, the slot is moved forward (what the pipeline does after a commit that was answered), and the test writes a record with that position in a transaction, raises `min.insync.replicas` of the position topic to 3 and then commits. In that state the second pipeline is started.

### Defect 2 (known, not fixed): a transaction completed without its markers

`kafka-faults` (run 51961753231): `duplicated=1 position_back=1`. The broker's log has `Couldn't find leader endpoint for partitions Set(faults.public.orders-0, faults.checkpoint-0) while trying to send transaction markers for pg-row-cdc.faults, these partitions are likely deleted already and hence can be skipped`. It is the same defect as the one recorded in `dev-log-v0.7.md` (one broker, a broker that came up again after a kill), seen in CI for the second time. The check is left as it is, so that it fails.

### What was verified

- `ONLY=unsettled` with the binary from before the fix (`BIN=target/old-bin`): it failed with the same error as in CI (`FAIL  unsettled: the pipeline ended while the commit could not be read: … ahead of the sink checkpoint …`).
- `ONLY=unsettled` with the fixed binary: passed. The second pipeline gave up its start five times, and when the setting was put back it went on from the moved position. The four comparisons of the first pipeline, which is under load, passed too.
- `make check`.
- The complete `make kafka-cluster KILLS=1 ROLLS=1` and CI: `results-v0.9.md`.

### What was not run

- The exact path that failed in CI (the commit on its way at the moment the leader is killed under load) was not made again. The reproduction makes the same state in an ordered way.
- The case that the markers are late only in the partitions of the tables and not in the position topic was not made separately. The markers of one transaction are written separately to each partition, so the position record can be readable while the events are not readable yet. The start check looks only at the position, so in that case the verdict is not wrong.
- `cdc status` was not fixed: in the same state it can report that the slot is ahead.
- Defect 2 was not reproduced.

### Mistakes

- When Step 4 checked the case that `min.insync.replicas` is not met, the interval between the answer to a commit and the markers was not considered. The same fact (the position record can be readable before the markers) had been taken into account for `verifier kafka --online` in Phase 8, but it was not applied to the start check of the pipeline.
- The first version of the new part started a function with `&` and sent the signal to that PID. The PID was that of the shell, so `cdc` kept running, and the part failed because the slot was in use. It was corrected to start the command directly.

## Why a host port was in use in CI, and what was done (2026-12-27)

In the two CI runs of commit `8f0ed28`, `kafka-cluster` failed at the same place (`leader`): `failed to bind host port 127.0.0.1:55606/tcp: address already in use`, and then `FAIL  the node pg-row-cdc-kcluster-k2 did not start`. It is the same error as the one seen once in the CI of commit `4b713d0`, and it failed although the retry put in then (`docker start` up to five times) ran.

### What was examined

- The second `docker start` of the retry ended without an error. But the broker's log has `java.net.UnknownHostException: … pg-row-cdc-kcluster-k2: Try again`: the container cannot find even its own name. A container that was started again after a start that failed because it could not bind the port came up without a network, and the broker could not reach the other nodes and went down by itself after 1 minute.
- What was using the port could not be verified from the logs. The ports of the scripts (55432–55632) are within the range of ephemeral ports that Linux gives to outgoing connections (32768–60999). While the broker is down the pipeline and the checking programs try again and again to connect to that address, so one of those connections probably got that number (this is a presumption).
- It cannot be reproduced on this machine (macOS, Docker Desktop): `docker start` did not fail even while 55606 was held on the host.

### What was fixed

- Seven jobs of CI (all that use containers) set `net.ipv4.ip_local_reserved_ports=55400-55699` when they start. The kernel does not give out this range as ephemeral ports.
- The retry of `docker start` put in with the last commit (`node_start` of `scripts/cluster.sh`, `scripts/kafka-faults.sh`) was removed. It had no effect, and it made the failure appear 3 minutes later with another text. The retry where a new container is made (Step 3: remove and make again) is unchanged.

### What was verified

- CI (`results-v0.9.md`). One pass is weak evidence that this measure works: the conflict occurred only once in several runs before too. It is judged by whether the same error appears again in later runs.

### What was not run

- No conflict was made on purpose on Linux to compare before and after the measure.

### Mistakes

- The retry of the last commit was put in without trying it on Linux. The dev-log did say "was not seen", but putting in a measure that cannot be verified was the mistake. From the fact that the retry works when a container is made anew, it was guessed that it would be the same when an existing container is started again.

## What the fix of the start check broke (2026-12-27)

In the CI of commit `40d8215` (its code is the same as `3ba399f`), `kafka-faults` failed in both runs and `kafka-cluster` in one. Both come from the fix and the new part of `8f0ed28`. The CI of `3ba399f` had passed, so it does not appear every time.

### Defect 1: `cdc snapshot` was refused while the pipeline runs

`FAIL  snapshot: the request was refused: … replication slot row_lab_slot is at 0/8EFAD58, ahead of the position 0/8EFAC88 that can be read from the sink, and a transaction of the sink has not ended …`

`inspect` reads the position of the sink first and the slot later. While a pipeline runs it is normal that a commit completes in between and the slot is ahead of the position that was read, and a running pipeline has a transaction open nearly always. The fix of `8f0ed28` took these two for "a commit that was accepted and cannot be read" and gave a transient error. The request (`cdc snapshot`) does not try again on an error of `inspect`, so it ended as a refusal.

Before the fix this case passed: the verdict that the slot is ahead is only in the start check of the engine, and the request does not go through that check. But when a second pipeline starts in order to take the sink of a running pipeline, the fatal verdict could have come for the same reason also before the fix (it was never seen).

What was fixed: when the slot is ahead, the position is first read again (now it is read later than the slot). Only when it is still behind after three readings is `unsettled` asked; if true, it is a transient error, if false, the position is read once more and judged by that. With a running pipeline, the first reading again resolves it.

### Defect 2: the new part could not read the position

`FAIL  unsettled: the position that can be read is , not 0/5B28088`. While one broker was down, `verifier kafka position` once got no answer, and the script compared the empty value as it was. It now asks again until an answer comes (60 seconds).

### What was verified

- `make kafka-faults ONLY=snapshot BIG_ROWS=100000`: passed (`the request opened the sink 3 time(s)`).
- `make kafka-cluster ONLY=unsettled`: passed (the second pipeline gave up its start three times).
- `make check`.
- CI: `results-v0.9.md`.

### What was not run

- `make kafka-faults ONLY=snapshot` was not run with the binary of `8f0ed28` to see the failure again locally. The grounds are the two failures in CI.
- After the commit the complete `make kafka-faults BIG_ROWS=100000` (17 PASS lines) and `make kafka-sink` (49 PASS lines) were run and verified to pass (`results-v0.9.md`). `make verify`, `make faults`, `make snapshot` and `make ops` are checks of the PostgreSQL sink, so they were not run again locally; CI ran them.
- A start in which a second pipeline takes the sink of a pipeline running under load was not tried repeatedly (`two` of `make kafka-faults` keeps the first one paused).

### Mistakes

- When `8f0ed28` was made, not all places that call `inspect` were looked at: only the start was thought of, and `cdc snapshot` and `cdc status`, which call it while the pipeline runs, were left out. That this case would break followed directly from what had been considered when the fix was designed (the open transaction of a running pipeline).
- Only `make kafka-cluster` was run to verify that commit. The reading of `sink-kafka` had been changed, so `make kafka-faults` and `make kafka-sink` should have been run too. One pass of CI (`3ba399f`) was accepted as sufficient verification.

## After the merge: an experiment outside the workspace did not build (2026-12-27)

The user saw in the editor that `use cdc_core::{…, SLOT}` in `experiments/kafka-contract/src/sink.rs` could not be resolved. Branch `fix-experiments-build`.

### What was found

- **Build**: Phase 8 removed `cdc_core::SLOT` and introduced `DEFAULT_SLOT` and `slot()` (commit `71d4d8b`). `experiments/kafka-contract` is a separate workspace that uses `cdc-core` by path, so `make check` and CI do not build it, and it had not compiled since then. clippy gave one more (`row as u64`: the index of an event became `u64` in Phase 7).
- **Running**: when `make kafka-contract` was run after the build was fixed, `i6` failed (`write never had to wait; the limit was not reached`, three times out of three). The cause was found by running the same part at earlier commits: at `b404170` (Phase 7 Step 2) it passed, at the end of Phase 7 (`def42b9`) it failed with `reading the start state again took longer than 10 s`. The cause is that the engine now reads the start state once more after it opened the sink (Phase 7 Step 6): the script pauses the broker when it sees the line `sink opened`, and that moment is now before the writing. The situation that the broker is away during the writing did not arise.
- The other two experiments (`debezium-compare`, `kafka-precheck`) build. They do not use the crates of the pipeline.

### What was fixed

- `experiments/kafka-contract/src/sink.rs`: uses `DEFAULT_SLOT`. It logs `the first event is being written` when it writes the first event.
- `experiments/kafka-contract/run.sh`: `i6` pauses the broker when it sees that line.
- `scripts/check-experiments.sh` (the last step of `make check`): runs clippy for each `experiments/*/Cargo.toml` with warnings as errors. They share one target directory (`target/experiments`).

### What was verified

- `make check`. The complete `make kafka-contract`: 24 PASS lines (`results-v0.9.md`). `ONLY=i6` passed twice (the number of times a write waited: 4,079 and 4,174).

### What was not run

- The formatting (`cargo fmt --check`) is not right in any of the three experiments. It was not put into the check and not corrected.
- `make kafka-precheck` and the comparison with Debezium were not run again (only the build was verified).
- The figures of `kafka-contract-report.md` are still those of Phase 4. They were not replaced by the figures of this run.

### Mistakes

- When Phases 7 and 8 changed `cdc-core` and the engine, the experiments that use them by path were not built or run again. The files of `kafka-contract` were edited in both phases (to fit the event model), so the dependency was known.
- When the user was told "this is the only error", the ground was `cargo check`. clippy and the run came after that, and two more appeared.

