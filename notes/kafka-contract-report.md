# Report on the experiment with the sink contract on Kafka (Phase 4 Step 5)

English | [한국어](kafka-contract-report-kr.md)

| Item | Basis |
|---|---|
| Reader | The owner of the project, the developer who implements Phase 6 (the Kafka sink) |
| Purpose | To judge whether the sink contract S1–S6 holds on Kafka, and what has to be corrected in the contract and in the engine |
| Level | Design. Setting values and code are in `experiments/kafka-contract/` |
| Parent document | `v0.4-spec.md` 3.2, 3.9, completion conditions 11, 12 |
| Environment | Apache Kafka 4.3.1 (KRaft, one broker, a container), rdkafka 0.40.0 (librdkafka 2.16.0), one machine |
| Execution | `make kafka-contract` (`experiments/kafka-contract/run.sh`) |
| Status | Done (2026-12-19). Every scenario passed in a single run with 1 partition and with 3. The figures in the text are the values of that run |

## 1. Conclusion

**The contract S1–S6 holds with the transactions of Kafka. However, the wording of S6 and the rule of `Connector::open` had to be corrected, and the corrections were carried into `cdc-core`, the simulation and `PgSink`.**

- One commit of the pipeline is made one Kafka transaction, and the events and the position are written in it together. For a consumer that reads committed messages only there were neither duplicates nor missing events.
- The broker reliably blocks the commit of an old writer. But the error it returns to that side could not be used to judge "it was superseded". The sink keeps a separate record of the holder, and that record is what is judged by.
- When another engine moved the position between the start check and `open`, events were committed twice. The position has to be compared again after `open` has become the only writer.
- There are three constraints that are handed to Phase 6: the transaction time limit, the batch limit of 1,000 rows, and the way the position is read (chapter 6).

## 2. Setup of the experiment

The engine (`cdc-engine`) was used as it is, and only the source and the sink were replaced.

| Component | Content |
|---|---|
| Source | A deterministic generator. It takes the number of transactions, the rows per transaction, the row size and the interval. PostgreSQL is not used |
| Sink | `KafkaSink`. Events are written to the event topic, the position to `<topic>.checkpoint` (1 partition, compact). The partition is chosen by the id of the row |
| Guarantee of a single writer | A fixed `transactional.id` and `init_transactions`, and a record of the holder written together with the position record (generation number, owner) |
| Judgement | A checker that reads the topic from the beginning. It gives the results of a consumer that reads committed messages only and of one that reads everything separately |

## 3. Results by contract

| Contract | Result | Grounds |
|---|---|---|
| S1 durability of a commit | Holds | The broker was killed after 278 confirmed commits. After the restart no event up to the confirmed position is missing |
| S2 atomicity of a batch | Holds | The pipeline was killed while it was writing 150,000 events. 148,708 were left in the topic, but 0 of them are visible as committed. After the restart every event was committed once |
| S3, S5 reading the state | Holds | If the topic does not exist or is empty, it is read as "not initialised" and the run is refused. After a run the last committed record of the checkpoint topic is the position |
| S4 identifiable duplicates | Holds | Read including what is not committed, 6,296 events are there twice. The copies have the same content, and when only the first of each key is kept, the 300,000 events are in order |
| S6 a single writer | Holds with the corrected wording | Chapter 4 |
| Discarding (`discard`) | Holds | The 1,000 discarded events stay in the topic as an aborted transaction. They are not visible to a consumer that reads committed messages only |

When the broker was killed in S2 (1.2 million events, killed after 2 seconds, started after 3 seconds), the pipeline went on without a restart, and every event was committed once.

When waiting for the commit call was given up (3 times), the pipeline restarted 3 times and there were no duplicates. The case where a call that was given up finishes later is not in the simulation. It is added in Step 7.

## 4. The two corrections of the contract

### 4.1 The error the superseded side receives cannot be used for the judgement

The error the first pipeline received after the second one had opened the sink differed from run to run.

| Observed error | Classification by the client |
|---|---|
| `_FENCED` ("fenced by a newer instance") | fatal |
| `InvalidProducerEpoch` in the delivery result | Looks retriable |
| `EndTxn commit failed: Unknown broker error` | Not fatal, abort required |

A transaction that the broker itself aborted because it exceeded `transaction.timeout.ms` was also reported as `_FENCED`. That case is a transient error for which starting again is enough. So the two cannot be told apart by the error code.

What was corrected:

- Each time the sink is opened, a record of the holder is written into the position record. A sink that failed reads that record and, if another side is the holder, ends with the fatal error `superseded`.
- The wording of S6 was changed from "the `commit` of the superseded side ends with a fatal error" to "the superseded side ends without taking the sink back". If `commit` cannot tell the reason, the connector checks it before it opens the sink again.
- `open` opens again only if the sink it opened before is still the newest. The comparison and the opening are one step. `PgSink` implements it with the condition of the `UPDATE` that raises the generation number, `KafkaSink` with the comparison after `init_transactions`.

The violation `TookSinkBack` was added to the simulation. Mutation test (5,000 seeds): with all comparisons removed 344 fail, with only the comparison of `open` removed 4 fail.

### 4.2 The start position has to be compared again after `open`

The position the start check read is a value from a time when another engine could still commit. If the position is moved in the meantime, the new engine sends again a range that is already committed.

| Setting | Result |
|---|---|
| Not compared again | 4,865 events were committed twice (3 partitions: 4,130) |
| Compared again after becoming the only writer | The second pipeline started again with a transient error, and every event was committed once |

`PgSink` drops duplicates by key, so this gap did not show there. It was put into the documentation of `Connector::open` as a rule for sinks that cannot drop duplicates by key.

## 5. Cost

These are figures of one broker, without replication, on one machine. Read them as ratios, not as absolute values.

| Measurement | 1 partition | 3 partitions |
|---|---|---|
| One commit, median (default `linger.ms=5`) | 7.5–8.6 ms | 7.5–8.1 ms |
| One commit, median (`linger.ms=0`) | 3.0–3.9 ms | 1.8–3.7 ms |
| Commit called without waiting for the delivery results | about 105 ms | about 106 ms |
| Sink alone, commits of 1,000 events (default) | 75,871 events/s | 93,587 events/s |
| Sink alone, commits of 1,000 events (`linger.ms=0`) | 147,481 events/s | 267,564 events/s |
| Pipeline, 20,000 transactions of 1 row | 63,378 events/s | 59,002 events/s |
| Pipeline, 2,000 transactions of 100 rows | 76,256 events/s | 81,841 events/s |
| Pipeline, 300 transactions of 1,000 rows | 76,779 events/s | 82,455 events/s |

- `commit_transaction` of rdkafka 0.40 waits in units of 100 ms when there are messages that have not been delivered. This cost was removed by waiting for the delivery results first and calling it afterwards.
- The figures of the pipeline are from the writing of the first event to the last commit. Connecting and initialisation (about 1.6 seconds) are left out. For the transactions of 1 row the measured span is 0.3 seconds, so the error is large.
- With all three shapes 1,000 events went into one commit of the pipeline (the batch limit). The cause of the difference from the figures of the sink alone was not separated.

Memory (I6): the broker was paused for 10 seconds while 3 million rows (about 1.1 GB) were being sent. With a client queue limit of 32 MB the maximum RSS was 99 MB, and writes waited 4,249 times. When the queue is full, `write` of the sink waits, and that wait is passed on to the source through the channel of the engine.

## 6. What is handed to Phase 6

| Item | Content |
|---|---|
| Transaction time limit | `transaction.timeout.ms` (the broker's limit is 15 minutes by default) is the maximum time of one Kafka transaction. A large transaction of the source has to be split into several Kafka transactions, but the position may be moved only at the end |
| Open transaction of a dead producer | Until the next `init_transactions` or the time limit, a consumer that reads committed messages only cannot read what is behind it |
| Batch limit of 1,000 rows | On Kafka it becomes the limit of the throughput. It is made a setting |
| Way of reading the position | The experiment reads the checkpoint topic from the beginning. A way of reading from the end is needed |
| Consumers that read what is not committed | They see duplicates and aborted events. Either consumers are required to use `read_committed`, or a procedure for filtering by key is given in a document |
| Order with several partitions | Order holds only within a partition. The remaining events of an aborted batch are not the front part of the whole batch (confirmed with 3 partitions) |
| An opening whose answer was lost | The connector of the experiment knows from the answer of `open` that it is the holder. If the answer is lost after the record of the holder was committed, it takes itself for another pipeline at the next attempt. `PgSink` was corrected with a name the process chooses in advance (Step 7). The Kafka sink has to do it the same way |
| Time limits of the engine | From Step 7 on, sink calls are limited to 30 seconds and opening to 10 seconds. `init_transactions` and the reading of the position have to finish within 10 seconds |
| Error classification | A stopped broker is transient (1 restart). A missing topic is fatal (at first after about 32 seconds; 13 seconds after the client's `topic.metadata.propagation.max.ms` was lowered to 10 seconds so that it ends before the engine's limit of 30 seconds). Exceeding the message size (client, topic) is fatal. An abort by the broker for exceeding the time is transient after the holder has been checked |

## 7. What was not covered

- The check of S1 is repeated for up to 30 seconds after the broker begins to answer again (corrected 2026-12-19, `dev-log-v0.5.md` Step 2). The check used to read only once right after the restart, and sometimes failed because it met a partition without a leader.
- S1 was verified only for a kill of the broker process. A stop of the operating system and several replicas (`acks`, `min.insync.replicas`) were not covered.
- A setup that uses only the idempotent producer without transactions. It has no means of blocking the other side.
- A topic per table, schemas, consumer groups. They are in the scope of Phase 6.
- Several brokers, leader changes, network partitions.

## 8. What was found after the experiment (added 2026-12-22)

**The sink of this experiment (`experiments/kafka-contract/src/sink.rs`) must not be used as a model.** In Phase 7 a path was found on which the Kafka sink loses one event without an error (`dev-log-v0.7.md`, "After Step 3"), and only `crates/sink-kafka` was corrected. The code of this experiment was left as it is. It is the record of the experiment, and if it were corrected, the figures in the text would no longer be those of that code.

- The path: when the broker turns down the first request it received before it opened a partition of a new topic, and accepts the request after it, librdkafka reports the record that was turned down as delivered. The transaction is committed.
- The sink of this experiment, as `crates/sink-kafka` did before it was corrected, counts only the errors of the delivery reports and does not look at the offset, and it does not limit the number of simultaneous requests.
- It was not verified whether the runs of this experiment passed through that path. The experiment does not create the topics in advance but lets the broker create them at the first write (`run.sh` has no command that creates a topic), so the condition can arise. That the text says passed means only "nothing was lost in that run".
