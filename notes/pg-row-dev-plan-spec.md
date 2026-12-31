# pg-row-cdc development plan spec

English | [한국어](pg-row-dev-plan-spec-kr.md)

| Item | Basis |
|---|---|
| Reader | The owner of the project, developers who implement the later phases |
| Purpose | Settles the goal, the problems of the current structure, the target structure, the verification system and the plan by phases |
| Level | Direction of the design and plan by phases. The signatures of interfaces, the message formats and the SQL are left to the spec of each phase |
| Written on | 2026-12-19. Replaces the draft of 2026-12-18 with the result of the discussion. On the same day the order of Phases 4 to 6 was changed (section 9) |
| Code it refers to | The state when v0.2 was completed (after commit `d1b4145`) |
| Status | Implemented up to Phase 8 (`dev-log-v0.4.md`–`dev-log-v0.8.md`). What follows is the record from before that: Phase 4 implemented (before the merge, `dev-log-v0.4.md`). The spec of Phase 5 (`v0.5-spec.md`) was confirmed on 2026-12-19. The order of the phases was confirmed on 2026-12-19. The steps of Phase 4 were changed on the same day to match the confirmed `v0.4-spec.md` |

## 1. Conclusion

**pg-row-cdc is an engine that delivers the row changes of PostgreSQL out of the source, in order.** The final target of delivery is Kafka, and the final level of quality is that of a commercial product (the level of Debezium). The implementation up to v0.2 stored the captured changes in the same DB as the source, and this premise ran through the whole design and verification. The plan from here on begins with removing this premise.

Five directions are settled.

1. **Nothing is written to the source.** The engine has only replication and read privileges on the source.
2. **The sink is separate from the source.** The sink for development is a separate PostgreSQL instance; the final target is Kafka. The contract of the sink is defined for a target that cannot share a transaction (Kafka).
3. **Verification is done by a separate program and in several layers.** There is a `verifier` that reads the delivered events again and compares them with the source, and verification is divided into eight layers (section 8).
4. **The structure allows simulation from the beginning.** The logic of the pipeline depends only on three interfaces: source, sink and clock.
5. **The repository is a monorepo.** The whole structure is decided first (section 7), and a crate is made when there is code for it.

The order is: restructuring and simulation (Phase 3), separation of source and sink with the `verifier` and the load generator (Phase 4), generalisation (Phase 5: several tables, replica identities, types, schema changes), Kafka sink (Phase 6), initial snapshot (Phase 7). The order was chosen so that what many places depend on is settled first and everything after it is only added (section 9). The draft of a spec that dealt with several tables and types is in `v0.5-spec-draft.md` and is written again in Phase 5.

## 2. Goal

| Item | Content |
|---|---|
| Final level | A PostgreSQL CDC engine of commercial level. Debezium is the standard for this level, not an output format to match now |
| Nature of the engine | Delivery of events. Replicating tables into another DB and keeping the latest state there (applying) is out of scope |
| Form of execution | A Rust executable. No JVM and no Kafka Connect are needed |
| Goal of the current stage | A structure separate from the source, defined guarantees, and a verification system that checks those guarantees |
| Later extensions | MySQL source, web management console |

The criteria of reliability keep the five of the research note (nothing missing, transactional consistency, durable checkpoints, safe reprocessing, bounded memory), and section 5 writes them again as properties that can be verified.

## 3. Problems of the current structure

v0.2 stores the captured changes in `row_events` of the source DB. The replication connection, the sink and the start check all use one connection setting (`DATABASE_URL`).

### 3.1 Problems of storing in the same DB

| No. | Problem | Content |
|---:|---|---|
| 1 | It does not fit the purpose | The purpose is to send changes out of the source, but the result stays inside the source. A downstream consumer has to poll `row_events` again |
| 2 | It returns write load to the source | For every captured row one more INSERT is made on the source, and the server's logical decoding reads that WAL again |
| 3 | It writes to the source even when idle | See the measurement below |
| 4 | The failure scope is the same | If the source is lost, the result is lost too. `row_events` has no retention period and uses the disk of the source |
| 5 | Only the easiest case was verified | "Events and checkpoint are stored in one transaction" holds because it is the same DB. The fault injection results of v0.2 are valid only under this condition |
| 6 | The measured values are not representative | 70,000 to 100,000 rows per second is the figure for the same machine and the same DB |
| 7 | The privileges are excessive | The capturing account must have write privileges on the source |

The measurement for number 3 (2026-12-19, throw-away container, no load): without the Consumer the WAL position stopped after one checkpoint of the server. When the Consumer was started, the transaction number of the checkpoint row rose from 753 to 761 in 2 minutes. That is one transaction about every 15 seconds. It is a cycle: when an idle span is confirmed and the checkpoint is updated, that update makes WAL, and when the server reports it, it is again processed as an idle span. The feature that made completion condition 4 of v0.2 pass creates this cycle.

### 3.2 Problems from the same cause

| Problem | Content |
|---|---|
| The sink has no contract | The sink is code for PostgreSQL only, and the rules for batches and for the checkpoint are mixed into it. The way to report "storing is finished" is not defined as an interface |
| The internal event and the output format are one | JSON is the only form. To change the format, the sink must be changed |
| There are two authorities for the processed position | The server's slot and the checkpoint table each have a position. Which one is the authority is decided only under the premise that the sink is the same DB |
| The logic cannot be tested without a DB | The verification of Receiver, Sink and Supervisor is all Docker scripts. One run takes several minutes, so fault injection was run only 12 times |
| Verification looks only at the final state | Even if an intermediate event is missing, the check passes when a later change overwrites the same row |
| Code for practice is in the execution path | At the default log level one log line is written for each row, and the exit code for fault injection is inside the main code |

## 4. Design principles

1. **Do not write to the source.** Creating the slot and the publication is the only exception, and it is separated as a setup task of the operator.
2. **The reported position does not go beyond the position the sink has confirmed as stored.** The rule of v0.2 is kept, but made into a contract so that it holds for any kind of sink.
3. **Delivery is at-least-once and duplicates can be identified.** Every event has `(commit_lsn, event_index)`. Exactly-once is postponed.
4. **Memory is bounded.** Every channel and buffer has an upper limit, and when the sink is slow, receiving stops.
5. **State has only one owner.** The principle of state ownership of the Actor model is kept.
6. **Logic is separated from input and output.** In the simulation the same logic runs deterministically on fake input and output.
7. **The internal event model and the output format are separated.** The encoder decides the format. The Debezium-compatible format is added as one encoder.
8. **Parallelism and Actors are added according to a measured need.** Number 6 is kept when they are added.
9. **What verification cannot catch is written in the documents.**

## 5. Guaranteed properties

These are the invariants that are the subject of verification. The completion conditions of each phase refer to these numbers.

| No. | Property | Content |
|---:|---|---|
| I1 | Completeness | Every change committed on the source that is to be published is delivered |
| I2 | Integrity | Changes that were not on the source and changes that were rolled back are not delivered |
| I3 | Order | Changes of the same row are delivered in commit order. The order by transaction differs by the kind of sink and is stated for each sink |
| I4 | Identifiability of duplicates | An event delivered again has the same key `(commit_lsn, event_index)` and the same content as the first time |
| I5 | Safety of the position | The position reported to the server does not go beyond the position the sink has confirmed as stored |
| I6 | Bounded resources | Memory stays within the limit regardless of the size of a transaction and the delay of the sink |
| I7 | No interference with the source | The engine does not write to the source. When idle, the WAL of the source does not advance because of the engine |

## 6. Target structure

### 6.1 Programs

| Program | Role | Privileges on the source DB |
|---|---|---|
| `cdc` | Receives the replication stream and delivers it to the sink | Replication. It was confirmed that the stream does not need read access to the tables (`v0.4-spec.md` 3.4). From Phase 7 on it has `SELECT` on the tables of the publication for the initial snapshot (`v0.7-spec.md` decision 3) |
| `verifier` | Reads the delivered events again and compares them with the source | Replication (slot for the reference path), read |
| `producer` | Load generator | Write |

```mermaid
flowchart LR
    APP[producer] -->|SQL| PG[(Source PostgreSQL)]
    PG -->|replication stream| CDC[cdc]
    CDC -->|position report| PG
    CDC --> DEV[(Sink for development<br/>separate PostgreSQL)]
    CDC --> K[(Kafka)]
    DEV --> V[verifier]
    K --> V
    PG -->|reference path and table queries| V
```

### 6.2 Inside the engine

```mermaid
flowchart LR
    subgraph Interfaces
      SRC[Source]
      SNK[Sink]
      CLK[Clock]
    end
    SRC --> PIPE[Pipeline logic<br/>receiving, batches, position report, restart]
    PIPE --> SNK
    CLK --> PIPE
    SRC -.real.-> P1[PostgreSQL replication]
    SRC -.test.-> P2[Fake source]
    SNK -.real.-> S1[PostgreSQL, Kafka]
    SNK -.test.-> S2[In-memory sink]
    CLK -.real.-> C1[System clock]
    CLK -.test.-> C2[Virtual clock]
```

| Interface | Responsibility | Core of the contract |
|---|---|---|
| Source | Receiving changes, reporting the position, reconnecting | Delivers in commit order. After a restart it delivers again from after the reported position |
| Sink | Storing events | Returns the position confirmed as stored. Receiving events with the same key again gives the same result |
| Clock | Current time, waiting | The logic reads the time only through this path. The spec of Phase 3 decided to use the virtual time of the runtime (Tokio) instead of a separate interface |

- The Receiver, Sink Actor and Supervisor of v0.2 become the pipeline logic in this structure. The number of Actors and the way of supervision (restart of all) are not changed.
- If the sink supports transactions, it can store the events and the position together, but this is a choice inside that sink and is not part of the contract.
- The authority for the restart position (the slot alone, or together with a position recorded in the sink) and the start check are decided in the spec of Phase 4 (section 10).

### 6.3 What is different with Kafka

| Item | Content |
|---|---|
| Processed position | Only up to the position the broker has confirmed as stored is reported to the server. Kafka and PostgreSQL cannot share a transaction |
| Duplicates | After a restart the same events can go in again. The consumer filters them out by key. The `verifier` is the first consumer of this rule |
| Order | Guaranteed only within a partition. With a topic per table and the primary key as message key, the order by row is kept; the order of a transaction that spans several tables is not guaranteed between topics |
| Format | Begins with a JSON encoder |

How the transaction boundary is shown to consumers is not decided (section 10).

## 7. Structure of the repository

It is managed as one Cargo workspace. What follows is the target structure. Only what is past its "Time" actually exists.

```text
pg-row-cdc/
├── Cargo.toml                workspace
├── crates/
│   ├── cdc-core/             event model, position, the three interfaces, encoder interface
│   ├── cdc-engine/           pipeline logic, supervision, restart
│   ├── cdc-testkit/          fake source, in-memory sink, virtual clock, fault schedule, invariant checker
│   ├── source-postgres/      replication connection, pgoutput decoder, slot and publication
│   ├── cdc-json/             JSON encoder (Phase 6)
│   ├── sink-postgres/        sink for development
│   └── sink-kafka/
├── apps/
│   ├── cdc/
│   ├── verifier/
│   └── producer/
├── tests/                    integration with real systems, fault injection
├── scripts/  sql/  docker/
├── notes/                    specs, development logs, measurement reports
└── .github/workflows/
```

| Crate | Time | Counterpart in the research note |
|---|---|---|
| `cdc-core`, `cdc-engine`, `cdc-testkit`, `source-postgres`, `sink-postgres`, `apps/cdc`, `apps/producer` | Phase 3 | cdc-core, cdc-runtime, cdc-engine, cdc-pipeline, source-postgres, sink-postgres, cdc-cli |
| `apps/verifier` | Phase 4 | None (tests) |
| `sink-kafka` | Phase 6 | sink-kafka |
| Settings, metrics, management API | Phase 8 | cdc-config, cdc-metrics, cdc-management |
| MySQL source, file and S3 sinks, web console | After v1.0 | source-mysql, sink-file, sink-s3, cdc-web |

There are three dependency rules.

1. `cdc-core` does not depend on other crates or on input/output libraries.
2. The source and sink crates depend only on `cdc-core` and the encoder crate (`cdc-json`) (2026-12-20: the encoder crate was added. Both sinks must give the same JSON). `cdc-engine` depends only on `cdc-core` and does not know concrete sources and sinks.
3. Concrete combinations are made only in `apps/`. The `verifier` does not use the decoder and the type conversion of `source-postgres` (section 8).

## 8. Verification system

| Layer | Method | Errors it catches | Properties | Time |
|---:|---|---|---|---|
| 1 | Unit and property tests. Random input to the decoder and the type conversion, fuzzing with malformed byte strings | Errors of interpretation, boundary values, aborts on abnormal input | I1, I2 | From Phase 3 |
| 2 | Deterministic simulation. Stops, delays, duplicates and lost connections are injected by seed into a fake source and an in-memory sink | Errors in the logic of restart and position report | I1–I6 | Phase 3 |
| 3 | Comparison event by event. The list of events read over an independent path is compared 1:1 with the delivered events | Missing intermediate events, duplicates, errors of order | I1–I4 | Phase 4 |
| 4 | Comparison of the final state. The rebuilt state is compared with the source tables | Round-trip errors of values and types | I1, I2 | Phase 4 |
| 5 | Fault injection on real systems. Kills, network cuts and delays, broker stops, DB restarts, lack of disk space, slot invalidation | Behaviour that appears only with real drivers and servers | I1–I7 | Phases 4 and 5. Lack of disk space in Phase 9 |
| 6 | Long run. Load and faults are repeated for 72 hours or more, and layers 3 and 4 are run periodically | Leaks, rare races, drift of the position | I1–I7 | Phase 9 |
| 7 | Compatibility. By PostgreSQL version, by type, by DDL | Differences of protocol and behaviour between versions | I1, I2 | From Phase 5 |
| 8 | Comparison while the source is written to. In the production environment, periodic comparison of counts and checksums, metrics of the lag | Configuration errors and mismatches after deployment | I1, I2 | Phase 8 |

- **Conditions of layer 2**: random numbers come only from the seed, the time is read only through the clock interface, and the logic does not create tasks at will. A failed seed reproduces the same run. The fake source has the contract of PostgreSQL (commit order, sending again from the reported position) as its model, and layer 5 checks whether the model is right.
- **Independence of layer 3**: for the reference path the `verifier` reads a second slot it created with the server's output plugin in text format (`test_decoding`). Engine, plugin and interpreting code are all different. The logical decoding of the server itself is shared, so errors in that part are not caught.
- **Independence of layer 4**: the comparison of values is left to PostgreSQL. The delivered values are turned back into their original types and compared with the source.
- **What is outside the simulation**: the feedback timer and the connection handling inside the replication client (`pgwire-replication`), and the drivers of the real sinks. They are checked only in layer 5.
- **What was done up to v0.2**: a part of layer 1 (the normal path of the decoder), layer 4 (within the same DB), a part of layer 5 (kills, DB restart, slot invalidation).

## 9. Implementation phases

One phase is one version. Each step is a unit that can be verified on its own, and the next one begins after the verification of the step before has passed. When a step ends, it is recorded with its date in the development log of the phase (`dev-log-v0.N.md`). The spec of a phase is written when the phase begins.

**The criterion for the order.** Extension must be evolutionary. So that a later phase does not change much of what an earlier phase made, what many places depend on is settled first and everything after it is only added. Phase 3 separated the engine behind interfaces, so the engine, the interfaces and the test crate only receive additions from then on. What still has to change and has many places depending on it is the event model (tables, keys, types, schema versions). The topics and keys of Kafka, the encoder and the comparison logic of the `verifier` all depend on the event model, so generalisation (Phase 5) is done before Kafka (Phase 6). Whether the sink contract fits the real Kafka is checked first by the experiment of Phase 4 (decided 2026-12-19).

### Phase 1 — v0.1 SQL polling (done)

Separation of Producer and Consumer, receiving pgoutput through an SQL function, atomic storing of events and checkpoint.

### Phase 2 — v0.2 logical streaming (done, 2026-12-18)

Replication connection, Receiver and Sink and Supervisor, idle advance, backpressure, reconnection, graceful shutdown, start check, fault injection, measurement, multi-row INSERT, CI. The spec is in `v0.2-spec.md`, the record in `dev-log-v0.2.md`, the measurement in `measurement.md`. The problems of section 3 are about the result of this phase.

### Phase 3 — v0.3 restructuring and simulation (Steps 1 to 7 implemented, 2026-12-19. Before the merge)

The behaviour of storing in the same DB as the source is not changed yet in this phase. Only the structure is changed, and it is confirmed that the behaviour is the same.

| Step | Content | Verification |
|---:|---|---|
| 1 | Spec of Phase 3: the signatures of the three interfaces, the event model, the fault model. Investigation of how to implement the virtual clock | Review |
| 2 | Reorganisation into a workspace. The code is moved into the crates of section 7. The logic is not changed | `make check` and `make verify` pass as they are |
| 3 | The pipeline logic is separated from input and output. It is moved behind the source, sink and clock interfaces | As above. `cdc-engine` does not depend on a DB driver |
| 4 | `cdc-testkit`: fake source, in-memory sink, virtual clock, fault schedule, invariant checker (I1–I6) | The checker detects all errors put in on purpose (missing, duplicate, changed order, a position reported too far ahead) |
| 5 | Simulation: random faults including the four fault points of v0.2. Included in CI | I1–I6 hold for thousands of seeds. A failure is reproduced with its seed |
| 6 | Clean-up of the code for practice in the execution path: the event log per row is taken out of the default level, fault injection goes through an interface | The fault injection scripts pass as they are |
| 7 | Property tests and fuzzing of the decoder | Returns an error on malformed input without aborting |

### Phase 4 — v0.4 separation of source and sink, verifier, load generator

| Step | Content | Verification |
|---:|---|---|
| 1 | Spec of Phase 4: sink contract, authority for the restart position, start check, idle advance, model of the load | Confirmed (2026-12-19) |
| 2 | Comparison of the final state by the `verifier`. Replaces the present judging SQL (`state-check.sql`) | Detects values changed on purpose. `make verify` |
| 3 | Separation of the connection settings. A PostgreSQL instance for the sink is added. The result tables are moved to the sink. The polling mode is deleted | The source DB has no table made by the engine |
| 4 | The sink contract is put into effect: extension of the start state (initialisation of the sink, identifier of the source, timeline, end of the WAL), generation number, removal of the advisory lock. The model of the non-transactional sink in the simulation is corrected | I7: when idle, the engine does not make WAL on the source. A pair that does not match is refused. Simulation |
| 5 | Experiment on the Kafka contract. A minimal implementation of `Sink` and `Connector` is attached to a local broker, to see whether the contract (S1–S6) holds when the broker stops and when the engine is killed. This is experimental code and is not left in the product | A script for each question and a report. If the contract has to be changed, it is reflected in `cdc-core`, `SinkActor` and the simulation |
| 6 | The source account is reduced to the replication privilege. `setup` is separated | The whole verification passes without write privileges |
| 7 | Time limits for calls, liveness check of idle connections | No hanging on a peer that does not answer. No false restart with a healthy source that is idle |
| 8 | Load generator: `producer` is changed into a program that makes load from a seed. Concurrent sessions, transactions of several statements, rollbacks, large values (TOAST), a distribution of sizes, a marker for each transaction. In this phase the scope is one table | The order of SQL per session is reproduced by the seed. The comparison of the final state passes under this load |
| 9 | Comparison event by event by the `verifier` (second slot and `test_decoding`), comparison with the journal | Each comparison detects the errors put in on purpose |
| 10 | Fault injection on real systems is run again with the new setup and the new load. Network faults are added through a proxy | The three comparisons pass after faults that can be recovered from. States that must be refused are refused |
| 11 | Measurement run again: latency and throughput when the sink is another instance | `measurement.md` updated |

The order of the steps differs from the draft of the plan. The means of judging (Step 2) comes before the separation, so that judging SQL built on the premise of one DB is not written again, and the Kafka experiment (Step 5) was moved to right after the change of the contract, so that later steps do not have to be done again if the contract changes. The reasons are in sections 7 and 10 of `v0.4-spec.md`.

(As of Phase 4) There is no initial snapshot, so the `verifier` presumes tables that hold only rows created after the slot was created.

### Phase 5 — v0.5 generalisation: several tables, replica identities, types, schema changes

This is the phase that settles the event model. The spec is `v0.5-spec.md` (it replaces `v0.5-spec-draft.md`).

| Step | Content | Verification |
|---:|---|---|
| 1 | Spec of Phase 5: internal event model (tables, keys, types, schema versions), the record of schemas, how far streaming of transactions in progress is dealt with. Precheck of the server's behaviour | Review |
| 2 | Extension of the internal model and the decoder: Type, Truncate, the three cases of the old tuple, replacement of a Relation | Unit and property tests |
| 3 | Type conversion, events of format 2, the record of schemas. The type table of the `verifier` | The verification of Phase 4 passes in the new format |
| 4 | Several tables, `REPLICA IDENTITY DEFAULT` and `USING INDEX`, TRUNCATE. Extension of the load generator, the `verifier` and the simulation | The `verifier` passes under a load that mixes the three kinds of identity |
| 5 | Schema changes | The `verifier` passes after DDL during the load and fault injection |
| 6 | Fewer round trips per transaction of the sink for development | Measurement with an added round trip time |
| 7 | Beginning of the compatibility tests: runs by PostgreSQL version | List of supported versions |
| 8 | Measurement, CI, documents | `measurement.md` updated |

Changed on 2026-12-19: (1) It was proposed not to implement the streaming of large transactions in progress (the former Step 6) (`v0.5-spec.md` 3.9), and Phase 9 judges it again. (2) The work to reduce the cost of the round trip time, which the measurement of Phase 4 showed, was moved forward from Phase 8 to Step 6 of this phase. The reason is that servers apart from each other are the normal setup of a commercial environment, and that the measurement of the Kafka path in Phase 6 needs a base to compare with.

### Phase 6 — v0.6 Kafka sink (implemented, 2026-12-21)

The event model is settled by then, so it should be finished by adding a new crate (`sink-kafka`) and an encoder.

| Step | Content | Verification |
|---:|---|---|
| 1 | Spec of Phase 6 and precheck: choice of the Rust Kafka client and the local broker (using the result of the experiment of Phase 4), representation of the transaction boundary, handling of duplicates at a restart | Review |
| 2 | Encoder interface and JSON encoder | Unit tests |
| 3 | Kafka sink: a topic per table, keys, position report after the broker's confirmation | The sink contract tests of the simulation pass on a real broker |
| 4 | Review of the sink interface against the two real implementations (PostgreSQL, Kafka) | The simulation of Phase 3 passes as it is |
| 5 | The `verifier` reads from Kafka. Includes removal of duplicates | The three comparisons of Phase 4 pass over the Kafka path |
| 6 | Fault injection: stop and restart of the broker, network cuts, kill of the engine | I1–I7 |
| 7 | Measurement: latency and throughput of the Kafka path | `measurement.md` updated |

### Phase 7 — v0.7 initial snapshot

Implemented. The steps were divided into eight; the confirmed design and what was actually built are in `v0.7-spec.md` and `dev-log-v0.7.md`.

| Step | Content | Verification |
|---:|---|---|
| 1 | Slot creation is moved to the replication command. The point where snapshot and stream are joined | The `verifier` passes on a table with existing rows |
| 2 | Parallel copy by chunks. It is the first parallel section, and the multi-threaded runtime is introduced | Copy time by number of workers. The simulation stays deterministic |
| 3 | Interruption and resumption of the snapshot, updates and deletes during the snapshot | The `verifier` passes also after an interruption and resumption |
| 4 | Snapshot again by table | The `verifier` passes after a schema change that cannot be restored from the events alone |

### Phase 8 — v0.8 operational features

| Step | Content |
|---:|---|
| 1 | Settings file. The names of slot and publication are no longer fixed |
| 2 | Metrics: throughput by stage, waiting time, replication lag |
| 3 | Structured logs, status query, management commands |
| 4 | Comparison while the source is written to: a `verifier` that compares at a certain position without stopping the writes |
| 5 | Investigation: resuming after a failover of the source (failover synchronisation of the slot, snapshot again), high availability of the engine (takeover by a standby instance). Decides the scope and the time of implementation |

Step 5 was added on 2026-12-19. Phase 4 goes only as far as refusing a source whose timeline has changed; there is no procedure for going on after that.

Implemented (2026-12-25, `v0.8-spec.md`, `dev-log-v0.8.md`). The spec divided the five above into eight steps and added encryption of the connections (TLS). Management commands are not taken over HTTP but left as records in the sink (`v0.8-spec.md` decision 10). The investigation of Step 5 is `failover-report.md`.

### Phase 9 — v0.9 performance and long verification

| Step | Content | Verification |
|---:|---|---|
| 1 | The bottleneck is determined by measuring the time of each stage | Report |
| 2 | Parallelisation of the bottleneck stage and restoration of the order. It must run deterministically in the simulation | Throughput compared with serial. I3 holds in the simulation |
| 3 | 72-hour run and repeated faults | 0 missing |
| 4 | Comparative measurement with Debezium | Report |

If no bottleneck is confirmed, Step 2 is left out with the reasons. The actual steps were divided into eight (`v0.9-spec.md` section 9). The 72-hour run (Step 3) was done only as far as a 6-hour run and moved to the end of Phase 10 (2026-12-26, `dev-log-v0.9.md`).

### Phase 10 — v1.0 release candidate

Debezium-compatible encoder, name and licence, security review, operator's document, statement of the compatibility range. The last step is the 72-hour run carried over from Phase 9 (`make soak HOURS=72`): it is done once, after the code is settled.

### Later

MySQL source, exactly-once delivery, incremental snapshots, file and S3 sinks, web management console.

## 10. Open questions

| Item | Time of decision | Note |
|---|---|---|
| How to implement the virtual clock and deterministic execution | Decided (2026-12-19) | The virtual time of Tokio is used. `v0.3-spec.md` 3.4 |
| Authority for the restart position, and the start check | Decided (2026-12-19) | The position recorded in the sink is the authority, and the slot is for comparison. `v0.4-spec.md` 3.3 |
| Whether `test_decoding` can be used | Decided (2026-12-19) | It is contained in `postgres:17-alpine` and can be read with the replication privilege alone |
| Rust Kafka client, local broker | Decided (2026-12-20) | rdkafka 0.40.0 and Apache Kafka 4.4.0 (KRaft). `v0.6-spec.md` decision 1 |
| Scope of streaming transactions in progress | Decided (2026-12-26, Phase 9 Step 8): not implemented | As proposed in Phase 5 Step 1. With a transaction of 5 million rows the memory of the pipeline was 17 MB and did not grow, the first row after the commit came in 1.2 seconds, and the 50.5 seconds until everything was stored is the time the sink takes to write. To reduce the delay after the commit by streaming, the sink would have to take in changes before the commit, and that changes the sink contract and the event model. Without that, all that is reduced is the spill to disk on the source (801 MB) and those 1.2 seconds. That a large transaction does not get through when the connection is often lost is not solved by streaming either (`v0.5-spec.md` section 8). The reasons are in `dev-log-v0.9.md` Step 8 |
| Stream during a snapshot | Decided (2026-12-26, Phase 9 Step 8): as now, the stream starts after the snapshot has ended | On a source written to at 500 and 2,000 changes per second during a snapshot of 10 million rows (PostgreSQL sink, 110–120 seconds), the WAL held by the slot was 11 MB and 48 MB, and catching up took 0.9 and 5.3 seconds. The amount held grows with the time of the snapshot × the rate at which WAL is written, so it is written in the operator's document as a limit. It was not compared with the incremental snapshots of Debezium |
| Source transactions that exceed the Kafka transaction timeout | Decided (2026-12-26, Phase 9 Step 8): not split | The number of rows that fit in the timeout (15 minutes) is, by the measured throughput, from about 24 million rows (wide rows, round trip 20 ms) to 300 million rows (narrow rows, no round trip). If they were split, consumers would see a part of a source transaction, and the absence of duplicates at a restart would be broken (`v0.6-spec.md` decision 6). The limit that a transaction beyond this does not get through remains |
| Transaction boundary in Kafka | Decided (2026-12-20) | A topic per table. The boundary is told only by `source.xid` and `source.lsn` of the value. No transaction metadata topic is made. `v0.6-spec.md` decision 4 |
| Handling of duplicates at a restart | Decided (2026-12-20) | Kafka transactions. Events, schemas and position are written together in one commit, and consumers read only what is committed. `v0.6-spec.md` 3.4 |
| Internal event model, how the schema is delivered to consumers | Decided. The model and the identification of schema versions are in `v0.5-spec.md` 3.1, 3.4. In Kafka, a schema topic (`v0.6-spec.md` 3.6, 2026-12-20) | |
| How to check the liveness of idle connections | Phase 4 Step 7 | A status report with the reply request set, or a check at the TCP level. Decided after checking what the replication client can do |
| Where the transaction number is carried in an event | Phase 5 Step 1 | At present it is only in the column `row_events.xid`. It is the key of the `verifier`'s comparison event by event |
| Resuming after a failover of the source, high availability of the engine | Phase 8 Step 5 | |
| Method of the comparison while the source is written to | Phase 8 | |
| Official name, licence, time of publication | The name is decided (2026-12-27): `pg-row-cdc`. The repository has been public since 2026-12-19. The licence is undecided | Decided when it is more complete. Until then there is no permission to use it. `v1.0-spec.md` decisions 1–3 |

## 11. Relation to the research note

The goal, the criteria of reliability, the state ownership of Actors, the bounded channels and backpressure, and the separation of data path and control path of the research note (`pg-row-cdc-research.md`) are followed as they are. The differences are as follows.

| Item | Research note | This plan | Reason |
|---|---|---|---|
| Store of the results | The same PostgreSQL as the source. Kafka is a design candidate | Separate from the source. A separate PostgreSQL for development, Kafka as the final target | Section 3 |
| Verification | Fault injection and comparison of keys | Eight layers. A separate `verifier` and deterministic simulation | The goal of a commercial level |
| Event format | The Debezium Envelope is the target format | Internal event model and encoders. The Debezium format is one encoder | Debezium is the standard for the level |
| Parallel pipeline | Basic structure. 10 kinds of Actor | Not introduced (Phase 9). Actors are added when needed | The time of each stage was measured (`measurement.md`): with every load the slow side is the sink, and receiving and interpreting is 23% or less of the time of the receiving side. The section that could be divided for parallel work was not the bottleneck |
| Runtime | Tokio multi-threaded and Rayon | Begins with a single thread and changes in Phase 7 | The first parallel section is the snapshot |
| Assembly of transactions | Transaction Actor | Rows are delivered in the order of arrival | Keeps the memory limit with large transactions |
| Common Core and Connector interface | v0.3 of the adjusted plan | The three interfaces are introduced in Phase 3 for the simulation. Generalisation for MySQL comes after v1.0 | The fake implementation becomes the second implementation, so there is a reason to extract them now |
| Structure of the repository | 17 crates | A workspace in the same direction. Crates are added when there is code for them | Section 7 |
| Polling mode | Kept as a baseline | Deleted in Phase 4. The `verifier` takes over the role of the reference path | A path independent of the engine is needed |

## 12. Handling of existing deliverables

| Deliverable | Handling |
|---|---|
| `v0.2-spec.md`, `dev-log-v0.2.md`, `measurement.md` | The records of v0.2. Development logs are divided into one file per phase |
| `v0.5-spec-draft.md` | The draft for several tables and types. Replaced by `v0.5-spec.md`. `v0.3-spec.md` is the spec of Phase 3 (restructuring) |
| `verify.sh`, `bench.sh`, `state-check.sql` | Used as they are until Phase 3. Moved to the `verifier` and the new setup in Phase 4 |
| `row_events`, `row_checkpoint` | Moved to the sink instance in Phase 4 |
| `pg-row-cdc-plan.docx` | Whether to update it is decided after this document is confirmed |
