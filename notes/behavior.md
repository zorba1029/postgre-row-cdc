# Rules of behaviour and limits

English | [한국어](behavior-kr.md)

| Item | Description |
|---|---|
| Reader | A developer who writes a program that receives the events delivered by `cdc`, or who considers adopting it |
| Purpose | Find out what is guaranteed, what is not delivered, and what a consumer has to do |
| Not covered | Settings and procedures for failures are in `operations.md`, the reasons for the design in the spec of each phase (`v0.N-spec.md`) |

**Summary.** Committed changes are delivered at least once, and every event has the key `(commit_lsn, event_index)`, by which duplicates can be recognised. Nothing is written to the source. DDL itself is not delivered, and after DDL that changes existing rows the table has to be read again.

## 1. Delivery and position

- Events and checkpoint are stored in one transaction of the sink, and only positions confirmed as stored are reported to the source.
- The checkpoint in the sink decides where a restart begins. The PostgreSQL sink does not insert the same commit LSN and index again.
- A transaction arrives as a whole, after it has been committed at the source. Streaming of transactions in progress and the prepare phase of two-phase commit are not used.
- When an unsupported replication message is received, the run ends with an error and that transaction is not acknowledged.
- A batch is committed at 1,000 rows (`CDC_BATCH_ROWS`) or 50 ms (`CDC_BATCH_AGE_MS`), at the end of a source transaction. One transaction of the PostgreSQL sink takes 2 round trips to the server; above 2,000 rows (`CDC_SINK_INSERT_ROWS`), it takes 1 more for every 2,000 rows.

## 2. Source

- `cdc` writes nothing to the source. It connects with an account that has only the replication privilege and `SELECT` on the tables of the publication (for the initial snapshot).
- It covers all tables of one publication and uses one slot. The names are settings (in the lab `row_lab_pub`, `row_lab_slot`).
- While `cdc` is stopped, the slot holds the WAL. If it is stopped for long, the source's disk can fill up.
- When the source fails over to a standby, the start check refuses it. How to continue has only been investigated ([failover-report.md](failover-report.md)).

## 3. Contents of the events

- **Replica identity.** All four (`DEFAULT`, `USING INDEX`, `FULL`, `NOTHING`) are handled. `FULL` writes the whole previous row to the WAL, so WAL usage can grow.
- **Large values that did not change (TOAST).** In an UPDATE of a table whose replica identity is not `FULL` they are not delivered, and the names of those columns are listed in `unchanged` of the event.
- **TRUNCATE.** Delivered as one event per table.
- **Values.** Integers and floating-point numbers are JSON numbers, booleans are JSON booleans, SQL NULL is JSON null. All other types (`numeric`, dates and times, `jsonb`, arrays and so on) are in PostgreSQL's text representation. `NaN`, infinities and `-0` are written as text.
- **Schema changes.** A new schema version is recorded together with the next change of that table, and an event points to its schema with `(relation_oid, schema_version)`. DDL itself is not delivered.
- **DDL that changes existing rows.** After a column with a default is added or a column is renamed, the state of the source cannot be rebuilt from the events alone ([v0.5-spec.md](v0.5-spec.md) 3.7). Read that table again with `cdc snapshot`.

How values are represented in the Debezium-compatible format is in [operations.md](operations.md), chapter 10.

## 4. Initial snapshot

- Only plain tables are read. A publication that contains a partitioned table, a table that other tables inherit from, a row filter, a column list or published generated columns is refused.
- On a first start without a slot (in the lab, prepare it with `cdc setup source --no-slot`), the existing rows are delivered as `READ` events and the changes follow. If the slot was created beforehand, delivery begins with the changes committed after the slot was created.
- After an interruption, tables that are done are skipped, and the table that was being read is read again from the beginning under a new snapshot.
- In a sink that is already in use, `cdc snapshot <schema.table>…` (`--all` for all tables) has tables read again. The running pipeline ends as `superseded` at its next commit or idle check (`CDC_IDLE_CHECK_SECS`, default 10 seconds), and the pipeline started next reads those tables and then continues the stream. Use it also when you need the existing rows of a table that was added to the publication later.
- **At `SNAPSHOT_BEGIN` a consumer must discard what it holds of that table.** The `READ` events written by an interrupted snapshot remain in the sink, so the valid ones are those after the last `SNAPSHOT_BEGIN`.
- Delivery of changes begins only when the snapshot has finished. In the configurations measured, writing to the sink was the bottleneck, so the number of reading connections (`CDC_SNAPSHOT_WORKERS`, default 4) does not change the total time.

## 5. Kafka sink

- One commit of the engine is one Kafka transaction, which writes the events, new schema versions and the position record together.
- **A consumer must read with `isolation.level=read_committed`.** Read that way, there are no duplicates, except for the known defect below.
- Events are written to one topic per table, `<prefix>.<schema>.<table>`. The key is the row's identity. The order between tables cannot be told from the topics alone.
- Tables whose replica identity is `FULL` or `NOTHING` have no key and use partition 0 only. The columns to use as key can be set with `sink.kafka.keys`.
- TRUNCATE and the markers `SNAPSHOT_BEGIN` and `SNAPSHOT_END` are written once to every partition.
- Tombstones are controlled by `sink.kafka.tombstones`. They are off in the default format and on in the Debezium format.
- The topics that `cdc setup sink` creates are `<prefix>.checkpoint` (position), `<prefix>.schemas` (schema versions) and `<prefix>.snapshots` (progress of the snapshots).
- One source transaction has to be written completely within the time limit of a Kafka transaction (default 15 minutes). A transaction that exceeds it does not get through.
- **Known defect.** Twice in CI, a broker that was killed during a commit recorded the transaction as complete without its markers when it came up again (Kafka 4.4.0, one broker, no replication). The events of that transaction were written to the topic twice; nothing was lost. `verifier kafka` reports this as `duplicated`. It is not fixed ([dev-log-v0.7.md](dev-log-v0.7.md), [v0.6-spec.md](v0.6-spec.md), chapter 6).

## 6. Start, restart, end

- At the start, the pairing of source and sink is checked. If the sink has a position but there is no slot, if the slot has been invalidated or is ahead of the checkpoint, or if the sink belongs to another source or has not been initialised, the run ends without retrying.
- A sink belongs to one slot. It is refused under another slot name.
- Only one `cdc` writes to a sink. The one that opened the sink last stays, and the superseded one ends as `superseded`.
- When a connection is lost or the other side does not answer, the pipeline starts again from the sink's checkpoint, at intervals of 1–30 seconds. Calls to the outside have time limits (sink calls 30 seconds, reading the start state and opening 10 seconds). If the source sends nothing for `wal_sender_timeout`, the connection is taken for lost.
- Settings are read at the start only.
- A sink whose storage format is that of Phase 4 (format 1) cannot be used. `cdc setup sink` says so; the sink has to be emptied and the slot created again.

## 7. Security and comparison

- For TLS of PostgreSQL connections only `disable` (default), `require` and `verify-full` are accepted. Client certificates are not supported.
- The admin address (`/metrics` and others) has no authentication. An address that is not local is opened only with `admin.allow_remote = 1`.
- The comparison while the source is written to (`verifier state --online`) copies the whole tables, and meanwhile `TRUNCATE` and `ALTER TABLE` on those tables wait.

## 8. See also

Configurations that were not verified and the remaining limits are in [operations.md](operations.md), chapter 9; what each phase left open is in chapter 6 of the specs [v0.4](v0.4-spec.md), [v0.5](v0.5-spec.md), [v0.6](v0.6-spec.md), [v0.7](v0.7-spec.md) and [v0.8](v0.8-spec.md).
