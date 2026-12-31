# Record of a test done by hand (as of Phase 5 Step 3)

English | [한국어](test-phase5-step3-kr.md)

- Date: 2026-12-19. Code: branch `v0.5-generalization`, the same content as commit `64d0f06` (Step 3).
- Reader: someone who looks at this project again later. Purpose: to run the pipeline by hand in two terminals and see what the lines on the screen mean.
- The output in this document is what was actually printed that day. LSNs, xids and times differ from run to run.

## Summary

When changes are made to `orders` on the source server, `cdc` stores them as JSON events in `row_events` on the sink server. The 7 changes made by hand and the 36,185 changes of the load generator were all stored, and the three comparisons of `verifier` found 0 differences. The test showed the following five things directly.

1. Values have types: `"id":4` and `"total_cents":1200` are numbers, not strings.
2. The stored event is of format 2: `v`, `op`, `key`, `before`, `after`. The table name is not in the event.
3. An event points to a schema version `(relation_oid, version)`, and the version is stored in the same transaction as the first event that uses it.
4. The engine does not stop when a logical message (`pg_logical_emit_message`) arrives.
5. The source and the sink agree: nothing is missing, extra, different or out of order.

## The whole flow

```mermaid
sequenceDiagram
    autonumber
    participant T2 as Terminal 2<br/>producer, psql, verifier
    participant SRC as Source server :55472<br/>row_lab.orders
    participant CDC as Terminal 1<br/>cdc (engine)
    participant SNK as Sink server :55476<br/>row_events, row_schemas, row_checkpoint

    T2->>SRC: INSERT / UPDATE / DELETE (commit)
    SRC-->>CDC: changes in the WAL (logical replication, pgoutput)<br/>Relation, Begin, Insert…, Commit
    Note over CDC: the decoder converts values by column type<br/>(int8 → number, text → string)
    CDC->>SNK: stored in one transaction<br/>(row_schemas if the version is new) + row_events + row_checkpoint
    SNK-->>CDC: committed
    CDC-->>SRC: reports the position that has been stored (the slot advances)
    T2->>SNK: queries with cdc inspect, psql
    T2->>SRC: verifier: reads the source and the reference slot
    T2->>SNK: verifier: reads the stored events and compares
```

The central rule is the order of numbers 5 and 6. The only position reported to the source server is one that the sink has finished storing (invariant I5). So even if the engine dies in the middle, changes that were not stored are delivered again.

## Preparation: the environment of the test

The default lab (55432/55436) was not used. Its sink holds events of format 1 from Phase 4, so `cdc setup` of the present code stops there and says that they are to be deleted. Instead, a separate Compose project was started on other ports.

```sh
cd ~/fun/rust-projects/postgres-cdc/postgres-row-cdc
unset DATABASE_URL
make build
make up SOURCE_PORT=55472 SINK_PORT=55476

export CDC_SOURCE_URL=postgresql://cdc_replicator:local_only@127.0.0.1:55472/row_lab
export CDC_SOURCE_ADMIN_URL=postgresql://postgres:local_only@127.0.0.1:55472/row_lab
export CDC_SINK_URL=postgresql://postgres:local_only@127.0.0.1:55476/row_sink
export VERIFIER_SOURCE_URL=postgresql://cdc_verifier:local_only@127.0.0.1:55472/row_lab
export VERIFIER_SINK_URL=$CDC_SINK_URL
export VERIFIER_WORK_URL=postgresql://postgres:local_only@127.0.0.1:55476/row_verify
export PAGER=cat

./target/debug/cdc setup
```

- The `export` lines have to be run in each terminal.
- `cdc setup` creates the tables, the publication, the slot and the roles on the source, and the tables and the checkpoint in the sink.
- Without `PAGER=cat`, `psql` shows wide results in `less`, and nothing is left on the screen after leaving it.

Two things that happened that day.

- Ports 55452/55456 were used first, and `Bind for 127.0.0.1:55456 failed: port is already allocated` was the result. 55456 is a port used by the proxy of `make faults`. The ports the scripts use are scattered over the range 55433–55466 and 55492, so numbers outside these have to be chosen. The half-made environment was removed with `docker compose -p postgres-row-cdc-55452-55456 down -v`.
- `psql` was not installed, which gave `zsh: command not found: psql`. It was installed with `brew install libpq` and then `brew link --force libpq`. To do without installing it, use the one inside the container, as in `docker exec -i postgres-row-cdc-55472-55476-source-1 psql -U postgres -d row_lab -c "..."`.

## 1. Running the engine (terminal 1)

```sh
RUST_LOG=info,sink_postgres=debug ./target/debug/cdc
```

`sink_postgres=debug` is there to show an `event` line for each row. At the default level (`info`) only one `stored` line is printed for each transaction.

```text
17:34:37.819  INFO stream{run=1}: cdc_engine::supervisor: consumer ready: public.orders mode=streaming start=0/197DBE8
17:34:37.849 DEBUG stream{run=1}: sink_postgres::sink: sink connected
17:34:37.856 DEBUG stream{run=1}: sink_postgres::sink: sink opened generation=1 floor=0/197DBE8 tables=0
```

| Line | Meaning |
|---|---|
| `consumer ready … start=0/197DBE8` | Reading starts from the checkpoint of the sink. The position of the sink decides, not that of the slot |
| `stream{run=1}` | The first life of the two actors. After a restart it is `run=2` |
| `sink opened generation=1` | The first pipeline that opened this sink. The number goes up by 1 with each opening, and the generation is checked at commit (one pipeline per sink) |
| `floor=0/197DBE8` | The checkpoint read at the opening. Transactions committed before it are not written when they are delivered again |
| `tables=0` | No schema version is stored yet |

## 2. Making changes (terminal 2)

```sh
id=$(./target/debug/producer create "Seoul" 1200)
psql "$CDC_SOURCE_ADMIN_URL" -c "UPDATE orders SET status='paid' WHERE id=$id"
psql "$CDC_SOURCE_ADMIN_URL" -c "DELETE FROM orders WHERE id=$id"
psql "$CDC_SOURCE_ADMIN_URL" -c "SELECT pg_logical_emit_message(true, 'lab', 'hello')"
```

```text
UPDATE 1
DELETE 1
 pg_logical_emit_message
-------------------------
 0/19C9C28
(1 row)
```

`producer create` prints only the id of the order it made to standard output (so it can be taken with `id=$(...)`). `0/19C9C28` is the position at which the logical message was written to the WAL.

That day `producer create` had been run a few more times before `psql` was installed, so four orders were made.

| id | What was done | State left in the source |
|---|---|---|
| 1 | INSERT | `created` |
| 2 | INSERT, UPDATE | `paid` |
| 3 | INSERT | `created` |
| 4 | INSERT, UPDATE, DELETE | none |

### What terminal 1 printed

The first event. The schema version is made.

```text
17:34:58.240  INFO stream{run=1}: sink_postgres::sink: schema version table=public.orders relation=16386 version=1 first=0/19C5A28
17:34:58.241 DEBUG stream{run=1}: sink_postgres::sink: rows sent rows=1
17:34:58.241 DEBUG stream{run=1}: sink_postgres::sink: event op=INSERT table=public.orders commit=0/19C5A28 index=0 key=null before=null after={"customer":"Seoul","id":1,"note":null,"origin":null,"status":"created","total_cents":1200}
17:34:58.244  INFO stream{run=1}: sink_postgres::sink: stored commit=0/19C5A28 xid=755 events=1 inserted=1
```

The INSERT, UPDATE and DELETE of id 4.

```text
17:41:54.822 DEBUG … event op=INSERT table=public.orders commit=0/19C9A70 index=0 key=null before=null after={"customer":"Seoul","id":4,"note":null,"origin":null,"status":"created","total_cents":1200}
17:41:54.826  INFO … stored commit=0/19C9A70 xid=759 events=1 inserted=1
17:41:54.866 DEBUG … event op=UPDATE table=public.orders commit=0/19C9B28 index=0 key=null before={"customer":"Seoul","id":4,"note":null,"origin":null,"status":"created","total_cents":1200} after={"customer":"Seoul","id":4,"note":null,"origin":null,"status":"paid","total_cents":1200}
17:41:54.870  INFO … stored commit=0/19C9B28 xid=760 events=1 inserted=1
17:41:54.894 DEBUG … event op=DELETE table=public.orders commit=0/19C9BB8 index=0 key=null before={"customer":"Seoul","id":4,"note":null,"origin":null,"status":"paid","total_cents":1200} after=null
17:41:54.898  INFO … stored commit=0/19C9BB8 xid=761 events=1 inserted=1
```

How to read it.

| Part | Meaning |
|---|---|
| `schema version … version=1 first=0/19C5A28` | Version 1 of `orders` was made. `first` is equal to `stored commit=` just below. This means that the version and the first event that uses it went into the same sink transaction. Later events point to the same version, so this line does not appear again |
| `commit=0/19C9A70 index=0` | The key of the event: the commit position of the source transaction and the number within it. If the same key comes again, `ON CONFLICT DO NOTHING` filters it out |
| `"id":4`, `"total_cents":1200` | Values of `int8` columns are carried as numbers. Up to Phase 4 it was `"id":"4"` |
| `key=null` | Because the replica identity of `orders` is `FULL`. In that case the whole row comes in `before` instead of a key |
| `before`, `after` | INSERT has only `after`, DELETE only `before`, UPDATE both |
| `table=public.orders` | Only in the log. The stored event has no table name; the columns `relation_oid` and `schema_version` point to it |
| `stored … events=1 inserted=1` | One source transaction has been stored. For a transaction that is delivered again it is `inserted=0` |
| No line after the message | Logical messages are dropped. The line that says so is in the debug log of `source_postgres` (`logical message dropped`), so it is not visible with these settings. If there is no `ERROR` or `restarting`, this is normal |

## 3. Looking at what was stored (terminal 2)

```sh
./target/debug/cdc inspect
```

```text
0/19C5A28 #0 public.orders v1 {"v": 2, "op": "INSERT", "key": null, "after": {"id": 1, "note": null, "origin": null, "status": "created", "customer": "Seoul", "total_cents": 1200}, "before": null}
0/19C9458 #0 public.orders v1 {"v": 2, "op": "INSERT", "key": null, "after": {"id": 2, …}, "before": null}
0/19C9548 #0 public.orders v1 {"v": 2, "op": "UPDATE", "key": null, "after": {"id": 2, … "status": "paid", …}, "before": {"id": 2, … "status": "created", …}}
0/19C9610 #0 public.orders v1 {"v": 2, "op": "INSERT", "key": null, "after": {"id": 3, …}, "before": null}
0/19C9A70 #0 public.orders v1 {"v": 2, "op": "INSERT", "key": null, "after": {"id": 4, …}, "before": null}
0/19C9B28 #0 public.orders v1 {"v": 2, "op": "UPDATE", "key": null, "after": {"id": 4, … "status": "paid", …}, "before": {"id": 4, … "status": "created", …}}
0/19C9BB8 #0 public.orders v1 {"v": 2, "op": "DELETE", "key": null, "after": null, "before": {"id": 4, … "status": "paid", …}}
```

There are 7 lines (INSERT 4, UPDATE 2, DELETE 1). A line consists of `commit position #number table v<version> event`, and `public.orders v1` was added by a join with `row_schemas`. The keys in the JSON are in another order than in the log because `jsonb` stores keys in its own order.

```sh
psql "$CDC_SINK_URL" -c "SELECT relation_oid, version, table_name, replica_identity, first_commit_lsn FROM row_schemas"
```

```text
 relation_oid | version | table_name | replica_identity | first_commit_lsn
--------------+---------+------------+------------------+------------------
        16386 |       1 | orders     | f                | 0/19C5A28
```

The column `columns` holds the six columns in the order of the table (it is easier to read with `-x` and `jsonb_pretty(columns)`).

| name | type | type_oid | key |
|---|---|---|---|
| id | int8 | 20 | true |
| customer | text | 25 | true |
| total_cents | int8 | 20 | true |
| status | text | 25 | true |
| note | text | 25 | true |
| origin | text | 25 | true |

The `key` of every column is `true` because the server marks them so when the identity is `FULL`. For this reason the `key` of an event is decided by `replica_identity` (`f`), not by this mark.

```sh
psql "$CDC_SINK_URL" -c "SELECT commit_lsn, event_index, xid, schema_version, commit_time, event->>'op' AS op FROM row_events ORDER BY 1, 2"
```

```text
 commit_lsn | event_index | xid | schema_version |          commit_time          |   op
------------+-------------+-----+----------------+-------------------------------+--------
 0/19C5A28  |           0 | 755 |              1 | 2026-12-19 08:34:58.23498+00  | INSERT
 0/19C9458  |           0 | 756 |              1 | 2026-12-19 08:36:30.322207+00 | INSERT
 0/19C9548  |           0 | 757 |              1 | 2026-12-19 08:37:31.147726+00 | UPDATE
 0/19C9610  |           0 | 758 |              1 | 2026-12-19 08:37:34.511451+00 | INSERT
 0/19C9A70  |           0 | 759 |              1 | 2026-12-19 08:41:54.811621+00 | INSERT
 0/19C9B28  |           0 | 760 |              1 | 2026-12-19 08:41:54.859298+00 | UPDATE
 0/19C9BB8  |           0 | 761 |              1 | 2026-12-19 08:41:54.887175+00 | DELETE
```

- The `xid` values 755–761 are the same as `stored … xid=` in the engine's log.
- `commit_time` is the time at which the transaction was committed on the source (UTC). `08:34:58.235` in the first line is 17:34:58.235 Korean time, and the engine printed `stored` at 17:34:58.244. The difference of about 9 ms is the delivery latency of that event.

## 4. Verification (terminal 2)

```sh
./target/debug/verifier reference start
./target/debug/producer load --seed 7 --sessions 3 --transactions 100 --journal /tmp/journal.jsonl
sleep 3
./target/debug/verifier state
./target/debug/verifier events
./target/debug/verifier journal /tmp/journal.jsonl
```

`verifier` compares the stored events with three different references. It shares no code with the pipeline.

```mermaid
flowchart LR
    subgraph Source server
        O[(orders<br/>current state)]
        R[reference slot<br/>test_decoding]
    end
    J[/journal.jsonl<br/>written by producer load/]
    subgraph Sink server
        E[(row_events)]
    end
    E -- "applies the events in order<br/>and rebuilds the table" --> S{{state}}
    O --> S
    R -- "changes decoded separately by the server" --> V{{events}}
    E --> V
    J -- "record of commits and rollbacks" --> W{{journal}}
    E --> W
```

| Comparison | Reference | What it catches |
|---|---|---|
| `state` | The current state of the source's table | Omissions, duplicates and differing values that change the final result |
| `events` | The same WAL decoded by the server with `test_decoding` | For each change: omissions, additions, differing values, order |
| `journal` | The outcome of each transaction as written by the load generator | Something committed is absent or present twice, something rolled back is present |

`reference start` is run before the load because the server keeps only the changes made after the reference slot was created.

### The result in terminal 2

```text
reference slot=verifier_reference from=0/19C9DD0
INFO producer::load: load starts settings=Settings { seed: 7, run: 1, sessions: 3, transactions: 100, big_rows: 20000, two_phase: false } plan_only=false
load seed=7 run=1 sessions=3 transactions=300 committed=264 rolled_back=36 failed=1 unknown=0 reconnects=0 seconds=5.9
INFO verifier::state: copied to the work database source_rows=35716 events=36192
state source_rows=35716 events=36192 rebuilt_rows=35716 missing=0 extra=0 different=0
INFO verifier::events: reference read transactions=243 changes=36185 upto=0/2131860
events from=0/19C9DD0 upto=0/2131860 reference_transactions=243 reference_events=36185 sink_transactions=243 sink_events=36185 missing=0 extra=0 different=0 misordered=0
journal transactions=279 committed=243 rolled_back=36 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0
```

The lines that begin with `INFO` are the log on standard error; the others are the result lines on standard output. Scripts read only `field=value` of the result lines.

| Line | Meaning |
|---|---|
| `load` | 3 sessions with 100 each ran 300 transactions in 5.9 seconds. 264 committed, 36 rolled back. `unknown=0` means that there is no transaction whose outcome is not known. `failed=1` means that one statement failed, and the outcome of its transaction was judged as recorded too |
| `state` | The table rebuilt from 36,192 events has 35,716 rows, and the source has 35,716 rows too. No row is missing, extra or different |
| `events` | The 243 transactions and 36,185 changes of the reference and those of the sink are equal in number, and nothing is missing, extra, different or out of order |
| `journal` | The 243 committed ones are in the sink once each (`missing=0 duplicated=0`), and the 36 rolled back ones are not (`rolled_back_present=0`). The rows of statements undone with a savepoint are not there either (`undone_present=0`) |

Two places where the numbers differ.

- **36,192 and 36,185.** `state` uses every event in the sink, and `events` looks only at the range after `reference start` (`from=0/19C9DD0`). The difference of 7 is the events made by hand before that.
- **264 commits and 243.** 21 transactions of `load` leave no marker row in `orders` and are not compared by `journal`. The totals, 300 and 279, differ by the same 21, and 243 is equal to the number of reference transactions of `events`.

### Terminal 1 in the meantime

```text
17:51:21.386 DEBUG … event op=INSERT table=public.orders commit=0/21312E8 index=4 key=null before=null after={"customer":"c1","id":1001000000020189,"note":null,"origin":"r1.s1.t99.n4","status":"created","total_cents":81909}
17:51:21.386 DEBUG … event op=DELETE table=public.orders commit=0/21312E8 index=5 key=null before={"customer":"c1","id":1001000000000254,"note":null,"origin":"r1.s1.t18.n23","status":"returned","total_cents":2249} after=null
17:51:21.387 DEBUG … event op=UPDATE table=public.orders commit=0/21312E8 index=6 key=null before={… "id":1001000000019993, "origin":"r1.s1.t78.n15","status":"shipped","total_cents":8835} after={… "origin":"r1.s1.t99.n7","status":"paid","total_cents":31332}
17:51:21.392  INFO … stored commit=0/21312E8 xid=1531 events=7 inserted=7
```

- The three lines have the same `commit=`. They are changes of one source transaction, and `index` is the order within it. `stored … events=7` is that whole transaction.
- `r1.s1.t99.n4` in `origin` is the origin that the load generator writes into a row: run 1, session 1, transaction 99, statement 4. The `journal` comparison uses it to connect rows with transactions.
- A large `bigint` such as `1001000000020189` is carried as a number too.

## 5. Ending the engine (terminal 1)

Ctrl-C was pressed in terminal 1.

```text
17:51:21.392  INFO stream{run=1}: sink_postgres::sink: stored commit=0/21312E8 xid=1531 events=7 inserted=7
^C18:01:34.288  INFO stream{run=1}: cdc_engine::supervisor: stop requested; storing what was received
18:01:34.288  INFO stream{run=1}: cdc_engine::supervisor: consumer stopped
```

| Line | Meaning |
|---|---|
| `stop requested; storing what was received` | The signal to end was received. The engine stops reading new changes and stores in the sink what it has already received |
| `consumer stopped` | Storing and reporting the position are finished and the two actors have ended. The exit code is 0 |

The engine does not die at once on the signal; it finishes its work first and then ends. The two lines have the same time because nothing was left to store. The last `stored` was at 17:51, and there was no change on the source in the 10 minutes after it.

After such an end, the slot position on the source and the checkpoint of the sink must be equal (the condition that the `graceful stop` check of `make verify` looks at). This was checked in terminal 2.

```sh
psql "$CDC_SOURCE_ADMIN_URL" -c "SELECT confirmed_flush_lsn FROM pg_replication_slots WHERE slot_name='row_lab_slot'"
psql "$CDC_SINK_URL" -c "SELECT end_lsn, generation, owner FROM row_checkpoint"
```

```text
 confirmed_flush_lsn
---------------------
 0/2144B20

  end_lsn  | generation |         owner
-----------+------------+------------------------
 0/2144B20 |          1 | 18f29aaf04099b70-37269
```

The two values are equal: `0/2144B20`.

| Value | Meaning |
|---|---|
| `confirmed_flush_lsn` | The position that the engine reported to the source server as "stored up to here". The server may delete the WAL before it |
| `end_lsn` | The checkpoint that the sink stored in the same transaction as the events. The next run starts here |
| `generation` | How many times this sink was opened. When the engine is run again it becomes 2 |
| `owner` | The name chosen by the engine process that opened this sink. When another pipeline opens the sink this value changes, and the earlier one notices it at its commit and ends as `superseded` |

It is also normal that the position lies after the last event (`0/21312E8`). The WAL of the source keeps growing a little after the load has ended (the work of the `verifier`'s reference slot, the server's checkpoints and so on). While there is no change to `orders`, the engine receives the server's keepalives and advances only the position, at most once every 10 seconds. So the slot does not hold back the WAL even when the table is quiet.

## 6. The version after a restart (not run that day)

Run the engine again, then make one more order.

```sh
./target/debug/producer create "Busan" 500
psql "$CDC_SINK_URL" -c "SELECT relation_oid, version, first_commit_lsn FROM row_schemas"
```

What is expected: the engine's first lines contain `sink opened generation=2 … tables=1`, no `schema version` line appears, and `row_schemas` still has version 1 only. The reopened sink reads the stored version and goes on from it. This path is verified by the `schema` check of `make verify` after 12 crashes.

## 7. Cleaning up

Run this when the engine has ended. Only this test environment and its data are deleted.

```sh
docker compose -p postgres-row-cdc-55472-55476 down -v
```

## What this test does not show

- Failures (a crash of the engine, a server restart, a network interruption) are covered by `make verify` and `make faults`.
- Tables other than `orders`, other replica identities, TRUNCATE and schema changes belong to Steps 4 and 5. The present engine stops at a change of a table other than `orders`. To see values of other types, add the table to the publication and use `./target/debug/cdc tap --once` while the engine is off (it only shows the events and stores nothing).
