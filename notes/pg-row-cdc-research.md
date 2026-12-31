# PostgreSQL Row CDC research notes

English | [한국어](pg-row-cdc-research-kr.md)

**16–17 December 2026 · Rust / PostgreSQL 17**

> "The producer should only have to handle the business logic."

The new project started from this question. The order application changes only the order table. The CDC engine collects the changes through the logical replication that PostgreSQL provides. SQL that an operator runs directly takes the same path. What we design ourselves is, at its core, the **order, storage, recovery and parallel processing** of changes.

| Item | Basis |
|---|---|
| Repository | [zorba1029/postgre-row-cdc](https://github.com/zorba1029/postgre-row-cdc) · started as a private repository |
| Local directory / Cargo package | `postgres-row-cdc/` / `pg-row-cdc` |
| Implementation referred to | [397a73f](https://github.com/zorba1029/postgre-row-cdc/tree/397a73fb0732a07e1af37f0e7ffccb3876f56c40) · the first implementation `9dbdefa` merged with the history of the remote README |
| Implemented | A single orders table, SQL Peek, separate Producer and Consumer, atomic storage of results and checkpoint, verification of reprocessing |
| Next development goal | Logical streaming, safe feedback, reconnection, load measurement by stage |
| Long-term proposal | Reliability at the level of Debezium, several DBMSs, an actor-based pipeline, a management console, open-source release |
| Directions excluded | A physical WAL parser and direct access to the pg_wal files |

This document rearranges by subject the technical questions and answers that came up in conversation. For the execution logs, real verification and hypothetical examples are kept apart. Of the code below, a **design proposal** includes APIs and commands that do not exist in the present version. In a Markdown viewer that supports Mermaid the flowcharts are shown as pictures. All diagrams are inside the text, so that opening this one file on a MacBook is enough.

## Contents

[Appendix · Main functions of the present implementation and the verification scripts](#impl)

1. [Why a new project was started](#s1)
2. [One Cargo project and two executables](#s2)
3. [Real logs and the storage boundary](#s3)
4. [Who reads the WAL: from SQL to streaming](#s4)
5. [Which of the four methods does Debezium use](#s5)
6. [What it means to aim at the level of Debezium](#s6)
7. [Conditions for production and an open-source release](#s7)
8. [Can the same project support MySQL too](#s8)
9. [Asynchronous I/O and multi-threaded CPU work](#s9)
10. [Actor, CSP, SEDA and channel pipelines](#s10)
11. [Mailbox, actor implementation, channel contract](#s11)
12. [Restoring order and committing safely](#s12)
13. [Backpressure, memory and the M4 Max experiment](#s13)
14. [Control path, supervision tree and safe shutdown](#s14)
15. [Web management console and real-time monitoring](#s15)
16. [Settings, operating commands and web security](#s16)
17. [How the code structure and the roadmap changed](#s17)
18. [Decisions to verify in the next development](#s18)

<a id="s1"></a>

## 1. Why a new project was started

### The question raised by the earlier project

In the first `postgres-cdc`, the INSERT of an order and the emission of a logical message were put into the same transaction. The first argument of the emitting function is true, so events of rolled back orders are not delivered. This is a valid design for the purpose of confirming an order and its domain event together.

```sql
BEGIN;
INSERT INTO source_orders (id, customer_id, status, total_cents)
VALUES ($1, $2, 'created', $3);
-- the JSON string bound separately
SELECT pg_logical_emit_message(true, 'order-events', $1::text);
COMMIT;
```

```mermaid
flowchart TD
    A[Earlier Producer] --> B[INSERT of the order]
    B --> C[Make JSON and emit logical message]
    C --> D[COMMIT]
    D --> E[(PostgreSQL WAL)]
    E --> F[Consumer interprets the M message]
    F --> G[(Sink)]
    style C fill:#ffe1d7,color:#111
```

The problem was the case in which another application or a DBA ran an INSERT directly. PostgreSQL can send the change of that row too, but the earlier Consumer processed only B, M and C and ignored R, I, U and D. So rows for which no separate message was emitted did not appear in the sink.

### The question the new project has to answer

> If I change the status of an order in DBeaver, can it be captured even when the Producer is not running?

**Yes.** It is enough to modify `public.orders`, which is published, with ordinary SQL and commit. Replace the ID in the UPDATE below with a real order ID.

```sql
UPDATE public.orders SET status = 'completed' WHERE id = 5;
```

```mermaid
flowchart TD
    A[Rust order application] --> DB[(PostgreSQL)]
    B[Java service] --> DB
    C[Python batch job] --> DB
    D[DBA or DBeaver] --> DB
    DB --> W[WAL]
    subgraph CDC[Independent CDC path]
      W --> L[Logical Decoding]
      L --> P[pgoutput]
      P --> R[Rust Consumer]
      R --> E[Interpret rows and build events]
      E --> S[(Store results)]
    end
```

| Comparison | Earlier domain events | New row-based CDC |
|---|---|---|
| When it occurs | A business event emitted explicitly | A committed row change of what is published |
| Producer | Order processing and emitting JSON | Ordinary order SQL |
| Meaning | States the business intent, such as order.created | INSERT, UPDATE, DELETE and row values |
| External SQL | Reflected in the result only with a separate message | Collected automatically if it meets the publication's conditions |
| Protocol | B, M, C | B, R, I, U, D, C |
| Schema dependency | Event contract | Source columns and types, Replica Identity |
| Principle reused | ACK after storing, no duplicates on reprocessing | The same principle applied to row events |

The fact that the status of a row became paid does not by itself establish who approved the payment and for what reason. If that information is needed, a business data contract is designed separately.

<a id="s2"></a>

## 2. One Cargo project and two executables

> "I want the Producer and the Consumer to be separate executables, and to see them work in real time."

```text
postgres-row-cdc/
├── Cargo.toml           two [[bin]] targets
├── Cargo.lock
├── compose.yaml         PostgreSQL 17, wal_level=logical
├── schema.sql           source, results, checkpoint, Publication
├── README.md
├── live-test.sh         runs the two processes together
├── smoke.sh             direct SQL, rollback, crash recovery
└── src/
    ├── producer.rs      creating orders and the demo scenario
    ├── consumer.rs      setup, consume, persist, inspect
    ├── pgoutput.rs      protocol v1 decoder
    └── lib.rs           connection and log time
```

```mermaid
flowchart LR
    A[Terminal 2 · producer] -->|ordinary SQL| DB[(orders)]
    DB --> W[WAL]
    W --> P[pgoutput]
    P -->|SQL Peek result| C[Terminal 1 · consumer]
    C --> S[(row_events and row_checkpoint)]
    C --> L[before / after log]
    S -->|commit confirmed| X[Advance the slot]
```

This is the most important part of the [Producer code](https://github.com/zorba1029/postgre-row-cdc/blob/397a73f/src/producer.rs). It needs neither a call to a CDC module nor a trigger.

```rust
use postgres::Client;

pub fn create_order(db: &mut Client, customer: &str, cents: i64) -> Result<i64, postgres::Error> {
    let row = db.query_one(
        "INSERT INTO public.orders(customer,total_cents) VALUES ($1,$2) RETURNING id",
        &[&customer, &cents],
    )?;
    Ok(row.get(0))
}
```

The demo repeats a sequence: it INSERTs an order of its own, UPDATEs it to paid and DELETEs it. Each SQL statement is committed independently. In a real service the existing business application has the role of the Producer, so this demo executable is not needed.

### Steps to reproduce it on a MacBook

If the working directory exists already, skip the clone. The remote name is **postgre-row-cdc**, the local name **postgres-row-cdc**. Have Docker Desktop, Compose v2 and Rust stable ready. The port of the lab is 55432.

```bash
cd /Users/zorba-m4max/fun/rust-projects/postgres-cdc/
git clone https://github.com/zorba1029/postgre-row-cdc.git postgres-row-cdc
cd postgres-row-cdc
rustc --version
cargo --version
docker --version
docker compose version
git --version
```

```bash
# terminal 1 · project root
unset DATABASE_URL
docker compose up -d --wait
cargo build --locked --bins
./target/debug/consumer setup
./target/debug/consumer
```

```bash
# terminal 2 · run after consumer ready has appeared
cd ~/fun/rust-projects/postgres-cdc/postgres-row-cdc
unset DATABASE_URL
./target/debug/producer demo 1000
# to create a single one, after stopping with Ctrl+C
./target/debug/producer create customer-A 1200
```

```bash
# terminal 3 · look at the DB
cd ~/fun/rust-projects/postgres-cdc/postgres-row-cdc
docker compose exec db psql -U postgres -d row_lab
```

```sql
SELECT * FROM public.orders;
UPDATE public.orders SET status='paid' WHERE customer='customer-A';
SELECT commit_lsn, event_index, xid, event
FROM public.row_events ORDER BY commit_lsn, event_index;
SELECT * FROM public.row_checkpoint;
```

While it runs, keep only one Consumer on the same slot. A session-level advisory lock prevents this program from running twice. Stop the two processes with Ctrl+C and run the following as needed.

```bash
./target/debug/consumer --once
./target/debug/consumer inspect
cargo test --locked
sh live-test.sh
sh smoke.sh
docker compose stop
```

The tests add orders to a dedicated DB. The present program is for a local lab and does not use TLS. Do not run the lab's setup on a production DB.

<a id="s3"></a>

## 3. Real logs and the storage boundary

### Order number 5 as observed in the two processes

Below are the times and the central fields of a log from a run on a PostgreSQL 17 in the cloud. Repeated fields such as customer and amount were left out.

```text
1797433234996 producer INSERT id=5 status=created
1797433235505 consumer INSERT commit=0/19D46C8 before=null after=created
1797433236003 producer UPDATE id=5 status=paid
1797433236032 consumer UPDATE commit=0/19D49B8 before=created after=paid
1797433237005 producer DELETE id=5
1797433237056 consumer DELETE commit=0/19D4CE0 before=paid after=null
```

| Observation | Result | Time difference between the two logs |
|---|---|---:|
| INSERT | Status of the new row: created | 509ms |
| UPDATE | created → paid | 29ms |
| DELETE | paid just before the deletion, null afterwards | 51ms |

This is the difference between the output of the Producer and the output of the Consumer after storing. It is a short observation of 3 cases, so it cannot be generalised to p99 or production performance. The DB's response time and scheduling time are added, so the polling interval of 500ms is not an upper bound of the latency.

### What was actually verified

| Scenario | Verified result |
|---|---|
| Independent processes | INSERT → UPDATE → DELETE for the same ID |
| Direct SQL | A separate INSERT by psql is recorded in the sink |
| UPDATE and DELETE in the same transaction | The same commit_lsn and consecutive event_index; the state after the UPDATE equals the state before the DELETE |
| A rolled back DELETE | No additional event |
| Kill directly after storing | Exit code 86; after the restart the same commit has inserted=0 |
| Checkpoint | At the end of the test confirmed_flush_lsn ≥ the stored end_lsn |
| Unit tests of the decoder | Damaged input is refused; unchanged TOAST and NULL are handled |

```text
commit=0/198A288 events=1 inserted=1
[exit 86]
commit=0/198A288 events=1 inserted=0
commit=0/198A350 events=1 inserted=1
commit=0/198A468 events=2 inserted=2
INSERT,INSERT,UPDATE,DELETE
PASS
```

### SQL structure and crash recovery

```sql
CREATE TABLE IF NOT EXISTS public.orders(
 id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
 customer text NOT NULL,
 total_cents bigint NOT NULL CHECK(total_cents >= 0),
 status text NOT NULL DEFAULT 'created',
 note text
);
ALTER TABLE public.orders REPLICA IDENTITY FULL;
CREATE TABLE IF NOT EXISTS public.row_events(
 commit_lsn pg_lsn NOT NULL,
 event_index integer NOT NULL,
 xid bigint NOT NULL,
 event jsonb NOT NULL,
 PRIMARY KEY(commit_lsn,event_index)
);
CREATE TABLE IF NOT EXISTS public.row_checkpoint(
 slot_name text PRIMARY KEY,
 end_lsn pg_lsn NOT NULL
);
DO $$
BEGIN
 IF NOT EXISTS (SELECT FROM pg_publication WHERE pubname='row_lab_pub') THEN
  CREATE PUBLICATION row_lab_pub FOR TABLE public.orders
   WITH (publish='insert,update,delete');
 END IF;
END $$;
```

setup applies the SQL above and then prepares the pgoutput slot `row_lab_slot`. What is published is orders alone. The results and the checkpoint are written to the same DB, but these two tables are not in the Publication, so the engine does not collect its own results again.

```mermaid
sequenceDiagram
    participant W as PostgreSQL slot
    participant C as Consumer
    participant S as Result DB
    C->>W: Peek
    W-->>C: BEGIN / RELATION / row changes / COMMIT
    C->>S: BEGIN, INSERT events, UPSERT checkpoint
    C->>S: COMMIT
    S-->>C: stored
    alt normal
      C->>W: advance_slot(end_lsn)
    else ended just before the ACK
      Note over C: exit 86, then restart
      C->>W: Peek
      W-->>C: the same transaction
      C->>S: skip existing keys, keep checkpoint, COMMIT
      C->>W: advance_slot(end_lsn)
    end
```

The earlier `postgres-cdc` project also put consumer_name into the key. The new project uses `(commit_lsn, event_index)` on the assumption of a single source. XIDs are reused, so an XID alone is not used as a permanent identifier. The checkpoint stores end_lsn, the end of the commit record. The present serial code uses GREATEST so that it does not go back to an earlier position. **If storing is parallelised later, this logic, which takes only the maximum of what is completed, cannot be used as it is.**

| Moment of interruption | Results stored | Restart |
|---|---|---|
| Directly after Peek | None | Queried from the same position |
| During the result transaction | Unfinished work is rolled back | Stored again |
| Directly after the storing commit | Done | Duplicate inserts of the same key are skipped |
| After the slot advanced | Done | Usually from the next change on; duplicates are also allowed for after a server recovery |

Delivery is at least once. Assuming the same source history and the same event numbering, a result row remains only once. External payments, notifications and the like do not become idempotent automatically. The initial snapshot is not supported, so rows that existed before the slot was created are not copied automatically.

<a id="s4"></a>

## 4. Who reads the WAL: from SQL to streaming

### 4.1 Who reads the WAL?

"I thought it would read and process the WAL log files directly, but this work itself is also done through DB queries. Is that right?"

Yes. The present consumer.rs requests the changes with an SQL function. It is the PostgreSQL server that reads the WAL and interprets the physical records as logical changes. Rust takes the values of an order before and after the change out of the binary messages the server returns.

```rust
let rows = db.query(
    "SELECT data FROM pg_logical_slot_peek_binary_changes(
        'row_lab_slot', NULL, 1000, 'proto_version','1',
        'publication_names','row_lab_pub')",
    &[],
)?;
```

```mermaid
flowchart TD
    n0["Rust Consumer  ·  db.query()"]
    n1["PostgreSQL  ·  SQL executor → open the logical replication slot"]
    n2["WAL Reader  ·  read the records of pg_wal"]
    n3["Logical decoding  ·  restore transactions and row changes"]
    n4["pgoutput  ·  encode logical messages"]
    n5["Rust  ·  receive data → pgoutput.rs → JSON"]
    style n5 fill:#ccf0e8,color:#123
    n0 --> n1
    n1 --> n2
    n2 --> n3
    n3 --> n4
    n4 --> n5
```

*Figure 1    From top to bottom, the order from the SQL request to receiving the binary result.*

#### Does it keep querying the orders table?

It does not read the whole table and compare it with the previous result. The target of the SELECT is a logical decoding function connected to the replication slot. As long as the order application just runs SQL, changes committed by other programs or by DBeaver can be collected through the same path too.

### 4.2 If the files were followed directly

The structure first thought of was that Rust opens the log directory and follows the end of the file. It looks similar to tail -f on a text log, but the WAL is a binary log made of pages and records.

```text
$PGDATA/
└── pg_wal/
    ├── 000000010000000000000001
    ├── 000000010000000000000002
    ├── 000000010000000000000003
    ├── 000000010000000000000004
    └── archive_status/
```

```mermaid
flowchart TD
    n0["Application → PostgreSQL"]
    n1["WAL segment file"]
    n2["Rust  ·  read the file → parse pages and records"]
    n3["Reassemble transactions → restore row changes"]
    n4["Make events → Sink"]
    n0 --> n1
    n1 --> n2
    n2 --> n3
    n3 --> n4
```

*Figure 2    The work Rust would take on, assuming direct file access.*

#### Is one file one transaction?

The default segment size is 16MB. Records of several transactions are mixed in one file, and one record may continue into the next page or segment. The boundary of a file alone cannot decide that the processing of one order is complete.

The LSN, which gives a WAL position, and the XID, the transaction ID, also have different uses. The LSN tells how far has been read, the XID which transaction something belongs to.

### 4.3 Four methods of collecting the WAL

The four methods are easy to compare when two things are told apart: first where the data comes from, then what form it has when it arrives in Rust.

```mermaid
flowchart TD
    n0["WAL"]
    n1["Logical decoding in the server"]
    style n1 fill:#ccf0e8,color:#123
    n2["Kept as physical WAL"]
    n3["① SQL polling"]
    n4["② Logical streaming"]
    style n4 fill:#ccf0e8,color:#123
    n5["③ Physical streaming"]
    n6["④ Reading files directly"]
    n0 --> n1
    n0 --> n2
    n1 --> n3
    n1 --> n4
    n2 --> n5
    n2 --> n6
```

*Figure 3    ① and ② can use the same pgoutput decoder.*

| Item | ① SQL polling | ② Logical stream | ③ Physical stream | ④ Direct reading |
| --- | --- | --- | --- | --- |
| Access path | SQL function | Replication protocol | Replication protocol | File I/O |
| Data received | Logical changes | Logical changes | Physical WAL | Physical WAL |
| SQL to query changes | Periodic requests | Not needed after connecting | Not needed after connecting | Not needed |
| Delivery latency | Affected by the query interval | Sent continuously | Sent continuously | Depends on how files are followed |
| Who restores rows | Server | Server | Separate implementation on the receiver | Separate implementation of a file reader |
| Remote server | Possible | Possible | Possible | Needs file access |
| Relative difficulty | 2 / 5 | 3 / 5 | 4 / 5 | 5 / 5 |

#### The choice of this project

The present ① is good for experimenting with processing positions and redelivery. For the next step ② is chosen. It keeps the advantage that PostgreSQL interprets the physical WAL, and reduces the queries repeated while there are no changes.

The difficulty is a relative estimate of the amount of implementation needed to complete row-based CDC. Transfer latency and CPU usage have to be measured under a real load.

### 4.4 SQL polling in the present code, and confirming what was processed

The present Consumer separates Peek, which reads changes from the slot in advance, from Advance, which moves the position of completed processing forward. Between the two there is time to store the results safely.

```mermaid
sequenceDiagram
    participant P0 as Rust Consumer
    participant P1 as PostgreSQL
    P0->>P1: SELECT … peek_binary_changes()
    P1->>P0: binary messages B / R / I / C
    Note over P0,P1: events and checkpoint stored in the same transaction
    P0->>P1: pg_replication_slot_advance(end_lsn)
    P1->>P0: position of the advanced slot
    P0->>P1: next Peek request
    P1->>P0: empty result
    Note over P0,P1: if rows.is_empty(), wait 500ms
    P0->>P1: next Peek request
```

*Figure 4    If there is data, the next batch is queried at once. With --once it ends after one batch.*

#### What do the arguments of the query mean?

| Argument | Role |
| --- | --- |
| row_lab_slot | The logical slot that manages the processing position and the WAL needed |
| NULL / 1000 | No upper LSN. The number of changes is a request and can be exceeded at a transaction boundary. |
| proto_version = 1 | Version of the pgoutput message format |
| publication_names = row_lab_pub | Selects only the row changes of public.orders, which is published |

Peek does not consume the confirmed position. get_binary_changes consumes while it reads, so recovery becomes difficult if it is interrupted before storing. Polling requests continue even when idle.

### 4.5 Connection and transfer of logical streaming replication

Logical streaming makes a replication connection at the start and keeps receiving, on that connection, the changes the server sends. Debezium's PostgreSQL connector can also use pgoutput and the logical replication protocol.

```sql
START_REPLICATION SLOT row_lab_slot LOGICAL 0/0
    (proto_version '1', publication_names 'row_lab_pub')
```

This is an example of a command sent in replication mode. It has to be distinguished from a SELECT run in an ordinary SQL session. Streaming starts at the later of the requested position and the slot's confirmed_flush_lsn, so specifying 0/0 does not bring back history that has already been confirmed.

```mermaid
sequenceDiagram
    participant P0 as Rust Consumer
    participant P1 as PostgreSQL
    participant P2 as WAL
    P0->>P1: replication connection · replication=database
    P0->>P1: START_REPLICATION
    P1->>P0: CopyBothResponse
    P2->>P1: INSERT committed
    P1->>P0: XLogData · B / R / I / C
    P2->>P1: UPDATE committed
    P1->>P0: XLogData · B / U / C
    P2->>P1: DELETE committed
    P1->>P0: XLogData · B / D / C
    Note over P0,P2: confirm the end of the contiguous range stored successfully
    P0->>P1: Standby Status Update
```

*Figure 5    Each row is an abbreviation of a group of messages. R comes when metadata is needed.*

write, flush and apply in the status reply are the positions of writing, making durable and applying. In this design flush is advanced only up to the range for which results and checkpoint have been committed together. Replying with the latest WAL end as told by the server could skip changes not stored yet.

With a lasting connection, the SELECT to query changes and the fixed Sleep can be removed. The latency is also affected by the commit time of the source, the network, the throughput of the Consumer and the time to store the results.

### 4.6 Physical streaming and WAL records

In physical streaming too, PostgreSQL reads the WAL and sends it over TCP. What is received are the bytes of the physical WAL that the storage engine uses for recovery. For Rust to obtain the changes of an order, it has to interpret these bytes further.

```sql
START_REPLICATION PHYSICAL 0/1000000
```

The position above is an example. In practice a valid WAL position still kept on that timeline has to be used.

```mermaid
flowchart TD
    n0["WAL → PostgreSQL WAL Sender"]
    n1["Rust WAL Receiver  ·  receive raw bytes"]
    n2["WAL Record Parser  ·  assemble records"]
    n3["Heap Record Decoder  ·  interpret tuple changes"]
    n4["Transaction Manager  ·  tell commits from aborts"]
    n5["Row Reconstruction  ·  restore rows"]
    n0 --> n1
    n1 --> n2
    n2 --> n3
    n3 --> n4
    n4 --> n5
```

*Figure 6    Even though remote receiving is possible, the work of restoring rows from physical records remains.*

#### Information read from the XLogRecord header

| Field | Meaning |
| --- | --- |
| xl_tot_len / xl_xid | Length of the whole record and the related transaction ID |
| xl_prev | Start position of the previous WAL record |
| xl_info / xl_rmid | Bits related to the operation and the resource manager identifier |
| xl_crc | CRC32C for checking the integrity of the record |

RM_XACT_ID marks transactions, RM_HEAP_ID and RM_HEAP2_ID heap operations. Index and system operations such as RM_BTREE_ID, RM_XLOG_ID and RM_SMGR_ID are mixed into the same stream. Not every record means an order event.

### 4.7 The structure of WAL files and the cost of restoring

With the default settings a 16MB segment consists of 2,048 WAL pages of 8KB. The following Rust example reads as many bytes as the first page has. The real project does not use this code.

```rust
use std::{fs::File, io::{self, Read}};

fn main() -> io::Result<()> {
    let path = "/var/lib/postgresql/data/pg_wal/000000010000000000000001";
    let mut file = File::open(path)?;
    let mut buffer = [0u8; 8192];
    file.read_exact(&mut buffer)?;
    println!("{:02X?}", &buffer[..32]);
    Ok(())
}
```

```mermaid
flowchart TD
    n0["Page 0  ·  long header  "]
    n1["Record A"]
    n2["Record B, first part"]
    n3["Page 1  ·  short header"]
    n4["Record B, second part"]
    n5["Record C"]
    n6["… page 2047"]
    n0 --> n1
    n1 --> n2
    n2 -->|read on| n4
    n3 --> n4
    n4 --> n5
    n5 --> n6
```

*Figure 7    Between the two pieces of B, the header of the next page has to be told apart.*

| Task | What has to be handled |
| --- | --- |
| Segments and timelines | Switching, recycling, branches of history after a recovery, restart position |
| Pages and records | Headers and alignment, assembling split records, CRC32C checks |
| Rows and storage structure | Heap tuples, TOAST, full page images and the schema |
| Transactions and checkpoint | Commit, abort, subtransactions, the position processed |

Restoring the values before and after a change may need the data pages and the system catalog of that moment. It must not be assumed that every row can be rebuilt from the WAL alone.

### 4.8 How pgoutput.rs assembles rows

The input of the present pgoutput.rs is messages for which PostgreSQL has finished logical decoding. PostgreSQL has already done the work of analysing the page headers and CRCs of the physical WAL.

```mermaid
flowchart LR
    n0["Physical WAL"] --> n1["Logical decoding in the server"] --> n2["pgoutput"] --> n3["pgoutput.rs"] --> n4["JSON"]
```

*Figure 8    From the pgoutput.rs step on, Rust interprets the logical messages.*

#### What data arrives when order number 5 is paid?

| Tag | What the decoder does |
| --- | --- |
| B  ·  BEGIN | Records the XID and opens an event buffer. |
| R  ·  RELATION | Connects the table identifier with the column names. The present code checks for public.orders and the FULL setting. |
| I  ·  INSERT | Puts the new row into after and leaves before null. |
| U  ·  UPDATE | Separates the old tuple and the new tuple into before and after. |
| D  ·  DELETE | Puts the row as it was just before the deletion into before and leaves after null. |
| C  ·  COMMIT | Returns the batch of events with commit_lsn and end_lsn. |

```json
{
  "op": "UPDATE", "table": "public.orders",
  "before": {"id": "5", "status": "created"},
  "after":  {"id": "5", "status": "paid"}
}
```

Some columns were left out for the explanation. The present implementation keeps PostgreSQL's text values as strings and turns SQL NULL into JSON null. A TOAST value that was not changed is looked up in the old tuple. When an unknown message or a value that cannot be restored appears, it stops with an error without confirming that commit.

Unlike the explicit logical messages (M) of the first project, what is collected here are the row changes of ordinary SQL. The order application does not need to call pg_logical_emit_message.

### 4.9 The design choice and the development scope by stage

The two directions discussed at first were building a practical CDC engine and studying PostgreSQL's storage engine directly. This project follows the first goal.

| A  ·  A practical CDC engine | B  ·  Research on interpreting the physical WAL |
| --- | --- |
| Changing existing applications as little as possible | Analysing the storage engine and the physical format |
| Using the server's logical decoding and the replication protocol | Interpreting WAL records and heap tuples directly |
| Verifying latency, load and the safety of recovery | Rebuilding the state of pages and catalog |
| Extending from PostgreSQL to Kafka and others | Studying compatibility across file and protocol versions |

#### Which of the four stages proposed at first were adopted?

```mermaid
flowchart TD
    n0["Stage 1  ·  SQL polling and idempotent storage  /  implemented"]
    n1["Stage 2  ·  Logical streaming and reconnection  /  next goal"]
    style n1 fill:#ccf0e8,color:#123
    n2["Stage 3  ·  Receiving physical WAL and keeping segments"]
    n3["Stage 4  ·  Reading files directly and restoring rows"]
    n0 --> n1
    n1 -.->|research alternative| n2
    n2 -.-> n3
```

*Figure 9    The dotted lines are the research path kept for comparison. Stages 3 and 4 are excluded from the development scope.*

When the server interprets the WAL, Rust can concentrate on verifying message order, storage and crash recovery. Even with the official features, however, data can go missing if an ACK is sent too early or the slot's limit on kept WAL is exceeded.

When the connection breaks, it reconnects with increasing waiting times. It compares the slot with the stored checkpoint, opens the stream again, and filters out results received twice by the existing keys.

### 4.10 The target architecture and the division of roles

The order application uses ordinary SQL, and the CDC engine runs independently. The source server converts changes into logical messages; Rust stores them and then returns the processed position to the server.

```mermaid
flowchart TD
    n0["Business application → PostgreSQL → WAL"]
    n1["Logical decoding → pgoutput → WAL Sender"]
    n2["Rust Replication Client  ·  receives over TCP"]
    n3["Protocol interpretation → Relation cache"]
    n4["Transaction assembly → event conversion"]
    n5["Sink Manager"]
    n6["PostgreSQL results + checkpoint"]
    style n6 fill:#ccf0e8,color:#123
    n7["Kafka and others  ·  later extension"]
    n8["Checkpoint Manager  ·  confirms what is stored"]
    style n8 fill:#ccf0e8,color:#123
    n0 --> n1
    n1 --> n2
    n2 --> n3
    n3 --> n4
    n4 --> n5
    n5 --> n6
    n6 --> n8
    n5 -.-> n7
    n8 -->|Feedback| n1
```

*Figure 10    The present result store is PostgreSQL. The Kafka path is a design candidate.*

| PostgreSQL server | Rust CDC engine |
| --- | --- |
| Reading the WAL and checking the integrity of physical records | Replication connection and receiving TCP messages |
| Logical decoding, processing of source transactions | Parsing pgoutput, buffering row events by transaction |
| State of the slot and keeping the WAL needed | Recording the stored position, preventing duplicates, feedback and reconnection |

The server keeps the slot's confirmed position. The Consumer is responsible for judging whether the results up to that position have really been stored safely, and for reporting it.

### 4.11 Two connections and the plan for changing the Consumer

The existing Consumer handles Peek, storing the results and advancing the slot in order on a single ordinary SQL connection. The proposed streaming structure separates a connection for replication only from an ordinary SQL connection.

```mermaid
flowchart TD
    n0["Rust Consumer"]
    n1["Connection 1  ·  Replication"]
    style n1 fill:#ccf0e8,color:#123
    n2["Connection 2  ·  SQL"]
    n3["START_REPLICATION"]
    n4["INSERT results"]
    n5["XLogData / Keepalive"]
    n6["Update checkpoint"]
    n7["Standby Status Update"]
    n8["COMMIT succeeded"]
    n0 --> n1
    n1 --> n3
    n3 --> n5
    n5 --> n7
    n0 --> n2
    n2 --> n4
    n4 --> n6
    n6 --> n8
    n8 -->|storage confirmed| n7
```

*Figure 11    The results are stored over a separate connection while the replication stream is kept.*

#### The core of the present loop · excerpt

```rust
if rows.is_empty() {
    thread::sleep(Duration::from_millis(500));
}
```

#### The streaming loop · pseudocode in the form of Rust

```rust
let stream = replication_client
    .start_replication(slot, start_lsn, publication).await?;
loop {
    select! {
        msg = stream.next() => decode_or_handle_keepalive(msg)?,
        end = sink_committed.next() => advance_durable_frontier(end)?,
        _ = feedback_timer.tick() => send_status(durable_lsn).await?,
    }
}
```

The outer header of XLogData has to be removed before the content can be given to the existing decoder. When a Primary Keepalive asks for an immediate reply, it is answered with the last safe position without waiting for the timer. The actual Rust client has to support the bidirectional replication stream and feedback.

### 4.12 Commit, feedback and crash recovery

The latest position that has arrived in the stream and the position up to which results have been stored can differ. Only the point up to which nothing is lost on a restart may be reported as processed.

```mermaid
sequenceDiagram
    participant P0 as Producer
    participant P1 as PostgreSQL
    participant P2 as Consumer
    participant P3 as Sink
    P2->>P1: start replication connection
    P0->>P1: INSERT · COMMIT
    P1->>P2: B / R / I / C
    P2->>P3: store events + position
    P3->>P2: COMMIT succeeded
    P2->>P1: status feedback
    Note over P0,P3: the replication connection is kept also when idle
    P1->>P2: Keepalive
    P2->>P1: reply with the last safe position
```

*Figure 12    XLogData delivers changes, and Standby Status Update reports the progress.*

#### When the connection breaks directly after storing

```mermaid
flowchart TD
    n0["COMMIT of results and checkpoint"]
    n1["Has the server taken over the confirmed position?"]
    n2["Yes  ·  process from the next change on"]
    style n2 fill:#ccf0e8,color:#123
    n3["No  ·  may be redelivered from the earlier position"]
    n4["Skip inserting the same keys → send feedback again"]
    n0 --> n1
    n1 --> n2
    n1 --> n3
    n3 --> n4
```

If, for example, the server has confirmed up to 0/1000 and the result DB up to 0/2000, duplicate receiving is allowed. The same (commit_lsn, event_index) key is not inserted again. If, on the contrary, the slot is ahead of the stored position, processing has to stop and the missing range has to be examined.

### 4.13 Transition plan by module, and the comparison experiment

v0.2.0 is the name of the next version that was discussed. There remain two executables, producer and consumer, and only the Consumer's way of collecting is designed to be selectable.

| Module or feature | Transition plan |
| --- | --- |
| producer.rs | Keeps ordinary order SQL only. |
| consumer.rs | Separates polling and streaming input and shares the storage logic. |
| pgoutput.rs | Reuses the existing decoder. Keeps the Relation cache during a connection and rebuilds it on reconnection. |
| schema.sql / compose.yaml | Keeps the publication and the slot, and reviews the replication rights and connection settings. |
| Results and checkpoint | Stored in the same transaction; the rules on duplicate keys and monotonic increase are kept. |
| pg_replication_slot_advance | Used only by the existing polling. Streaming confirms by status feedback. |

```bash
# example of the proposed CLI · the present version has no --mode option
./producer demo 1000
./consumer --mode polling
./consumer --mode streaming
```

#### What is to be measured under the same conditions?

Each is run with the same number of orders, row size and transaction size. Two Consumers must not use one slot at the same time. For a parallel comparison, separate the slots and the ranges in which results are stored; for a sequential comparison, record the start position of each experiment.

| What is observed | How it is measured |
| --- | --- |
| Event latency / throughput | p50, p95 and p99 from commit to stored result, and rows processed per second |
| Server CPU / Consumer CPU / network | CPU and bytes sent and received, each when idle, at low load and at high load |
| Replication lag / crash recovery | Difference between the confirmed position and the present WAL, time to catch up after a restart, number of missing and duplicate items |

### 4.14 Commands for the lab, and references

#### Checking the behaviour in the present project

In an environment with Docker Compose and Rust installed, go to the project root. The commands below are for the local lab DB. In both terminals, unset a DATABASE_URL that points to another DB.

```bash
# terminal 1
unset DATABASE_URL
docker compose up -d --wait
cargo build --locked --bins
./target/debug/consumer setup
./target/debug/consumer

# terminal 2
unset DATABASE_URL
./target/debug/producer demo 1000
```

Compare the INSERT, UPDATE and DELETE of the same order ID. After ending both processes, running them at the same time and reprocessing after a crash can be verified with sh live-test.sh and sh smoke.sh. To shut down, use docker compose stop.

#### SQL to check failures and the amount kept

```sql
SELECT slot_name, active, restart_lsn, confirmed_flush_lsn,
       pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn) AS gap_bytes
FROM pg_replication_slots WHERE slot_name = 'row_lab_slot';
```

restart_lsn is the oldest position still needed for decoding. gap_bytes is a difference of WAL positions and not the exact disk usage. When the slot has been invalidated it cannot be restored by simply reconnecting, so a comparison with the source and a resynchronisation are needed.

#### The code and the official PostgreSQL 17 documentation

[Project source  ·  consumer.rs, pgoutput.rs, producer.rs](https://github.com/zorba1029/postgre-row-cdc/tree/397a73f/src)

[Logical replication slot functions and administration commands](https://www.postgresql.org/docs/17/functions-admin.html)

[Replication protocol  ·  START_REPLICATION, XLogData, feedback](https://www.postgresql.org/docs/17/protocol-replication.html)

[Logical replication message formats  ·  Relation, Insert, Update, Delete](https://www.postgresql.org/docs/17/protocol-logicalrep-message-formats.html)

[Logical decoding and the restart behaviour of replication slots](https://www.postgresql.org/docs/17/logicaldecoding-explanation.html)

[WAL internals and segments](https://www.postgresql.org/docs/17/wal-internals.html)

### The difference between units of transfer and logical messages

```text
PostgreSQL                                   Rust
pg_wal → WAL Reader → logical decoding → pgoutput
                            ├─ data of SQL result ──┐
                            └─ CopyBoth / XLogData ─┤
                                                    ▼
                                       pgoutput.rs → row events
```

```text
time ↓       conceptual order of the messages seen on a lasting connection
             B → R → I → C       order created
             B → U → C           payment completed
             B → D → C           order deleted
```

XLogData on the replication connection has the WAL start position, the server's WAL end, the server's time and the plugin's payload. The server's WAL end contained in the same message must not be copied as the position processed. The position received and the end of the stored transaction are different. Processing grouped by commit in protocol v1 is also to be distinguished from the feature of higher protocol versions that sends large uncommitted transactions in parts.

```text
Segment, 16MB by default
├─ Page 0 (8KB by default) ─ Long header, Record A, first part of Record B
├─ Page 1            ─ Short header, rest of Record B, Record C …
└─ Page 2047
```

Even though a slot keeps the WAL, the limit on what is kept can be exceeded depending on server settings and failures. When the kept position is gone, the engine does not create a new slot at the present position on its own and report success. It reports the missing range, and after a comparison with the source a snapshot or another recovery path is chosen.


<a id="s5"></a>

## 5. Which of the four methods does Debezium use

**The PostgreSQL connector's continuous collection of changes is ② Logical Streaming Replication.** This does not mean that it uses no SQL at all. SQL is useful for the initial snapshot, the list of tables and column information, and checking the Publication and the slot. Changes after that are read from the replication connection.

| Collection method | Debezium PostgreSQL | This project | Next goal |
|---|---|---|---|
| ① SQL Polling | Not used for continuous collection | Implemented | Kept for comparison |
| ② Logical Streaming Replication | Used | Not implemented | Adopted |
| ③ Physical Streaming Replication | Not applicable | Not implemented | Excluded |
| ④ Reading the WAL directly | Not applicable | Not implemented | Excluded |

### The path of one event in a Kafka Connect deployment

```mermaid
flowchart TD
    A[Business Application] --> DB[(PostgreSQL)]
    subgraph PG[PostgreSQL Server]
        DB --> W[WAL] --> L[Logical Decoding] --> P[pgoutput] --> WS[WAL Sender]
    end
    WS -->|Logical Replication Protocol| J
    subgraph DBZ[Debezium PostgreSQL Connector]
        J[PostgreSQL JDBC Replication API] --> R[Replication Stream]
        R --> D[PgOutput Message Decoder]
        D --> E[Change Event Processing] --> SR[SourceRecord]
    end
    SR --> KC[Kafka Connect] --> K[(Kafka Topics)]
    KC --> OS[Offset Storage]
    OS -.->|committed position taken over| FB[Connector LSN Feedback]
    FB --> WS
```

Kafka Connect's storing of source offsets and PostgreSQL's slot feedback are different states. The offset store is not connected directly to the WAL Sender. The connector judges which position is safe and sends the feedback. With Debezium Server or embedded use, the output target and the way offsets are stored can differ.

### How the JDBC Replication API works

The following is **Java pseudocode** that shows how it works through pgJDBC. It is not an example copied from Debezium's internal code. In practice a connection with the replication property, exceptions and a restart position, and periodic feedback are needed.

```java
PGConnection pgConnection = connection.unwrap(PGConnection.class);
PGReplicationStream stream =
    pgConnection.getReplicationAPI()
        .replicationStream().logical()
        .withSlotName("debezium_slot")
        .withSlotOption("proto_version", 1)
        .withSlotOption("publication_names", "dbz_publication")
        .start();

while (true) {
    ByteBuffer message = stream.read();
    // decode pgoutput → make a change event → deliver
    // update the position below only when the contiguous range confirmed as stored has advanced
    if (commitConfirmed) {
        stream.setAppliedLSN(processedLsn);
        stream.setFlushedLSN(processedLsn);
        stream.forceUpdateStatus();
    }
}
```

```text
Debezium PostgreSQL Connector
├── ordinary SQL connection
│   ├── Initial Snapshot
│   ├── table list and column metadata
│   ├── Publication management
│   └── state and management of the Replication Slot
└── replication connection
    ├── START_REPLICATION
    ├── XLogData / pgoutput
    ├── Keepalive
    └── Standby Status Update
```

| Role on the Java side | Corresponding design on the Rust side |
|---|---|
| PostgreSQL JDBC Driver | PostgreSQL replication client |
| PGReplicationStream | ReplicationStream |
| PgOutputMessageDecoder | pgoutput.rs |
| ChangeEventSource | Event Processor |
| SourceRecord | ChangeEvent |
| Output path of Kafka Connect | Sink Manager |
| Offset Storage | Checkpoint Manager |
| LSN Feedback | Standby Status Update |

### Features that can be compared only when the scope is fixed

| Feature | Debezium PostgreSQL | This project | Long-term goal |
|---|---|---|---|
| Development language | Java | Rust | Rust |
| Logical Decoding / pgoutput | Supported | Supported | Keep |
| Slot / Publication | Supported | Supported | Keep |
| Receiving changes | Streaming | SQL polling | Streaming + polling for comparison |
| INSERT / UPDATE / DELETE | Supported | Supported | Keep |
| TRUNCATE | Handled depending on settings | Not supported | An explicit policy |
| Several tables / schemas | Supported | Single public.orders | Supported |
| Transactions | Boundaries and metadata supported | Basic assembly | Verification of large transactions and order |
| Checkpoint | Offset store | PostgreSQL table | Store per source |
| ACK | Replication feedback | SQL Advance | Streaming feedback |
| Initial / incremental snapshot | Supported | Not supported | Both verified |
| Schema changes | Metadata updated within its scope | Limited | Schema versions and a change policy |
| TOAST | Handling of values not sent supported | Reuse of the old value | Values that cannot be restored are marked |
| PostgreSQL data types | Various conversions | Strings and null | Lossless type mapping |
| Table / column filters | Supported | Fixed publication scope | Configurable |
| Heartbeat / automatic reconnection | Supported | Not supported | Introduced together with a recovery policy |
| Crash recovery | Based on offsets | Basic replay verified | Fault injection and long experiments |
| Backpressure | Depends on the queue and the runtime environment | Batch queries | Limits on count and bytes |
| Kafka integration | Kafka Connect and others | Not supported | Optional sink |
| Monitoring | Connector metrics | Logs and inspect | Prometheus, console |
| Direct access to WAL files | Not needed | Not needed | Excluded |

Updating the schema is not the same as replicating the text of arbitrary DDL. Depending on TOAST and the replica identity setting, old values may not arrive, so "not sent" has to be distinguished from SQL NULL. In a comparison, fix the versions of Debezium and PostgreSQL, the way of deployment and the settings.

### Sources and documents to consult

- [Debezium PostgreSQL Connector source](https://github.com/debezium/debezium/tree/main/debezium-connector-postgres/src/main/java/io/debezium/connector/postgresql)
- [PostgresStreamingChangeEventSource.java](https://github.com/debezium/debezium/blob/main/debezium-connector-postgres/src/main/java/io/debezium/connector/postgresql/PostgresStreamingChangeEventSource.java)
- [PostgresReplicationConnection.java](https://github.com/debezium/debezium/blob/main/debezium-connector-postgres/src/main/java/io/debezium/connector/postgresql/connection/PostgresReplicationConnection.java)
- [Official Debezium PostgreSQL documentation](https://debezium.io/documentation/reference/stable/connectors/postgresql.html)
- [pgJDBC replication API](https://jdbc.postgresql.org/documentation/server-prepare/#replication)
- [PostgreSQL 17 replication protocol](https://www.postgresql.org/docs/17/protocol-replication.html)

<a id="s6"></a>

## 6. What it means to aim at the level of Debezium

> "I would like to set the goal at the level of Debezium!"

The measure is not only the number of features but whether nothing is missing after a restart from a failure, what order is guaranteed, and whether an operator can find the cause of latency. It runs as a native Rust program, and installing a JVM and Kafka Connect is not a requirement. Kafka is an output target to be connected if wanted. An advantage in resource usage or performance has not been measured yet.

```mermaid
flowchart TD
    A[Business Applications] --> DB[(PostgreSQL)]
    DB --> W[WAL] --> L[Logical Decoding] --> PO[pgoutput] --> WS[WAL Sender]
    subgraph CORE[Rust CDC Engine]
      RC[Replication Client] --> PD[Protocol Decoder] --> SC[Schema Cache]
      SC --> TM[Transaction Manager] --> EP[Event Processor]
      SS[Snapshot Engine] --> EP
      EP --> FT[Filter / Transformer] --> Q[Bounded Queue]
      Q --> SM[Sink Manager] --> CM[Checkpoint Manager]
      CM --> RM[Recovery Manager] --> RC
      HB[Heartbeat Manager] --> RC
    end
    WS -->|Replication Stream| RC
    DB -->|Consistent Snapshot| SS
    CM -->|safe position| RC
    RC -->|LSN Feedback| WS
    SM --> K[(Kafka)]
    SM --> P[(PostgreSQL)]
    SM --> F[JSON / Parquet]
    SM --> S[(S3)]
    EP -.-> M[Prometheus Metrics] --> UI[Dashboard]
    CM -.-> API[REST API] --> UI
```

### Event contract

This is the **target JSON**, modelled on Debezium's Envelope. Numbers that are printed as strings now will be converted according to type information in the future. To claim full compatibility, the schema, the tombstone of a deletion, the key, the logical types and the origin and time fields have to be compared too.

```json
{
  "before": {"id":1001,"customer":"customer-001","status":"created","total_cents":1200},
  "after":  {"id":1001,"customer":"customer-001","status":"paid","total_cents":1200},
  "source": {
    "connector":"postgresql","name":"rust-cdc","db":"row_lab",
    "schema":"public","table":"orders","lsn":27384216,
    "txId":751,"snapshot":"false"
  },
  "op":"u",
  "ts_ms":1797433236003
}
```

| op | Meaning | Note |
|---|---|---|
| c | Create / INSERT | Mainly after |
| u | UPDATE | Check whether the old values are available |
| d | DELETE | Values before the deletion, or the key |
| r | Snapshot Read | Distinguished from what occurred in the log |
| t | TRUNCATE | Differs in meaning from row-level operations |
| m | Logical Message | Optional feature, not required of ordinary order applications |

### Five criteria of reliability

1. **No Data Loss** — No ACK skips over a range whose storage has not been confirmed.
2. **Transaction Consistency** — State the boundaries, the order, and the range in which atomicity is provided.
3. **Durable Checkpoint** — Keep a processing position from which a restart is possible even when the process is gone.
4. **Safe Replay** — Allow redelivery and control the effect of duplicates in the result store.
5. **Bounded Memory** — Keep to the memory budget even with large transactions and long sink delays.

### Initial performance hypotheses and how to verify them

| Metric | Initially proposed value | Conditions of measurement |
|---|---:|---|
| Throughput | 10,000 events/s or more | Steady state and backlog recovery kept apart |
| End-to-end latency | p95 100ms or less | From source commit to durable storage in the sink |
| Idle CPU | 1% or less | State it relative to one core and to the whole CPU |
| Memory at ordinary load | 256MB or less | Including RSS, queues and DB driver buffers |
| Long run | 72 hours or more | Continuous load with repeated network interruptions |
| Missing after crash recovery | 0 | Complete comparison of the source and the event keys |
| Duplicate results in an idempotent sink | 0 | Distinguished from the number of redeliveries |

The target values are not benchmark results. SQL polling, streaming and Debezium are compared with the same hardware, row size, commit unit, data types, replica identity, TLS and conditions of durable storage in the sink. PostgreSQL CPU and Consumer CPU, network traffic sent and received, replication lag in bytes and the recovery time after reconnection are recorded too.

<a id="s7"></a>

## 7. Conditions for production and an open-source release

> "I think it would be good to bring it to production level and release it as open source."

**Vision** — A lightweight, reliable, production-grade CDC engine written in Rust. The first target is PostgreSQL. Installation and operation are to be simple, and operators are to be able to check the present state and the way to recover by themselves.

```bash
# example of use after a release, not commands available now
brew install <project-name>
cdc init
cdc start --config cdc.toml
cdc status
```

| Aspect | Debezium | Goal of our project |
|---|---|---|
| Execution | JVM, Kafka Connect / Server / Embedded | Standalone native binary |
| Range of DBs | Many connectors | PostgreSQL first, MySQL later |
| Kafka | Optional depending on the deployment | Optional sink |
| Settings | Connector settings and host runtime | TOML, CLI, web later |
| Operation | Various setups depending on the deployment | Small unit of installation, metrics that can be checked directly |

Candidates for a comparative study are [pg_replicate](https://github.com/supabase/pg_replicate), [PeerDB](https://github.com/PeerDB-io/peerdb) and [Sequin](https://github.com/sequinstream/sequin). Their maintenance state and scope are to be checked before adopting anything.

### Operational requirements

| Area | Items to develop and verify |
|---|---|
| Data reliability | At-least-once delivery, idempotent storage, order, atomic recording of the position, snapshot consistency, log retention |
| Stability | Automatic reconnection, exponential backoff with jitter, graceful shutdown, backpressure, bounded memory, large transactions |
| Error isolation | Keeping the source position and cause of events that fail repeatedly, a quarantine queue that can be reprocessed, no silent skipping |
| Security | Verification of TLS certificate and host, SCRAM-SHA-256, a replication user with least privilege, separation of secrets |
| Supply chain and personal data | Checks of dependencies for vulnerabilities and licences, masking of sensitive columns, limits on printing source rows in logs |
| Observability | Prometheus, structured logs, Health Check, throughput, replication lag, REST management API, Grafana |

### Name, licence, releases

| Early candidates centred on PostgreSQL | Meaning |
|---|---|
| WalStream / WalRiver | WAL stream and continuity |
| PgPulse / PgRelay | Real-time change and relaying |
| WalBridge / WalForge | Connection and conversion |
| RustCDC | Implementation language and role |

The candidates added with MySQL in mind are **FluxCDC, RiverCDC, RustCDC, ChangeStream, DeltaFlow, RelayCDC, StreamForge**. No name is settled before duplicates on GitHub and crates.io, among domains and among trademarks have been looked into.

| Licence candidate | Characteristics discussed |
|---|---|
| MIT | A simple permissive licence |
| Apache-2.0 | An explicit patent grant clause and notice conditions |
| MIT OR Apache-2.0 | The user chooses one of the two; common in the Rust ecosystem; considered first |
| GPLv3 | Strong copyleft on distribution |
| AGPLv3 | Additional obligations when a modified version is offered as a network service |

Release and licence are not decided yet. Before an actual release, contributors' rights, notices for dependencies, secrets and the Git history, and the path for reporting security issues are to be reviewed.

```mermaid
flowchart LR
    A[v0.1 prototype] --> B[v0.2 streaming]
    B --> C[Several tables and recovery verification]
    C --> D[Review of readiness for release]
    D --> E[Public Alpha candidate]
    E --> F[Community verification] --> G[v1.0 candidate]
```

The draft proposed private up to v0.4, a Public Alpha at v0.5, and community verification in v0.6~0.9. The time of release is decided by test results, the operating documents and the state of security preparation rather than by the version number.

### Platforms and documents

| Environment | Role |
|---|---|
| macOS Apple Silicon / Intel | Main development on an M4 Max; verifying Intel compatibility is a goal |
| Linux x86_64 / ARM64 | CI and long failure and load tests |
| Docker multi-architecture | Reproducible deployment and tests |
| Windows x86_64 | To be considered later |

```text
project-root/
├── Cargo.toml, Cargo.lock, Makefile
├── README.md, LICENSE, CHANGELOG.md, ROADMAP.md
├── CONTRIBUTING.md, SECURITY.md, CODE_OF_CONDUCT.md
├── crates/          CLI, core, postgres, protocol, decoder, snapshot,
│                    checkpoint, metrics, sinks
├── examples/producer/
├── docs/
│   ├── en/          architecture, replication-protocol, data-consistency,
│   │                configuration, operations, benchmarks, troubleshooting
│   ├── ko/          Korean documents on the same subjects
│   └── adr/         design decision records: alternatives and reasons for the choice
├── tests/           integration, recovery, compatibility, performance
├── benches/
├── docker/
└── .github/workflows/
```

The official README, code comments and commit messages aim to be in English, and technical documents are kept in both English and Korean. Word is used for teaching and design material; decisions that change along with the code and the evidence of verification are recorded in Markdown.

> Correctness first. Reliability second. Performance third. Simplicity always.

Design choices are kept simple, and every core feature has automated verification. A performance advantage of a new feature is claimed only when there are measured values.


<a id="s8"></a>

## 8. Can the same project support MySQL too

> "If I may be ambitious, I would like it to support MySQL later as well. Or make that a separate project."

The design accommodates several DBMSs; implementation and verification start with PostgreSQL. The common engine shares the contracts for events, order and storage. Offsets and recovery methods, whose meaning differs by source, are owned by each connector.

```mermaid
flowchart TD
    PG[(PostgreSQL)] --> P[PostgreSQL Connector]
    MY[(MySQL)] --> M[MySQL Connector]
    MA[(MariaDB)] -.-> A[MariaDB, a candidate to consider]
    P --> E[Standard Change Event]
    M --> E
    A -.-> E
    subgraph CORE[CDC Core]
      E --> T[Transaction Manager] --> F[Filter / Transformer] --> Q[Bounded Queue]
      C[Checkpoint Manager] --> R[Recovery Manager]
    end
    Q --> S[Sink Manager]
    S --> K[(Kafka)]
    S --> DB[(PostgreSQL / MySQL)]
    S --> O[(S3 / Iceberg)]
    S --> OUT[Stdout / File]
    S -->|storage in required targets confirmed| C
    R --> P
    R --> M
```

### Correspondence between PostgreSQL and MySQL

| Item | PostgreSQL | MySQL |
|---|---|---|
| Change log | WAL | Binary Log |
| Collection | Logical Replication | Binlog Replication |
| Recommended format | pgoutput | ROW |
| Start | START_REPLICATION | COM_BINLOG_DUMP or COM_BINLOG_DUMP_GTID |
| Processing position | LSN | GTID Set, or file and position |
| Sign of a transaction's start | BEGIN | GTID, BEGIN and others |
| Sign of its end | COMMIT | XID_EVENT, COMMIT and others |
| Metadata | RELATION | TABLE_MAP_EVENT and separate schema information |
| INSERT | I | WRITE_ROWS_EVENT |
| UPDATE | U | UPDATE_ROWS_EVENT |
| DELETE | D | DELETE_ROWS_EVENT |
| Extent of the before and after rows | REPLICA IDENTITY | binlog_row_image |
| Log retention | Slot and WAL retention policy | Binlog expiry and deletion policy |
| Initial collection | Consistent snapshot | Consistent snapshot |
| Direct access to the source's files | Not needed | Not needed |

PostgreSQL's confirmed position and MySQL's GTID set are compared in different ways. In MySQL, the mere fact of having received an event does not oblige the server to keep the log. The case in which the binlog needed has already been deleted has to be detected. GTIDs are judged by set inclusion, and file positions are handled on the assumption of the same lineage and file order. The offsets of the two systems are not ordered by a single number.

```text
PostgreSQL only                   MySQL only
Logical Replication Client        Binlog Client / Server ID
pgoutput Decoder                  Binlog Event Decoder
Relation Cache                    Table Map Cache
LSN / Feedback                    GTID Set / File Position
Snapshot Reader                   Snapshot Reader
             ↘                    ↙
             standard events and transaction boundaries
                         ↓
    filter → transform → queue → Sink → store checkpoint
    common support: Retry / Error / Metrics / Logging / Config
```

### Choosing one repository or separate ones

| Criterion | One Cargo Workspace | Independent projects |
|---|---|---|
| Common code | Shared in the same workspace | A separate library with compatibility management |
| Maintenance / versions | Integrated verification and releases | Run in independent cycles |
| Distribution | Integrated or selective builds | Separate distribution |
| Initial complexity | Module boundaries have to be designed | Each start is simple |
| Independence | Direction of dependencies has to be managed | High independence |
| Community | Issues and documents in one place | Specialisation and dispersion by DB |
| Long-term extension | Common contract is reused | A version policy for the common contract is needed |

One GitHub repository with independent connector crates is considered first. Grounds for splitting into separate projects would be different release lifetimes or conflicting dependencies. There is no MySQL implementation yet.

### First sketch of the common interface

```rust
#[async_trait]
pub trait SourceConnector: Send + Sync {
    async fn connect(&mut self) -> Result<()>;
    async fn start(&mut self, offset: SourceOffset) -> Result<()>;
    async fn next_event(&mut self) -> Result<ChangeEvent>;
    async fn acknowledge(&mut self, offset: &SourceOffset) -> Result<()>;
    async fn disconnect(&mut self) -> Result<()>;
}

pub struct PostgresConnector { /* connection, slot, LSN */ }
pub struct MySqlConnector { /* binlog connection, server ID, GTID set */ }

pub enum SourceOffset {
    PostgreSQL { lsn: u64 },
    MySQL { binlog_file: String, position: u64, gtid_set: Option<String> },
}

pub struct Checkpoint {
    pub connector_id: String,
    pub source_offset: SourceOffset,
    pub updated_at: DateTime<Utc>,
}

pub struct ChangeEvent {
    pub source: SourceMetadata,
    pub operation: Operation,
    pub before: Option<RowData>,
    pub after: Option<RowData>,
    pub transaction_id: Option<String>,
    pub offset: SourceOffset,
    pub timestamp: DateTime<Utc>,
}

pub enum Operation { Insert, Update, Delete, Read, Truncate, SchemaChange }
```

There are four points where the design needs completing. First, next_event actually has to deliver BEGIN, schema, rows, COMMIT and control signals as distinct things. Second, the meaning of acknowledge differs by source. Third, on a restart, not only connector_id but also the source server, its lineage and the stream settings are checked. Fourth, individual rows within the same transaction are distinguished by a separate number. Schema changes and logical messages are supported only within what the source provides.

```mermaid
flowchart LR
    P[PostgreSQL pgoutput] --> PE[PostgresConnector]
    M[MySQL Binlog] --> ME[MySqlConnector]
    PE --> C[ChangeEvent]
    ME --> C
    C --> S[Sink Connector]
```

### Target settings and selective builds

The two source blocks below are alternatives. The same table is not written twice in one TOML. Passwords are not left in this file in plain text.

```toml
[source]
type = "postgres"
host = "localhost"
port = 5432
database = "orders"
publication = "cdc_publication"
slot = "cdc_slot"
```

```toml
[source]
type = "mysql"
host = "localhost"
port = 3306
database = "orders"
server_id = 9001
gtid_enabled = true
```

```toml
[sink]
type = "kafka"
brokers = ["localhost:9092"]
topic = "cdc.orders"
```

```bash
# proposed feature flags. Not in the present Cargo.toml yet.
cargo build --release --no-default-features --features postgres
cargo build --release --no-default-features --features mysql
cargo build --release --all-features
cdc start --config cdc.toml
```

<a id="s9"></a>

## 9. Asynchronous I/O and multi-threaded CPU work

> "If possible I want to implement as many parts as possible with multiple threads, and do the parts that are not CPU bound with async."

Tokio's multi-threaded runtime runs asynchronous tasks on several cores. While one task waits for a network response, others get the chance to run. If a computation that does not yield for a long time is put on the same execution thread, the replication connection and feedback can also fall behind.

| Work | Proposed way of execution |
|---|---|
| PostgreSQL Replication, MySQL Binlog, TCP / TLS connections | Tokio asynchronous I/O |
| SQL, sending to Kafka, uploads to S3, checkpoint DB | Asynchronous clients with a limited number of concurrent requests |
| Heartbeat, Keepalive, Feedback, Retry | Asynchronous timers and a separate control path |
| REST API, SSE, WebSocket, Prometheus | Asynchronous server |
| Blocking file and driver calls | A dedicated pool or limited spawn_blocking |
| Independent tuple interpretation, data type conversion | Rayon CPU pool, in batches |
| JSON / Avro / Protobuf serialisation, compression | Parallelised in batches by size |
| Transformation, filtering, column masking, independent units of encryption | CPU parallel processing after removing dependencies |
| Snapshot Chunk | Parallelised within the range that shares a consistent snapshot |
| Applying Relations, and transaction boundaries | Order guaranteed within one stream |
| Graceful shutdown | CancellationToken, closing channels and waiting for tasks to finish |

```rust
// conceptual example. Long work in a branch is moved to a separate task or a bounded queue.
tokio::select! {
    msg = replication_stream.next() => handle_message(msg).await?,
    _ = heartbeat_timer.tick() => send_feedback().await?,
    _ = shutdown.cancelled() => graceful_shutdown().await?,
}
```

```rust
use rayon::prelude::*;
let events: Vec<ChangeEvent> = rows.par_iter()
    .map(|row| decode_and_transform(row))
    .collect::<Result<Vec<_>, _>>()?;
```

If a task is created for every small message, the scheduling cost can exceed the actual computation. Measure time and throughput per channel, then compare serial processing, parallel processing in batches and a larger number of workers.

### Two kinds of parallelism

```text
time            t1    t2    t3    t4    t5    t6
Receiver        E1    E2    E3    E4    E5    E6
Decoder               E1    E2    E3    E4    E5
Transform                   E1    E2    E3    E4
Sink                              E1    E2    E3
Commit                                  E1    E2
```

Running different stages overlapped is pipeline parallelism. Distributing independent work within the same stage is data parallelism.

```mermaid
flowchart TD
    I[[Input Channel]] --> W1[Worker 1 · E1]
    I --> W2[Worker 2 · E2]
    I --> W3[Worker 3 · E3]
    W1 --> O[[Output Channel]]
    W2 --> O
    W3 --> O
```

| Stage | Assumed time | Workers |
|---|---:|---:|
| Receiver | 1ms | 1 |
| Decoder | 4ms | 4 |
| Transformer | 2ms | 2 |
| Sink | 5ms | 5 |
| Commit | 1ms | 1 |

Sequential execution takes 13ms per item, about 77 items/s. When the stages overlap with 1 worker each, the 5ms of the slowest one, the Sink, decides, giving about 200 items/s. Distributed independently as in the table above, the theoretical maximum rate of each stage is 1,000 items/s. This calculation leaves out the cost of queues and coordination, ordering constraints and the limits of the store. It does not mean that the latency of the first event becomes 1ms.

### Candidate tools for execution

| Crate | Role |
|---|---|
| tokio / tokio-util | Multi-threaded runtime, mpsc, Semaphore, cancellation |
| rayon / bytes | CPU workers and shared binary buffers |
| serde / serde_json | Common model, JSON |
| tracing / metrics | Structured logs, metrics |
| thiserror / anyhow | Errors per module, and error context at the application boundary |
| rustls | TLS |
| clap / toml | CLI and settings |
| criterion / proptest / loom | Benchmarks, property-based tests, concurrency verification |

A shared schema is passed as a read-only Arc. When choosing a streaming client, check bidirectional CopyBoth, Keepalive, TLS, cancellation and reconnection, and its maintenance state. Merely putting the existing synchronous postgres client into an async function as it is does not make it asynchronous.

<a id="s10"></a>

## 10. Actor, CSP, SEDA and channel pipelines

> "I think it would be good to reach parallelism with a pipeline that uses several channels (buffers). Like the actor model."
>
> "A good actor framework would be nice, but I think the actor model itself and the design of a parallel pipeline structure are what is worthwhile."

Actors answer **who owns the state**, a pipeline answers **where the data moves**, and parallel processing answers **which computations may run at the same time**. The three questions have to be answered before a framework is chosen.

```text
┌───────────────────────────────────────┐
│ Actor                                 │
│  Mailbox  [Msg1][Msg2][Msg3][Msg4]    │
│              ↓                        │
│  Message Handler ↔ Private State      │
│              ↓                        │
│  Outgoing Messages                    │
└───────────────────────────────────────┘
Actor = Private State + Mailbox + Handler + Lifecycle
```

State has one owner. Other actors ask by message instead of changing it directly. Each actor manages its own order and can progress independently of the others. There is no need to assign one OS thread to each actor.

```mermaid
flowchart LR
    A[Actor A] --> Q1[[Mailbox]] --> B[Actor B]
    B --> Q2[[Mailbox]] --> C[Actor C]
    C --> Q3[[Mailbox]] --> D[Actor D]
```

### The whole flow applied to CDC

```mermaid
flowchart TD
    PG[(PostgreSQL)] --> R[Async Replication Receiver]
    MY[(MySQL, later)] -.-> R
    R --> Q1[[1 · Raw Messages]] --> P[Protocol Parser / Dispatcher]
    P --> SC[Relation cache]
    SC -->|version fixed| Q2[[2 · Decode Jobs]]
    P -->|job sequence and boundaries| Q2
    subgraph CPU[Parallel Decode]
      D1[Decoder 1]
      D2[Decoder 2]
      DN[Decoder N]
    end
    Q2 --> D1
    Q2 --> D2
    Q2 --> DN
    D1 --> Q3[[3 · Decoded Events]]
    D2 --> Q3
    DN --> Q3
    Q3 --> O[Ordering Actor] --> T[Transaction Actor]
    T --> Q4[[4 · Transactions]]
    Q4 --> F1[Transform 1]
    Q4 --> FN[Transform N]
    F1 --> Q5[[5 · Transformed Transactions]]
    FN --> Q5
    Q5 --> SO[Sink Ordering Actor] --> SD[Sink Dispatcher]
    SD --> S1[Sink 1]
    SD --> SN[Sink N]
    S1 --> Q6[[6 · Completion]]
    SN --> Q6
    Q6 --> CC[Commit Coordinator] --> CP[(Durable Checkpoint)]
    CP --> FB[Feedback request] --> R
    R -->|LSN Feedback| PG
    style O fill:#ffddcc,color:#111
    style CC fill:#ffddcc,color:#111
    style CP fill:#d1fae5,color:#111
```

In some early drawings the Decoder results were passed straight to the Transaction Actor. In fact the order of B/R/rows/C has to be restored. R is applied sequentially, then the schema at the time of the change is fixed to the job, and BEGIN and COMMIT are kept from overtaking earlier rows. A second check of the order is needed after the transformation too. The simplest initial version has a single Sink.

| Actor | State owned | Responsibility |
|---|---|---|
| Replication | Connection, received position | Replication I/O, sending feedback |
| Protocol / Schema | Relation ID → current schema | Separating frames, fixing the schema version |
| Decoder | Job context | Tuple interpretation and type conversion |
| Ordering | Next sequence number and map of waiting items | Restoring order from the order of completion |
| Transaction | XID, unfinished rows, transaction sequence | Assembling by commit |
| Transform | Snapshot of the rules | Filtering and transformation |
| Sink | Connection and batch | Reporting completion after storing |
| Commit | Set of completed items, safe point | Deciding the processed position without gaps |
| Checkpoint | Durable position | Storing and reading |
| Supervisor | Execution generation and task states | Start, error isolation, restart, shutdown |

If all shared state is wrapped in `Arc<Mutex<SchemaCache>>`, `Arc<Mutex<TransactionManager>>`, `Arc<Mutex<Checkpoint>>` and `Arc<Mutex<Connection>>`, lock waiting and lifetime management become complicated. The scope of locks can be reduced when only one actor owns the connection and schemas that do not change are shared as `Arc<TableSchema>`.

### What to borrow and what to build ourselves?

| Concept | Part to adopt |
|---|---|
| Actor Model | Ownership, state isolation, messages, lifecycle |
| CSP | Passing and synchronisation through channels |
| SEDA | A queue per stage, observing throughput, load control |
| Pipeline | Overlapped execution of several stages |
| Reactive Streams | Controlling the inflow to match the speed of consumption |
| Erlang/OTP | Supervision tree and crash recovery policy |

```text
                     CDC Engine
          ┌──────────────┼──────────────┐
    Actor Model       Pipeline        Runtime
    Ownership         Channels        Tokio + Rayon
    Isolation         Ordering        Async I/O
    Lifecycle         Flow Control    CPU Parallelism

    One stage of SEDA
    [Event Queue] → [Event Handler] → [next stage]
           ↑            ↕
       Controller    Thread Pool
```

SEDA was proposed by Matt Welsh, David Culler and Eric Brewer in [SEDA: An Architecture for Well-Conditioned, Scalable Internet Services](https://www.sosp.org/2001/papers/welsh.pdf), published in 2001. Its view of measuring the waiting and throughput of each stage and allocating resources to the bottleneck is useful. At first, a reproducible baseline is established by manual tuning.

| Means | Meaning | Way of execution |
|---|---|---|
| Concurrency | Managing the progress of several tasks | Tasks and actors |
| Parallelism | Computing on several cores at the same time | CPU Worker Pool |
| Asynchrony | Yielding execution resources while waiting for I/O | Tokio |
| Pipeline | Processing different events in different stages | Bounded Channel |
| Isolation | Separating state ownership and the extent of failures | Ownership, Supervisor |
| Flow Control | Controlling excessive inflow | Queues and a memory budget |


<a id="s11"></a>

## 11. Mailbox, actor implementation, channel contract

### Choice of framework

| Candidate | Characteristics |
|---|---|
| Actix | Message-based actor framework |
| Ractor | Erlang-style actors and supervision |
| Kameo | Asynchronous actors and message handling |
| Tokio + Channel | Queue capacity, ACK and shutdown policy are controlled directly |

We start with Tokio and channels. Lifecycle, typed messages, order, checkpoint and recovery are designed by ourselves; for the scheduler, queues, CPU pool, cancellation, buffers and logs, proven libraries are used. If supervision and routing grow, a framework is evaluated again on the basis of the actual complexity of the code.

### The minimal unit of execution, and a decoder example

The Rust sketch below explains the interface. It contains hypothetical types and crates, so it is not code that compiles as it is in the present project.

```rust
pub trait Actor {
    type Message: Send;
    type Error;
    async fn handle(&mut self, msg: Self::Message) -> Result<(), Self::Error>;
}

pub async fn run_actor<A: Actor>(
    mut actor: A, mut inbox: mpsc::Receiver<A::Message>,
) -> Result<(), A::Error> {
    while let Some(message) = inbox.recv().await {
        actor.handle(message).await?;
    }
    Ok(())
}
```

For Tokio's multi-threaded spawn, the Send conditions on the actor, the returned error and the Future made by handle, and the 'static lifetime needed, are stated explicitly. The runner reports the end and errors to the Supervisor.

```rust
use bytes::Bytes;
use std::sync::Arc;

pub struct RawMessage {
    pub sequence: u64, pub lsn: u64, pub payload: Bytes,
}
pub struct DecodeJob {
    pub sequence: u64, pub schema: Arc<TableSchema>, pub payload: Bytes,
}
pub struct DecodedEvent {
    pub sequence: u64, pub event: ChangeEvent,
}

pub struct DecoderActor {
    id: usize,
    inbox: async_channel::Receiver<DecodeJob>,
    outbox: tokio::sync::mpsc::Sender<DecodedEvent>,
}
impl DecoderActor {
    pub async fn run(self) -> Result<()> {
        while let Ok(job) = self.inbox.recv().await {
            let event = decode(job)?; // example of a short computation
            self.outbox.send(event).await?;
        }
        Ok(())
    }
}

let (decode_tx, decode_rx) = async_channel::bounded::<DecodeJob>(8192);
let (event_tx, event_rx) = tokio::sync::mpsc::channel::<DecodedEvent>(8192);
for id in 0..4 {
    let actor = DecoderActor {
        id, inbox: decode_rx.clone(), outbox: event_tx.clone(),
    };
    supervisor.track(tokio::spawn(actor.run()));
}
drop(event_tx);
drop(decode_rx);
```

A decode that takes long is handed to the CPU pool. If the original send and receive handles are held on to, the closing of the channel may go undetected even when the last worker has ended. The Supervisor tracks the JoinHandles and recovers messages that a worker received and did not process.

### The contract to define for each channel

| Item | Question to check |
|---|---|
| Message Type | Is it a row, a transaction, or a notice of completion? |
| Ownership | Who is the last owner of the buffer and the schema? |
| Capacity | What are the limits on the number of events and on the total bytes? |
| Ordering | Which order is guaranteed: by connection, by transaction or by key? |
| Backpressure | How do receiving and feedback behave when there is no space? |
| Delivery | If an error occurs after receiving, from where is it read again? |
| Shutdown | Who is responsible for stopping new input and processing the remaining messages? |
| Metrics | Where are waiting, throughput, errors and occupancy measured? |

| Channel | Message | Example of initial capacity |
|---|---|---:|
| Raw | RawMessage | 4,096 |
| Decode Job | DecodeJob | 8,192 |
| Decoded Event | DecodedEvent | 8,192 |
| Transaction | Transaction | 256 |
| Transform | TransformedTransaction | 256 |
| Completion | CommitResult | 1,024 |
| Control | ControlMessage | 64 |
| Feedback | SafeOffset | latest value, 1 |

| Channel | Use |
|---|---|
| Tokio mpsc | Many senders → a single receiver |
| Tokio oneshot | A single reply to one request |
| Tokio watch | Passing the latest settings or the safe position |
| Tokio broadcast | Notifying all subscribers of the state. Omissions at slow receivers have to be handled |
| async-channel | Asynchronous MPMC in which several workers compete to receive |
| crossbeam-channel | Passing between synchronous CPU workers |
| flume | Mixing synchronous and asynchronous |

Tokio mpsc has one receiver. For several Decoders to share it, either MPMC is used or a single Dispatcher sends to each worker's Mailbox. The same channel policy is not applied to metrics, whose intermediate values may be lost, and to completion messages, for which every sequence number has to be kept.

<a id="s12"></a>

## 12. Restoring order and committing safely

### Why the order of computation and the order of applying results are kept apart

```text
Source order T1 INSERT id=100 → T2 UPDATE id=100 → T3 DELETE id=100
Worker 1     T1 ────────────────────────────── done
Worker 2     T2 ────────── done
Worker 3     T3 ────────────────── done
Completion   T2 → T3 → T1
```

If results are applied to the result table as they are completed, the UPDATE does not find its target, or a deleted order comes into being again through the last INSERT. Sending only the ACKs in sequence does not solve this problem.

```mermaid
flowchart LR
    W1[Worker 1] --> T3[T3] --> B[Reorder Buffer]
    W2[Worker 2] --> T1[T1] --> B
    W3[Worker 3] --> T5[T5] --> B
    W4[Worker 4] --> T2[T2] --> B
    W5[Worker 5] --> T4[T4] --> B
    B --> O[T1 → T2 → T3 → T4 → T5]
```

Sequence numbers are attached at the input. If T3 comes first, it is held back. When T1 comes, only T1 is let out. After T5 has been held back, T2 comes and T2 and T3 are let out; when T4 comes, T4 and T5 are let out together.

```rust
use std::collections::BTreeMap;

pub struct OrderingCoordinator {
    next_sequence: u64,
    pending: BTreeMap<u64, Transaction>,
}

impl OrderingCoordinator {
    pub fn submit(&mut self, seq: u64, tx: Transaction) -> Vec<Transaction> {
        self.pending.insert(seq, tx);
        let mut ready = Vec::new();
        while let Some(tx) = self.pending.remove(&self.next_sequence) {
            ready.push(tx);
            self.next_sequence += 1;
        }
        ready
    }
}
```

The minimal example can overwrite a duplicate sequence number. A real implementation handles duplicate and past sequence numbers, mismatched execution generations, omissions, time limits, limits on waiting, and recovery from failures. Even if a filter removes every row, the result for that sequence number has to be reported, so that what follows does not wait for ever.

### Up to where should PostgreSQL be told that processing is done?

| Transaction | End LSN | Storage state |
|---|---|---|
| T1 | 0/1000 | done |
| T2 | 0/2000 | done |
| T3 | 0/3000 | failed |
| T4 | 0/4000 | done |
| T5 | 0/5000 | done |

**The answer is 0/2000.** The range completed without a gap reaches T2. The example assumes that later work was stored ahead of time, for independent results only.

```text
T1         T2         T3         T4         T5
done       done       failed     done       done
           ↑                                ↑
      ACK up to 0/2000                 max done 0/5000
```

```mermaid
flowchart TD
    A[Completion notice from the Sink] --> B[Commit Coordinator]
    B --> C[Check execution generation and sequence] --> D{Is everything before it stored?}
    D -->|no| E[Wait, or recover from failure]
    E --> A
    D -->|yes| F[Compute the contiguous completed position]
    F --> G[(Make the checkpoint durable)]
    G -->|success| H[Standby Status Update] --> I[PostgreSQL]
    G -->|failure| J[Keep the previous safe position]
```

Once T3 has been recovered and the other records of success are valid, it can advance to T5 at once. If the map of completed items was lost through a restart of the process, processing is repeated from the durable checkpoint and duplicates are filtered out. Work on the same key is applied sequentially, and for transactions with several keys atomicity and conflicts are checked together. If there are several required sinks, only the range that all required targets have stored is confirmed.

<a id="s13"></a>

## 13. Backpressure, memory and the M4 Max experiment

```text
Source 100,000/s  →  [memory queue]  →  Sink 30,000/s
                          ↓
                   grows by 70,000/s
                          ↓
                 without a limit, memory runs out
```

```mermaid
flowchart LR
    A[Source] --> B[[Bounded Queue]] --> C[Worker Pool]
    C --> D[[Bounded Queue]] --> E[Sink]
    D -.->|waits for space| C
    B -.->|waits for space| A
```

```text
Normal      Receiver → [ 20% ] → Decoder → [ 30% ] → Sink
Delayed     Receiver → [ 40% ] → Decoder → [ 90% ] → Sink
Long stall  Receiver → [100% ] → Decoder → [100% ] → Sink
```

```rust
let (tx, rx) = tokio::sync::mpsc::channel::<ChangeEvent>(10_000);
tx.send(event).await?;
```

When the channel is full, the sending task waits for space. It does not spend CPU on repeated checks meanwhile. But if the loop that owns the replication connection waits in send indefinitely, the Keepalive replies on the same connection are delayed too. A queue for control, a limited receive buffer, waiting for readiness to send and for timers at the same time, and a safe reconnection when the delay limit is exceeded are designed together.

**A limit on the count alone is not enough.** Limits are set on the memory of each queue, the total bytes held, transactions in progress, items waiting to be reordered, and driver and serialisation buffers. For large transactions, a way of storing them temporarily on disk is needed, with file permissions, an upper limit on the size and a policy for cleaning up at a restart. Required events are not discarded because something is full. The accumulation of PostgreSQL's WAL and the expiry of MySQL's logs are watched too.

### The cost of copying, and the memory held

```text
Always copy   TCP Buffer → Vec<u8> → Decoder Buffer → Event Buffer

Share parts                 Bytes
                    ┌─────────┼─────────┐
                  Slice 1   Slice 2   Slice 3
                    ↓         ↓         ↓
                  Actor 1   Actor 2   Actor 3
```

```rust
let payload = bytes::Bytes::from(buffer);
ensure!(payload.len() >= 16);
let header = payload.slice(0..16);
let body = payload.slice(16..);
```

16 is an example to show how slices work. It is not the length of a common pgoutput header. When a large original buffer stays because of one small piece, copying only the part needed can be better. Nor does it mean that decoding and serialisation as a whole are free of copies.

### Parameters to tune on the M4 Max

Depending on the configuration, the CPU of an M4 Max has 14 or 16 cores. Check with `sysctl -n hw.physicalcpu`. In the example with 16 cores, the starting point is 4 Tokio threads and a CPU pool of 8, and 6 Decoders, 2 Transforms, 4 asynchronous Sink tasks and 4 Snapshot tasks are tried. Core usage cannot be estimated by adding the number of tasks and the number of OS threads.

```toml
# benchmark candidates. Not read by the present executable.
[runtime]
async_threads = 4
cpu_threads = 8
blocking_threads = 4

[pipeline]
queue_capacity = 10000
max_queue_bytes = 67108864
max_inflight_transactions = 128

[decoder]
workers = 6
batch_size = 500

[transform]
workers = 2

[sink]
workers = 4
batch_size = 1000
flush_interval_ms = 100

[ordering]
enabled = true
max_pending_transactions = 256

[backpressure]
enabled = true
spill_to_disk = true
spill_directory = "./data/spill"
```

The basic capacity and the example capacities per stage are different experimental proposals. If the overall in-flight limit is 128, the reordering work in that range is affected by it too. One variable is changed at a time, and throughput, p99, RSS and WAL growth are compared.

<a id="s14"></a>

## 14. Control path, supervision tree and safe shutdown

### Separating the Data Plane and the Control Plane

```mermaid
flowchart TD
    subgraph DATA[Data Plane]
      R[Receiver] --> Q1[[Buffer]] --> D[Decoder] --> Q2[[Buffer]]
      Q2 --> T[Transformer] --> Q3[[Buffer]] --> W[Sink]
    end
    subgraph CTRL[Control Plane]
      S[Supervisor]
      H[Heartbeat]
      F[Feedback]
      M[Metrics]
      RCV[Recovery]
      C[Checkpoint]
    end
    W --> C --> F --> R
    H --> R
    RCV --> S
    S -.-> R
    S -.-> D
    S -.-> T
    S -.-> W
    R -.-> M
    D -.-> M
    T -.-> M
    W -.-> M
```

The paths are separated so that control commands and replies are not stuck behind large amounts of data. The replication connection has a single owner, the Receiver. The Feedback Actor computes or passes on the safe position to send, and the owner does the writing to the connection.

```rust
pub enum DataMessage {
    Begin(TransactionInfo), Relation(TableSchema),
    Insert(RowData), Update(RowData), Delete(RowData), Commit(CommitInfo),
}
pub enum ControlMessage {
    Start, Pause, Resume, Flush, Shutdown, Reconnect, ReloadConfig, RequestStatus,
}
pub enum CheckpointMessage {
    Update(SourceOffset),
    GetCurrent { reply: oneshot::Sender<SourceOffset> },
    Flush,
}
let (tx, rx) = oneshot::channel();
checkpoint_tx.send(CheckpointMessage::GetCurrent { reply: tx }).await?;
let current_offset = rx.await?;
```

### Supervisor and crash recovery

```mermaid
flowchart TD
    ROOT[Root Supervisor] --> SRC[Source Supervisor]
    ROOT --> ENG[Pipeline Supervisor]
    ROOT --> SNK[Sink Supervisor]
    ROOT --> OPS[Operations Supervisor]
    SRC --> R[Replication Actor]
    SRC --> H[Heartbeat Actor]
    ENG --> D1[Decoder 1]
    ENG --> DN[Decoder N]
    ENG --> T[Transaction Actor]
    SNK --> S1[Sink 1]
    SNK --> SN[Sink N]
    SNK --> C[Commit Actor]
    OPS --> M[Metrics Actor]
    OPS --> A[REST API Actor]
```

| Failure | Policy |
|---|---|
| Receiver | After reconnecting, check the slot and the safe position, reprocess |
| Decoder | Tell damage from transient errors; if there are unfinished sequence numbers, restart the range concerned |
| Transformer | Retry, or apply an explicit isolation policy |
| Sink | Exponential backoff and retries; if the outcome of a commit is unknown, check the idempotency key |
| Transaction Manager | Discard the unfinished state, then reprocess |
| Commit Coordinator | Restore the durable position, ignore late replies of a failed generation |
| Metrics / REST API | Restart independently, keep the data path |

When a single actor fails and work has been lost, it is not right to restart only that actor. The ACK of the missing sequence numbers is blocked, and the pipeline concerned is replayed from a safe position.

### Order of handling Ctrl+C

```mermaid
sequenceDiagram
    participant S as Supervisor
    participant R as Receiver
    participant D as Decoder
    participant T as Transformer
    participant W as Sink
    participant C as Commit Actor
    S->>R: stop new input
    R->>D: close the input channel
    D->>D: process the remaining work
    D->>T: close the output
    T->>W: flush the remaining events
    W->>C: report that storing is complete
    C->>C: store the safe position
    C->>R: final safe LSN
    R->>R: last feedback, close the connection
    R-->>S: shutdown complete
```

This order is the target behaviour. If a transaction in progress is unfinished or exceeds the time limit, that range is not ACKed and is read again in the next run. After the input has been stopped, the control path has to stay alive until the final feedback has been sent.


<a id="s15"></a>

## 15. Web management console and real-time monitoring

> "Later it would also be nice to have a dedicated web page for monitoring and settings."

There are three questions an operator checks on the first screen. **Up to where has it been stored? At which stage is it falling behind? Can it be stopped safely now?** The web console is placed on the control path so that its failure does not stop data processing. All screens and numbers in this chapter are design examples.

```mermaid
flowchart TD
    subgraph UI[Web Management Console]
        DASH[Dashboard]
        PIPE[Pipeline Monitor]
        CONF[Configuration]
        LOG[Log Viewer]
        CTRL[Operation Control]
    end
    subgraph MGMT[Management Layer]
        API[REST API]
        WS[Authenticated SSE / WebSocket]
        AUTH[Authentication and permissions]
        MET[Metrics Collector]
    end
    subgraph Engine[CDC Engine]
        SUP[Supervisor Actor]
        R[Receiver]
        D[Decoder]
        T[Transaction]
        S[Sink]
        C[Commit]
    end
    CONF --> API
    CTRL --> API
    API --> AUTH --> SUP
    AUTH -.-> WS
    MET --> WS
    WS --> DASH
    WS --> PIPE
    WS --> LOG
    SUP --> R
    SUP --> D
    SUP --> T
    SUP --> S
    SUP --> C
    R -.-> MET
    D -.-> MET
    T -.-> MET
    S -.-> MET
    C -.-> MET
```

### Draft of the dashboard

```text
CDC Engine                                          ● Running   Admin ⚙
────────────────────────────────────────────────────────────────────────
Dashboard       Throughput        Replication Lag       Active Pipelines
Pipelines       85,420 eps        12 ms                 4
Sources
Sinks           CPU Usage         Memory Usage          Errors
Actors          23.4%             128 MB                0
Checkpoints
Configuration   Events / Second
Logs            ▁▂▂▃▅▆▆▅▄▂▁▂▃▅▆▇▆▆▅▇▇▇▆▅▂▂▂▃▄▅▆▆
Alerts
Settings        Pipeline      Source         Sink          Status
                orders        PostgreSQL     Kafka         Running
                customers     MySQL          S3            Running
                inventory     PostgreSQL     PG            Running
                …             …              …             …
```

### The pipeline at a glance

```mermaid
flowchart LR
    PG[(PostgreSQL)] --> R["Receiver · 1 Actor · 85K/s"]
    R --> Q1["Buffer 12%"] --> D["Decoder · 8 Workers · 84K/s"]
    D --> Q2["Buffer 87%"] --> T["Transform · 4 Workers · 65K/s"]
    T --> Q3["Buffer 35%"] --> S["Sink · 4 Workers · 65K/s"]
    S --> K[(Kafka)]
    style R fill:#bbf7d0,color:#111
    style Q1 fill:#bbf7d0,color:#111
    style D fill:#bbf7d0,color:#111
    style Q2 fill:#fecaca,color:#111
    style T fill:#fef08a,color:#111
    style Q3 fill:#fef08a,color:#111
    style S fill:#bbf7d0,color:#111
```

Green is normal, yellow is attention, orange is a possible bottleneck, red is a failure or a serious backlog, grey is inactive. For accessibility, a status text and a number are shown together with the colour. In the example above, the Decoder puts out 84,000 per second and Transform processes 65,000. If the filter and the unit of measurement are the same, the queue between them can grow by 19,000 per second. The cause of a bottleneck is not determined from the momentary occupancy alone.

```text
Actor Details                 Decoder-03
Status                        Running
Processed                     128,453,221
Throughput                    12,400 events/sec
Avg / P95 / P99 Latency       0.21 / 0.38 / 0.72 ms
Inbox Size                    412 / 8192
Errors / Restarts             0 / 0
Uptime                        12h 34m
```

### Example of operating metrics by stage

| Stage | Workers | Queue Usage | Events/s | p99 |
|---|---:|---:|---:|---:|
| Receiver | 1 | 12 / 4096 | 85,210 | 0.03ms |
| Decoder | 8 | 3412 / 8192 | 84,980 | 0.42ms |
| Transaction | 1 | 18 / 256 | 84,950 | 0.08ms |
| Transformer | 4 | 890 / 8192 | 84,900 | 0.25ms |
| Sink | 4 | 87 / 256 | 84,850 | 2.15ms |
| Commit | 1 | 2 / 1024 | 84,850 | 0.02ms |

```text
Channel Utilization                       a separate, hypothetical moment
Raw Message    ███░░░░░░░░░░░░░░░░░   15%    614/4096
Decode Job     █████████████████░░░   85%   6963/8192
Decoded Event  ██████░░░░░░░░░░░░░░   30%   2458/8192
Transaction    ████░░░░░░░░░░░░░░░░   20%     51/256
Transform      ████████████░░░░░░░░   60%    154/256
Sink           ██████████████████░░   90%    230/256
Commit         ██░░░░░░░░░░░░░░░░░░   10%    102/1024
```

For each channel, the capacity and depth, memory held, inflow and outflow rates, average waiting time, duration of backpressure and maximum occupancy are collected. The unit (row, batch, transaction) is shown, and the waiting time in the queue is kept apart from the actual execution time. Using unique order numbers or LSNs as Prometheus labels makes the number of time series explode, so they are handled as values or sample logs.

### Viewing the replication progress

```text
PostgreSQL 17 / orders     publication=cdc_publication
slot=cdc_slot              plugin=pgoutput        active=Yes
Current WAL LSN            0/5000000
Received LSN               0/4F80000
Processed LSN              0/4F00000
Committed LSN              0/4E80000
Confirmed Flush LSN        0/4E80000
Current − Committed        1.5 MiB
Retained WAL               16 MiB (example of a separate observation)
Last Feedback              2 sec ago

WAL ────────────────────────────────────────────────────────▶
       ↑               ↑              ↑                ↑
   Committed       Processed       Received          Current
   0/4E80000       0/4F00000       0/4F80000         0/5000000
```

| Difference | Where to look |
|---|---|
| Current − Received | Server output, network, interrupted receiving, WAL of what is not published |
| Received − Processed | Decoder, transformation, waiting for order |
| Processed − Committed | Sink delay, or an earlier failed transaction |
| Committed − Confirmed | Feedback interval and network failure |
| Current − restart_lsn | Difference of positions that has to be kept. It can differ from the actual sum of files on disk |

A difference in LSN bytes is not shown as milliseconds. Time lag is measured with commit time and storage time, or with a separate heartbeat. For MySQL, the Binary Log File, Binlog Position, Executed / Processed GTID Set, Replication Delay and Binlog Retention are shown.

### Live Event Viewer

| Time | Table | Operation | XID | LSN |
|---|---|---|---:|---|
| 10:32:01.102 | orders | INSERT | 751 | 0/1200 |
| 10:32:01.205 | orders | UPDATE | 752 | 0/1350 |
| 10:32:01.308 | customers | INSERT | 753 | 0/1520 |
| 10:32:01.410 | orders | DELETE | 754 | 0/1740 |

| Column | Before | After |
|---|---|---|
| id | 1001 | 1001 |
| customer | customer-001 | customer-001 |
| status | created | **paid** |
| total_cents | 1200 | 1200 |

It provides filters by table and operation, pausing, viewing the raw JSON, and highlighting of changed fields. Pausing the screen is distinguished from actually stopping the CDC. The operating default is that viewing source events is disabled. When it is used, masking, sampling, short retention and a separate viewing permission apply. The metric stream for a slow browser may be condensed, but the source events on the data path must not be lost.

<a id="s16"></a>

## 16. Settings, operating commands and web security

### Example of the settings form

```text
Pipeline Configuration
────────────────────────────────────────────────────
Pipeline Name     [ orders-pipeline              ]
Source Type       [ PostgreSQL                 ▼ ]
Host              [ localhost                    ]
Port              [ 5432                         ]
Database          [ orders                       ]
Publication       [ cdc_publication              ]
Slot Name         [ cdc_slot                     ]
Decoder Workers   [ 8     ]   Sink Workers [ 4    ]
Queue Capacity    [ 8192  ]   Batch Size   [ 1000 ]
[Test Connection]    [Validate]    [Save]    [Apply]
```

| Change | How it is applied |
|---|---|
| Log level, metric collection interval, alert thresholds | Candidates for immediate application |
| Batch size | From the next batch on |
| Number of workers | Increased or decreased after handing over work in progress and partition ownership |
| Channel capacity | Rebuilt after a drain |
| Source DB | Restart, and verification of source and position |
| Replication Slot | Separate verification of the recovery position |
| Change of sink | Stop, check the history, switch after verifying consistency |

Test Connection checks credentials and network. Validate verifies the combination of settings. Save keeps a version, and Apply changes the actual running state. When settings are taken back to an earlier version, the data checkpoint is not rewound with them.

| Operating command | Meaning |
|---|---|
| Start / Resume | Start, or resume from the point where it was stopped |
| Pause | Stop new processing and settle a safe position |
| Drain | Process the accumulated work and store the results |
| Stop / Restart | Safe shutdown, or a restart that includes the recovery procedure |
| Test Connection / Validate Config | Check the connection and the validity of the settings |
| Snapshot / Resnapshot | Initial collection, or collecting again with a new consistency boundary |
| Replay | Reprocess from the history that remains. First check whether data before the confirmed position is available |

```mermaid
sequenceDiagram
    participant U as Web Console
    participant A as REST API
    participant S as Supervisor Actor
    participant P as Pipeline Actors
    participant C as Checkpoint Actor
    U->>A: Pause request
    A->>S: after checking permissions, ControlMessage Pause
    A-->>U: job ID
    S->>P: stop new input
    P->>P: process the remaining buffers
    P->>C: store the safe position
    C-->>S: checkpoint stored
    S-->>A: Paused
    A-->>U: update the job state
```

If storing fails, no success state is shown. For long jobs, the progress, the cause of a failure and whether a retry is possible are shown by job ID. While stopped, the accumulation of the source's log is still watched.

### Web technology and a single binary

| Role | Candidates |
|---|---|
| Server / API | Rust, Tokio, Axum, Serde |
| Real-time state | One-way SSE first, WebSocket if both directions are needed |
| Front end | React, TypeScript, Vite |
| Pipeline and metrics | React Flow, Apache ECharts, Prometheus |
| Styles and icons | Tailwind CSS, Lucide |
| Embedding static files | rust-embed, selected with a Cargo Feature |

```mermaid
flowchart LR
    A[React + TypeScript] --> B[Vite Build] --> C[HTML / CSS / JS]
    C --> D[rust-embed] --> F[Cargo Build]
    E[Rust CDC Engine] --> F --> G[Single Native Binary]
```

If the web files are embedded in the build, operators do not need to install a separate Node.js or web server. The engine project's producer for the lab remains a separate executable. The web console is embedded in the Consumer used for operation.

```text
$ cdc start --config cdc.toml
CDC Engine started successfully
Source       PostgreSQL
Sink         Kafka
Workers      8
Web Console  http://localhost:8080
Metrics      http://localhost:9090/metrics
Status       RUNNING
```

The addresses and commands above are examples of the target screen. The present version has no management server.

### Permissions and auditing

| Role | Monitoring | Configuration | Operation | User management |
|---|---|---|---|---|
| Viewer | Allowed | Restricted | Restricted | Restricted |
| Operator | Allowed | Restricted | Allowed | Restricted |
| Admin | Allowed | Allowed | Allowed | Allowed |

The default binding is localhost. Access from outside needs TLS, authentication, role checks and verification of the request origin. Permissions are checked on both the REST and the real-time connections. Passwords and tokens are not shown again, and viewing source rows is a separate permission. It defends against CSRF and XSS, and records who changed what in an audit log that leaves out secrets.

<a id="s17"></a>

## 17. How the code structure and the roadmap changed

### Bringing three viewpoints together

```text
CDC Runtime      Supervisor · Config · Health · Metrics · Recovery
─────────────────────────────────────────────────────────────────
Control Plane    Heartbeat · Feedback · Checkpoint · Shutdown
─────────────────────────────────────────────────────────────────
Data Plane       Source
                    ↓  Bounded Channel
                 Parallel Decode
                    ↓  Bounded Channel
                 Ordering & Transaction
                    ↓  Bounded Channel
                 Parallel Transformation
                    ↓  Bounded Channel
                 Sink Ordering & Workers
                    ↓
                 Commit Coordinator
─────────────────────────────────────────────────────────────────
Storage          Durable Checkpoint
```

The first implementation is one Cargo package with two binaries. The following is a **target directory** that combines several structures that came up in the discussion. So that the number of files does not become the goal, it is divided into crates at the time when responsibilities and dependencies really separate.

```text
project-root/
├── Cargo.toml, Cargo.lock, Makefile, compose.yaml
├── config/cdc.toml
├── crates/
│   ├── cdc-cli/            consumer, settings validation, operating commands
│   ├── cdc-core/           event.rs, transaction.rs, offset.rs, schema.rs
│   ├── cdc-config/         TOML, environment variables, version management
│   ├── cdc-runtime/        actor.rs, supervisor.rs, channel.rs,
│   │                       cancellation.rs, shutdown.rs
│   ├── cdc-engine/         connecting connectors, assembling the pipeline
│   ├── cdc-pipeline/       receiver.rs, dispatcher.rs, decoder.rs,
│   │                       ordering.rs, transformer.rs, transaction.rs,
│   │                       filter.rs, sink.rs, commit.rs
│   ├── source-postgres/
│   │   ├── replication/    client.rs, protocol.rs, stream.rs,
│   │   │                   feedback.rs, keepalive.rs
│   │   ├── decoder/        pgoutput.rs, relation.rs, tuple.rs, types.rs
│   │   └── snapshot/       initial.rs, incremental.rs
│   ├── source-mysql/       binlog, table map, GTID, snapshot
│   ├── cdc-checkpoint/     store.rs, recovery.rs
│   ├── sink-postgres/
│   ├── sink-mysql/
│   ├── sink-kafka/
│   ├── sink-file/          file, stdout, JSON, Parquet
│   ├── sink-s3/
│   ├── cdc-metrics/
│   ├── cdc-management/
│   └── cdc-web/
├── examples/
│   ├── postgres-producer/
│   └── mysql-producer/
├── web-console/
│   ├── package.json, vite.config.ts
│   └── src/
│       ├── pages/          Dashboard, Pipelines, Actors, Sources, Sinks,
│       │                   Events, Checkpoints, Configuration, Logs, Alerts
│       ├── components/
│       ├── hooks/
│       └── api/
├── docs/                   en, ko, adr
├── tests/                  integration, recovery, compatibility, performance
├── benches/
├── docker/
└── .github/workflows/
```

A division into src/bin/producer.rs, src/bin/consumer.rs and src/replication, decoder, snapshot, engine, sink, checkpoint, metrics, config was also discussed for the beginning. In the present code, src/producer.rs and src/consumer.rs already run independently through the explicit bin paths in Cargo.toml.

### Comparison of priorities by the time of discussion

| Version candidate | First plan, centred on PostgreSQL | After the discussion of extending to MySQL |
|---|---|---|
| v0.1 | SQL polling, row CDC, idempotent storage | Baseline of the implementation |
| v0.2 | Logical streaming | Replication connection, XLogData, Keepalive, feedback, reconnection |
| v0.3 | Several tables and schemas | Common Core and Connector interfaces |
| v0.4 | Types, TOAST, schema changes | Several tables and metadata |
| v0.5 | Initial Snapshot | Snapshot and recovery |
| v0.6 | Kafka and sink plugins | Kafka and more sinks |
| v0.7 | Incremental Snapshot | Operational stability and monitoring |
| v0.8 | Backpressure, large transactions, recovery | Integrated verification of the PostgreSQL features |
| v0.9 | Monitoring and performance | Verification of performance and crash recovery |
| v1.0 | Verification of readiness for operation | Candidate for the official PostgreSQL release |
| v1.1 | Undecided | MySQL Binlog Connector |
| v1.2 | Undecided | MySQL snapshot and GTID recovery |
| v1.3 | Undecided | Verification of the integrated stability of both DBMSs |

The table is a history of the discussion. It does not guarantee a schedule, the issue of tags or the completion of features. Incremental snapshots and type preservation are items that still have to be assigned in the adjusted plan. For backpressure and recovery, the policy is defined early, and later versions extend the load and failure scenarios. The screens of the web console may be made later, but the metrics and the interface for querying and controlling the state are designed first.

<a id="s18"></a>

## 18. Decisions to verify in the next development

### Ten architecture principles

| Number | Principle | How to check |
|---:|---|---|
| 1 | Each actor owns its state independently | Do several actors directly modify the same mutable state? |
| 2 | Communication by typed messages | Are the meanings of request, reply, error and shutdown clear? |
| 3 | A buffered pipeline of stages | Can the input and output rates and waiting time of each stage be seen? |
| 4 | Data parallelism for CPU work | Has the improvement over serial processing been measured by batch size? |
| 5 | Asynchronous execution of I/O | Does the replication control path work even during DB delays? |
| 6 | Bounded memory and backpressure | Do queues, the reorder buffer and large transactions have upper limits? |
| 7 | Separate data and control paths | Are checking the state and a safe shutdown possible even when the sink has stopped? |
| 8 | Order and a safe LSN | Is the order for the same key kept, and is no ACK sent past a failed range? |
| 9 | Recovery based on a Supervisor | Are unfinished sequence numbers and the execution generation identified before a restart? |
| 10 | Safe shutdown and observability | Can it recover by reprocessing even when the shutdown time limit is exceeded? |

### Design review and test items for v0.2

1. Polling is kept as the baseline. The connection for replication only and the SQL connection for results are separated.
2. The pgoutput decoder is kept in accordance with the lifetime of the stream and the range in which a schema is valid. Parallel work during a metadata change must not read rows of an earlier version with the new schema.
3. Keepalives and status replies are recorded from directly after connecting through idle time, continuous load, sink delay, network interruption and reconnection. A position that has not been stored is not raised because a reply was requested.
4. The process is ended before storing, during storing, directly after storing and after the ACK, and result keys, sequence numbers, checkpoint and slot position are compared. An order whose deletion has finished must not come back through parallel processing.
5. When the initial snapshot is added, reading the existing rows and applying the WAL after them are connected at the same consistency boundary. Updates and deletions that occur during the snapshot are tested too.
6. For an invalidated slot, expired logs, missing permissions and a schema mismatch, the reason and the possible recovery paths are presented to the operator instead of retrying without end.
7. The performance report records the build, the CPU, the size and distribution of the data, the durability of the sink, the interval measured and the number of failures. Target values and actual results are not mixed in the same column.

### Matters not decided yet

The official name and the licence, the time of release, the Rust replication client, the list of types supported at first, the policy on schema changes per source, the range of order guaranteed by a parallel sink, the distinction between required and optional among several sinks, the recovery policy for temporary files on disk, and the permissions and retention period of the operating screens are left to later decision records.

> Correctness first. Async for I/O. Parallelism for CPU. Ordered commits. Bounded memory.

Back to the first question: only order processing remains in the Producer. PostgreSQL interprets the WAL, and the Rust engine stores the result in order and safely. The measure for performance optimisation is how far waiting and computation can be overlapped while keeping to that responsibility.


<a id="impl"></a>

## Appendix · Main functions of the present implementation and the verification scripts

The code below was taken from commit 397a73f. The original file names are shown so that it can be compared with the design examples in the text.

### src/consumer.rs

```rust
mod pgoutput;
use anyhow::{ensure, Result};
use pg_row_cdc::{connect, now_ms};
use postgres::Client;
use std::{env, thread, time::Duration};

fn setup(db: &mut Client) -> Result<()> {
    db.batch_execute(include_str!("../schema.sql"))?;
    if db
        .query_opt(
            "SELECT 1 FROM pg_replication_slots WHERE slot_name='row_lab_slot'",
            &[],
        )?
        .is_none()
    {
        db.query_one(
            "SELECT slot_name FROM pg_create_logical_replication_slot('row_lab_slot','pgoutput')",
            &[],
        )?;
    }
    Ok(())
}

fn lsn(n: u64) -> String {
    format!("{:X}/{:X}", n >> 32, n as u32)
}

fn persist(db: &mut Client, c: pgoutput::Commit, crash: bool) -> Result<()> {
    let pos = lsn(c.lsn);
    let end = lsn(c.end);
    let mut tx = db.transaction()?;
    let mut inserted = 0;
    for (idx, event) in c.events.iter().enumerate() {
        inserted += tx.execute(
            "INSERT INTO public.row_events(commit_lsn,event_index,xid,event)
 VALUES ($1::text::pg_lsn,$2,$3,$4) ON CONFLICT (commit_lsn,event_index) DO NOTHING",
            &[&pos, &i32::try_from(idx)?, &i64::from(c.xid), event],
        )?;
    }
    tx.execute(
        "INSERT INTO public.row_checkpoint VALUES ('row_lab_slot',$1::text::pg_lsn)
 ON CONFLICT(slot_name) DO UPDATE SET end_lsn=greatest(row_checkpoint.end_lsn,excluded.end_lsn)",
        &[&end],
    )?;
    tx.commit()?;
    for (i, event) in c.events.iter().enumerate() {
        println!(
            "{} consumer {} commit={pos} #{i} before={} after={}",
            now_ms(),
            event["op"].as_str().unwrap_or("?"),
            event["before"],
            event["after"]
        );
    }
    println!("commit={pos} events={} inserted={inserted}", c.events.len());
    if crash && !c.events.is_empty() {
        std::process::exit(86)
    }
    // Never acknowledge an uncommitted sink transaction.
    db.query_one(
        "SELECT end_lsn FROM pg_replication_slot_advance('row_lab_slot',$1::text::pg_lsn)",
        &[&end],
    )?;
    Ok(())
}
fn consume(db: &mut Client, once: bool, crash: bool) -> Result<()> {
    ensure!(
        db.query_one("SELECT pg_try_advisory_lock(7042219)", &[])?
            .get::<_, bool>(0),
        "consumer already running"
    );
    println!("consumer ready: public.orders (poll 500 ms)");
    loop {
        let rows = db.query(
            "SELECT data FROM pg_logical_slot_peek_binary_changes(
 'row_lab_slot', NULL, 1000, 'proto_version','1','publication_names','row_lab_pub')",
            &[],
        )?;
        let mut decoder = pgoutput::Decoder::default();
        for row in &rows {
            if let Some(c) = decoder.decode(row.try_get(0)?)? {
                persist(db, c, crash)?;
            }
        }
        if once {
            return Ok(());
        }
        if rows.is_empty() {
            thread::sleep(Duration::from_millis(500));
        }
    }
}

fn main() -> Result<()> {
    let args = env::args().skip(1).collect::<Vec<_>>();
    let mut db = connect()?;
    match args.as_slice(){
        [cmd] if cmd=="setup"=> setup(&mut db)?,
        [cmd] if cmd=="inspect"=>{
            for row in db.query("SELECT commit_lsn::text,event_index,event::text FROM public.row_events ORDER BY commit_lsn,event_index",&[])?{
                println!("{} #{} {}",row.get::<_,String>(0),row.get::<_,i32>(1),row.get::<_,String>(2));
            }
        }
        _=>{
            ensure!(args.iter().all(|s|matches!(s.as_str(),"--once"|"--crash-after-sink")),"consumer [setup | inspect | --once [--crash-after-sink]]");
            consume(&mut db,args.iter().any(|s|s=="--once"),args.iter().any(|s|s=="--crash-after-sink"))?;
        }
    }
    Ok(())
}
```

### src/pgoutput.rs

```rust
//! Strict pgoutput v1 subset for the full-identity orders publication.
use anyhow::{bail, ensure, Context, Result};
use serde_json::{json, Value};
use std::collections::HashMap;

struct Reader<'a>(&'a [u8]);
impl<'a> Reader<'a> {
    fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        let (a, b) = self.0.split_at_checked(n).context("truncated pgoutput")?;
        self.0 = b;
        Ok(a)
    }
    fn byte(&mut self) -> Result<u8> {
        Ok(self.take(1)?[0])
    }
    fn int<const N: usize>(&mut self) -> Result<[u8; N]> {
        Ok(self.take(N)?.try_into()?)
    }
    fn u32(&mut self) -> Result<u32> {
        Ok(u32::from_be_bytes(self.int()?))
    }
    fn count(&mut self) -> Result<usize> {
        Ok(u16::from_be_bytes(self.int()?) as usize)
    }
    fn string(&mut self) -> Result<String> {
        let len = self
            .0
            .iter()
            .position(|&b| b == 0)
            .context("missing terminator")?;
        let s = std::str::from_utf8(self.take(len)?)?.to_owned();
        self.byte()?;
        Ok(s)
    }
    fn tuple(&mut self, cols: &[String], old: Option<&Value>) -> Result<Value> {
        ensure!(self.count()? == cols.len(), "column count mismatch");
        let mut v = json!({});
        for c in cols {
            v[c] = match self.byte()? {
                b'n' => Value::Null,
                b't' => {
                    let len = self.u32()?;
                    Value::String(std::str::from_utf8(self.take(len as usize)?)?.to_owned())
                }
                b'u' => old
                    .and_then(|r| r.get(c))
                    .context("missing unchanged TOAST value")?
                    .clone(),
                tag => bail!("unsupported tuple tag {tag}"),
            };
        }
        Ok(v)
    }
}
#[derive(Default)]
pub struct Decoder {
    relations: HashMap<u32, Vec<String>>,
    active: Option<(u32, Vec<Value>)>,
}
pub struct Commit {
    pub xid: u32,
    pub events: Vec<Value>,
    pub lsn: u64,
    pub end: u64,
}
impl Decoder {
    pub fn decode(&mut self, data: &[u8]) -> Result<Option<Commit>> {
        let mut r = Reader(data);
        let mut commit = None;
        match r.byte()? {
            b'B' => {
                ensure!(self.active.is_none(), "nested BEGIN");
                r.take(16)?;
                self.active = Some((r.u32()?, vec![]));
            }
            b'R' => {
                let id = r.u32()?;
                ensure!(
                    r.string()? == "public" && r.string()? == "orders" && r.byte()? == b'f',
                    "expected public.orders with FULL identity"
                );
                let mut names = vec![];
                for _ in 0..r.count()? {
                    r.byte()?;
                    names.push(r.string()?);
                    r.take(8)?;
                }
                self.relations.insert(id, names);
            }
            op @ (b'I' | b'U' | b'D') => {
                let cols = self.relations.get(&r.u32()?).context("unknown relation")?;
                let before = if op != b'I' {
                    ensure!(r.byte()? == b'O', "expected old tuple");
                    r.tuple(cols, None)?
                } else {
                    Value::Null
                };
                let after = if op != b'D' {
                    ensure!(r.byte()? == b'N', "expected new tuple");
                    r.tuple(cols, Some(&before))?
                } else {
                    Value::Null
                };
                let name = match op {
                    b'I' => "INSERT",
                    b'U' => "UPDATE",
                    _ => "DELETE",
                };
                self.active
                    .as_mut()
                    .context("row outside transaction")?
                    .1
                    .push(json!({"op":name,"table":"public.orders","before":before,"after":after}));
            }
            b'C' => {
                let (xid, events) = self.active.take().context("COMMIT without BEGIN")?;
                ensure!(r.byte()? == 0, "unknown flags");
                let lsn = u64::from_be_bytes(r.int()?);
                let end = u64::from_be_bytes(r.int()?);
                r.take(8)?;
                commit = Some(Commit {
                    xid,
                    events,
                    lsn,
                    end,
                });
            }
            tag => bail!("unsupported pgoutput tag {tag}"),
        }
        ensure!(r.0.is_empty(), "extra bytes");
        Ok(commit)
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn malformed_input() {
        for input in [&b""[..], b"R", b"B", b"C", b"I", b"Z"] {
            assert!(Decoder::default().decode(input).is_err());
        }
    }
    #[test]
    fn toast_and_null() {
        let old = json!({"a":"value","b":"x"});
        assert_eq!(
            Reader(b"\0\x02un")
                .tuple(&["a".into(), "b".into()], Some(&old))
                .unwrap(),
            json!({"a":"value","b":null})
        );
    }
}
```

### live-test.sh

```bash
#!/bin/sh
# Run against the dedicated Compose DB with no other writers.
set -eu
unset DATABASE_URL
bin=./target/debug
logs=$(mktemp -d)
cleanup() {
  if [ -n "${producer:-}" ]; then kill "$producer" 2>/dev/null || :; fi
  if [ -n "${consumer:-}" ]; then kill "$consumer" 2>/dev/null || :; fi
  cat "$logs"/producer "$logs"/consumer 2>/dev/null | sort -n
  rm -f "$logs"/producer "$logs"/consumer
  rmdir "$logs"
}
trap cleanup EXIT
"$bin/consumer" setup
"$bin/consumer" --once
"$bin/consumer" >"$logs/consumer" &
consumer=$!
"$bin/producer" demo 1000 >"$logs/producer" &
producer=$!
for i in 1 2 3 4 5 6; do
  sleep 1
  kill -0 "$consumer" "$producer"
  if grep -q 'consumer DELETE' "$logs/consumer"; then
    id=$(sed -n '1s/.*id=\([0-9]*\) .*/\1/p' "$logs/producer")
    test -n "$id"
    ops=$(grep -F "\"id\":\"$id\"" "$logs/consumer" | awk '{print $3}' | paste -sd, -)
    test "$ops" = INSERT,UPDATE,DELETE
    echo "PASS order=$id $ops"
    exit 0
  fi
done
exit 1
```

### smoke.sh

```bash
#!/bin/sh
set -eu
unset DATABASE_URL
app=./target/debug/consumer
sql() { docker compose exec -T db psql -XAtq -v ON_ERROR_STOP=1 -U postgres -d row_lab -c "$1"; }
$app setup
$app --once
id=$(./target/debug/producer create "Seoul" 1200)
other=$(sql "INSERT INTO orders(customer,total_cents) VALUES ('direct',300) RETURNING id")
sql "BEGIN; UPDATE orders SET status='paid' WHERE id=$id; DELETE FROM orders WHERE id=$id; COMMIT;
BEGIN; DELETE FROM orders WHERE id=$other; ROLLBACK;"
rc=0
$app --once --crash-after-sink || rc=$?
test "$rc" = 86
$app --once
$app --once
ops=$(sql "SELECT string_agg(event->>'op',',' ORDER BY commit_lsn,event_index)
FROM row_events WHERE coalesce(event#>>'{after,id}',event#>>'{before,id}') IN ('$id','$other')")
echo "$ops"
test "$ops" = INSERT,INSERT,UPDATE,DELETE
test "$(sql "SELECT count(*) FROM row_events u JOIN row_events d USING(commit_lsn)
WHERE u.event#>>'{before,id}'='$id' AND u.event#>>'{before,status}'='created'
AND u.event#>>'{after,status}'='paid' AND d.event#>>'{before,status}'='paid'
AND d.event_index=u.event_index+1 AND d.event->>'op'='DELETE'")" = 1
test "$(sql "SELECT confirmed_flush_lsn >= end_lsn FROM pg_replication_slots JOIN row_checkpoint USING(slot_name)")" = t
echo PASS
```
