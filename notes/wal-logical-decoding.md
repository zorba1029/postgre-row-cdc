# Who reads the WAL: logical decoding and SQL functions

English | [한국어](wal-logical-decoding-kr.md)

The consumer does not read the WAL files directly. The Postgres server reads and interprets the WAL (logical decoding), and the consumer receives the result as the return value of an SQL function.

The code in question (`src/consumer.rs`):

```rust
let rows = db.query(
    "SELECT data FROM pg_logical_slot_peek_binary_changes(
 'row_lab_slot', NULL, 1000, 'proto_version','1','publication_names','row_lab_pub')",
    &[],
)?;
```

## What happens in this query

1. When `pg_logical_slot_peek_binary_changes(...)` is called, the server reads the WAL from the position recorded in `row_lab_slot`.
2. The server reassembles the WAL records into transactions and emits only committed transactions, in commit order.
3. The `pgoutput` plugin turns them into logical change messages (Begin / Insert / Update / Delete / Commit). In doing so it lets through only the tables that belong to the publication `row_lab_pub`.
4. Those binary messages come back in the `data` column (bytea), one per row, and the consumer code parses the bytes.

## Meaning of the arguments

| Argument | Value | Meaning |
|---|---|---|
| `slot_name` | `'row_lab_slot'` | The replication slot to read |
| `upto_lsn` | `NULL` | Upper limit of the LSN to read. `NULL` means no limit |
| `upto_nchanges` | `1000` | Upper limit of the number of changes to return (see the note below) |
| `proto_version` | `'1'` | Version of the pgoutput protocol |
| `publication_names` | `'row_lab_pub'` | The publication by which changes are filtered |

## Why the WAL files are not read directly

- **The WAL is a physical format.** It is at the level of "these bytes were written to this page of this file" and has no table names or column types. Interpreting it needs the system catalog as of that moment, which only the server knows.
- **Transactions are interleaved.** Records of several transactions are written mixed together, including those that were rolled back, so they would have to be reassembled by hand.
- **The slot guarantees that the WAL is kept.** A slot stops the server from removing WAL that the consumer has not read yet. Reading the files directly has no such guarantee.
- **Access to the files is needed.** The WAL is in the server's `pg_wal/` directory, which a remote client cannot access.

## Points to note

- **`peek` does not advance the slot.** The same changes come back in the next call. To consume them, use `pg_logical_slot_get_binary_changes` or move the position with `pg_replication_slot_advance`.
- **`1000` is not an exact limit.** `upto_nchanges` is checked only at transaction boundaries, so more than 1000 rows can be returned if there is a large transaction.

## SQL functions and streaming

| | SQL function (this project) | Replication protocol |
|---|---|---|
| Call | `pg_logical_slot_peek/get_binary_changes` | `START_REPLICATION SLOT ... LOGICAL` |
| Delivery | Polling (the consumer queries periodically) | Streaming (the server pushes changes) |
| Connection | Ordinary SQL connection | Dedicated replication connection |
| Use | Learning, experiments, debugging | Real CDC tools (Debezium and others) |

Either way, it is the server that decodes the WAL.
