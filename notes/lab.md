# The lab

English | [한국어](lab-kr.md)

| Item | Description |
|---|---|
| Reader | A developer who wants to see for themselves how the `cdc` of this repository behaves |
| Purpose | How to watch changes being delivered between a source and a sink that run in containers, and how to read the logs and the tables |
| Not covered | Connecting your own PostgreSQL is in `quickstart.md`, operation in `operations.md` |

## 1. Watching live in two terminals

The lab consists of an imaginary order application that writes to an order table (`orders`), and `cdc`, which receives its changes. You need Rust 1.88 or later, a C compiler, make, perl and Docker Compose v2. Run the commands in the top directory of the repository.
There are two servers: the source at 127.0.0.1:55432 (`row_lab`) and the sink at 127.0.0.1:55436 (`row_sink`).
The servers to connect to are changed with environment variables (`CDC_SOURCE_URL`, `CDC_SINK_URL`, `CDC_SOURCE_ADMIN_URL`). Without them, the lab is used.

### Terminal 1 · Preparation and watching the changes

~~~sh
docker compose up -d --wait
cargo build --locked --workspace --bins
./target/debug/cdc setup
./target/debug/cdc
~~~

When consumer ready appears, generate orders in the second terminal.

### Terminal 2 · Order simulation

~~~sh
./target/debug/producer demo 1000
~~~

1000 is the pause between the SQL statements (ms). The demo repeats creating an order, changing its payment status,
and deleting that demo order. Stop each process independently with Ctrl+C.
If you interrupt it midway, the last order may remain. To store only a single order, use the command below.

~~~sh
./target/debug/producer create customer-A 1200
~~~

Both processes log to stderr, one line at a time; compare them by the time at the start of the line (local time, milliseconds) and the order ID.
If you run the consumer with `RUST_LOG=info,sink_postgres=debug`, it logs before and after as JSON for each row (at the default level only the `stored` lines appear). The event lines also appear when changes are processed again;
inserted=0 then means that no rows were added to the result table. The lab's logs contain order data.

~~~text
2026-12-18 23:14:34.975  INFO producer: order op=INSERT id=5 status=created
2026-12-18 23:14:34.978 DEBUG stream{run=1}: sink_postgres::sink: event op=INSERT table=public.orders commit=0/1ACB110 index=0 key=null before=null after={"id":5,"status":"created",...}
2026-12-18 23:14:34.980  INFO stream{run=1}: sink_postgres::sink: stored commit=0/1ACB110 xid=2105 events=1 inserted=1
2026-12-18 23:14:35.992  INFO producer: order op=UPDATE id=5 status=paid
2026-12-18 23:14:35.995 DEBUG stream{run=1}: sink_postgres::sink: event op=UPDATE table=public.orders ... before={"id":5,"status":"created",...} after={"id":5,"status":"paid",...}
2026-12-18 23:14:37.007  INFO producer: order op=DELETE id=5
2026-12-18 23:14:37.010 DEBUG stream{run=1}: sink_postgres::sink: event op=DELETE table=public.orders ... before={"id":5,"status":"paid",...} after=null
~~~

The replica identity of `orders` is `FULL`, so the whole previous row arrives in `before`. For a table that uses its primary key or a unique index as its replica identity, only the key arrives, in `key`, and there is no `before`. Numbers and booleans are written as JSON numbers and booleans, all other types in PostgreSQL's text representation as it is. When a table is seen for the first time or its schema changes, a line `schema version table=... version=N` appears.

A line has the form `time level [span:] module: message field=value ...`. `stream{run=N}` means the N-th run of the
receiver and the sink; it goes up by 1 with every reconnection. `RUST_LOG` selects the levels to show (default `info`).

| Setting | What is shown |
|---|---|
| `RUST_LOG=warn` | Only restarts, delayed shutdown, injected faults and errors |
| `RUST_LOG=info` (default) | Start and end, stored transactions (`stored`, one line per source transaction) |
| `RUST_LOG=info,sink_postgres=debug` | In addition, row events (`event`, one line per row, with before and after), batches of INSERTs, commits and checkpoints |
| `RUST_LOG=cdc=debug,cdc_engine=debug,source_postgres=debug,sink_postgres=debug` | In addition, the start check, connections, batches of INSERTs, commits of sink transactions and checkpoints, idle advance, the final position report |
| The above with `trace` instead of `debug` | In addition, every replication message received and the positions to be reported to the server |
| `RUST_LOG=debug` | In addition, the logs of the crates it depends on (including the SQL that is run and its parameters) |

Levels can be given for each crate or module, as in `RUST_LOG=info,sink_postgres=debug`. The module names in the log begin with the crate name (`cdc`, `cdc_engine`, `source_postgres`, `sink_postgres`). Logs go to stderr only, so
save them with `2>cdc.log`. Only the results of commands go to stdout (the order ID from `producer create`, the list from `cdc inspect`).
In a terminal the levels are coloured; when sent to a file they are written without colour codes.

### Other commands

| Command | What it does |
|---|---|
| `./target/debug/cdc --once` | Stores only the changes made so far, and ends |
| `./target/debug/cdc inspect` | Prints the stored events |
| `./target/debug/cdc tap` | Receives the replication stream and only prints it. Stores nothing and does not advance the slot |
| `docker compose stop` | Stops the lab's servers. The data remains |

## 2. The kinds of tables and where they are

There are three kinds of tables, spread over two servers. The source has no tables made by this project, and the sink has no user tables.

| Kind | Source server | Sink server |
|---|---|---|
| A. User tables (an imaginary business scenario) | `orders`, `order_items`, `accounts`, `type_lab` | None |
| B. What PostgreSQL has by itself (for WAL and replication) | `pg_publication`, `pg_publication_rel`, `pg_replication_slots`, `pg_stat_replication` and others | Present, but not used by `cdc` |
| C. Tables this project made for CDC | None | `row_events`, `row_schemas`, `row_checkpoint`, `row_snapshots` |

~~~
Source server                                     Sink server
─────────────────────────────                   ────────────────────────────
A. INSERT/UPDATE/DELETE on orders etc.
        │ (recorded by PostgreSQL)
        ▼
   WAL files ──(B. slot·publication set scope)--> cdc --> C. row_events
                                                          C. row_schemas
                                                          C. row_checkpoint
                                                          C. row_snapshots
~~~

### A. User tables (source)

These imitate the tables of a business application and are created by `sql/source.sql`. `cdc` does not write to them. It reads the WAL in which their changes are recorded, and reads the tables themselves with `SELECT` only during the initial snapshot. The lab's publication is `row_lab_pub`, and only the tables in it are captured.

| Table | Imaginary scenario | What is checked with this table |
|---|---|---|
| `orders` | Orders are created, change status, and are deleted | Replica identity `FULL` |
| `order_items` | The items of an order | A primary key of two columns, long values (TOAST) |
| `accounts` | Account balances | Identified by a unique index, without a primary key (`USING INDEX`) |
| `type_lab` | No business meaning | Conversion of the values of each type |

The tables `load_r<run>_s<session>` and `load_r<run>_s<session>_log` that the load generator (`producer load`) creates are also user tables of the source, and are added to the publication. `load_other` is kept outside the publication and is used to check that it is not captured.

### B. What PostgreSQL has by itself

These exist in every PostgreSQL server from the start, and this project only reads them. Their names begin with `pg_` or `information_schema.`.

| Name | What it is | Contents |
|---|---|---|
| `pg_publication`, `pg_publication_rel` | Catalog tables | Publications and the tables in them |
| `pg_publication_tables` | View | Shows the two above together |
| `pg_replication_slots` | View | The list of slots and their positions |
| `pg_stat_replication` | View | The state of the replication connections that are open |
| `pg_class`, `pg_attribute`, `pg_type`, `pg_index` | Catalog tables | The definitions of tables, columns, types and indexes |

The following are not tables.

- The WAL consists of files under `pg_wal/` in the server's data directory. It is not queried with SQL but received over a replication connection.
- A slot is state that the server stores in `pg_replslot/`; `pg_replication_slots` is the view that shows it.
- `pg_lsn` is a type that represents a WAL position, and `pg_current_wal_lsn()` and the like are functions.

What `cdc setup source` creates at the source are objects that are not tables: the publication `row_lab_pub`, the slot `row_lab_slot`, and the accounts `cdc_replicator` and `cdc_verifier`. They are recorded in the catalogs above.

### C. Tables made by this project (sink)

`cdc setup sink` creates them with `sql/sink.sql`. These four are the only tables `cdc` writes to while it runs.

| Table | Contents | One row is |
|---|---|---|
| `row_events` | Change events (JSON). The key is `(commit_lsn, event_index)` | One change |
| `row_schemas` | Schema versions of the source's tables | One version of a table |
| `row_checkpoint` | Which source has been stored up to where, and which run uses the sink | One slot |
| `row_snapshots` | For each table, the progress of its snapshot (`pending`, `copying`, `done`), the snapshot's position, the chunks that are done | One table |

### Besides these: working tables of the verification tools

`verifier` creates working tables in the schemas `verifier_work` and `verifier_ref`, and creates them anew in every run. They are kept in a separate database `row_verify`, not in the database of the source or of the sink (`sql/sink-instance.sql`); in the lab this database is on the same server as the sink. `verifier reference start` creates one more slot, with `test_decoding`, at the source, and drops it when the comparison is done. The tables that the verification scripts create in throw-away containers (`other`, `keep`, `evolve` and others) also belong here. None of them is needed for `cdc` to work.
