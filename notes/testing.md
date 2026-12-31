# Checks and measurements

English | [한국어](testing-kr.md)

| Item | Description |
|---|---|
| Reader | A developer who changes the code of this repository |
| Purpose | Find which command checks what, and how long it takes |
| Results | The result lines the checks printed are in `results-v0.N.md` and `results-v1.0.md` |

Apart from the two in chapter 6, all of them use their own throw-away containers or need no containers, and do not touch the lab. The times in the tables are those of the machine used for development. Most commands can run only some of their parts with `ONLY="name name"`.

## 1. Checks that run without a database

Run these first after changing the code.

| Command | What it does |
|---|---|
| `make check` | Formatting, clippy, unit tests, the dependency rules between crates, the build of the experiments outside the workspace |
| `make sim` | Fault simulation. The number of seeds and the first one are given as in `SEEDS=5000 START=1` |
| `make deny` | Known vulnerabilities, licences and origin of the dependencies. Needs `cargo-deny` |

The simulation connects the real engine to a source and a sink in memory, injects lost connections, failed writes, process crashes and stop requests for each seed, and then checks for missing events, duplicates and order. A seed that failed is reproduced with `SIM_SEED=<seed> cargo test -p cdc-testkit --test simulation seeds -- --nocapture`.

## 2. Delivery guarantees

| Command | What it does |
|---|---|
| `make verify` | In throw-away containers (ports 55433, 55443), checks reconnection, backpressure, kills, slot invalidation, a transaction of 1 million rows, refusal of a sink that does not match, the limit of one run at a time, a server that does not answer, 10 idle minutes, several tables with replica identities and TRUNCATE, schema changes, and the seeded load. Takes 20 minutes or more. Run some parts with `ONLY="4 6 load"`, or a shortened run with `BIG_ROWS=100000 ROUNDS=6 QUIET_SECS=120` |
| `make verifier-check` | Damages events, the record of schemas, and snapshots and their progress on purpose, and checks that each check of `verifier` detects it. For the comparison while the source is written to (`state --online`), the damage is done with a transaction in progress |
| `make faults` | While a load (including DDL) keeps writing, kills the engine, restarts the servers and causes network faults (Toxiproxy) one after another, then makes the four checks. About 12 minutes |
| `make snapshot` | The initial snapshot (ports 55451, 55452): starts for the first time without a slot, reads the existing rows and goes on to receive changes. All four replica identities and all types, `CDC_SNAPSHOT=never`, DDL between the snapshot and the reading, DDL that waits between the reading connections (`wait`), load before, during and after the snapshot, what is written to the source, going on after a kill at seven points of the first start (`crash`), reading tables again with `cdc snapshot` (`again`: after DDL that changes rows, a table published later, an end midway, `--all`, a dropped table, requests that are refused). About 7 minutes |
| `make snapshot-faults` | Faults during the snapshot (ports 55511–55515, Toxiproxy): a reading connection is terminated, the source is restarted, the sink is cut off, a second pipeline, latency and connection resets, a start while a transaction is open. Tables that are done are not read again, and the table that was being read is read again under a new snapshot. About 7 minutes. Not in CI |
| `make disk-full` | Servers with a full disk (ports 55611, 55612, 55615): the source's WAL, the data and the WAL of a PostgreSQL sink, a broker. Checks that the pipeline goes on after space has been made. About 7 minutes. Not in CI |

## 3. Kafka sink

| Command | What it does |
|---|---|
| `make kafka-sink` | Checks the Kafka sink with a throw-away source and broker (ports 55439, 55449, 55497–55499): the sink contract on a broker, topics created in the middle of a transaction on a slow broker (`new`), initialisation and the start check, keys, partitions, TRUNCATE and schema versions, four crash points, the batch limit, takeover by another pipeline, then the checks that `verifier` makes by reading Kafka (`multi`, `load` on 1 and 3 partitions, detection of damage with `damage`), and the initial snapshot (`snapshot`: a first start without a slot under load, `cdc snapshot` and an end midway, a marker that is in one partition only). About 20 minutes |
| `make kafka-faults` | Fault injection on the Kafka path (ports 55461–55467): while a load goes on, kills the pipeline, restarts the source and the broker, cuts and delays the network, and lets another pipeline take over; then sends a transaction of 1 million rows with the broker frozen. At the end `verifier` reads Kafka and checks it. After that every table is asked for again (`snapshot`), and while they are being read the pipeline is killed and the broker restarted. About 30 minutes |
| `make kafka-cluster` | On three brokers (ports 55601, 55602, 55605–55607), under load: leaders and the coordinator are killed, two brokers are stopped, `min.insync.replicas` is not met, brokers are restarted one after another, and a snapshot is taken; then `verifier` checks the result. About 32 minutes. CI runs it shortened with `KILLS=1 ROLLS=1` |
| `make kafka-contract` | (The experiment of Phase 4) Checks the sink contract on a throw-away Kafka broker. About 25 minutes. The results are in [notes/kafka-contract-report.md](kafka-contract-report.md) |

## 4. Operation, security, compatibility

| Command | What it does |
|---|---|
| `make ops` | Operational features (ports 55531–55536): precedence and refusal of settings, from the first start to the comparison with a slot and a publication of other names (both sinks), the sums and the lag in `/metrics`, the output and exit codes of `cdc status`, the idle check of a quiet pipeline, the comparison while the source is written to under load and kills (both sinks), a PostgreSQL that accepts TLS only and a Kafka that accepts TLS and SCRAM only. About 10 minutes. Some parts with `ONLY="names status"` |
| `make security` | The checks on which the security review ([notes/security-review.md](security-review.md)) relies (ports 55681–55683, 55685–55687): no password in the output of any command, names that contain SQL, the limits of the roles, the admin address. About 2 minutes |
| `make quickstart` | Runs the code blocks of [notes/quickstart.md](quickstart.md) as they stand (ports 55675–55679). About 1 minute |
| `make takeover` | This version takes over both sinks filled by an earlier version, and gives them back (ports 55691, 55692, 55694–55696). Needs the executables of the earlier version (`OLD=`). About 3 minutes. Not in CI |
| `make versions` | Runs `verifier-check`, the shortened `verify`, `faults`, `snapshot` and `ops` on each of PostgreSQL 15–19. About 36 minutes per version. A single version can also be given, as in `PG_VERSION=16 make verify` |

## 5. Measurements and the long run

| Command | What it does |
|---|---|
| `make bench` | Measures latency, idle cost and throughput with release builds. `RTT_MS=20` adds a round-trip time between the engine and each server. The results are in [notes/measurement.md](measurement.md) |
| `make kafka-bench` | Measures latency, idle cost and throughput of the Kafka path with release builds (ports 55468, 55469, 55481–55483). `BATCHES="1 1000"` measures with each of these batch limits. The results are in [notes/measurement.md](measurement.md) |
| `make round-trips` | Compares the latency of a run with an added round-trip time and one without, to see whether a sink transaction takes 2 round trips |
| `make stages` | The time of each stage of the pipeline (ports 55581–55588): both sinks, four kinds of load, with and without an added round-trip time. Not in CI. The results are in [measurement.md](measurement.md) |
| `make online-bench` | The cost of `verifier state --online` on a large table (default 10 million rows) (ports 55591, 55592). About 5 minutes. Not in CI |
| `make snapshot-bench` | Measures the snapshot (ports 55453, 55454): the time with 1, 2, 4 and 8 reading connections (with and without a sink), chunk sizes, the server's `COPY` alone, the WAL that is held, the memory while the sink is paused. About 7 minutes. Not in CI |
| `make soak` | The long run (ports 55621–55629, 55631, 55632): repeats cycles of load, faults and comparisons until the passed cycles add up to `HOURS` (default 6). It can be interrupted and resumed. Not in CI |

## 6. Checks in the lab

Stop any running `cdc` and `producer` first. These add data to the lab.

| Command | What it does |
|---|---|
| `make smoke` | **Uses the lab.** Changes made directly with SQL, rollback, a kill right after the result was stored and processing again, prevention of duplicates |
| `make live` | **Uses the lab.** Runs `cdc` and `producer` together and checks the order INSERT, UPDATE, DELETE of one order |

## 7. CI

CI (`.github/workflows/ci.yml`) runs ten jobs on every push and PR: `check`, `deny`, `sim` (20,000 seeds that differ in every run), `verify` (`verifier-check` and the shortened `verify`), `faults`, `snapshot`, `ops` (including `security` and `quickstart`), `kafka-sink`, `kafka-faults` (the large transaction has 100,000 rows; once in each of the two formats), `kafka-cluster`.

## 8. Points to note when running them

- If the machine goes to sleep during a long run, the container runtime may stop. On macOS, run as in `caffeinate -i make faults`.
- If the container runtime is restarted during a run, the check fails.
- Do not edit a script while it runs. The shell reads the script as it executes it.
- `cdc --crash-at before-sink|mid-sink|after-sink|after-feedback|after-slot[:N]` ends the process with exit code 86 at that point. The checks use it to decide the moment of a kill.
