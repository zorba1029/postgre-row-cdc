# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What this is

A learning lab for PostgreSQL change data capture: the `cdc` binary reads committed row changes of `public.orders` from the WAL (logical replication, `pgoutput`) and stores them as JSON events in `row_events` together with a checkpoint. `producer` generates orders. README and `notes/` are written in Korean; code, comments and log messages are in English.

The work follows written specs. Before changing structure or behaviour, read the spec of the current phase:

- `notes/pg-row-dev-plan-spec.md` — the phase plan (v0.1 … v1.0), design principles, and the invariants I1–I7 that every phase's completion conditions refer to.
- `notes/v0.3-spec.md` — the current phase (branch `v0.3-restructure`): workspace split, `Source`/`Sink`/`Connector` interfaces, deterministic simulation. Section 8 lists the steps; `notes/dev-log-v0.3.md` records each finished step with what was verified.
- `notes/v0.2-spec.md` — the streaming design and the completion conditions 2–9 that `make verify` checks.

The spec describes the target and the dev-log what was built; where they differ, the dev-log says why. Check the dev-log and the code for what is actually there, and do not document or call planned things as if they existed.

## Commands

```sh
make check      # fmt --check, clippy -D warnings, unit tests, scripts/check-deps.sh. No database needed
make sim        # deterministic simulation with faults: SEEDS=5000 START=1 (release build). No database needed
make build      # cargo build --locked --workspace --bins  ->  target/debug/{cdc,producer}
make up         # lab database: PostgreSQL 17 in Docker Compose on 127.0.0.1:55432
make smoke      # replay after an injected crash, rollback, duplicates (lab DB)
make live       # cdc + producer together; checks INSERT,UPDATE,DELETE order of one order (lab DB)
make verify     # v0.2 completion conditions 2-9 in a throw-away container on port 55433; minutes
make bench      # polling vs streaming, release build, throw-away container on port 55434
```

- One test: `cargo test -p cdc-engine <name>` (packages: `cdc-core`, `cdc-engine`, `source-postgres`, `sink-postgres`, `cdc-telemetry`, `cdc`, `producer`).
- One simulation seed with its record: `SIM_SEED=<seed> cargo test -p cdc-testkit --test simulation seeds -- --nocapture`. `make check` runs 200 seeds. After changing `cdc-engine`, run `make sim`.
- Decoder property tests (`proptest`) live in `crates/source-postgres/src/pgoutput_properties.rs`; `PROPTEST_CASES=200000 cargo test --release -p source-postgres properties` runs more cases. A failure is saved under `proptest-regressions/`; commit that file.
- `make smoke MODE=polling` / `make live MODE=polling` run the v0.1 mode.
- `make verify BIG_ROWS=100000 ROUNDS=6` is the shortened run CI uses.
- `smoke` and `live` write to the lab database and need exclusive use of the slot: stop any running `cdc` and `producer` first. `verify` and `bench` do not touch the lab database.
- Unset `DATABASE_URL` when working with the lab database; the default URL points at it.
- CI (`.github/workflows/ci.yml`) runs `make check`, `make sim` on 20,000 seeds that change per run, and the shortened `make verify`.

Running by hand: `./target/debug/cdc setup`, then `./target/debug/cdc` (`--once`, `--mode polling|streaming`, `--crash-at before-sink|mid-sink|after-sink|after-feedback`), `cdc tap [--once]`, `cdc inspect`; `producer demo INTERVAL_MS`, `producer create CUSTOMER CENTS`.

## Architecture

Cargo workspace (`crates/*`, `apps/*`); dependency versions live in the root `Cargo.toml`.

```
cdc-core         shared types (Change, Relation, Lsn, Point), the Source/Sink/Connector/Probe traits, Error
cdc-engine       Receiver Actor, Sink Actor, Supervisor            -> cdc-core, tokio, tracing
source-postgres  replication connection, pgoutput Decoder, slot queries   -> cdc-core
cdc-testkit      in-memory Source/Sink with faults, invariant checker, simulation (tests/simulation.rs)
sink-postgres    multi-row INSERT + checkpoint, JSON event          -> cdc-core
cdc-telemetry    log initialisation
apps/cdc         CLI, signal handling, wiring, `tap`, polling mode
apps/producer    order generator
```

Dependency direction is a rule, not a habit:

- `cdc-core` depends on the standard library only. `scripts/check-deps.sh` (part of `make check`) fails otherwise.
- `cdc-engine` must not depend on a database driver. It sees the outside only through the traits in `crates/cdc-core/src/port.rs`, so the same code can run against in-memory implementations.
- `tap` and the polling mode bypass the engine and live in `apps/cdc`.

### The pipeline

```
Source -> Receiver Actor --bounded channel (1024) of Change--> Sink Actor -> Sink
              ^                                                    |
              +---------------- Durable (watch) -------------------+
Supervisor: opens Source and Sink through the Connector, runs both actors, restarts them
```

- **Position rule (I5).** The only position reported to the server is the one the sink has made durable. Events and checkpoint are stored in one sink transaction, so the checkpoint never points past what is stored. Each run starts from the sink's checkpoint, not from the slot.
- **Delivery is at-least-once.** Every event has the key `(commit_lsn, event_index)`; the sink inserts with `ON CONFLICT DO NOTHING`, so a replayed transaction shows `inserted=0`.
- **Backpressure.** The channel between the actors is bounded; when the sink is slow the receiver stops reading. The Sink Actor commits only between source transactions (batch closes at 1,000 rows, 50 ms, or an empty mailbox).
- **Idle advance.** While the published table is quiet, keepalives become `Change::Idle` markers (at most one per 10 s) so the checkpoint and the slot still move.
- **Supervision is one-for-all.** When one actor stops, the other is stopped and both restart from the checkpoint. Only errors the source or sink classified as transient (`cdc_core::Error::transient`: connection-level SQLSTATEs, I/O) are retried, with backoff 1 s … 30 s; everything else ends the process. Classification happens in `source-postgres` / `sink-postgres`, never in the engine.
- **Start check.** The run is refused when the slot is missing, invalidated (`wal_status=lost`), or ahead of the sink checkpoint, because changes may have been lost. These are fatal by design; do not turn them into retries.
- **Crash injection.** The source and the sink tell a `Probe` when they pass a named `Point`, only for a transaction that carried events. `--crash-at` installs `CrashProbe` (`apps/cdc`), which exits with code 86 there; library crates never end the process (`check-deps.sh` checks it). `smoke.sh` and `verify.sh` depend on the code and on replay afterwards.

### Rules for `cdc-engine` (v0.3-spec 3.4)

The engine is meant to run deterministically under Tokio's paused time: use `tokio::time` only (no `std::time::Instant::now`, no `SystemTime`), `select!` with `biased;` ordered stop → durable → receive, randomness only from a seed passed in, no threads.

## Logging

Both binaries log through `tracing` to **stderr**; stdout carries only command results (`producer create` prints the id, `cdc inspect` prints the events). Keep it that way: scripts capture stdout as data.

- `RUST_LOG` selects levels (default `info`). Targets are crate names: `cdc`, `cdc_engine`, `source_postgres`, `sink_postgres`. `RUST_LOG=debug` also shows the drivers' SQL.
- `stream{run=N}` is the span of the N-th life of the two actors.
- Scripts parse log lines: `live-test.sh` matches ` event op=DELETE ` (a debug line; the script sets `RUST_LOG=info,sink_postgres=debug`) and ` order op=INSERT id=`; `verify.sh` greps `restarting`, `invalidated`, and `ahead of the sink checkpoint`. Changing those messages, their fields or their level means changing the scripts in the same change.
- Use `%` for string fields (`op = %"INSERT"`); without it the value is quoted and the scripts' patterns no longer match.

## Scope and limits

One table (`public.orders`, `REPLICA IDENTITY FULL`), one slot (`row_lab_slot`), one consumer (an advisory lock enforces it), source and sink in the same database, no TLS. No initial snapshot, no TRUNCATE, no DDL. An unsupported message stops the run without acknowledging the transaction. `cdc setup` is for the dedicated lab database only.
