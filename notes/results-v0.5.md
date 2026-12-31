# Phase 5 (v0.5): results of tests, checks and measurements

English | [한국어](results-v0.5-kr.md)

The result lines of the checks and measurements run in each step of Phase 5, collected verbatim. What was run and why, and what it means, is in `notes/dev-log-v0.5.md`; this document is the output it relies on.

- Result lines are the lines `PASS`, `FAIL`, `ALL PASS` and `RESULT` that the scripts print. Other output (builds, log dumps) is not included.
- Environment: Apple Silicon, OrbStack, debug build (measurements: release build). PostgreSQL 17 unless stated otherwise.
- The result lines of Steps 1–4 were not kept. The figures of those steps exist only as a summary under "What was verified" in the development log. From Step 5 on the original lines are kept.
- CI results are given as the run number for each commit. The logs of runs that passed disappear when GitHub's retention period ends.

## CI (GitHub Actions, jobs: `check`, `sim`, `verify`, `faults`)

| Commit | Content | Run number | Result |
|---|---|---|---|
| `372c49b` | Step 2 | 50456845469 | passed |
| `64d0f06` | Step 3 | 50466514123 | passed |
| `fc692e9` | Record of the manual test of Step 3 | 50468753246 | passed |
| `1c69c46` | Step 4 | 50475082675 | four jobs passed |
| `a829200` | Step 5 | 50499862879 | `faults` failed ("walsender: its end was not noticed"), the others passed |
| `db8a9b2` | Diagnostics added to Step 5 | 50501819735 | four jobs passed |
| `a5b256d` | Change of terms (documents) | 50506596562 | passed |
| `eb4cc32` | Step 6 | 50512755313 | four jobs passed |
| `b5a3258` | Step 7 | 50522057359 | four jobs passed |
| `c21d09b` | The document of results | 50576118776 | four jobs passed |
| `49d46aa` | Step 8 | 50578274964 (push), 50578307795 (PR #7) | four jobs passed |
| `72be91a` | Check of the lab, `.vscode` | 50584806466 (push), 50584810073 (PR #7) | In the push run four jobs passed. In the PR run `faults` failed ("walsender: its end was not noticed") |
| `2340a9d` | The wait for the walsender in `faults.sh` | 50586173585 (push), 50586177074 (PR #7) | four jobs passed |

## Step 5: schema changes (2026-12-19)

**`make verify` (full settings, in one go)**

```text
PASS  4 idle advance: slot moved from 0/199BE38 to 0/19EA460 with no row events
PASS  msg: four logical messages, in and outside transactions, were dropped; the row beside them was stored
PASS  6 reconnect: recovered from walsender, sink connection, source restart and sink restart (4 restarts)
PASS  5 backpressure: sink blocked 15 s, same connection, 30000 rows stored afterwards
PASS  graceful stop: exit 0, slot position equals checkpoint
PASS  3 crash safety: 12 crashes under load, 32776 events, state identical
PASS  9 large transaction: 1000000 rows in 34 s, peak RSS 12 MB
PASS  separation: no row_events or row_checkpoint in the source
PASS  schema: 1032776 events of format 2, numbers as numbers, all pointing to one version that equals the catalog
PASS  role: the pipeline ran as cdc_replicator; the server refuses it reading and writing the table and creating objects; the roles own nothing
PASS  match: refused an empty sink, a sink of another source, another timeline, a source taken back, and the source as its own sink
PASS  one: second pipeline ended after 31 s, start right after kill -9, superseded pipeline ended at its commit, and while idle at its restart
PASS  8 start check: refused, slot ahead of checkpoint
PASS  7 slot invalidation: running consumer exited with 1, restart refused
PASS  hang: source frozen, then sink frozen, each until 15 s after the pipeline noticed (limits: 10 s of silence, 30 s for a call); restarted 2 and 2 times, caught up, state identical
PASS  quiet: 600 s on an idle source with wal_sender_timeout=10s: no restart, same connection
PASS  multi: 4 rows of 26 typed columns; a transaction over three kinds of identity in order (orders UPDATE, order_items UPDATE, order_items UPDATE, accounts UPDATE, accounts UPDATE, order_items DELETE, accounts DELETE); TRUNCATE of two published tables as two events
PASS  multi: events from=0/199BE70 upto=0/19A1360 reference_transactions=5 reference_events=21 sink_transactions=5 sink_events=21 missing=0 extra=0 different=0 misordered=0
PASS  multi: state tables=4 source_rows=2 events=21 rebuilt_rows=2 missing=0 extra=0 different=0; schemas tables=4 versions=4 events=21 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  ddl: a crash at each of four points of the transaction that uses a schema first left one version each; 13 versions of one table through added, dropped and re-added columns, a wider type, two identities and a new name; events from=0/19A2890 upto=0/19B12A0 reference_transactions=13 reference_events=17 sink_transactions=13 sink_events=17 missing=0 extra=0 different=0 misordered=0; state tables=5 source_rows=8 events=17 rebuilt_rows=8 missing=0 extra=0 different=0
PASS  ddl: after ADD COLUMN DEFAULT and RENAME COLUMN the events are still the server's (reference_events=19 sink_transactions=15 sink_events=19 missing=0 extra=0 different=0 misordered=0); the rebuilt state differs, as the spec says
PASS  load: two runs of seed 1 sent the same SQL; load seed=1 run=1 sessions=6 transactions=1800 committed=1558 rolled_back=242 failed=15 unknown=0 reconnects=0 ddl=55 seconds=8.3; 186863 events, state identical; 474 transactions spilled to disk, 343 long values
PASS  load: events from=0/199BE70 upto=0/4547480 reference_transactions=1432 reference_events=186863 sink_transactions=1432 sink_events=186863 missing=0 extra=0 different=0 misordered=0
PASS  load: journal transactions=1674 committed=1432 rolled_back=242 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0
PASS  load: 14 not delivered, 69 changed keys, 45 TRUNCATE, 16 tables, 277 transactions of three tables or more; schemas tables=16 versions=71 events=186863 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  i7 idle source: 0 bytes of WAL in 45 s without the pipeline, 0 with it; the slot advanced meanwhile
ALL PASS: 4 msg 6 5 stop 3 9 match one 8 7 hang quiet multi ddl load i7
```

**`make faults`**

```text
PASS  crash: the pipeline died at four points and by a signal, and went on each time
PASS  servers: walsender ended, source restarted with 1 transactions open, sink restarted; 3 restarts so far
PASS  down: sink unreachable for 60 s, the pipeline kept trying; the log reported up to 5588720 bytes of WAL kept
PASS  net source: silent both ways, one way each, 300 ms late, 20 kB/s, reset; 11 restarts so far
PASS  net sink: silent both ways, one way each, 300 ms late, 20 kB/s, reset; 15 restarts so far
PASS  load: 24 runs, 4 reconnects of its sessions, 0 transactions with unknown outcome; the pipeline restarted 15 times
PASS  state tables=196 source_rows=79564 events=98433 rebuilt_rows=79564 missing=0 extra=0 different=0
PASS  events from=0/1999530 upto=0/57698B8 reference_transactions=11351 reference_events=98433 sink_transactions=11351 sink_events=98433 missing=0 extra=0 different=0 misordered=0
PASS  journal transactions=13227 committed=11351 rolled_back=1876 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0
PASS  schemas tables=196 versions=674 events=98433 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
ALL PASS: crash servers down net
```

**Attempt to reproduce after the CI failure: `make faults ONLY="crash servers"`, 8 times**

```text
1: ALL PASS: crash servers
2: ALL PASS: crash servers
3: ALL PASS: crash servers
4: ALL PASS: crash servers
5: ALL PASS: crash servers
6: ALL PASS: crash servers
7: ALL PASS: crash servers
8: ALL PASS: crash servers
```

## Step 6: round trips of a sink transaction (2026-12-20)

**Latency, before the change (`bench.sh`, `LAT_N=100 ONLY_LATENCY=1`; in the order round trip time in ms, pause between writes in ms)**

```text
RESULT  added round trip ms  0 RESULT  pause between transactions ms  50 RESULT  latency ms p50 / p95 / max  5.8 / 8.1 / 34.0
RESULT  added round trip ms  20 RESULT  pause between transactions ms  50 RESULT  latency ms p50 / p95 / max  148.7 / 191.5 / 199.5
RESULT  added round trip ms  20 RESULT  pause between transactions ms  150 RESULT  latency ms p50 / p95 / max  97.9 / 104.8 / 122.1
RESULT  added round trip ms  20 RESULT  pause between transactions ms  400 RESULT  latency ms p50 / p95 / max  98.7 / 106.5 / 123.5
```

**Latency, after the change**

```text
RESULT  added round trip ms  0 RESULT  pause between transactions ms  50 RESULT  latency ms p50 / p95 / max  4.2 / 6.3 / 10.2
RESULT  added round trip ms  20 RESULT  pause between transactions ms  50 RESULT  latency ms p50 / p95 / max  49.6 / 53.4 / 55.1
RESULT  added round trip ms  20 RESULT  pause between transactions ms  150 RESULT  latency ms p50 / p95 / max  50.8 / 55.6 / 62.0
```

**`make round-trips` (after the pattern that reads the values was fixed)**

```text
PASS  round trips: median latency 6.2 ms, with 20 ms added 51.6 ms: 45.4 ms more, 2.3 round trips (allowed: 3)
```

**`make verifier-check`**

```text
PASS  undamaged events: state tables=4 source_rows=41 events=79 rebuilt_rows=41 missing=0 extra=0 different=0
PASS  a changed value in the last event of a row is reported as different
PASS  a removed DELETE is reported as an extra row
PASS  a removed INSERT is reported as a missing row
PASS  a removed UPDATE is reported as different
PASS  a comparison that cannot be made ends with code 2, not with a verdict
PASS  undamaged events: events from=0/19AB370 upto=0/1AC7628 reference_transactions=201 reference_events=2378 sink_transactions=201 sink_events=2378 missing=0 extra=0 different=0 misordered=0
PASS  a removed event is reported as missing
PASS  a changed value is reported as different
PASS  a number stored as a text of the same digits is reported as different
PASS  an event that points to a schema version that is not recorded is reported
PASS  an event without the key of its row is reported as different
PASS  a value in the place of one that was not delivered is reported as different
PASS  a removed TRUNCATE is reported as missing
PASS  a TRUNCATE with another option is reported as different
PASS  a changed value in the old row is reported as different
PASS  two events that exchanged places are reported as different
PASS  an event the server did not decode is reported as extra
PASS  a transaction the server did not decode is reported as extra
PASS  a transaction at another place in the order of commits is reported as misordered
PASS  the reference slot is dropped after the comparison; without it there is no verdict
PASS  undamaged state of the load: state tables=10 source_rows=2077 events=2457 rebuilt_rows=2077 missing=0 extra=0 different=0
PASS  a removed TRUNCATE is reported as the rows that are still there
PASS  a row whose value was not delivered and is in no earlier event is reported as different
PASS  a made-up value in the last event of a row is reported as different
PASS  undamaged schemas: schemas tables=10 versions=20 events=2457 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  events whose schema version is not recorded are reported
PASS  a schema version equal to the one before it is reported as repeated
PASS  version numbers with a gap are reported
PASS  an event with a column its schema version does not have is reported as stray
PASS  an event without a column of its schema version is reported as stray
PASS  a newest schema version that is not what the catalog says is reported as stale
PASS  a schema version that is not what the DDL of the journal made is reported
PASS  without the journal that damage is not seen: the journal is what the check adds
PASS  undamaged journal: journal transactions=224 committed=200 rolled_back=24 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0
PASS  a committed transaction that is not in the sink is reported as missing
PASS  a committed transaction that is in the sink twice is reported as duplicated
PASS  an event of a transaction that was rolled back is reported
PASS  an event of a statement whose savepoint was rolled back is reported
PASS  a statement with fewer rows in the sink than it wrote is reported
PASS  a transaction of the load that the journal does not know is reported as unrecorded
PASS  cdc setup names a reference slot that was left; verifier reference stop drops it
ALL PASS
```

**First run of `make verify`: failed in `quiet` (the container runtime was restarted during the run)**

```text
PASS  4 idle advance: slot moved from 0/199BE38 to 0/19EA460 with no row events
PASS  msg: four logical messages, in and outside transactions, were dropped; the row beside them was stored
PASS  6 reconnect: recovered from walsender, sink connection, source restart and sink restart (4 restarts)
PASS  5 backpressure: sink blocked 15 s, same connection, 30000 rows stored afterwards
PASS  graceful stop: exit 0, slot position equals checkpoint
PASS  3 crash safety: 12 crashes under load, 32787 events, state identical
PASS  9 large transaction: 1000000 rows in 32 s, peak RSS 12 MB
PASS  separation: no row_events or row_checkpoint in the source
PASS  schema: 1032787 events of format 2, numbers as numbers, all pointing to one version that equals the catalog
PASS  role: the pipeline ran as cdc_replicator; the server refuses it reading and writing the table and creating objects; the roles own nothing
PASS  match: refused an empty sink, a sink of another source, another timeline, a source taken back, and the source as its own sink
PASS  one: second pipeline ended after 31 s, start right after kill -9, superseded pipeline ended at its commit, and while idle at its restart
PASS  8 start check: refused, slot ahead of checkpoint
PASS  7 slot invalidation: running consumer exited with 1, restart refused
PASS  hang: source frozen, then sink frozen, each until 15 s after the pipeline noticed (limits: 10 s of silence, 30 s for a call); restarted 2 and 2 times, caught up, state identical
FAIL  quiet consumer exited
```

**`make verify` again (full settings, code with the review findings fixed)**

```text
PASS  4 idle advance: slot moved from 0/199BE38 to 0/19EA460 with no row events
PASS  msg: four logical messages, in and outside transactions, were dropped; the row beside them was stored
PASS  6 reconnect: recovered from walsender, sink connection, source restart and sink restart (4 restarts)
PASS  5 backpressure: sink blocked 15 s, same connection, 30000 rows stored afterwards
PASS  graceful stop: exit 0, slot position equals checkpoint
PASS  3 crash safety: 12 crashes under load, 32775 events, state identical
PASS  9 large transaction: 1000000 rows in 36 s, peak RSS 12 MB
PASS  separation: no row_events or row_checkpoint in the source
PASS  schema: 1032775 events of format 2, numbers as numbers, all pointing to one version that equals the catalog
PASS  role: the pipeline ran as cdc_replicator; the server refuses it reading and writing the table and creating objects; the roles own nothing
PASS  match: refused an empty sink, a sink of another source, another timeline, a source taken back, and the source as its own sink
PASS  one: second pipeline ended after 30 s, start right after kill -9, superseded pipeline ended at its commit, and while idle at its restart
PASS  8 start check: refused, slot ahead of checkpoint
PASS  7 slot invalidation: running consumer exited with 1, restart refused
PASS  hang: source frozen, then sink frozen, each until 15 s after the pipeline noticed (limits: 10 s of silence, 30 s for a call); restarted 2 and 2 times, caught up, state identical
PASS  quiet: 600 s on an idle source with wal_sender_timeout=10s: no restart, same connection
PASS  multi: 4 rows of 26 typed columns; a transaction over three kinds of identity in order (orders UPDATE, order_items UPDATE, order_items UPDATE, accounts UPDATE, accounts UPDATE, order_items DELETE, accounts DELETE); TRUNCATE of two published tables as two events
PASS  multi: events from=0/199BE70 upto=0/19A1360 reference_transactions=5 reference_events=21 sink_transactions=5 sink_events=21 missing=0 extra=0 different=0 misordered=0
PASS  multi: state tables=4 source_rows=2 events=21 rebuilt_rows=2 missing=0 extra=0 different=0; schemas tables=4 versions=4 events=21 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  ddl: a crash at each of four points of the transaction that uses a schema first left one version each; 13 versions of one table through added, dropped and re-added columns, a wider type, two identities and a new name; events from=0/19A2890 upto=0/19B12A0 reference_transactions=13 reference_events=17 sink_transactions=13 sink_events=17 missing=0 extra=0 different=0 misordered=0; state tables=5 source_rows=8 events=17 rebuilt_rows=8 missing=0 extra=0 different=0
PASS  ddl: after ADD COLUMN DEFAULT and RENAME COLUMN the events are still the server's (reference_events=19 sink_transactions=15 sink_events=19 missing=0 extra=0 different=0 misordered=0); the rebuilt state differs, as the spec says
PASS  load: two runs of seed 1 sent the same SQL; load seed=1 run=1 sessions=6 transactions=1800 committed=1560 rolled_back=240 failed=13 unknown=0 reconnects=0 ddl=55 seconds=8.8; 186870 events, state identical; 357 transactions spilled to disk, 341 long values
PASS  load: events from=0/199BE70 upto=0/4516EC8 reference_transactions=1434 reference_events=186870 sink_transactions=1434 sink_events=186870 missing=0 extra=0 different=0 misordered=0
PASS  load: journal transactions=1674 committed=1434 rolled_back=240 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0
PASS  load: 14 not delivered, 69 changed keys, 47 TRUNCATE, 16 tables, 277 transactions of three tables or more; schemas tables=16 versions=71 events=186870 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  i7 idle source: 0 bytes of WAL in 45 s without the pipeline, 0 with it; the slot advanced meanwhile
ALL PASS: 4 msg 6 5 stop 3 9 match one 8 7 hang quiet multi ddl load i7
```

**`make faults` (code before the review findings were fixed)**

```text
PASS  crash: the pipeline died at four points and by a signal, and went on each time
PASS  servers: walsender ended, source restarted with 1 transactions open, sink restarted; 3 restarts so far
PASS  down: sink unreachable for 60 s, the pipeline kept trying; the log reported up to 9066192 bytes of WAL kept
PASS  net source: silent both ways, one way each, 300 ms late, 20 kB/s, reset; 12 restarts so far
PASS  net sink: silent both ways, one way each, 300 ms late, 20 kB/s, reset; 16 restarts so far
PASS  load: 26 runs, 4 reconnects of its sessions, 0 transactions with unknown outcome; the pipeline restarted 16 times
PASS  state tables=212 source_rows=88367 events=108727 rebuilt_rows=88367 missing=0 extra=0 different=0
PASS  events from=0/1999530 upto=0/5D4A720 reference_transactions=12299 reference_events=108727 sink_transactions=12299 sink_events=108727 missing=0 extra=0 different=0 misordered=0
PASS  journal transactions=14340 committed=12299 rolled_back=2041 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0
PASS  schemas tables=212 versions=723 events=108727 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
ALL PASS: crash servers down net
```

## Step 7: runs for each PostgreSQL version (2026-12-20)

**`make versions` (`VERSIONS="15 16 18 19"`; `verify` with the shortened settings)**

```text
PASS  PostgreSQL 15 verifier-check (24 s): ALL PASS
PASS  PostgreSQL 15 verify (618 s): ALL PASS: 4 msg 6 5 stop 3 9 match one 8 7 hang quiet multi ddl load i7
PASS  PostgreSQL 15 faults (516 s): ALL PASS: crash servers down net
PASS  PostgreSQL 16 verifier-check (23 s): ALL PASS
PASS  PostgreSQL 16 verify (626 s): ALL PASS: 4 msg 6 5 stop 3 9 match one 8 7 hang quiet multi ddl load i7
PASS  PostgreSQL 16 faults (518 s): ALL PASS: crash servers down net
PASS  PostgreSQL 18 verifier-check (21 s): ALL PASS
PASS  PostgreSQL 18 verify (625 s): ALL PASS: 4 msg 6 5 stop 3 9 match one 8 7 hang quiet multi ddl load i7
PASS  PostgreSQL 18 faults (547 s): ALL PASS: crash servers down net
PASS  PostgreSQL 19 verifier-check (21 s): ALL PASS
PASS  PostgreSQL 19 verify (622 s): ALL PASS: 4 msg 6 5 stop 3 9 match one 8 7 hang quiet multi ddl load i7
PASS  PostgreSQL 19 faults (544 s): ALL PASS: crash servers down net
```

**PostgreSQL 15: `make verify`**

```text
PASS  4 idle advance: slot moved from 0/19A5310 to 0/19F38E8 with no row events
PASS  msg: four logical messages, in and outside transactions, were dropped; the row beside them was stored
PASS  6 reconnect: recovered from walsender, sink connection, source restart and sink restart (4 restarts)
PASS  5 backpressure: sink blocked 15 s, same connection, 30000 rows stored afterwards
PASS  graceful stop: exit 0, slot position equals checkpoint
PASS  3 crash safety: 6 crashes under load, 31404 events, state identical
PASS  9 large transaction: 100000 rows in 5 s, peak RSS 12 MB
PASS  separation: no row_events or row_checkpoint in the source
PASS  schema: 131404 events of format 2, numbers as numbers, all pointing to one version that equals the catalog
PASS  role: the pipeline ran as cdc_replicator; the server refuses it reading and writing the table and creating objects; the roles own nothing
PASS  match: refused an empty sink, a sink of another source, another timeline, a source taken back, and the source as its own sink
PASS  one: second pipeline ended after 31 s, start right after kill -9, superseded pipeline ended at its commit, and while idle at its restart
PASS  8 start check: refused, slot ahead of checkpoint
PASS  7 slot invalidation: running consumer exited with 1, restart refused
PASS  hang: source frozen, then sink frozen, each until 15 s after the pipeline noticed (limits: 10 s of silence, 30 s for a call); restarted 2 and 2 times, caught up, state identical
PASS  quiet: 120 s on an idle source with wal_sender_timeout=10s: no restart, same connection
PASS  multi: 4 rows of 26 typed columns; a transaction over three kinds of identity in order (orders UPDATE, order_items UPDATE, order_items UPDATE, accounts UPDATE, accounts UPDATE, order_items DELETE, accounts DELETE); TRUNCATE of two published tables as two events
PASS  multi: events from=0/19A5348 upto=0/19AA878 reference_transactions=5 reference_events=21 sink_transactions=5 sink_events=21 missing=0 extra=0 different=0 misordered=0
PASS  multi: state tables=4 source_rows=2 events=21 rebuilt_rows=2 missing=0 extra=0 different=0; schemas tables=4 versions=4 events=21 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  ddl: a crash at each of four points of the transaction that uses a schema first left one version each; 13 versions of one table through added, dropped and re-added columns, a wider type, two identities and a new name; events from=0/19ABC80 upto=0/19B8738 reference_transactions=13 reference_events=17 sink_transactions=13 sink_events=17 missing=0 extra=0 different=0 misordered=0; state tables=5 source_rows=8 events=17 rebuilt_rows=8 missing=0 extra=0 different=0
PASS  ddl: after ADD COLUMN DEFAULT and RENAME COLUMN the events are still the server's (reference_events=19 sink_transactions=15 sink_events=19 missing=0 extra=0 different=0 misordered=0); the rebuilt state differs, as the spec says
PASS  load: two runs of seed 1 sent the same SQL; load seed=1 run=1 sessions=6 transactions=1800 committed=1560 rolled_back=240 failed=13 unknown=0 reconnects=0 ddl=55 seconds=8.6; 186865 events, state identical; 400 transactions spilled to disk, 342 long values
PASS  load: events from=0/19A5348 upto=0/45275B0 reference_transactions=1434 reference_events=186865 sink_transactions=1434 sink_events=186865 missing=0 extra=0 different=0 misordered=0
PASS  load: journal transactions=1674 committed=1434 rolled_back=240 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0
PASS  load: 13 not delivered, 71 changed keys, 47 TRUNCATE, 16 tables, 272 transactions of three tables or more; schemas tables=16 versions=71 events=186865 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  i7 idle source: 0 bytes of WAL in 45 s without the pipeline, 0 with it; the slot advanced meanwhile
ALL PASS: 4 msg 6 5 stop 3 9 match one 8 7 hang quiet multi ddl load i7
```

**PostgreSQL 15: `make faults`**

```text
PASS  crash: the pipeline died at four points and by a signal, and went on each time
PASS  servers: walsender ended, source restarted with 1 transactions open, sink restarted; 3 restarts so far
PASS  down: sink unreachable for 60 s, the pipeline kept trying; the log reported up to 5900528 bytes of WAL kept
PASS  net source: silent both ways, one way each, 300 ms late, 20 kB/s, reset; 11 restarts so far
PASS  net sink: silent both ways, one way each, 300 ms late, 20 kB/s, reset; 15 restarts so far
PASS  load: 24 runs, 4 reconnects of its sessions, 0 transactions with unknown outcome; the pipeline restarted 15 times
PASS  state tables=196 source_rows=79561 events=98438 rebuilt_rows=79561 missing=0 extra=0 different=0
PASS  events from=0/19A29A8 upto=0/5706778 reference_transactions=11356 reference_events=98438 sink_transactions=11356 sink_events=98438 missing=0 extra=0 different=0 misordered=0
PASS  journal transactions=13227 committed=11356 rolled_back=1871 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0
PASS  schemas tables=196 versions=674 events=98438 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
ALL PASS: crash servers down net
```

**PostgreSQL 16: `make verify`**

```text
PASS  4 idle advance: slot moved from 0/199A8E0 to 0/19E8EF8 with no row events
PASS  msg: four logical messages, in and outside transactions, were dropped; the row beside them was stored
PASS  6 reconnect: recovered from walsender, sink connection, source restart and sink restart (4 restarts)
PASS  5 backpressure: sink blocked 15 s, same connection, 30000 rows stored afterwards
PASS  graceful stop: exit 0, slot position equals checkpoint
PASS  3 crash safety: 6 crashes under load, 31407 events, state identical
PASS  9 large transaction: 100000 rows in 5 s, peak RSS 12 MB
PASS  separation: no row_events or row_checkpoint in the source
PASS  schema: 131407 events of format 2, numbers as numbers, all pointing to one version that equals the catalog
PASS  role: the pipeline ran as cdc_replicator; the server refuses it reading and writing the table and creating objects; the roles own nothing
PASS  match: refused an empty sink, a sink of another source, another timeline, a source taken back, and the source as its own sink
PASS  one: second pipeline ended after 30 s, start right after kill -9, superseded pipeline ended at its commit, and while idle at its restart
PASS  8 start check: refused, slot ahead of checkpoint
PASS  7 slot invalidation: running consumer exited with 1, restart refused
PASS  hang: source frozen, then sink frozen, each until 15 s after the pipeline noticed (limits: 10 s of silence, 30 s for a call); restarted 2 and 2 times, caught up, state identical
PASS  quiet: 120 s on an idle source with wal_sender_timeout=10s: no restart, same connection
PASS  multi: 4 rows of 26 typed columns; a transaction over three kinds of identity in order (orders UPDATE, order_items UPDATE, order_items UPDATE, accounts UPDATE, accounts UPDATE, order_items DELETE, accounts DELETE); TRUNCATE of two published tables as two events
PASS  multi: events from=0/199A918 upto=0/199FDF8 reference_transactions=5 reference_events=21 sink_transactions=5 sink_events=21 missing=0 extra=0 different=0 misordered=0
PASS  multi: state tables=4 source_rows=2 events=21 rebuilt_rows=2 missing=0 extra=0 different=0; schemas tables=4 versions=4 events=21 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  ddl: a crash at each of four points of the transaction that uses a schema first left one version each; 13 versions of one table through added, dropped and re-added columns, a wider type, two identities and a new name; events from=0/19A1370 upto=0/19AFD68 reference_transactions=13 reference_events=17 sink_transactions=13 sink_events=17 missing=0 extra=0 different=0 misordered=0; state tables=5 source_rows=8 events=17 rebuilt_rows=8 missing=0 extra=0 different=0
PASS  ddl: after ADD COLUMN DEFAULT and RENAME COLUMN the events are still the server's (reference_events=19 sink_transactions=15 sink_events=19 missing=0 extra=0 different=0 misordered=0); the rebuilt state differs, as the spec says
PASS  load: two runs of seed 1 sent the same SQL; load seed=1 run=1 sessions=6 transactions=1800 committed=1541 rolled_back=259 failed=33 unknown=0 reconnects=0 ddl=55 seconds=9.4; 186592 events, state identical; 400 transactions spilled to disk, 326 long values
PASS  load: events from=0/199A918 upto=0/44EAAB0 reference_transactions=1415 reference_events=186592 sink_transactions=1415 sink_events=186592 missing=0 extra=0 different=0 misordered=0
PASS  load: journal transactions=1674 committed=1415 rolled_back=259 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0
PASS  load: 14 not delivered, 69 changed keys, 45 TRUNCATE, 16 tables, 273 transactions of three tables or more; schemas tables=16 versions=71 events=186592 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  i7 idle source: 0 bytes of WAL in 45 s without the pipeline, 0 with it; the slot advanced meanwhile
ALL PASS: 4 msg 6 5 stop 3 9 match one 8 7 hang quiet multi ddl load i7
```

**PostgreSQL 16: `make faults`**

```text
PASS  crash: the pipeline died at four points and by a signal, and went on each time
PASS  servers: walsender ended, source restarted with 2 transactions open, sink restarted; 3 restarts so far
PASS  down: sink unreachable for 60 s, the pipeline kept trying; the log reported up to 5261728 bytes of WAL kept
PASS  net source: silent both ways, one way each, 300 ms late, 20 kB/s, reset; 11 restarts so far
PASS  net sink: silent both ways, one way each, 300 ms late, 20 kB/s, reset; 15 restarts so far
PASS  load: 24 runs, 4 reconnects of its sessions, 0 transactions with unknown outcome; the pipeline restarted 15 times
PASS  state tables=196 source_rows=79613 events=98466 rebuilt_rows=79613 missing=0 extra=0 different=0
PASS  events from=0/1997FB0 upto=0/573B470 reference_transactions=11355 reference_events=98466 sink_transactions=11355 sink_events=98466 missing=0 extra=0 different=0 misordered=0
PASS  journal transactions=13227 committed=11355 rolled_back=1872 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0
PASS  schemas tables=196 versions=674 events=98466 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
ALL PASS: crash servers down net
```

**PostgreSQL 18: `make verify`**

```text
PASS  4 idle advance: slot moved from 0/1C37638 to 0/1C85C48 with no row events
PASS  msg: four logical messages, in and outside transactions, were dropped; the row beside them was stored
PASS  6 reconnect: recovered from walsender, sink connection, source restart and sink restart (4 restarts)
PASS  5 backpressure: sink blocked 15 s, same connection, 30000 rows stored afterwards
PASS  graceful stop: exit 0, slot position equals checkpoint
PASS  3 crash safety: 6 crashes under load, 31406 events, state identical
PASS  9 large transaction: 100000 rows in 5 s, peak RSS 12 MB
PASS  separation: no row_events or row_checkpoint in the source
PASS  schema: 131406 events of format 2, numbers as numbers, all pointing to one version that equals the catalog
PASS  role: the pipeline ran as cdc_replicator; the server refuses it reading and writing the table and creating objects; the roles own nothing
PASS  match: refused an empty sink, a sink of another source, another timeline, a source taken back, and the source as its own sink
PASS  one: second pipeline ended after 31 s, start right after kill -9, superseded pipeline ended at its commit, and while idle at its restart
PASS  8 start check: refused, slot ahead of checkpoint
PASS  7 slot invalidation: running consumer exited with 1, restart refused
PASS  hang: source frozen, then sink frozen, each until 15 s after the pipeline noticed (limits: 10 s of silence, 30 s for a call); restarted 2 and 2 times, caught up, state identical
PASS  quiet: 120 s on an idle source with wal_sender_timeout=10s: no restart, same connection
PASS  multi: 4 rows of 26 typed columns; a transaction over three kinds of identity in order (orders UPDATE, order_items UPDATE, order_items UPDATE, accounts UPDATE, accounts UPDATE, order_items DELETE, accounts DELETE); TRUNCATE of two published tables as two events
PASS  multi: events from=0/1C37670 upto=0/1C3CB60 reference_transactions=5 reference_events=21 sink_transactions=5 sink_events=21 missing=0 extra=0 different=0 misordered=0
PASS  multi: state tables=4 source_rows=2 events=21 rebuilt_rows=2 missing=0 extra=0 different=0; schemas tables=4 versions=4 events=21 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  ddl: a crash at each of four points of the transaction that uses a schema first left one version each; 13 versions of one table through added, dropped and re-added columns, a wider type, two identities and a new name; events from=0/1C3E428 upto=0/1C55920 reference_transactions=13 reference_events=17 sink_transactions=13 sink_events=17 missing=0 extra=0 different=0 misordered=0; state tables=5 source_rows=8 events=17 rebuilt_rows=8 missing=0 extra=0 different=0
PASS  ddl: after ADD COLUMN DEFAULT and RENAME COLUMN the events are still the server's (reference_events=19 sink_transactions=15 sink_events=19 missing=0 extra=0 different=0 misordered=0); the rebuilt state differs, as the spec says
PASS  load: two runs of seed 1 sent the same SQL; load seed=1 run=1 sessions=6 transactions=1800 committed=1556 rolled_back=244 failed=16 unknown=0 reconnects=0 ddl=55 seconds=8.6; 186827 events, state identical; 319 transactions spilled to disk, 343 long values
PASS  load: events from=0/1C37670 upto=0/47C7068 reference_transactions=1430 reference_events=186827 sink_transactions=1430 sink_events=186827 missing=0 extra=0 different=0 misordered=0
PASS  load: journal transactions=1674 committed=1430 rolled_back=244 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0
PASS  load: 14 not delivered, 69 changed keys, 47 TRUNCATE, 16 tables, 271 transactions of three tables or more; schemas tables=16 versions=71 events=186827 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  i7 idle source: 0 bytes of WAL in 45 s without the pipeline, 0 with it; the slot advanced meanwhile
ALL PASS: 4 msg 6 5 stop 3 9 match one 8 7 hang quiet multi ddl load i7
```

**PostgreSQL 18: `make faults`**

```text
PASS  crash: the pipeline died at four points and by a signal, and went on each time
PASS  servers: walsender ended, source restarted with 1 transactions open, sink restarted; 3 restarts so far
PASS  down: sink unreachable for 60 s, the pipeline kept trying; the log reported up to 5383712 bytes of WAL kept
PASS  net source: silent both ways, one way each, 300 ms late, 20 kB/s, reset; 11 restarts so far
PASS  net sink: silent both ways, one way each, 300 ms late, 20 kB/s, reset; 15 restarts so far
PASS  load: 25 runs, 4 reconnects of its sessions, 0 transactions with unknown outcome; the pipeline restarted 15 times
PASS  state tables=204 source_rows=84543 events=104206 rebuilt_rows=84543 missing=0 extra=0 different=0
PASS  events from=0/1C34D50 upto=0/6102DB8 reference_transactions=11824 reference_events=104206 sink_transactions=11824 sink_events=104206 missing=0 extra=0 different=0 misordered=0
PASS  journal transactions=13778 committed=11824 rolled_back=1954 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0
PASS  schemas tables=204 versions=698 events=104206 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
ALL PASS: crash servers down net
```

**PostgreSQL 19: `make verify`**

```text
PASS  4 idle advance: slot moved from 0/01C21428 to 0/01C6FA00 with no row events
PASS  msg: four logical messages, in and outside transactions, were dropped; the row beside them was stored
PASS  6 reconnect: recovered from walsender, sink connection, source restart and sink restart (4 restarts)
PASS  5 backpressure: sink blocked 15 s, same connection, 30000 rows stored afterwards
PASS  graceful stop: exit 0, slot position equals checkpoint
PASS  3 crash safety: 6 crashes under load, 31386 events, state identical
PASS  9 large transaction: 100000 rows in 5 s, peak RSS 12 MB
PASS  separation: no row_events or row_checkpoint in the source
PASS  schema: 131386 events of format 2, numbers as numbers, all pointing to one version that equals the catalog
PASS  role: the pipeline ran as cdc_replicator; the server refuses it reading and writing the table and creating objects; the roles own nothing
PASS  match: refused an empty sink, a sink of another source, another timeline, a source taken back, and the source as its own sink
PASS  one: second pipeline ended after 30 s, start right after kill -9, superseded pipeline ended at its commit, and while idle at its restart
PASS  8 start check: refused, slot ahead of checkpoint
PASS  7 slot invalidation: running consumer exited with 1, restart refused
PASS  hang: source frozen, then sink frozen, each until 15 s after the pipeline noticed (limits: 10 s of silence, 30 s for a call); restarted 2 and 2 times, caught up, state identical
PASS  quiet: 120 s on an idle source with wal_sender_timeout=10s: no restart, same connection
PASS  multi: 4 rows of 26 typed columns; a transaction over three kinds of identity in order (orders UPDATE, order_items UPDATE, order_items UPDATE, accounts UPDATE, accounts UPDATE, order_items DELETE, accounts DELETE); TRUNCATE of two published tables as two events
PASS  multi: events from=0/01C21428 upto=0/01C26910 reference_transactions=5 reference_events=21 sink_transactions=5 sink_events=21 missing=0 extra=0 different=0 misordered=0
PASS  multi: state tables=4 source_rows=2 events=21 rebuilt_rows=2 missing=0 extra=0 different=0; schemas tables=4 versions=4 events=21 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  ddl: a crash at each of four points of the transaction that uses a schema first left one version each; 13 versions of one table through added, dropped and re-added columns, a wider type, two identities and a new name; events from=0/01C281E0 upto=0/01C35D10 reference_transactions=13 reference_events=17 sink_transactions=13 sink_events=17 missing=0 extra=0 different=0 misordered=0; state tables=5 source_rows=8 events=17 rebuilt_rows=8 missing=0 extra=0 different=0
PASS  ddl: after ADD COLUMN DEFAULT and RENAME COLUMN the events are still the server's (reference_events=19 sink_transactions=15 sink_events=19 missing=0 extra=0 different=0 misordered=0); the rebuilt state differs, as the spec says
PASS  load: two runs of seed 1 sent the same SQL; load seed=1 run=1 sessions=6 transactions=1800 committed=1556 rolled_back=244 failed=17 unknown=0 reconnects=0 ddl=55 seconds=9.2; 186818 events, state identical; 481 transactions spilled to disk, 341 long values
PASS  load: events from=0/01C21428 upto=0/04802000 reference_transactions=1430 reference_events=186818 sink_transactions=1430 sink_events=186818 missing=0 extra=0 different=0 misordered=0
PASS  load: journal transactions=1674 committed=1430 rolled_back=244 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0
PASS  load: 13 not delivered, 69 changed keys, 47 TRUNCATE, 16 tables, 270 transactions of three tables or more; schemas tables=16 versions=71 events=186818 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  i7 idle source: 0 bytes of WAL in 45 s without the pipeline, 0 with it; the slot advanced meanwhile
ALL PASS: 4 msg 6 5 stop 3 9 match one 8 7 hang quiet multi ddl load i7
```

**PostgreSQL 19: `make faults`**

```text
PASS  crash: the pipeline died at four points and by a signal, and went on each time
PASS  servers: walsender ended, source restarted with 1 transactions open, sink restarted; 3 restarts so far
PASS  down: sink unreachable for 60 s, the pipeline kept trying; the log reported up to 9803896 bytes of WAL kept
PASS  net source: silent both ways, one way each, 300 ms late, 20 kB/s, reset; 12 restarts so far
PASS  net sink: silent both ways, one way each, 300 ms late, 20 kB/s, reset; 16 restarts so far
PASS  load: 25 runs, 4 reconnects of its sessions, 0 transactions with unknown outcome; the pipeline restarted 16 times
PASS  state tables=204 source_rows=84552 events=104209 rebuilt_rows=84552 missing=0 extra=0 different=0
PASS  events from=0/01C1EB08 upto=0/061809E8 reference_transactions=11822 reference_events=104209 sink_transactions=11822 sink_events=104209 missing=0 extra=0 different=0 misordered=0
PASS  journal transactions=13778 committed=11822 rolled_back=1956 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0
PASS  schemas tables=204 versions=698 events=104209 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
ALL PASS: crash servers down net
```

**`make verify ONLY=match` (after the refusal of a source without the publication was added), for each version**

```text
15: PASS  match: refused an empty sink, a sink of another source, another timeline, a source taken back, the source as its own sink, and a source without the publication
16: PASS  match: refused an empty sink, a sink of another source, another timeline, a source taken back, the source as its own sink, and a source without the publication
17: PASS  match: refused an empty sink, a sink of another source, another timeline, a source taken back, the source as its own sink, and a source without the publication
18: PASS  match: refused an empty sink, a sink of another source, another timeline, a source taken back, the source as its own sink, and a source without the publication
19: PASS  match: refused an empty sink, a sink of another source, another timeline, a source taken back, the source as its own sink, and a source without the publication
```


## Step 8: measurements (2026-12-20)

Release build, PostgreSQL 17.12.

**`make bench` (direct connection, 1st run)**

```text
RESULT  added round trip ms  0
RESULT  pause between transactions ms  50
RESULT  latency ms p50 / p95 / max  4.9 / 8.6 / 24.2
RESULT  idle 30s server CPU ms (source + sink)  20
RESULT  idle 30s consumer CPU ms  0
RESULT  idle 30s source WAL bytes  19080
RESULT  20000 single-row transactions: seconds  0.35
RESULT  20000 single-row transactions: rows/s  57143
RESULT  20000 single-row transactions: peak RSS MB  10
RESULT  one transaction of 200000 rows: seconds  2.54
RESULT  one transaction of 200000 rows: rows/s  78740
RESULT  one transaction of 200000 rows: peak RSS MB  9
```

**`make bench` (direct connection, 2nd run)**

```text
RESULT  added round trip ms  0
RESULT  pause between transactions ms  50
RESULT  latency ms p50 / p95 / max  5.0 / 9.8 / 31.1
RESULT  idle 30s server CPU ms (source + sink)  10
RESULT  idle 30s consumer CPU ms  0
RESULT  idle 30s source WAL bytes  19080
RESULT  20000 single-row transactions: seconds  0.35
RESULT  20000 single-row transactions: rows/s  57143
RESULT  20000 single-row transactions: peak RSS MB  11
RESULT  one transaction of 200000 rows: seconds  2.68
RESULT  one transaction of 200000 rows: rows/s  74627
RESULT  one transaction of 200000 rows: peak RSS MB  9
```

**`make bench RTT_MS=1` (proxy only, latency 0)**

```text
RESULT  added round trip ms  1
RESULT  pause between transactions ms  50
RESULT  latency ms p50 / p95 / max  5.8 / 7.3 / 31.6
RESULT  idle 30s server CPU ms (source + sink)  0
RESULT  idle 30s consumer CPU ms  0
RESULT  idle 30s source WAL bytes  19080
RESULT  20000 single-row transactions: seconds  0.35
RESULT  20000 single-row transactions: rows/s  57143
RESULT  20000 single-row transactions: peak RSS MB  10
RESULT  one transaction of 200000 rows: seconds  2.85
RESULT  one transaction of 200000 rows: rows/s  70175
RESULT  one transaction of 200000 rows: peak RSS MB  9
```

**`make bench RTT_MS=2`**

```text
RESULT  added round trip ms  2
RESULT  pause between transactions ms  50
RESULT  latency ms p50 / p95 / max  16.2 / 21.1 / 42.2
RESULT  idle 30s server CPU ms (source + sink)  0
RESULT  idle 30s consumer CPU ms  0
RESULT  idle 30s source WAL bytes  19080
RESULT  20000 single-row transactions: seconds  1.16
RESULT  20000 single-row transactions: rows/s  17241
RESULT  20000 single-row transactions: peak RSS MB  10
RESULT  one transaction of 200000 rows: seconds  5.95
RESULT  one transaction of 200000 rows: rows/s  33613
RESULT  one transaction of 200000 rows: peak RSS MB  9
```

**`make bench RTT_MS=20`**

```text
RESULT  added round trip ms  20
RESULT  pause between transactions ms  50
RESULT  latency ms p50 / p95 / max  51.3 / 62.7 / 99.6
RESULT  idle 30s server CPU ms (source + sink)  0
RESULT  idle 30s consumer CPU ms  0
RESULT  idle 30s source WAL bytes  19080
RESULT  20000 single-row transactions: seconds  3.62
RESULT  20000 single-row transactions: rows/s  5525
RESULT  20000 single-row transactions: peak RSS MB  10
RESULT  one transaction of 200000 rows: seconds  14.64
RESULT  one transaction of 200000 rows: rows/s  13661
RESULT  one transaction of 200000 rows: peak RSS MB  9
```

**`make bench LAT_GAP_MS=150 ONLY_LATENCY=1`**

```text
RESULT  added round trip ms  0
RESULT  pause between transactions ms  150
RESULT  latency ms p50 / p95 / max  5.6 / 10.5 / 30.8
```

**`make bench RTT_MS=20 LAT_GAP_MS=150 ONLY_LATENCY=1`**

```text
RESULT  added round trip ms  20
RESULT  pause between transactions ms  150
RESULT  latency ms p50 / p95 / max  52.2 / 57.8 / 73.4
```

**`make smoke`** (the lab; after the sink and the slot were emptied and `cdc setup` was run again)

```text
INSERT,INSERT,UPDATE,DELETE
PASS
```

**`make live`** (the lab)

```text
PASS order=7 INSERT,UPDATE,DELETE
```

**The failure of `faults` in CI (`72be91a`, run 50584810073)**

```text
PASS  crash: the pipeline died at four points and by a signal, and went on each time
FAIL  walsender: its end was not noticed (0 told to end at 05:14:57 minus 20 s; walsenders now: 120 pg-row-cdc active WalSenderWaitForWal started 05:14:38)
```

**After the fix: `make faults ONLY="crash servers"`, 3 times**

```text
1: PASS  crash: the pipeline died at four points and by a signal, and went on each time
1: PASS  servers: walsender ended, source restarted with 1 transactions open, sink restarted; 3 restarts so far
1: PASS  load: 1 runs, 4 reconnects of its sessions, 0 transactions with unknown outcome; the pipeline restarted 3 times
1: PASS  state tables=12 source_rows=2484 events=3303 rebuilt_rows=2484 missing=0 extra=0 different=0
1: PASS  events from=0/1999530 upto=0/1C26AA8 reference_transactions=490 reference_events=3303 sink_transactions=490 sink_events=3303 missing=0 extra=0 different=0 misordered=0
1: PASS  journal transactions=563 committed=490 rolled_back=73 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0
1: PASS  schemas tables=12 versions=28 events=3303 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
1: ALL PASS: crash servers
2: PASS  crash: the pipeline died at four points and by a signal, and went on each time
2: PASS  servers: walsender ended, source restarted with 1 transactions open, sink restarted; 3 restarts so far
2: PASS  load: 1 runs, 4 reconnects of its sessions, 0 transactions with unknown outcome; the pipeline restarted 3 times
2: PASS  state tables=12 source_rows=2630 events=3466 rebuilt_rows=2630 missing=0 extra=0 different=0
2: PASS  events from=0/1999530 upto=0/1C2A348 reference_transactions=491 reference_events=3466 sink_transactions=491 sink_events=3466 missing=0 extra=0 different=0 misordered=0
2: PASS  journal transactions=563 committed=491 rolled_back=72 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0
2: PASS  schemas tables=12 versions=28 events=3466 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
2: ALL PASS: crash servers
3: PASS  crash: the pipeline died at four points and by a signal, and went on each time
3: PASS  servers: walsender ended, source restarted with 1 transactions open, sink restarted; 3 restarts so far
3: PASS  load: 1 runs, 4 reconnects of its sessions, 0 transactions with unknown outcome; the pipeline restarted 3 times
3: PASS  state tables=12 source_rows=2615 events=3445 rebuilt_rows=2615 missing=0 extra=0 different=0
3: PASS  events from=0/1999530 upto=0/1C44770 reference_transactions=488 reference_events=3445 sink_transactions=488 sink_events=3445 missing=0 extra=0 different=0 misordered=0
3: PASS  journal transactions=563 committed=488 rolled_back=75 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0
3: PASS  schemas tables=12 versions=28 events=3445 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
3: ALL PASS: crash servers
```

