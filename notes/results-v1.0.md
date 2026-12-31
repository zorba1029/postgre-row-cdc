# Results of the runs of v1.0 (Phase 10)

English | [한국어](results-v1.0-kr.md)

The result lines (`PASS`, `FAIL`, `ALL PASS`, `RESULT`) of the runs that the development log's entry of each step relies on, verbatim, with the command. Runs that failed are kept too. The CI runs of each commit are at the end. The machine is a Mac mini (Apple M1 with 8 cores, 16 GB, 12 GB for the containers).

## Step 1: check of the machine, and prechecks (2026-12-27)

**`make check`**: passed (`the experiments build`, 3 min 29 s). **`make smoke`**, **`make live`**: passed (`PASS order=3 INSERT,UPDATE,DELETE`). **`make verifier-check`**: 62 lines `PASS`, `ALL PASS`.

**`make kafka-sink ONLY="contract setup events"`**

```text
PASS  contract: 11 scenarios on the broker: commit, what is not committed, a position that moved, one writer, a transaction open for too long, schema versions, partitions and TRUNCATE, a sink that was not set up, a record that is too large, two tables for one topic, the record of snapshots
PASS  setup: two compacted topics and the first position record at the slot's position 0/1999998; a second setup changes nothing; a sink that was not set up, a prefix with a dot and a broker that does not answer (5 s) are refused
PASS  events: 46 events of three tables in topics of 3 partitions; no key and partition 0 for identity FULL; 30 keys in the partitions Kafka's Java client chooses; a changed key is one event under the old key; order within each partition; TRUNCATE once in every partition; a changed schema is version 2, once
ALL PASS: contract setup events
```

**`CYCLES=2 EPOCH=2 HARD=1 GAP=5 LOAD_TX=1200 SOAK_DIR=target/soak-test caffeinate -i make soak`**

```text
2026-12-27 18:58:20 START hours=6 epoch=2 hard=1 gap=5 load_tx=1200 passed=0 seconds=0
2026-12-27 19:04:25 RESOURCE cycle=1 epoch=1 kind=hard a_rss_mb=18 a_fds=17 a_age_s=300 b_rss_mb=18 b_fds=39 b_age_s=295 slot_a_mb=3 slot_b_mb=3 source_mb=120 sink_mb=216 brokers_mb=162 events_a=78289 topics=31 a_restarts=8 b_restarts=5 a_rows=73271 b_rows=72199
2026-12-27 19:06:33 CYCLE cycle=1 epoch=1 kind=hard seconds=493 runs=2 online=4 unmade=0 events=a state_a=64409/78289 state_b=64409/78289 kafka_records=146741 duplicated=0 position_back=0 journal_committed=7575 journal_unknown=0 PASS
2026-12-27 19:14:23 RESOURCE cycle=2 epoch=1 kind=steady a_rss_mb=16 a_fds=17 a_age_s=530 b_rss_mb=18 b_fds=40 b_age_s=530 slot_a_mb=0 slot_b_mb=0 source_mb=186 sink_mb=571 brokers_mb=495 events_a=250952 topics=55 a_restarts=9 b_restarts=5 a_rows=107611 b_rows=106611
2026-12-27 19:16:15 CYCLE cycle=2 epoch=1 kind=steady seconds=582 runs=3 online=4 unmade=0 events=b state_a=155095/250952 state_b=155095/251552 kafka_records=253014 duplicated=0 position_back=0 journal_committed=11345 journal_unknown=0 PASS
2026-12-27 19:16:15 END passed=2 seconds=1075
```

**`sh experiments/v10-precheck/q1-debezium-records/run.sh`**: twice, 47 records each. The original output of the second run is `records.txt`.

**`cargo deny check advisories`** (0.22.3; the workspace, `debezium-compare`, `kafka-contract`, `kafka-precheck`): `advisories ok` four times. **`gitleaks git --redact .`** (8.30.1): `93 commits scanned`, `no leaks found`.

## Step 3: tombstones, chosen keys (2026-12-27)

**`make check`**: passed. **`make sim SEEDS=20000 START=1`**: `simulation: seeds 1..20001 run, 0 failed`.

**`make kafka-sink ONLY="contract tombstones"`**

```text
PASS  contract: 12 scenarios on the broker: commit, what is not committed, a position that moved, one writer, a transaction open for too long, schema versions, partitions and TRUNCATE, tombstones and chosen keys, a sink that was not set up, a record that is too large, two tables for one topic, the record of snapshots
PASS  tombstones: kafka topics=5 partitions=9 records=45 events=45 tombstones=4 schemas=2 position=0/199B4C0 uncommitted=5 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 tombstone_missing=0 tombstone_stray=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  tombstones: another key for a table the sink has events of, and none, are refused; the position record is unchanged
PASS  tombstones: a DELETE without a tombstone and a tombstone without its DELETE are reported
PASS  tombstones: a chosen column the table does not have ends the pipeline at the table's first change, and nothing is stored
PASS  load (3 partition(s)): load seed=1 run=1 sessions=6 transactions=1800 committed=1555 rolled_back=245 failed=19 unknown=0 reconnects=0 ddl=55 seconds=10.5
PASS  load (3 partition(s)): kafka topics=19 partitions=51 records=186778 events=186684 tombstones=360 schemas=71 position=0/4511F70 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 tombstone_missing=0 tombstone_stray=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  load (3 partition(s)): state tables=16 source_rows=184167 events=186684 rebuilt_rows=184167 missing=0 extra=0 different=0
PASS  load (3 partition(s)): events from=0/19999D0 upto=0/4511F70 reference_transactions=1429 reference_events=186684 sink_transactions=1429 sink_events=186684 missing=0 extra=0 different=0 misordered=0 before_snapshot=0
PASS  load (3 partition(s)): journal transactions=1674 committed=1429 rolled_back=245 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0
PASS  load (3 partition(s)): 14 not delivered, 68 changed keys, 47 TRUNCATE, 16 tables; schemas tables=16 versions=71 events=186684 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
ALL PASS: contract tombstones
```

**`make kafka-sink ONLY="new setup events crash batch one multi load damage snapshot"`**

```text
PASS  new: rounds=20 refused=0 written=5220 read=5220 missing=0 missing_first_of_topic=0; topics of 64 partitions created inside the transaction that wrote to them, the broker on 0.25 CPU; it turned down 7026 requests for a partition it had not opened yet, and the client assumed nothing
PASS  setup: two compacted topics and the first position record at the slot's position 0/1999998; a second setup changes nothing; a sink that was not set up, a prefix with a dot and a broker that does not answer (5 s) are refused
PASS  events: 46 events of three tables in topics of 3 partitions; no key and partition 0 for identity FULL; 30 keys in the partitions Kafka's Java client chooses; a changed key is one event under the old key; order within each partition; TRUNCATE once in every partition; a changed schema is version 2, once
PASS  crash: the pipeline ended at each of the four points and the next run went on: 28 events are read, none twice; before the commit none of them was read, after it all; the 6 events of the commit that was interrupted are in the log twice for a consumer that does not ask for committed records; the verifier refuses to read while that transaction is open
PASS  crash: kafka topics=5 partitions=9 records=28 events=28 tombstones=0 schemas=2 position=0/19E9980 uncommitted=7 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 tombstone_missing=0 tombstone_stray=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  batch: 40 waiting source transactions of 25 rows were 40 Kafka transactions with CDC_BATCH_ROWS=1 and 1 with the default of 1000; 4000 events are read, none twice; a limit of 0 is refused
PASS  one: a pipeline whose sink another pipeline opened ended as superseded at its next commit, at its next idle advance, and at its restart before opening the sink; it did not start again and did not write the position record; the next pipeline went on and no event is read twice
PASS  multi: 4 rows of 26 typed columns; a transaction over three kinds of identity in order (orders UPDATE, order_items UPDATE, order_items UPDATE, accounts UPDATE, accounts UPDATE, order_items DELETE, accounts DELETE); TRUNCATE of two published tables as two events, each in every partition
PASS  multi: kafka topics=7 partitions=15 records=27 events=21 tombstones=0 schemas=4 position=0/19A1838 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 tombstone_missing=0 tombstone_stray=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  multi: events from=0/199C328 upto=0/19A1838 reference_transactions=5 reference_events=21 sink_transactions=5 sink_events=21 missing=0 extra=0 different=0 misordered=0 before_snapshot=0
PASS  multi: state tables=4 source_rows=2 events=21 rebuilt_rows=2 missing=0 extra=0 different=0; schemas tables=4 versions=4 events=21 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  load (1 partition(s)): load seed=1 run=1 sessions=6 transactions=1800 committed=1555 rolled_back=245 failed=18 unknown=0 reconnects=0 ddl=55 seconds=10.9
PASS  load (1 partition(s)): kafka topics=19 partitions=19 records=186817 events=186817 tombstones=0 schemas=71 position=0/4507FE0 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 tombstone_missing=0 tombstone_stray=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  load (1 partition(s)): state tables=16 source_rows=184285 events=186817 rebuilt_rows=184285 missing=0 extra=0 different=0
PASS  load (1 partition(s)): events from=0/19999D0 upto=0/4507FE0 reference_transactions=1429 reference_events=186817 sink_transactions=1429 sink_events=186817 missing=0 extra=0 different=0 misordered=0 before_snapshot=0
PASS  load (1 partition(s)): journal transactions=1674 committed=1429 rolled_back=245 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0
PASS  load (1 partition(s)): 14 not delivered, 71 changed keys, 45 TRUNCATE, 16 tables; schemas tables=16 versions=71 events=186817 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  load (3 partition(s)): load seed=1 run=1 sessions=6 transactions=1800 committed=1557 rolled_back=243 failed=17 unknown=0 reconnects=0 ddl=55 seconds=9.0
PASS  load (3 partition(s)): kafka topics=19 partitions=51 records=186781 events=186691 tombstones=0 schemas=71 position=0/44ECE88 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 tombstone_missing=0 tombstone_stray=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  load (3 partition(s)): state tables=16 source_rows=184200 events=186691 rebuilt_rows=184200 missing=0 extra=0 different=0
PASS  load (3 partition(s)): events from=0/19999D0 upto=0/44ECE88 reference_transactions=1431 reference_events=186691 sink_transactions=1431 sink_events=186691 missing=0 extra=0 different=0 misordered=0 before_snapshot=0
PASS  load (3 partition(s)): journal transactions=1674 committed=1431 rolled_back=243 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0
PASS  load (3 partition(s)): 14 not delivered, 71 changed keys, 45 TRUNCATE, 16 tables; schemas tables=16 versions=71 events=186691 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  undamaged: kafka topics=6 partitions=12 records=94 events=92 tombstones=0 schemas=3 position=0/199D470 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 tombstone_missing=0 tombstone_stray=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  an event that is in its partition twice is reported: duplicated=1
PASS  an event that is also in another partition is reported: misplaced=1 split=1, as read twice, and as out of order behind the later events of that partition
PASS  an event of an earlier transaction after a later one is reported: misordered=2
PASS  a record whose key is not the key of its event is reported: malformed=1
PASS  a TRUNCATE that is not in every partition is reported: truncate_copies=1
PASS  a copy with another content that was never committed is reported: changed=1 (and not as read twice)
PASS  a transaction that is open is not read past: exit code 2 until the broker ended it
PASS  a schema version that is recorded twice is reported: schema_twice=1
PASS  an event beyond the position the sink recorded is reported: ahead=1
PASS  a position that moved back is reported: position_back=1
PASS  snapshot: run 1 before the slot (637 transactions), run 2 during the snapshot (528 of 636 in the stream), run 3 after it (643); 21947 READ events of 20 tables in 3 partitions, up to 33 chunks a table; the first start began again 0 time(s) for tables that DDL kept changing
PASS  snapshot: kafka topics=31 partitions=87 records=68606 events=68434 tombstones=0 schemas=71 position=0/2E5C738 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 tombstone_missing=0 tombstone_stray=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  snapshot: state tables=28 source_rows=66375 events=68434 rebuilt_rows=66375 missing=0 extra=0 different=0
PASS  snapshot: snapshot tables=20 done=20 reads=21947 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  snapshot: journal transactions=1484 committed=1273 rolled_back=211 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0 before_snapshot=745
PASS  snapshot: journal transactions=740 committed=643 rolled_back=97 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0
PASS  snapshot: events from=0/285D3F0 upto=0/2E5C738 reference_transactions=643 reference_events=19756 sink_transactions=643 sink_events=19756 missing=0 extra=0 different=0 misordered=0 before_snapshot=0
PASS  snapshot: schemas tables=28 versions=71 events=68434 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  snapshot: `cdc snapshot public.orders accounts` on a Kafka sink: the running pipeline ended as superseded, the next one ended after the first chunk, the third read both tables again (5 SNAPSHOT_BEGIN, 4 SNAPSHOT_END in all); one row in its partition: INSERT:1 READ:0 UPDATE:9 
PASS  snapshot: kafka topics=31 partitions=87 records=145987 events=145805 tombstones=0 schemas=71 position=0/2E858A0 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 tombstone_missing=0 tombstone_stray=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  snapshot: state tables=28 source_rows=66426 events=145805 rebuilt_rows=66426 missing=0 extra=0 different=0
PASS  snapshot: snapshot tables=20 done=20 reads=99261 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  snapshot: events from=0/2E82D90 upto=0/2E858A0 reference_transactions=4 reference_events=57 sink_transactions=2 sink_events=52 missing=0 extra=0 different=0 misordered=0 before_snapshot=5
PASS  snapshot: a SNAPSHOT_END that is in one partition only is reported: snapshot_copies=1, and by `verifier snapshot` on the copy: snapshot tables=20 done=20 reads=99261 unpaired=1 mismatch=0 stray=1 repeated=0 early=0 gaps=0
ALL PASS: new setup events crash batch one multi load damage snapshot
```

## Step 4 (2026-12-27)

`make check` exit code 0. `make sim SEEDS=20000 START=20001`:

```text
simulation: seeds 20001..40001 run, 0 failed
```

`sh experiments/debezium-compare/records.sh`. The run before the encoder was fixed gave `RESULT records tables=9 compared=59 different=99`, `FAIL  the records differ`. After the fix:

```text
RESULT records tables=9 compared=59 different=0
PASS  the records are those of Debezium but for the differences that are listed
```

The first run of `make kafka-sink ONLY="contract format"` passed `contract` and failed in `format`. The expected number of records was wrong (the slot existed first, so the first two rows are delivered too). `ONLY="format"` after the expected value was fixed:

```text
FAIL  format: the records of accounts are: 2 - 4 c 2 d
PASS  format: a sink keeps its format: another one is refused by the pipeline, `cdc setup sink` and `cdc snapshot`, and the sink is unchanged; two snapshots in the Debezium format: 4 rows as r, no marker in the table's topic, 4 of them in fdeb.snapshots
ALL PASS: format
```

`make kafka-sink ONLY="tombstones"`, after deleting the `kafka_put` built earlier:

```text
PASS  tombstones: kafka topics=5 partitions=9 records=45 events=45 tombstones=4 schemas=2 position=0/199B4C0 uncommitted=5 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 tombstone_missing=0 tombstone_stray=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  tombstones: another key for a table the sink has events of, and none, are refused; the position record is unchanged
PASS  tombstones: a DELETE without a tombstone and a tombstone without its DELETE are reported
PASS  tombstones: a chosen column the table does not have ends the pipeline at the table's first change, and nothing is stored
PASS  load (3 partition(s)): load seed=1 run=1 sessions=6 transactions=1800 committed=1557 rolled_back=243 failed=17 unknown=0 reconnects=0 ddl=55 seconds=9.9
PASS  load (3 partition(s)): kafka topics=19 partitions=51 records=186918 events=186824 tombstones=362 schemas=71 position=0/44F93A0 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 tombstone_missing=0 tombstone_stray=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  load (3 partition(s)): state tables=16 source_rows=184300 events=186824 rebuilt_rows=184300 missing=0 extra=0 different=0
PASS  load (3 partition(s)): events from=0/19999D0 upto=0/44F93A0 reference_transactions=1431 reference_events=186824 sink_transactions=1431 sink_events=186824 missing=0 extra=0 different=0 misordered=0 before_snapshot=0
PASS  load (3 partition(s)): journal transactions=1674 committed=1431 rolled_back=243 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0
PASS  load (3 partition(s)): 14 not delivered, 69 changed keys, 47 TRUNCATE, 16 tables; schemas tables=16 versions=71 events=186824 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
ALL PASS: tombstones
```

### CI

Run 52097459317 (commit `ff55d53`, Step 3): `check`, `sim`, `verify`, `faults`, `snapshot`, `ops` succeeded, **`kafka-sink` failed**. When this was written `kafka-faults` and `kafka-cluster` were still running.

```text
PASS  tombstones: another key for a table the sink has events of, and none, are refused; the position record is unchanged
make: *** [Makefile:95: kafka-sink] Error 127
```

The cause is the script. `kafka_put`, which `tombstones` uses, was built only by a later part. The parts after it, `damage` and `snapshot`, did not run in this run.

## Step 5 (2026-12-27)

The first run of `make kafka-sink ONLY="debezium"` failed because `verifier` turned `-0` back into `0`.

```text
FAIL  debezium: state differs: state tables=4 source_rows=53 events=149 rebuilt_rows=53 missing=0 extra=0 different=2
```

After the fix:

```text
PASS  debezium: kafka topics=7 partitions=15 records=174 events=149 tombstones=35 schemas=4 position=0/19A1CA8 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 tombstone_missing=0 tombstone_stray=0 halves=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  debezium: state tables=4 source_rows=53 events=149 rebuilt_rows=53 missing=0 extra=0 different=0
PASS  debezium: events from=0/19999D0 upto=0/19A1CA8 reference_transactions=5 reference_events=149 sink_transactions=5 sink_events=149 missing=0 extra=0 different=0 misordered=0 before_snapshot=0
PASS  debezium: reported: a DELETE without a tombstone, a tombstone without its DELETE, half of a changed key, another key, an unknown schema version, another content, an event twice; a copy written at another time is not
PASS  debezium: an UPDATE that never was is reported by `verifier state` and `verifier events`
PASS  debezium: a sink with a column whose text the format does not keep is refused with exit code 2
PASS  load (3 partition(s)): load seed=1 run=1 sessions=6 transactions=1800 committed=1565 rolled_back=235 failed=8 unknown=0 reconnects=0 ddl=55 seconds=9.4
PASS  load (3 partition(s)): kafka topics=19 partitions=51 records=187087 events=186857 tombstones=500 schemas=71 position=0/4517D10 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 tombstone_missing=0 tombstone_stray=0 halves=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  load (3 partition(s)): state tables=16 source_rows=184302 events=186857 rebuilt_rows=184302 missing=0 extra=0 different=0
PASS  load (3 partition(s)): events from=0/19999D0 upto=0/4517D10 reference_transactions=1439 reference_events=186857 sink_transactions=1439 sink_events=186857 missing=0 extra=0 different=0 misordered=0 before_snapshot=0
PASS  load (3 partition(s)): journal transactions=1674 committed=1439 rolled_back=235 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0
PASS  load (3 partition(s)): 14 not delivered, 71 changed keys, 47 TRUNCATE, 16 tables; schemas tables=16 versions=71 events=186857 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
ALL PASS: debezium
```

The first run of `make kafka-sink ONLY="dsnapshot"`. The keys of the markers differed from the headers:

```text
FAIL  snapshot: after the snapshot the verifier reports kafka topics=23 partitions=63 records=48782 events=48691 tombstones=189 schemas=41 position=0/2847E18 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=40 tombstone_missing=0 tombstone_stray=0 halves=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
```

`ONLY="format dsnapshot"` after the key was fixed. The number of records the script calculated was wrong (it counted an `UPDATE` without a key as one that changed the key):

```text
PASS  format: a sink keeps its format: another one is refused by the pipeline, `cdc setup sink` and `cdc snapshot`, and the sink is unchanged; two snapshots in the Debezium format: 4 rows as r, no marker in the table's topic, 4 of them in fdeb.snapshots
FAIL  snapshot: 68446 956 events and copies of them expected: kafka topics=31 partitions=87 records=68602 events=68446 tombstones=404 schemas=71 position=0/2E89C28 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 tombstone_missing=0 tombstone_stray=0 halves=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
```

`ONLY="dsnapshot"` after the script was fixed:

```text
PASS  snapshot: run 1 before the slot (643 transactions), run 2 during the snapshot (540 of 636 in the stream), run 3 after it (643); 21947 READ events of 20 tables in 3 partitions, up to 32 chunks a table; the first start began again 0 time(s) for tables that DDL kept changing
PASS  snapshot: kafka topics=31 partitions=87 records=68653 events=68492 tombstones=410 schemas=71 position=0/2EB3018 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 tombstone_missing=0 tombstone_stray=0 halves=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  snapshot: state tables=28 source_rows=66393 events=68492 rebuilt_rows=66393 missing=0 extra=0 different=0
PASS  snapshot: snapshot tables=20 done=20 reads=21947 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  snapshot: journal transactions=1484 committed=1279 rolled_back=205 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0 before_snapshot=739
PASS  snapshot: journal transactions=740 committed=643 rolled_back=97 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0
PASS  snapshot: events from=0/2878770 upto=0/2EB3018 reference_transactions=643 reference_events=19757 sink_transactions=643 sink_events=19757 missing=0 extra=0 different=0 misordered=0 before_snapshot=0
PASS  snapshot: schemas tables=28 versions=71 events=68492 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  snapshot: `cdc snapshot public.orders accounts` on a Kafka sink: the running pipeline ended as superseded, the next one ended after the first chunk, the third read both tables again (5 SNAPSHOT_BEGIN, 4 SNAPSHOT_END in all); one row in its partition: INSERT:1 READ:0 UPDATE:9 
PASS  snapshot: kafka topics=31 partitions=87 records=146132 events=145976 tombstones=410 schemas=71 position=0/2EDB2E0 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 tombstone_missing=0 tombstone_stray=0 halves=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  snapshot: state tables=28 source_rows=66444 events=145976 rebuilt_rows=66444 missing=0 extra=0 different=0
PASS  snapshot: snapshot tables=20 done=20 reads=99374 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  snapshot: events from=0/2ED8730 upto=0/2EDB2E0 reference_transactions=4 reference_events=57 sink_transactions=2 sink_events=52 missing=0 extra=0 different=0 misordered=0 before_snapshot=5
PASS  snapshot: a marker that is there twice is reported: duplicated=1
ALL PASS: dsnapshot
```

`FORMAT=debezium make kafka-faults`, with the build of before the fix of the markers' keys. Everything up to `snapshot` passed, and `snapshot` failed for the same reason:

```text
PASS  crash: the pipeline died at four points and by a signal, and went on each time
PASS  servers: walsender ended, source restarted with 1 transactions open, broker restarted (0 restarts of the pipeline) and killed (0); 2 restarts so far
PASS  down: broker unreachable for 60 s, the pipeline stayed and went on afterwards (3 restarts meanwhile)
PASS  net source: silent both ways, one way each, 300 ms late, 20 kB/s, reset; 9 restarts so far
PASS  net sink: silent both ways, one way each, 300 ms late, 20 kB/s, reset; 12 restarts so far
PASS  two: a second pipeline opened the sink of a pipeline that was frozen; when that one woke up it ended as superseded (exit code 1), and the second went on
PASS  big: 1000000 rows in one transaction while the broker was frozen for 40 s; stored 67 s after the transaction, 2 restarts; peak RSS 87 MB while frozen, 89 MB in all
PASS  load: 28 runs, 4 reconnects of its sessions, 0 transactions with unknown outcome; the pipeline restarted 15 times
PASS  kafka topics=231 partitions=687 records=1118837 events=1116625 tombstones=4512 schemas=786 position=0/108635B8 uncommitted=68 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 tombstone_missing=0 tombstone_stray=0 halves=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  state tables=228 source_rows=1094803 events=1116625 rebuilt_rows=1094803 missing=0 extra=0 different=0
PASS  events from=0/19999D0 upto=0/108635B8 reference_transactions=13204 reference_events=1116625 sink_transactions=13204 sink_events=1116625 missing=0 extra=0 different=0 misordered=0 before_snapshot=0
PASS  journal transactions=15430 committed=13203 rolled_back=2227 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0
PASS  schemas tables=228 versions=786 events=1116625 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
FAIL  snapshot: the verifier reports the Kafka sink (exit code 1): kafka topics=231 partitions=687 records=2413894 events=2411682 tombstones=4512 schemas=786 position=0/11B91298 uncommitted=415 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=457 tombstone_missing=0 tombstone_stray=0 halves=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
```

`FORMAT=debezium make kafka-faults ONLY="crash snapshot"` after the key was fixed:

```text
PASS  crash: the pipeline died at four points and by a signal, and went on each time
PASS  load: 2 runs, 0 reconnects of its sessions, 0 transactions with unknown outcome; the pipeline restarted 0 times
PASS  kafka topics=23 partitions=63 records=7672 events=7505 tombstones=353 schemas=49 position=0/1EE33F0 uncommitted=15 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 tombstone_missing=0 tombstone_stray=0 halves=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  state tables=20 source_rows=5806 events=7505 rebuilt_rows=5806 missing=0 extra=0 different=0
PASS  events from=0/19999D0 upto=0/1EE33F0 reference_transactions=985 reference_events=7505 sink_transactions=985 sink_events=7505 missing=0 extra=0 different=0 misordered=0 before_snapshot=0
PASS  journal transactions=1128 committed=985 rolled_back=143 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0
PASS  schemas tables=20 versions=49 events=7505 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  snapshot: 20 tables asked for again while the pipeline committed (the request opened the sink 3 time(s)); the pipeline killed and the broker restarted while they were read at 100 kB/s (1 snapshots of a table given up, 0 restarts of the pipeline after the broker's)
PASS  kafka topics=23 partitions=63 records=213655 events=213529 tombstones=353 schemas=49 position=0/2FA25E8 uncommitted=332 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 tombstone_missing=0 tombstone_stray=0 halves=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  snapshot tables=20 done=20 reads=105926 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  state tables=20 source_rows=105926 events=213529 rebuilt_rows=105926 missing=0 extra=0 different=0
ALL PASS: crash snapshot (format debezium)
```

`make kafka-sink ONLY="multi load tombstones debezium damage snapshot"` (both formats, after `verifier` was changed):

```text
PASS  multi: 4 rows of 26 typed columns; a transaction over three kinds of identity in order (orders UPDATE, order_items UPDATE, order_items UPDATE, accounts UPDATE, accounts UPDATE, order_items DELETE, accounts DELETE); TRUNCATE of two published tables as two events, each in every partition
PASS  multi: kafka topics=7 partitions=15 records=27 events=21 tombstones=0 schemas=4 position=0/19A1838 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 tombstone_missing=0 tombstone_stray=0 halves=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  multi: events from=0/199C328 upto=0/19A1838 reference_transactions=5 reference_events=21 sink_transactions=5 sink_events=21 missing=0 extra=0 different=0 misordered=0 before_snapshot=0
PASS  multi: state tables=4 source_rows=2 events=21 rebuilt_rows=2 missing=0 extra=0 different=0; schemas tables=4 versions=4 events=21 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  load (1 partition(s)): load seed=1 run=1 sessions=6 transactions=1800 committed=1566 rolled_back=234 failed=6 unknown=0 reconnects=0 ddl=55 seconds=12.9
PASS  load (1 partition(s)): kafka topics=19 partitions=19 records=186914 events=186914 tombstones=0 schemas=71 position=0/4535FD0 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 tombstone_missing=0 tombstone_stray=0 halves=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  load (1 partition(s)): state tables=16 source_rows=184345 events=186914 rebuilt_rows=184345 missing=0 extra=0 different=0
PASS  load (1 partition(s)): events from=0/19999D0 upto=0/4535FD0 reference_transactions=1440 reference_events=186914 sink_transactions=1440 sink_events=186914 missing=0 extra=0 different=0 misordered=0 before_snapshot=0
PASS  load (1 partition(s)): journal transactions=1674 committed=1440 rolled_back=234 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0
PASS  load (1 partition(s)): 14 not delivered, 71 changed keys, 47 TRUNCATE, 16 tables; schemas tables=16 versions=71 events=186914 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  load (3 partition(s)): load seed=1 run=1 sessions=6 transactions=1800 committed=1562 rolled_back=238 failed=10 unknown=0 reconnects=0 ddl=55 seconds=14.4
PASS  load (3 partition(s)): kafka topics=19 partitions=51 records=186953 events=186859 tombstones=0 schemas=71 position=0/45C0D68 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 tombstone_missing=0 tombstone_stray=0 halves=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  load (3 partition(s)): state tables=16 source_rows=184317 events=186859 rebuilt_rows=184317 missing=0 extra=0 different=0
PASS  load (3 partition(s)): events from=0/19999D0 upto=0/45C0D68 reference_transactions=1436 reference_events=186859 sink_transactions=1436 sink_events=186859 missing=0 extra=0 different=0 misordered=0 before_snapshot=0
PASS  load (3 partition(s)): journal transactions=1674 committed=1436 rolled_back=238 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0
PASS  load (3 partition(s)): 14 not delivered, 71 changed keys, 47 TRUNCATE, 16 tables; schemas tables=16 versions=71 events=186859 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  tombstones: kafka topics=5 partitions=9 records=45 events=45 tombstones=4 schemas=2 position=0/199B4C0 uncommitted=5 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 tombstone_missing=0 tombstone_stray=0 halves=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  tombstones: another key for a table the sink has events of, and none, are refused; the position record is unchanged
PASS  tombstones: a DELETE without a tombstone and a tombstone without its DELETE are reported
PASS  tombstones: a chosen column the table does not have ends the pipeline at the table's first change, and nothing is stored
PASS  load (3 partition(s)): load seed=1 run=1 sessions=6 transactions=1800 committed=1555 rolled_back=245 failed=16 unknown=0 reconnects=0 ddl=55 seconds=10.1
PASS  load (3 partition(s)): kafka topics=19 partitions=51 records=186936 events=186846 tombstones=369 schemas=71 position=0/4562238 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 tombstone_missing=0 tombstone_stray=0 halves=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  load (3 partition(s)): state tables=16 source_rows=184304 events=186846 rebuilt_rows=184304 missing=0 extra=0 different=0
PASS  load (3 partition(s)): events from=0/19999D0 upto=0/4562238 reference_transactions=1429 reference_events=186846 sink_transactions=1429 sink_events=186846 missing=0 extra=0 different=0 misordered=0 before_snapshot=0
PASS  load (3 partition(s)): journal transactions=1674 committed=1429 rolled_back=245 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0
PASS  load (3 partition(s)): 14 not delivered, 69 changed keys, 45 TRUNCATE, 16 tables; schemas tables=16 versions=71 events=186846 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  debezium: kafka topics=7 partitions=15 records=174 events=149 tombstones=35 schemas=4 position=0/19A1CA8 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 tombstone_missing=0 tombstone_stray=0 halves=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  debezium: state tables=4 source_rows=53 events=149 rebuilt_rows=53 missing=0 extra=0 different=0
PASS  debezium: events from=0/19999D0 upto=0/19A1CA8 reference_transactions=5 reference_events=149 sink_transactions=5 sink_events=149 missing=0 extra=0 different=0 misordered=0 before_snapshot=0
PASS  debezium: reported: a DELETE without a tombstone, a tombstone without its DELETE, half of a changed key, another key, an unknown schema version, another content, an event twice; a copy written at another time is not
PASS  debezium: an UPDATE that never was is reported by `verifier state` and `verifier events`
PASS  debezium: a sink with a column whose text the format does not keep is refused with exit code 2
PASS  load (3 partition(s)): load seed=1 run=1 sessions=6 transactions=1800 committed=1561 rolled_back=239 failed=11 unknown=0 reconnects=0 ddl=55 seconds=9.5
PASS  load (3 partition(s)): kafka topics=19 partitions=51 records=187114 events=186885 tombstones=502 schemas=71 position=0/45463D8 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 tombstone_missing=0 tombstone_stray=0 halves=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  load (3 partition(s)): state tables=16 source_rows=184329 events=186885 rebuilt_rows=184329 missing=0 extra=0 different=0
PASS  load (3 partition(s)): events from=0/19999D0 upto=0/45463D8 reference_transactions=1435 reference_events=186885 sink_transactions=1435 sink_events=186885 missing=0 extra=0 different=0 misordered=0 before_snapshot=0
PASS  load (3 partition(s)): journal transactions=1674 committed=1435 rolled_back=239 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0
PASS  load (3 partition(s)): 14 not delivered, 70 changed keys, 47 TRUNCATE, 16 tables; schemas tables=16 versions=71 events=186885 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  undamaged: kafka topics=6 partitions=12 records=94 events=92 tombstones=0 schemas=3 position=0/199D470 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 tombstone_missing=0 tombstone_stray=0 halves=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  an event that is in its partition twice is reported: duplicated=1
PASS  an event that is also in another partition is reported: misplaced=1 split=1, as read twice, and as out of order behind the later events of that partition
PASS  an event of an earlier transaction after a later one is reported: misordered=2
PASS  a record whose key is not the key of its event is reported: malformed=1
PASS  a TRUNCATE that is not in every partition is reported: truncate_copies=1
PASS  a copy with another content that was never committed is reported: changed=1 (and not as read twice)
PASS  a transaction that is open is not read past: exit code 2 until the broker ended it
PASS  a schema version that is recorded twice is reported: schema_twice=1
PASS  an event beyond the position the sink recorded is reported: ahead=1
PASS  a position that moved back is reported: position_back=1
PASS  snapshot: run 1 before the slot (641 transactions), run 2 during the snapshot (528 of 636 in the stream), run 3 after it (641); 21969 READ events of 20 tables in 3 partitions, up to 32 chunks a table; the first start began again 0 time(s) for tables that DDL kept changing
PASS  snapshot: kafka topics=31 partitions=87 records=68614 events=68442 tombstones=0 schemas=71 position=0/2EA62D0 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 tombstone_missing=0 tombstone_stray=0 halves=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  snapshot: state tables=28 source_rows=66390 events=68442 rebuilt_rows=66390 missing=0 extra=0 different=0
PASS  snapshot: snapshot tables=20 done=20 reads=21969 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  snapshot: journal transactions=1484 committed=1277 rolled_back=207 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0 before_snapshot=749
PASS  snapshot: journal transactions=740 committed=641 rolled_back=99 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0
PASS  snapshot: events from=0/28773B8 upto=0/2EA62D0 reference_transactions=641 reference_events=19738 sink_transactions=641 sink_events=19738 missing=0 extra=0 different=0 misordered=0 before_snapshot=0
PASS  snapshot: schemas tables=28 versions=71 events=68442 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  snapshot: `cdc snapshot public.orders accounts` on a Kafka sink: the running pipeline ended as superseded, the next one ended after the first chunk, the third read both tables again (5 SNAPSHOT_BEGIN, 4 SNAPSHOT_END in all); one row in its partition: INSERT:1 READ:0 UPDATE:9 
PASS  snapshot: kafka topics=31 partitions=87 records=145763 events=145581 tombstones=0 schemas=71 position=0/2EC1628 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 tombstone_missing=0 tombstone_stray=0 halves=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  snapshot: state tables=28 source_rows=66441 events=145581 rebuilt_rows=66441 missing=0 extra=0 different=0
PASS  snapshot: snapshot tables=20 done=20 reads=99051 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  snapshot: events from=0/2EB8588 upto=0/2EC1628 reference_transactions=4 reference_events=57 sink_transactions=2 sink_events=52 missing=0 extra=0 different=0 misordered=0 before_snapshot=5
PASS  snapshot: a SNAPSHOT_END that is in one partition only is reported: snapshot_copies=1, and by `verifier snapshot` on the copy: snapshot tables=20 done=20 reads=99051 unpaired=1 mismatch=0 stray=1 repeated=0 early=0 gaps=0
ALL PASS: multi load tombstones debezium damage snapshot
```

`make verifier-check`:

```text
PASS  undamaged events: state tables=4 source_rows=41 events=79 rebuilt_rows=41 missing=0 extra=0 different=0
PASS  a changed value in the last event of a row is reported as different
PASS  a removed DELETE is reported as an extra row
PASS  a removed INSERT is reported as a missing row
PASS  a removed UPDATE is reported as different
PASS  a comparison that cannot be made ends with code 2, not with a verdict
PASS  undamaged events: events from=0/19AB810 upto=0/1AC8F10 reference_transactions=201 reference_events=2386 sink_transactions=201 sink_events=2386 missing=0 extra=0 different=0 misordered=0 before_snapshot=0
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
PASS  undamaged state of the load: state tables=10 source_rows=2077 events=2465 rebuilt_rows=2077 missing=0 extra=0 different=0
PASS  a removed TRUNCATE is reported as the rows that are still there
PASS  a row whose value was not delivered and is in no earlier event is reported as different
PASS  a made-up value in the last event of a row is reported as different
PASS  undamaged schemas: schemas tables=10 versions=20 events=2465 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  events whose schema version is not recorded are reported
PASS  a schema version equal to the one before it is reported as repeated
PASS  version numbers with a gap are reported
PASS  an event with a column its schema version does not have is reported as stray
PASS  an event without a column of its schema version is reported as stray
PASS  a newest schema version that is not what the catalog says is reported as stale
PASS  a schema version that is not what the DDL of the journal made is reported
PASS  without the journal that damage is not seen: the journal is what the check adds
PASS  undamaged journal: journal transactions=224 committed=200 rolled_back=24 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0
PASS  a committed transaction that is not in the sink is reported as missing
PASS  a committed transaction that is in the sink twice is reported as duplicated
PASS  an event of a transaction that was rolled back is reported
PASS  an event of a statement whose savepoint was rolled back is reported
PASS  a statement with fewer rows in the sink than it wrote is reported
PASS  a transaction of the load that the journal does not know is reported as unrecorded
PASS  cdc setup names a reference slot that was left; verifier reference stop drops it
PASS  undamaged snapshots: snapshot tables=4 done=4 reads=90 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  undamaged state after a snapshot: state tables=4 source_rows=89 events=101 rebuilt_rows=89 missing=0 extra=0 different=0
PASS  a row that the snapshot does not have is reported: a number is missing among its events (gaps), and the row in the state (missing=1)
PASS  a row that the snapshot delivered twice is reported as repeated
PASS  a snapshot without its SNAPSHOT_END is reported: the record says done and the events do not (mismatch)
PASS  a snapshot without its SNAPSHOT_BEGIN is reported as unpaired
PASS  a change of a table that committed before its snapshot is reported as early
PASS  a READ that names a source transaction is reported as stray
PASS  a READ that is not between the markers of its table is reported as stray
PASS  a record that says a table is still being read, when its snapshot has an end, is reported as mismatch
PASS  a record with another position than the snapshot's events is reported as mismatch
PASS  undamaged, with a transaction running at the boundary: boundary xmin=746 xmax=748 running=1 position=0/199AA38 events_after=0 state tables=4 source_rows=22 events=30 rebuilt_rows=22 missing=0 extra=0 different=0
PASS  online: a removed INSERT of a transaction that began after the one that is running is reported as missing
PASS  online: a removed INSERT of a transaction that ended before the one that is running is reported as missing
PASS  online: a removed READ is reported as missing
PASS  online: a changed value is reported as different
PASS  online: an added event of a transaction the snapshot saw is reported as extra
PASS  online: the event of a transaction that committed after the snapshot is left out: boundary xmin=746 xmax=749 running=1 position=0/199AB08 events_after=1
PASS  online: once the transaction is seen, its removed INSERT is reported as missing
PASS  online: a table that is asked for again, and a sink that does not come, end with code 2, not with a verdict
ALL PASS
```

### CI (the commit of Step 4)

Run 52100557518 (commit `caa7f71`): all nine jobs succeeded. The run of Step 3, 52097459317, was cancelled by this push (`kafka-cluster` did not finish).

## Step 6 (2026-12-27)

`gitleaks git --log-opts="--all"`: `96 commits scanned`, `no leaks found`. `make deny`:

```text
advisories ok, bans ok, licenses ok, sources ok
```

The first run of `make security`. It found two exposures:

```text
FAIL  secrets: a password is in the output of: kafka-verifier config8 : 2026-12-27 20:50:47.265 ERROR verifier: VERIFIER_KAFKA_CLIENT: "geheim-rest" is not name=value
```

The parts `admin` (an earlier part had dropped the slot) and `names` (the expected number of changes, 22, was wrong; it is 21) failed once each through mistakes of the script. All parts after the fix:

```text
PASS  secrets: 60 runs with RUST_LOG=trace, 8883 lines: no password in any
PASS  admin: 0.0.0.0 is refused unless it is allowed; 268 of 300 slow clients turned away, the others given up after 10 s; grew by 1440 kB; a head of 1 MB and a body of 100 GB are not read; the pipeline went on
PASS  names: postgres: state tables=6 source_rows=94 events=231 rebuilt_rows=94 missing=0 extra=0 different=0
PASS  names: native: state tables=6 source_rows=94 events=231 rebuilt_rows=94 missing=0 extra=0 different=0
PASS  names: debezium: state tables=6 source_rows=94 events=231 rebuilt_rows=94 missing=0 extra=0 different=0
PASS  names: a schema, tables and columns with quotes, statements, line breaks, tabs and dots went through the snapshot, the stream and `cdc snapshot` of all three; no name was run
PASS  roles: LOGIN, REPLICATION and SELECT on the published tables are enough for the source, one database for the sink; 13 other things are refused to each role of the source; state tables=6 source_rows=104 events=232 rebuilt_rows=104 missing=0 extra=0 different=0
ALL PASS: secrets admin names roles
```

`make check` on the same tree: exit code 0. `make ops`:

```text
PASS  config: a setting comes from the environment, then the file, then the default; --config before CDC_CONFIG; a password is not printed; 8 wrong settings are refused before anything is opened
PASS  names: slot ops_slot and publication ops_pub from a settings file: run 1 before the slot, run 2 during the snapshot of 20 tables, the pipeline killed in run 3 and started again; the sums of /metrics equal the sink (5652 events of the stream, 18607 READ)
PASS  names: state tables=28 source_rows=29508 events=30765 rebuilt_rows=29508 missing=0 extra=0 different=0
PASS  names: snapshot tables=20 done=20 reads=18607 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  names: journal transactions=1115 committed=971 rolled_back=144 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0 before_snapshot=716
PASS  names: journal transactions=550 committed=485 rolled_back=65 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0
PASS  names: events from=0/21BCC08 upto=0/25A9F80 reference_transactions=485 reference_events=6466 sink_transactions=485 sink_events=6466 missing=0 extra=0 different=0 misordered=0 before_snapshot=0
PASS  names: schemas tables=28 versions=56 events=30765 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  names: with another slot's name, --once, setup sink, status and snapshot are refused, the sink is unchanged and no slot is created
PASS  metrics: /metrics, /status, /health answer; with the sink stopped the pipeline was 198584 bytes and 6.132 s behind, then 0; 1200 rows received and committed in 3 transactions; 3 lines of statistics; 67 lines of a JSON log read
PASS  status: exit code 1 with its reason before the sink is set up, before the first start, with a table that cannot be read or has a row filter or a column list, stopped and behind, with a snapshot that waits (and the one that asked as owner), with the slot gone, with the slot invalidated; 0 while running, also after DDL (versions_since_snapshot=1); 2 without the source; --json
PASS  idle: with idle advances an hour apart and no check, a pipeline ran on for 15 s after tables were asked for; with a check every 3 s it ended as superseded after 3 s, and the next one read the tables
PASS  idle: state tables=4 source_rows=350 events=712 rebuilt_rows=350 missing=0 extra=0 different=0
PASS  kafka: slot ops_slot and publication ops_pub into topics of 3 partitions: run 1 before the slot, run 2 during the snapshot of 20 tables, the pipeline killed in run 3 and started again; the sums of /metrics equal the sink (11962 events of the stream, 12531 READ)
PASS  kafka: kafka topics=31 partitions=87 records=31157 events=31007 tombstones=0 schemas=60 position=0/258FDE0 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 tombstone_missing=0 tombstone_stray=0 halves=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  kafka: state tables=28 source_rows=29517 events=31007 rebuilt_rows=29517 missing=0 extra=0 different=0
PASS  kafka: snapshot tables=20 done=20 reads=12531 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  kafka: journal transactions=1115 committed=971 rolled_back=144 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0 before_snapshot=588
PASS  kafka: journal transactions=550 committed=485 rolled_back=65 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0
PASS  kafka: events from=0/2239AA8 upto=0/258FDE0 reference_transactions=485 reference_events=6474 sink_transactions=485 sink_events=6474 missing=0 extra=0 different=0 misordered=0 before_snapshot=0
PASS  kafka: schemas tables=28 versions=60 events=31007 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  kafka: `cdc status` reads a Kafka sink; with another slot's name, --once, setup sink, status and snapshot are refused and the sink is unchanged
PASS  online: 63 comparisons made while the load ran (0 could not be made), the pipeline killed after the second; 63 cut where transactions were running or events followed; none differs
PASS  online: the last one: boundary xmin=3819 xmax=3819 running=0 position=0/27CEC28 events_after=1 state tables=20 source_rows=45658 events=47412 rebuilt_rows=45658 missing=0 extra=0 different=0
PASS  online: afterwards, with the writes stopped: state tables=20 source_rows=45659 events=47413 rebuilt_rows=45659 missing=0 extra=0 different=0
PASS  online: Kafka: 3 comparisons made while the load ran (0 could not be made), the pipeline killed after the second; 3 cut where transactions were running or events followed; none differs
PASS  online: Kafka: the last one: kafka topics=23 partitions=63 records=36895 events=36797 tombstones=0 schemas=52 position=0/25261E0 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 tombstone_missing=0 tombstone_stray=0 halves=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0 later=68 waited_ms=976
PASS  online: Kafka: the last one: boundary xmin=2904 xmax=2904 running=0 position=0/2417230 events_after=4761 state tables=20 source_rows=30881 events=32036 rebuilt_rows=30881 missing=0 extra=0 different=0
PASS  online: Kafka: afterwards, with the writes stopped: state tables=20 source_rows=45661 events=47408 rebuilt_rows=45661 missing=0 extra=0 different=0
PASS  tls: both servers refuse unencrypted connections; with sslmode=verify-full and passwords from files: the first start, a load, 1 encrypted replication connection, TLS on all connections from outside (source: 2 0, sink: 2 0 with and without)
PASS  tls: state tables=8 source_rows=947 events=1169 rebuilt_rows=947 missing=0 extra=0 different=0
PASS  tls: events from=0/19A5D00 upto=0/1A6B3F0 reference_transactions=131 reference_events=861 sink_transactions=131 sink_events=861 missing=0 extra=0 different=0 misordered=0 before_snapshot=0
PASS  tls: journal transactions=145 committed=131 rolled_back=14 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0
PASS  tls: a certificate of another authority (source, sink, , verifier, producer), a host the certificate does not name, an unencrypted connection, sslmode=prefer and a missing sslrootcert end the command without a retry and without a slot; sslmode=require runs; no password in the logs, `cdc config` or `cdc status`
PASS  ktls: a broker with TLS and SCRAM-SHA-256: setup, the first start with its snapshot, changes, a request for a table and the next start, `cdc status`, `cdc inspect`, and the verifier with its own client
PASS  ktls: kafka topics=7 partitions=15 records=1196 events=1176 tombstones=0 schemas=4 position=0/19C4438 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 tombstone_missing=0 tombstone_stray=0 halves=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  ktls: state tables=4 source_rows=429 events=1176 rebuilt_rows=429 missing=0 extra=0 different=0
PASS  ktls: snapshot tables=4 done=4 reads=729 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  ktls: no encryption, a certificate of another authority and a wrong password are refused (setup); no encryption is refused to the verifier; no password in the logs or `cdc config`
ALL PASS: config names metrics status idle kafka online tls ktls
```

### CI (the commit of Step 5)

Run 52106616313 (commit `5ff2d0b`): all jobs succeeded (`kafka-faults` in two formats).

## Step 7 (2026-12-27)

`PG_SOURCE_VERSION=15 PG_SINK_VERSION=19 make verify ONLY=load`:

```text
PASS  separation: no row_events or row_checkpoint in the source
PASS  role: the pipeline ran as cdc_replicator; it may read the published tables; the server refuses it another table, writing and creating objects; the roles own nothing
PASS  load: two runs of seed 1 sent the same SQL; load seed=1 run=1 sessions=6 transactions=1800 committed=1561 rolled_back=239 failed=12 unknown=0 reconnects=0 ddl=55 seconds=11.4; 186863 events, state identical; 409 transactions spilled to disk, 343 long values
PASS  load: events from=0/019A57C8 upto=0/044F4D30 reference_transactions=1435 reference_events=186863 sink_transactions=1435 sink_events=186863 missing=0 extra=0 different=0 misordered=0 before_snapshot=0
PASS  load: journal transactions=1674 committed=1435 rolled_back=239 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0
PASS  load: 14 not delivered, 69 changed keys, 47 TRUNCATE, 16 tables, 276 transactions of three tables or more; schemas tables=16 versions=71 events=186863 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
ALL PASS: load
```

`PG_SOURCE_VERSION=15 PG_SINK_VERSION=19 make faults ONLY=crash`:

```text
PASS  crash: the pipeline died at four points and by a signal, and went on each time
PASS  load: 1 runs, 0 reconnects of its sessions, 0 transactions with unknown outcome; the pipeline restarted 0 times
PASS  state tables=12 source_rows=2633 events=3470 rebuilt_rows=2633 missing=0 extra=0 different=0
PASS  events from=0/019A2E28 upto=0/01BFEA28 reference_transactions=493 reference_events=3470 sink_transactions=493 sink_events=3470 missing=0 extra=0 different=0 misordered=0 before_snapshot=0
PASS  journal transactions=563 committed=493 rolled_back=70 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0
PASS  schemas tables=12 versions=28 events=3470 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
ALL PASS: crash
```

`PG_SOURCE_VERSION=15 PG_SINK_VERSION=19 make snapshot ONLY=rows`:

```text
PASS  rows: 18600 rows of 7 tables read; state tables=7 source_rows=18600 events=18614 rebuilt_rows=18600 missing=0 extra=0 different=0
PASS  rows: snapshot tables=7 done=7 reads=18600 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  rows: 1836 rows sent again by the stream are equal to their READ, value by value, in the same schema version; 7 tables, 7 schema versions
PASS  rows: one row's events in order (READ UPDATE DELETE); state tables=7 source_rows=18550 events=20459 rebuilt_rows=18550 missing=0 extra=0 different=0
PASS  rows: snapshot tables=7 done=7 reads=18600 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0; a second start reads nothing
ALL PASS: rows
```

`PG_SOURCE_VERSION=19 PG_SINK_VERSION=15 make verify ONLY=load`:

```text
PASS  separation: no row_events or row_checkpoint in the source
PASS  role: the pipeline ran as cdc_replicator; it may read the published tables; the server refuses it another table, writing and creating objects; the roles own nothing
PASS  load: two runs of seed 1 sent the same SQL; load seed=1 run=1 sessions=6 transactions=1800 committed=1558 rolled_back=242 failed=16 unknown=0 reconnects=0 ddl=55 seconds=10.4; 186837 events, state identical; 322 transactions spilled to disk, 341 long values
PASS  load: events from=0/1C218C8 upto=0/47A91D8 reference_transactions=1432 reference_events=186837 sink_transactions=1432 sink_events=186837 missing=0 extra=0 different=0 misordered=0 before_snapshot=0
PASS  load: journal transactions=1674 committed=1432 rolled_back=242 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0
PASS  load: 14 not delivered, 71 changed keys, 46 TRUNCATE, 16 tables, 275 transactions of three tables or more; schemas tables=16 versions=71 events=186837 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
ALL PASS: load
```

`PG_SOURCE_VERSION=19 PG_SINK_VERSION=15 make faults ONLY=crash`:

```text
PASS  crash: the pipeline died at four points and by a signal, and went on each time
PASS  load: 1 runs, 0 reconnects of its sessions, 0 transactions with unknown outcome; the pipeline restarted 0 times
PASS  state tables=12 source_rows=2633 events=3478 rebuilt_rows=2633 missing=0 extra=0 different=0
PASS  events from=0/1C1EFA8 upto=0/1E96050 reference_transactions=494 reference_events=3478 sink_transactions=494 sink_events=3478 missing=0 extra=0 different=0 misordered=0 before_snapshot=0
PASS  journal transactions=563 committed=494 rolled_back=69 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0
PASS  schemas tables=12 versions=28 events=3478 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
ALL PASS: crash
```

`PG_SOURCE_VERSION=19 PG_SINK_VERSION=15 make snapshot ONLY=rows`:

```text
PASS  rows: 18600 rows of 7 tables read; state tables=7 source_rows=18600 events=18614 rebuilt_rows=18600 missing=0 extra=0 different=0
PASS  rows: snapshot tables=7 done=7 reads=18600 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  rows: 1836 rows sent again by the stream are equal to their READ, value by value, in the same schema version; 7 tables, 7 schema versions
PASS  rows: one row's events in order (READ UPDATE DELETE); state tables=7 source_rows=18550 events=20459 rebuilt_rows=18550 missing=0 extra=0 different=0
PASS  rows: snapshot tables=7 done=7 reads=18600 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0; a second start reads nothing
ALL PASS: rows
```

The first runs with `KAFKA_IMAGE=apache/kafka:3.9.2` and `4.0.2` ended in the part `events` with exit code 1 (the name of an option of the console tools). After the fix:

`KAFKA_IMAGE=apache/kafka:3.9.2 make kafka-sink ONLY="contract setup events crash multi tombstones debezium snapshot"`:

```text
PASS  contract: 12 scenarios on the broker: commit, what is not committed, a position that moved, one writer, a transaction open for too long, schema versions, partitions and TRUNCATE, tombstones and chosen keys, a sink that was not set up, a record that is too large, two tables for one topic, the record of snapshots
PASS  setup: two compacted topics and the first position record at the slot's position 0/1999998; a second setup changes nothing; a sink that was not set up, a prefix with a dot and a broker that does not answer (6 s) are refused
PASS  events: 46 events of three tables in topics of 3 partitions; no key and partition 0 for identity FULL; 30 keys in the partitions Kafka's Java client chooses; a changed key is one event under the old key; order within each partition; TRUNCATE once in every partition; a changed schema is version 2, once
PASS  crash: the pipeline ended at each of the four points and the next run went on: 28 events are read, none twice; before the commit none of them was read, after it all; the 6 events of the commit that was interrupted are in the log twice for a consumer that does not ask for committed records; the verifier refuses to read while that transaction is open
PASS  crash: kafka topics=5 partitions=9 records=28 events=28 tombstones=0 schemas=2 position=0/19EF3A8 uncommitted=7 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 tombstone_missing=0 tombstone_stray=0 halves=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  multi: 4 rows of 26 typed columns; a transaction over three kinds of identity in order (orders UPDATE, order_items UPDATE, order_items UPDATE, accounts UPDATE, accounts UPDATE, order_items DELETE, accounts DELETE); TRUNCATE of two published tables as two events, each in every partition
PASS  multi: kafka topics=7 partitions=15 records=27 events=21 tombstones=0 schemas=4 position=0/19A1838 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 tombstone_missing=0 tombstone_stray=0 halves=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  multi: events from=0/199C328 upto=0/19A1838 reference_transactions=5 reference_events=21 sink_transactions=5 sink_events=21 missing=0 extra=0 different=0 misordered=0 before_snapshot=0
PASS  multi: state tables=4 source_rows=2 events=21 rebuilt_rows=2 missing=0 extra=0 different=0; schemas tables=4 versions=4 events=21 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  tombstones: kafka topics=5 partitions=9 records=45 events=45 tombstones=4 schemas=2 position=0/199B4C0 uncommitted=5 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 tombstone_missing=0 tombstone_stray=0 halves=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  tombstones: another key for a table the sink has events of, and none, are refused; the position record is unchanged
PASS  tombstones: a DELETE without a tombstone and a tombstone without its DELETE are reported
PASS  tombstones: a chosen column the table does not have ends the pipeline at the table's first change, and nothing is stored
PASS  load (3 partition(s)): load seed=1 run=1 sessions=6 transactions=1800 committed=1561 rolled_back=239 failed=11 unknown=0 reconnects=0 ddl=55 seconds=9.0
PASS  load (3 partition(s)): kafka topics=19 partitions=51 records=187001 events=186907 tombstones=365 schemas=71 position=0/4546940 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 tombstone_missing=0 tombstone_stray=0 halves=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  load (3 partition(s)): state tables=16 source_rows=184334 events=186907 rebuilt_rows=184334 missing=0 extra=0 different=0
PASS  load (3 partition(s)): events from=0/19999D0 upto=0/4546940 reference_transactions=1435 reference_events=186907 sink_transactions=1435 sink_events=186907 missing=0 extra=0 different=0 misordered=0 before_snapshot=0
PASS  load (3 partition(s)): journal transactions=1674 committed=1435 rolled_back=239 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0
PASS  load (3 partition(s)): 14 not delivered, 70 changed keys, 47 TRUNCATE, 16 tables; schemas tables=16 versions=71 events=186907 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  debezium: kafka topics=7 partitions=15 records=174 events=149 tombstones=35 schemas=4 position=0/19A1CA8 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 tombstone_missing=0 tombstone_stray=0 halves=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  debezium: state tables=4 source_rows=53 events=149 rebuilt_rows=53 missing=0 extra=0 different=0
PASS  debezium: events from=0/19999D0 upto=0/19A1CA8 reference_transactions=5 reference_events=149 sink_transactions=5 sink_events=149 missing=0 extra=0 different=0 misordered=0 before_snapshot=0
PASS  debezium: reported: a DELETE without a tombstone, a tombstone without its DELETE, half of a changed key, another key, an unknown schema version, another content, an event twice; a copy written at another time is not
PASS  debezium: an UPDATE that never was is reported by `verifier state` and `verifier events`
PASS  debezium: a sink with a column whose text the format does not keep is refused with exit code 2
PASS  load (3 partition(s)): load seed=1 run=1 sessions=6 transactions=1800 committed=1559 rolled_back=241 failed=12 unknown=0 reconnects=0 ddl=55 seconds=9.6
PASS  load (3 partition(s)): kafka topics=19 partitions=51 records=187091 events=186861 tombstones=503 schemas=71 position=0/44DF878 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 tombstone_missing=0 tombstone_stray=0 halves=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  load (3 partition(s)): state tables=16 source_rows=184304 events=186861 rebuilt_rows=184304 missing=0 extra=0 different=0
PASS  load (3 partition(s)): events from=0/19999D0 upto=0/44DF878 reference_transactions=1433 reference_events=186861 sink_transactions=1433 sink_events=186861 missing=0 extra=0 different=0 misordered=0 before_snapshot=0
PASS  load (3 partition(s)): journal transactions=1674 committed=1433 rolled_back=241 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0
PASS  load (3 partition(s)): 14 not delivered, 71 changed keys, 47 TRUNCATE, 16 tables; schemas tables=16 versions=71 events=186861 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  snapshot: run 1 before the slot (642 transactions), run 2 during the snapshot (521 of 636 in the stream), run 3 after it (639); 21988 READ events of 20 tables in 3 partitions, up to 33 chunks a table; the first start began again 0 time(s) for tables that DDL kept changing
PASS  snapshot: kafka topics=31 partitions=87 records=68619 events=68447 tombstones=0 schemas=71 position=0/2E861B8 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 tombstone_missing=0 tombstone_stray=0 halves=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  snapshot: state tables=28 source_rows=66385 events=68447 rebuilt_rows=66385 missing=0 extra=0 different=0
PASS  snapshot: snapshot tables=20 done=20 reads=21988 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  snapshot: journal transactions=1484 committed=1278 rolled_back=206 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0 before_snapshot=757
PASS  snapshot: journal transactions=740 committed=639 rolled_back=101 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0
PASS  snapshot: events from=0/287FEB8 upto=0/2E861B8 reference_transactions=639 reference_events=19754 sink_transactions=639 sink_events=19754 missing=0 extra=0 different=0 misordered=0 before_snapshot=0
PASS  snapshot: schemas tables=28 versions=71 events=68447 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  snapshot: `cdc snapshot public.orders accounts` on a Kafka sink: the running pipeline ended as superseded, the next one ended after the first chunk, the third read both tables again (5 SNAPSHOT_BEGIN, 4 SNAPSHOT_END in all); one row in its partition: INSERT:1 READ:0 UPDATE:9 
PASS  snapshot: kafka topics=31 partitions=87 records=146011 events=145829 tombstones=0 schemas=71 position=0/2EAF5B0 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 tombstone_missing=0 tombstone_stray=0 halves=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  snapshot: state tables=28 source_rows=66436 events=145829 rebuilt_rows=66436 missing=0 extra=0 different=0
PASS  snapshot: snapshot tables=20 done=20 reads=99313 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  snapshot: events from=0/2EACAA0 upto=0/2EAF5B0 reference_transactions=4 reference_events=57 sink_transactions=2 sink_events=52 missing=0 extra=0 different=0 misordered=0 before_snapshot=5
PASS  snapshot: a SNAPSHOT_END that is in one partition only is reported: snapshot_copies=1, and by `verifier snapshot` on the copy: snapshot tables=20 done=20 reads=99313 unpaired=1 mismatch=0 stray=1 repeated=0 early=0 gaps=0
ALL PASS: contract setup events crash multi tombstones debezium snapshot
```

`KAFKA_IMAGE=apache/kafka:4.0.2 make kafka-sink ONLY="contract setup events crash multi tombstones debezium snapshot"`:

```text
PASS  contract: 12 scenarios on the broker: commit, what is not committed, a position that moved, one writer, a transaction open for too long, schema versions, partitions and TRUNCATE, tombstones and chosen keys, a sink that was not set up, a record that is too large, two tables for one topic, the record of snapshots
PASS  setup: two compacted topics and the first position record at the slot's position 0/1999998; a second setup changes nothing; a sink that was not set up, a prefix with a dot and a broker that does not answer (5 s) are refused
PASS  events: 46 events of three tables in topics of 3 partitions; no key and partition 0 for identity FULL; 30 keys in the partitions Kafka's Java client chooses; a changed key is one event under the old key; order within each partition; TRUNCATE once in every partition; a changed schema is version 2, once
PASS  crash: the pipeline ended at each of the four points and the next run went on: 28 events are read, none twice; before the commit none of them was read, after it all; the 6 events of the commit that was interrupted are in the log twice for a consumer that does not ask for committed records; the verifier refuses to read while that transaction is open
PASS  crash: kafka topics=5 partitions=9 records=28 events=28 tombstones=0 schemas=2 position=0/19EF3E0 uncommitted=7 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 tombstone_missing=0 tombstone_stray=0 halves=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  multi: 4 rows of 26 typed columns; a transaction over three kinds of identity in order (orders UPDATE, order_items UPDATE, order_items UPDATE, accounts UPDATE, accounts UPDATE, order_items DELETE, accounts DELETE); TRUNCATE of two published tables as two events, each in every partition
PASS  multi: kafka topics=7 partitions=15 records=27 events=21 tombstones=0 schemas=4 position=0/19A1838 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 tombstone_missing=0 tombstone_stray=0 halves=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  multi: events from=0/199C328 upto=0/19A1838 reference_transactions=5 reference_events=21 sink_transactions=5 sink_events=21 missing=0 extra=0 different=0 misordered=0 before_snapshot=0
PASS  multi: state tables=4 source_rows=2 events=21 rebuilt_rows=2 missing=0 extra=0 different=0; schemas tables=4 versions=4 events=21 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  tombstones: kafka topics=5 partitions=9 records=45 events=45 tombstones=4 schemas=2 position=0/199B4C0 uncommitted=5 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 tombstone_missing=0 tombstone_stray=0 halves=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  tombstones: another key for a table the sink has events of, and none, are refused; the position record is unchanged
PASS  tombstones: a DELETE without a tombstone and a tombstone without its DELETE are reported
PASS  tombstones: a chosen column the table does not have ends the pipeline at the table's first change, and nothing is stored
PASS  load (3 partition(s)): load seed=1 run=1 sessions=6 transactions=1800 committed=1554 rolled_back=246 failed=18 unknown=0 reconnects=0 ddl=55 seconds=9.5
PASS  load (3 partition(s)): kafka topics=19 partitions=51 records=186792 events=186698 tombstones=359 schemas=71 position=0/44E7118 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 tombstone_missing=0 tombstone_stray=0 halves=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  load (3 partition(s)): state tables=16 source_rows=184170 events=186698 rebuilt_rows=184170 missing=0 extra=0 different=0
PASS  load (3 partition(s)): events from=0/19999D0 upto=0/44E7118 reference_transactions=1428 reference_events=186698 sink_transactions=1428 sink_events=186698 missing=0 extra=0 different=0 misordered=0 before_snapshot=0
PASS  load (3 partition(s)): journal transactions=1674 committed=1428 rolled_back=246 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0
PASS  load (3 partition(s)): 14 not delivered, 70 changed keys, 47 TRUNCATE, 16 tables; schemas tables=16 versions=71 events=186698 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  debezium: kafka topics=7 partitions=15 records=174 events=149 tombstones=35 schemas=4 position=0/19A1CA8 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 tombstone_missing=0 tombstone_stray=0 halves=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  debezium: state tables=4 source_rows=53 events=149 rebuilt_rows=53 missing=0 extra=0 different=0
PASS  debezium: events from=0/19999D0 upto=0/19A1CA8 reference_transactions=5 reference_events=149 sink_transactions=5 sink_events=149 missing=0 extra=0 different=0 misordered=0 before_snapshot=0
PASS  debezium: reported: a DELETE without a tombstone, a tombstone without its DELETE, half of a changed key, another key, an unknown schema version, another content, an event twice; a copy written at another time is not
PASS  debezium: an UPDATE that never was is reported by `verifier state` and `verifier events`
PASS  debezium: a sink with a column whose text the format does not keep is refused with exit code 2
PASS  load (3 partition(s)): load seed=1 run=1 sessions=6 transactions=1800 committed=1563 rolled_back=237 failed=13 unknown=0 reconnects=0 ddl=55 seconds=9.3
PASS  load (3 partition(s)): kafka topics=19 partitions=51 records=186925 events=186699 tombstones=492 schemas=71 position=0/44E1F00 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 tombstone_missing=0 tombstone_stray=0 halves=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  load (3 partition(s)): state tables=16 source_rows=184169 events=186699 rebuilt_rows=184169 missing=0 extra=0 different=0
PASS  load (3 partition(s)): events from=0/19999D0 upto=0/44E1F00 reference_transactions=1437 reference_events=186699 sink_transactions=1437 sink_events=186699 missing=0 extra=0 different=0 misordered=0 before_snapshot=0
PASS  load (3 partition(s)): journal transactions=1674 committed=1437 rolled_back=237 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0
PASS  load (3 partition(s)): 14 not delivered, 69 changed keys, 47 TRUNCATE, 16 tables; schemas tables=16 versions=71 events=186699 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  snapshot: run 1 before the slot (635 transactions), run 2 during the snapshot (525 of 636 in the stream), run 3 after it (640); 21947 READ events of 20 tables in 3 partitions, up to 33 chunks a table; the first start began again 0 time(s) for tables that DDL kept changing
PASS  snapshot: kafka topics=31 partitions=87 records=68576 events=68404 tombstones=0 schemas=71 position=0/2E847E0 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 tombstone_missing=0 tombstone_stray=0 halves=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  snapshot: state tables=28 source_rows=66356 events=68404 rebuilt_rows=66356 missing=0 extra=0 different=0
PASS  snapshot: snapshot tables=20 done=20 reads=21947 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  snapshot: journal transactions=1484 committed=1271 rolled_back=213 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0 before_snapshot=746
PASS  snapshot: journal transactions=740 committed=640 rolled_back=100 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0
PASS  snapshot: events from=0/28886B0 upto=0/2E847E0 reference_transactions=640 reference_events=19739 sink_transactions=640 sink_events=19739 missing=0 extra=0 different=0 misordered=0 before_snapshot=0
PASS  snapshot: schemas tables=28 versions=71 events=68404 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  snapshot: `cdc snapshot public.orders accounts` on a Kafka sink: the running pipeline ended as superseded, the next one ended after the first chunk, the third read both tables again (5 SNAPSHOT_BEGIN, 4 SNAPSHOT_END in all); one row in its partition: INSERT:1 READ:0 UPDATE:9 
PASS  snapshot: kafka topics=31 partitions=87 records=145966 events=145784 tombstones=0 schemas=71 position=0/2EADB00 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 tombstone_missing=0 tombstone_stray=0 halves=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  snapshot: state tables=28 source_rows=66407 events=145784 rebuilt_rows=66407 missing=0 extra=0 different=0
PASS  snapshot: snapshot tables=20 done=20 reads=99270 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  snapshot: events from=0/2EAAFF0 upto=0/2EADB00 reference_transactions=4 reference_events=57 sink_transactions=2 sink_events=52 missing=0 extra=0 different=0 misordered=0 before_snapshot=5
PASS  snapshot: a SNAPSHOT_END that is in one partition only is reported: snapshot_copies=1, and by `verifier snapshot` on the copy: snapshot tables=20 done=20 reads=99270 unpaired=1 mismatch=0 stray=1 repeated=0 early=0 gaps=0
ALL PASS: contract setup events crash multi tombstones debezium snapshot
```

`make takeover` (v0.9 is commit `cfa3bab`). The two runs before it failed through mistakes of the script (waiting for the end of the WAL with the pipeline stopped; the comparison with the journal after tables were read again):

```text
PASS  postgres: state tables=20 source_rows=77076 events=112760 rebuilt_rows=77076 missing=0 extra=0 different=0
PASS  postgres: snapshot tables=4 done=4 reads=34135 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  postgres: events from=0/19EA880 upto=0/2E2B728 reference_transactions=1955 reference_events=78615 sink_transactions=1955 sink_events=78615 missing=0 extra=0 different=0 misordered=0 before_snapshot=0
PASS  postgres: journal transactions=1097 committed=981 rolled_back=116 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0
PASS  postgres: journal transactions=1106 committed=973 rolled_back=133 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0
PASS  postgres: schemas tables=20 versions=93 events=112760 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  postgres: filled by the earlier version, which was killed under load; this version went on, read a table again, gave the sink back and took it once more
PASS  kafka: kafka topics=23 partitions=63 records=112908 events=112724 tombstones=0 schemas=93 position=0/2E43610 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 tombstone_missing=0 tombstone_stray=0 halves=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  kafka: state tables=20 source_rows=77063 events=112724 rebuilt_rows=77063 missing=0 extra=0 different=0
PASS  kafka: snapshot tables=4 done=4 reads=34135 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  kafka: events from=0/19EA880 upto=0/2E43610 reference_transactions=1950 reference_events=78579 sink_transactions=1950 sink_events=78579 missing=0 extra=0 different=0 misordered=0 before_snapshot=0
PASS  kafka: journal transactions=1097 committed=981 rolled_back=116 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0
PASS  kafka: journal transactions=1106 committed=968 rolled_back=138 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0
PASS  kafka: schemas tables=20 versions=93 events=112724 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  kafka: filled by the earlier version, which was killed under load; this version went on, read a table again, gave the sink back and took it once more
ALL PASS: postgres kafka
```

`cargo +1.88 test --locked --workspace`: exit code 0, 0 failures.

## Step 8 (2026-12-27)

`make quickstart`:

```text
PASS  quickstart: 11 blocks of notes/quickstart.md in order; state tables=2 source_rows=2000 events=2145 rebuilt_rows=2000 missing=0 extra=0 different=0
ALL PASS
```

### CI (the commit of Steps 6–8)

Run 52112506434 (commit `453fac4`): all ten jobs succeeded.

## Step 9 (2026-12-27, `1.0.0-rc.1`, commit `0f3ab4d`)

CI run 52119427110: all ten jobs succeeded.

`make check`: exit code 0. `make deny`: `advisories ok, bans ok, licenses ok, sources ok`. `make sim SEEDS=20000 START=60001`:

```text
simulation: seeds 60001..80001 run, 0 failed
```

`make versions` (split in two and run at the same time: `CHECKS="verifier-check verify faults"`, `CHECKS="snapshot ops"`):

```text
PASS  PostgreSQL 15 verifier-check (71 s): ALL PASS
PASS  PostgreSQL 15 verify (663 s): ALL PASS: 4 msg 6 5 stop 3 9 match one 8 7 hang quiet multi ddl load i7
PASS  PostgreSQL 15 faults (542 s): ALL PASS: crash servers down net
PASS  PostgreSQL 16 verifier-check (69 s): ALL PASS
PASS  PostgreSQL 16 verify (662 s): ALL PASS: 4 msg 6 5 stop 3 9 match one 8 7 hang quiet multi ddl load i7
PASS  PostgreSQL 16 faults (557 s): ALL PASS: crash servers down net
PASS  PostgreSQL 17 verifier-check (64 s): ALL PASS
PASS  PostgreSQL 17 verify (663 s): ALL PASS: 4 msg 6 5 stop 3 9 match one 8 7 hang quiet multi ddl load i7
PASS  PostgreSQL 17 faults (483 s): ALL PASS: crash servers down net
PASS  PostgreSQL 18 verifier-check (64 s): ALL PASS
PASS  PostgreSQL 18 verify (666 s): ALL PASS: 4 msg 6 5 stop 3 9 match one 8 7 hang quiet multi ddl load i7
PASS  PostgreSQL 18 faults (546 s): ALL PASS: crash servers down net
PASS  PostgreSQL 19 verifier-check (68 s): ALL PASS
PASS  PostgreSQL 19 verify (664 s): ALL PASS: 4 msg 6 5 stop 3 9 match one 8 7 hang quiet multi ddl load i7
PASS  PostgreSQL 19 faults (523 s): ALL PASS: crash servers down net
PASS  PostgreSQL 15 snapshot (352 s): ALL PASS: rows never ddl wait load i7 crash again
PASS  PostgreSQL 15 ops (685 s): ALL PASS: config names metrics status idle kafka online tls ktls
PASS  PostgreSQL 16 snapshot (358 s): ALL PASS: rows never ddl wait load i7 crash again
PASS  PostgreSQL 16 ops (612 s): ALL PASS: config names metrics status idle kafka online tls ktls
PASS  PostgreSQL 17 snapshot (326 s): ALL PASS: rows never ddl wait load i7 crash again
PASS  PostgreSQL 17 ops (623 s): ALL PASS: config names metrics status idle kafka online tls ktls
PASS  PostgreSQL 18 snapshot (348 s): ALL PASS: rows never ddl wait load i7 crash again
PASS  PostgreSQL 18 ops (615 s): ALL PASS: config names metrics status idle kafka online tls ktls
PASS  PostgreSQL 19 snapshot (410 s): ALL PASS: rows never ddl wait load i7 crash again
PASS  PostgreSQL 19 ops (704 s): ALL PASS: config names metrics status idle kafka online tls ktls
```

`make kafka-sink`:

```text
PASS  contract: 12 scenarios on the broker: commit, what is not committed, a position that moved, one writer, a transaction open for too long, schema versions, partitions and TRUNCATE, tombstones and chosen keys, a sink that was not set up, a record that is too large, two tables for one topic, the record of snapshots
PASS  new: rounds=20 refused=0 written=5220 read=5220 missing=0 missing_first_of_topic=0; topics of 64 partitions created inside the transaction that wrote to them, the broker on 0.25 CPU; it turned down 7632 requests for a partition it had not opened yet, and the client assumed nothing
PASS  setup: two compacted topics and the first position record at the slot's position 0/1999998; a second setup changes nothing; a sink that was not set up, a prefix with a dot and a broker that does not answer (5 s) are refused
PASS  events: 46 events of three tables in topics of 3 partitions; no key and partition 0 for identity FULL; 30 keys in the partitions Kafka's Java client chooses; a changed key is one event under the old key; order within each partition; TRUNCATE once in every partition; a changed schema is version 2, once
PASS  crash: the pipeline ended at each of the four points and the next run went on: 28 events are read, none twice; before the commit none of them was read, after it all; the 6 events of the commit that was interrupted are in the log twice for a consumer that does not ask for committed records; the verifier refuses to read while that transaction is open
PASS  crash: kafka topics=5 partitions=9 records=28 events=28 tombstones=0 schemas=2 position=0/19F17E0 uncommitted=7 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 tombstone_missing=0 tombstone_stray=0 halves=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  batch: 40 waiting source transactions of 25 rows were 40 Kafka transactions with CDC_BATCH_ROWS=1 and 2 with the default of 1000; 4000 events are read, none twice; a limit of 0 is refused
PASS  one: a pipeline whose sink another pipeline opened ended as superseded at its next commit, at its next idle advance, and at its restart before opening the sink; it did not start again and did not write the position record; the next pipeline went on and no event is read twice
PASS  multi: 4 rows of 26 typed columns; a transaction over three kinds of identity in order (orders UPDATE, order_items UPDATE, order_items UPDATE, accounts UPDATE, accounts UPDATE, order_items DELETE, accounts DELETE); TRUNCATE of two published tables as two events, each in every partition
PASS  multi: kafka topics=7 partitions=15 records=27 events=21 tombstones=0 schemas=4 position=0/19A1838 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 tombstone_missing=0 tombstone_stray=0 halves=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  multi: events from=0/199C328 upto=0/19A1838 reference_transactions=5 reference_events=21 sink_transactions=5 sink_events=21 missing=0 extra=0 different=0 misordered=0 before_snapshot=0
PASS  multi: state tables=4 source_rows=2 events=21 rebuilt_rows=2 missing=0 extra=0 different=0; schemas tables=4 versions=4 events=21 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  load (1 partition(s)): load seed=1 run=1 sessions=6 transactions=1800 committed=1557 rolled_back=243 failed=14 unknown=0 reconnects=0 ddl=55 seconds=9.4
PASS  load (1 partition(s)): kafka topics=19 partitions=19 records=186851 events=186851 tombstones=0 schemas=71 position=0/4522E40 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 tombstone_missing=0 tombstone_stray=0 halves=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  load (1 partition(s)): state tables=16 source_rows=184320 events=186851 rebuilt_rows=184320 missing=0 extra=0 different=0
PASS  load (1 partition(s)): events from=0/19999D0 upto=0/4522E40 reference_transactions=1431 reference_events=186851 sink_transactions=1431 sink_events=186851 missing=0 extra=0 different=0 misordered=0 before_snapshot=0
PASS  load (1 partition(s)): journal transactions=1674 committed=1431 rolled_back=243 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0
PASS  load (1 partition(s)): 14 not delivered, 69 changed keys, 45 TRUNCATE, 16 tables; schemas tables=16 versions=71 events=186851 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  load (3 partition(s)): load seed=1 run=1 sessions=6 transactions=1800 committed=1549 rolled_back=251 failed=23 unknown=0 reconnects=0 ddl=55 seconds=9.7
PASS  load (3 partition(s)): kafka topics=19 partitions=51 records=186780 events=186688 tombstones=0 schemas=71 position=0/44EC720 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 tombstone_missing=0 tombstone_stray=0 halves=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  load (3 partition(s)): state tables=16 source_rows=184206 events=186688 rebuilt_rows=184206 missing=0 extra=0 different=0
PASS  load (3 partition(s)): events from=0/19999D0 upto=0/44EC720 reference_transactions=1423 reference_events=186688 sink_transactions=1423 sink_events=186688 missing=0 extra=0 different=0 misordered=0 before_snapshot=0
PASS  load (3 partition(s)): journal transactions=1674 committed=1423 rolled_back=251 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0
PASS  load (3 partition(s)): 14 not delivered, 67 changed keys, 46 TRUNCATE, 16 tables; schemas tables=16 versions=71 events=186688 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  tombstones: kafka topics=5 partitions=9 records=45 events=45 tombstones=4 schemas=2 position=0/199B4C0 uncommitted=5 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 tombstone_missing=0 tombstone_stray=0 halves=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  tombstones: another key for a table the sink has events of, and none, are refused; the position record is unchanged
PASS  tombstones: a DELETE without a tombstone and a tombstone without its DELETE are reported
PASS  tombstones: a chosen column the table does not have ends the pipeline at the table's first change, and nothing is stored
PASS  load (3 partition(s)): load seed=1 run=1 sessions=6 transactions=1800 committed=1556 rolled_back=244 failed=15 unknown=0 reconnects=0 ddl=55 seconds=11.1
PASS  load (3 partition(s)): kafka topics=19 partitions=51 records=186926 events=186836 tombstones=366 schemas=71 position=0/450F1C0 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 tombstone_missing=0 tombstone_stray=0 halves=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  load (3 partition(s)): state tables=16 source_rows=184321 events=186836 rebuilt_rows=184321 missing=0 extra=0 different=0
PASS  load (3 partition(s)): events from=0/19999D0 upto=0/450F1C0 reference_transactions=1430 reference_events=186836 sink_transactions=1430 sink_events=186836 missing=0 extra=0 different=0 misordered=0 before_snapshot=0
PASS  load (3 partition(s)): journal transactions=1674 committed=1430 rolled_back=244 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0
PASS  load (3 partition(s)): 14 not delivered, 71 changed keys, 45 TRUNCATE, 16 tables; schemas tables=16 versions=71 events=186836 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  format: a sink keeps its format: another one is refused by the pipeline, `cdc setup sink` and `cdc snapshot`, and the sink is unchanged; two snapshots in the Debezium format: 214 rows as r, no marker in the table's topic, 4 of them in fdeb.snapshots
PASS  debezium: kafka topics=7 partitions=15 records=174 events=149 tombstones=35 schemas=4 position=0/19A1CA8 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 tombstone_missing=0 tombstone_stray=0 halves=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  debezium: state tables=4 source_rows=53 events=149 rebuilt_rows=53 missing=0 extra=0 different=0
PASS  debezium: events from=0/19999D0 upto=0/19A1CA8 reference_transactions=5 reference_events=149 sink_transactions=5 sink_events=149 missing=0 extra=0 different=0 misordered=0 before_snapshot=0
PASS  debezium: reported: a DELETE without a tombstone, a tombstone without its DELETE, half of a changed key, another key, an unknown schema version, another content, an event twice; a copy written at another time is not
PASS  debezium: an UPDATE that never was is reported by `verifier state` and `verifier events`
PASS  debezium: a sink with a column whose text the format does not keep is refused with exit code 2
PASS  load (3 partition(s)): load seed=1 run=1 sessions=6 transactions=1800 committed=1552 rolled_back=248 failed=20 unknown=0 reconnects=0 ddl=55 seconds=11.2
PASS  load (3 partition(s)): kafka topics=19 partitions=51 records=187027 events=186800 tombstones=500 schemas=71 position=0/450DF40 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 tombstone_missing=0 tombstone_stray=0 halves=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  load (3 partition(s)): state tables=16 source_rows=184280 events=186800 rebuilt_rows=184280 missing=0 extra=0 different=0
PASS  load (3 partition(s)): events from=0/19999D0 upto=0/450DF40 reference_transactions=1426 reference_events=186800 sink_transactions=1426 sink_events=186800 missing=0 extra=0 different=0 misordered=0 before_snapshot=0
PASS  load (3 partition(s)): journal transactions=1674 committed=1426 rolled_back=248 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0
PASS  load (3 partition(s)): 14 not delivered, 69 changed keys, 47 TRUNCATE, 16 tables; schemas tables=16 versions=71 events=186800 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  undamaged: kafka topics=6 partitions=12 records=94 events=92 tombstones=0 schemas=3 position=0/199D470 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 tombstone_missing=0 tombstone_stray=0 halves=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  an event that is in its partition twice is reported: duplicated=1
PASS  an event that is also in another partition is reported: misplaced=1 split=1, as read twice, and as out of order behind the later events of that partition
PASS  an event of an earlier transaction after a later one is reported: misordered=2
PASS  a record whose key is not the key of its event is reported: malformed=1
PASS  a TRUNCATE that is not in every partition is reported: truncate_copies=1
PASS  a copy with another content that was never committed is reported: changed=1 (and not as read twice)
PASS  a transaction that is open is not read past: exit code 2 until the broker ended it
PASS  a schema version that is recorded twice is reported: schema_twice=1
PASS  an event beyond the position the sink recorded is reported: ahead=1
PASS  a position that moved back is reported: position_back=1
PASS  snapshot: run 1 before the slot (640 transactions), run 2 during the snapshot (525 of 636 in the stream), run 3 after it (642); 21972 READ events of 20 tables in 3 partitions, up to 32 chunks a table; the first start began again 0 time(s) for tables that DDL kept changing
PASS  snapshot: kafka topics=31 partitions=87 records=68626 events=68454 tombstones=0 schemas=71 position=0/2E8BF40 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 tombstone_missing=0 tombstone_stray=0 halves=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  snapshot: state tables=28 source_rows=66383 events=68454 rebuilt_rows=66383 missing=0 extra=0 different=0
PASS  snapshot: snapshot tables=20 done=20 reads=21972 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  snapshot: journal transactions=1484 committed=1276 rolled_back=208 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0 before_snapshot=751
PASS  snapshot: journal transactions=740 committed=642 rolled_back=98 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0
PASS  snapshot: events from=0/286A4D8 upto=0/2E8BF40 reference_transactions=642 reference_events=19762 sink_transactions=642 sink_events=19762 missing=0 extra=0 different=0 misordered=0 before_snapshot=0
PASS  snapshot: schemas tables=28 versions=71 events=68454 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  snapshot: `cdc snapshot public.orders accounts` on a Kafka sink: the running pipeline ended as superseded, the next one ended after the first chunk, the third read both tables again (5 SNAPSHOT_BEGIN, 4 SNAPSHOT_END in all); one row in its partition: INSERT:1 READ:0 UPDATE:9 
PASS  snapshot: kafka topics=31 partitions=87 records=146186 events=146004 tombstones=0 schemas=71 position=0/2EA8B28 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 tombstone_missing=0 tombstone_stray=0 halves=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  snapshot: state tables=28 source_rows=66434 events=146004 rebuilt_rows=66434 missing=0 extra=0 different=0
PASS  snapshot: snapshot tables=20 done=20 reads=99465 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  snapshot: events from=0/2EA69D0 upto=0/2EA8B28 reference_transactions=4 reference_events=57 sink_transactions=2 sink_events=52 missing=0 extra=0 different=0 misordered=0 before_snapshot=5
PASS  snapshot: a SNAPSHOT_END that is in one partition only is reported: snapshot_copies=1, and by `verifier snapshot` on the copy: snapshot tables=20 done=20 reads=99465 unpaired=1 mismatch=0 stray=1 repeated=0 early=0 gaps=0
PASS  snapshot: run 1 before the slot (642 transactions), run 2 during the snapshot (527 of 636 in the stream), run 3 after it (641); 21971 READ events of 20 tables in 3 partitions, up to 32 chunks a table; the first start began again 0 time(s) for tables that DDL kept changing
PASS  snapshot: kafka topics=31 partitions=87 records=68609 events=68454 tombstones=404 schemas=71 position=0/2EC3168 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 tombstone_missing=0 tombstone_stray=0 halves=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  snapshot: state tables=28 source_rows=66391 events=68454 rebuilt_rows=66391 missing=0 extra=0 different=0
PASS  snapshot: snapshot tables=20 done=20 reads=21971 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  snapshot: journal transactions=1484 committed=1278 rolled_back=206 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0 before_snapshot=751
PASS  snapshot: journal transactions=740 committed=641 rolled_back=99 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0
PASS  snapshot: events from=0/2891880 upto=0/2EC3168 reference_transactions=641 reference_events=19757 sink_transactions=641 sink_events=19757 missing=0 extra=0 different=0 misordered=0 before_snapshot=0
PASS  snapshot: schemas tables=28 versions=71 events=68454 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  snapshot: `cdc snapshot public.orders accounts` on a Kafka sink: the running pipeline ended as superseded, the next one ended after the first chunk, the third read both tables again (5 SNAPSHOT_BEGIN, 4 SNAPSHOT_END in all); one row in its partition: INSERT:1 READ:0 UPDATE:9 
PASS  snapshot: kafka topics=31 partitions=87 records=145748 events=145598 tombstones=404 schemas=71 position=0/2EDC2C0 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 tombstone_missing=0 tombstone_stray=0 halves=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  snapshot: state tables=28 source_rows=66442 events=145598 rebuilt_rows=66442 missing=0 extra=0 different=0
PASS  snapshot: snapshot tables=20 done=20 reads=99058 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  snapshot: events from=0/2ED8E50 upto=0/2EDC2C0 reference_transactions=4 reference_events=57 sink_transactions=2 sink_events=52 missing=0 extra=0 different=0 misordered=0 before_snapshot=5
PASS  snapshot: a marker that is there twice is reported: duplicated=1
ALL PASS: contract new setup events crash batch one multi load tombstones format debezium damage snapshot dsnapshot
```

`make kafka-faults`:

```text
PASS  crash: the pipeline died at four points and by a signal, and went on each time
PASS  servers: walsender ended, source restarted with 1 transactions open, broker restarted (0 restarts of the pipeline) and killed (0); 2 restarts so far
PASS  down: broker unreachable for 60 s, the pipeline stayed and went on afterwards (4 restarts meanwhile)
PASS  net source: silent both ways, one way each, 300 ms late, 20 kB/s, reset; 10 restarts so far
PASS  net sink: silent both ways, one way each, 300 ms late, 20 kB/s, reset; 13 restarts so far
PASS  two: a second pipeline opened the sink of a pipeline that was frozen; when that one woke up it ended as superseded (exit code 1), and the second went on
PASS  big: 1000000 rows in one transaction while the broker was frozen for 40 s; stored 76 s after the transaction, 3 restarts; peak RSS 88 MB while frozen, 88 MB in all
PASS  load: 26 runs, 4 reconnects of its sessions, 0 transactions with unknown outcome; the pipeline restarted 17 times
PASS  kafka topics=215 partitions=639 records=1109640 events=1108702 tombstones=0 schemas=723 position=0/102DE898 uncommitted=82 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 tombstone_missing=0 tombstone_stray=0 halves=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  state tables=212 source_rows=1088370 events=1108702 rebuilt_rows=1088370 missing=0 extra=0 different=0
PASS  events from=0/19999D0 upto=0/102DE898 reference_transactions=12293 reference_events=1108702 sink_transactions=12293 sink_events=1108702 missing=0 extra=0 different=0 misordered=0 before_snapshot=0
PASS  journal transactions=14340 committed=12292 rolled_back=2048 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0
PASS  schemas tables=212 versions=723 events=1108702 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  snapshot: 212 tables asked for again while the pipeline committed (the request opened the sink 2 time(s)); the pipeline killed and the broker restarted while they were read at 100 kB/s (1 snapshots of a table given up, 0 restarts of the pipeline after the broker's)
PASS  kafka topics=215 partitions=639 records=2399573 events=2397785 tombstones=0 schemas=723 position=0/113FB460 uncommitted=194 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 tombstone_missing=0 tombstone_stray=0 halves=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  snapshot tables=212 done=212 reads=1188560 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  state tables=212 source_rows=1188560 events=2397785 rebuilt_rows=1188560 missing=0 extra=0 different=0
ALL PASS: crash servers down net two big snapshot (format native)
```

`make kafka-cluster`:

```text
PASS  start: three brokers, the topics of the sink with three replicas; the pipeline stores the load
PASS  leader: the leader of a partition of cluster.public.orders killed and started again 3 times (nodes 1 2 3); the pipeline started again 4 times: 4x sink stopped: creating a topic: Admin operation error: OperationTimedOut (Local: Timed out) [None] attempt=N
PASS  coordinator: the coordinator of the pipeline's transactions killed and started again 3 times (nodes 1 3 1); the pipeline started again 1 times: 1x sink stopped: creating a topic: Admin operation error: OperationTimedOut (Local: Timed out) [None] attempt=N
PASS  two: two of three brokers down for 45 s (the sink was at 0/4E864E8); the pipeline started again 3 times meanwhile and went on when they were back: 4x asking for the end of a partition: Meta data fetch error: OperationTimedOut (Local: Timed out) [Some(OperationTimedOut)] attempt=N;1x sink stopped: the sink did not answer `commit` within N s attempt=N;1x sink stopped: committing: Failed to add partition(s) to transaction on broker TxnCoordinator/N: Broker: Unknown topic or partition (after N
PASS  two, after the survivor was restarted: two of three brokers down for 45 s (the sink was at 0/5D88E68); the pipeline started again 3 times meanwhile and went on when they were back: 4x asking for the end of a partition: Meta data fetch error: OperationTimedOut (Local: Timed out) [Some(OperationTimedOut)] attempt=N;1x sink stopped: the sink did not answer `commit` within N s attempt=N
PASS  minisr: with min.insync.replicas=3 and node 1 down the pipeline started again 3 times (the sink was at 0/7022728) and went on when the node was back: 3x opening the sink: Failed to initialize Producer ID: Broker: Producer attempted to update a transaction while another concurrent operation on;1x sink stopped: the sink did not answer `commit` within N s attempt=N
PASS  unsettled: a commit the brokers had accepted and not made readable (the sink read 0/7B9BC30, the slot was at 0/7E6B5E8): the second pipeline waited (3 starts given up) and went on from 0/7E6B5E8 when the markers were written
PASS  rolling: each broker stopped and started in turn, 3 times; the pipeline started again 4 times: 2x sink stopped: creating a topic: cluster.public.load_rN_sN: InvalidReplicationFactor (Broker: Invalid replication factor): N replicas need th;1x sink stopped: creating a topic: cluster.public.load_rN_sN_log: InvalidReplicationFactor (Broker: Invalid replication factor): N replicas nee;1x sink stopped: creating a topic: Admin operation error: OperationTimedOut (Local: Timed out) [None] attempt=N
PASS  load: 50 runs; the pipeline restarted 25 times
PASS  kafka topics=413 partitions=1233 records=213075 events=211351 tombstones=0 schemas=1347 position=0/A2E5D30 uncommitted=535 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 tombstone_missing=0 tombstone_stray=0 halves=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  state tables=410 source_rows=172244 events=211351 rebuilt_rows=172244 missing=0 extra=0 different=0
PASS  events from=0/19999D0 upto=0/A2E5D30 reference_transactions=23541 reference_events=211351 sink_transactions=23541 sink_events=211351 missing=0 extra=0 different=0 misordered=0 before_snapshot=0
PASS  journal transactions=27613 committed=23535 rolled_back=4078 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0
PASS  schemas tables=410 versions=1347 events=211351 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  snapshot: 410 tables asked for again and read with node 1 killed meanwhile (all read before the kill: no; 0 restarts of the pipeline)
PASS  kafka topics=413 partitions=1233 records=587781 events=584417 tombstones=0 schemas=1347 position=0/B9DC100 uncommitted=535 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 tombstone_missing=0 tombstone_stray=0 halves=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  snapshot tables=410 done=410 reads=272245 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  state tables=410 source_rows=272246 events=584417 rebuilt_rows=272246 missing=0 extra=0 different=0
ALL PASS: leader coordinator two minisr unsettled rolling snapshot
```

`make snapshot-faults`:

```text
PASS  reader: a reading connection ended by the server: 1 restarts; snap_a was not read again (20001 rows); snap_b was begun 2 times and has 31135 READ events for 20011 rows; state tables=6 source_rows=40467 events=52152 rebuilt_rows=40467 missing=0 extra=0 different=0
PASS  reader: snapshot tables=6 done=6 reads=51439 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  source: the source restarted: 1 restarts; snap_a was not read again (20001 rows); snap_b was begun 2 times and has 28350 READ events for 19976 rows; state tables=6 source_rows=40415 events=49383 rebuilt_rows=40415 missing=0 extra=0 different=0
PASS  source: snapshot tables=6 done=6 reads=48654 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  down: sink unreachable for 20 s: 5 restarts; snap_a was not read again (20001 rows); snap_b was begun 2 times and has 22803 READ events for 20015 rows; state tables=6 source_rows=40505 events=44085 rebuilt_rows=40505 missing=0 extra=0 different=0
PASS  down: snapshot tables=6 done=6 reads=43107 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  two: a second pipeline during the snapshot: the first ended as superseded (exit code 1); snap_a was not read again (20000 rows); snap_b was begun 2 times and has 22768 READ events for 19984 rows; state tables=6 source_rows=40402 events=43703 rebuilt_rows=40402 missing=0 extra=0 different=0
PASS  two: snapshot tables=6 done=6 reads=43070 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  net: source and sink 300 ms late, then reset: 2 restarts; snap_a was not read again (20001 rows); snap_b was begun 3 times and has 32971 READ events for 19996 rows; state tables=6 source_rows=40610 events=54754 rebuilt_rows=40610 missing=0 extra=0 different=0
PASS  net: snapshot tables=6 done=6 reads=53275 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  long: a transaction open for 60 s: creating the replication slot was given up 6 times and tried again, 1 slots at most meanwhile; state tables=6 source_rows=40730 events=41410 rebuilt_rows=40730 missing=0 extra=0 different=0
PASS  long: snapshot tables=6 done=6 reads=40624 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  long.snapshot: a transaction open for 60 s: starting the snapshot was given up 6 times and tried again, 2 slots at most meanwhile; state tables=6 source_rows=40721 events=41369 rebuilt_rows=40721 missing=0 extra=0 different=0
PASS  long.snapshot: snapshot tables=6 done=6 reads=40623 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
ALL PASS: reader source down two net long
```

`make disk-full`:

```text
PASS  slot: nobody read the slot; `cdc status --max-lag-bytes 8000000` warned after 4 transactions, the server invalidated the slot (max_slot_wal_keep_size=32MB) after 19, and the pipeline refuses to run (exit code 1)
PASS  wal: nobody read the slot; `cdc status --max-lag-bytes 16000000` warned after 8 transactions; after 25 the source's disk was full (9 MB free): PANIC:  could not write to file "pg_wal/xlogtemp.140": No space left on device; the server ended (`cdc status` then: exit code 2); a pipeline started then tried 5 times and did not end; after space was made and the server was started again it stored everything, and the WAL the source keeps for the slot went from 54 MB to 0 MB
PASS  state tables=4 source_rows=130000 events=130000 rebuilt_rows=130000 missing=0 extra=0 different=0
PASS  sink: after 15 transactions the sink's /disk was full (0 MB free); the sink's server did not end; the pipeline started again 5 times and did not end: 5x sink stopped: db error: ERROR: could not extend file "base/N/N": No space left on device; the source kept up to 6 MB of WAL for it; after space was made it stored everything
PASS  state tables=4 source_rows=90000 events=90000 rebuilt_rows=90000 missing=0 extra=0 different=0
PASS  sinkdata: after 13 transactions the sink's /disk was full (0 MB free); the sink's server did not end; the pipeline started again 6 times and did not end: 6x sink stopped: db error: ERROR: could not extend file "base/N/N": No space left on device; the source kept up to 6 MB of WAL for it; after space was made it stored everything
PASS  state tables=4 source_rows=80000 events=80000 rebuilt_rows=80000 missing=0 extra=0 different=0
PASS  sinkdata: the sink's server reported the full disk to the pipeline (SQLSTATE 53100) and went on
PASS  sinkwal: after 20 transactions the sink's /wal was full (0 MB free); the sink's server ended; the pipeline started again 6 times and did not end: 5x error communicating with the server: Connection reset by peer (os error N);1x sink stopped: db error: PANIC: could not write to file "pg_wal/xlogtemp.N": No space left on device; the source kept up to 6 MB of WAL for it; after space was made and the server was started again it stored everything
PASS  state tables=4 source_rows=115000 events=115000 rebuilt_rows=115000 missing=0 extra=0 different=0
PASS  sinkwal: the sink's server ended when it could not write its WAL; the pipeline tried again until the server was started
PASS  broker: after 11 transactions the broker's disk was full (0 MB free); the broker ended; the pipeline started again 4 times and did not end: 3x asking for a topic: Meta data fetch error: BrokerTransportFailure (Local: Broker transport failure) [Some(BrokerTransportFailure)];1x sink stopped: the sink did not answer `commit` within N s; the source kept up to 4 MB of WAL for it; after space was made and the broker was started again it stored everything
PASS  kafka topics=4 partitions=4 records=65000 events=65000 tombstones=0 schemas=1 position=0/343F698 uncommitted=885 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 tombstone_missing=0 tombstone_stray=0 halves=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  state tables=4 source_rows=65000 events=65000 rebuilt_rows=65000 missing=0 extra=0 different=0
ALL PASS: slot wal sink sinkdata sinkwal broker
```

`sh experiments/debezium-compare/records.sh`:

```text
RESULT records tables=9 compared=59 different=0
PASS  the records are those of Debezium but for the differences that are listed
```

CI run 52126400780 (commit `e54a5d9`, documents only): all ten jobs succeeded.

### The 6-hour run (2026-12-27 23:56 – 2026-12-28 06:16)

`BIN=target/rc1-bin HOURS=6 make soak`:

```text
2026-12-27 23:56:33 START hours=6 epoch=6 hard=2 gap=60 load_tx=4000 passed=0 seconds=0
2026-12-28 00:14:44 RESOURCE cycle=1 epoch=1 kind=hard a_rss_mb=16 a_fds=17 a_age_s=974 b_rss_mb=18 b_fds=39 b_age_s=969 slot_a_mb=1 slot_b_mb=1 source_mb=281 sink_mb=461 brokers_mb=501 events_a=236469 topics=31 a_restarts=9 b_restarts=5 a_rows=219172 b_rows=217995
2026-12-28 00:18:12 CYCLE cycle=1 epoch=1 kind=hard seconds=1299 runs=2 online=4 unmade=0 events=a state_a=191080/236469 state_b=191080/236469 kafka_records=430653 duplicated=0 position_back=0 journal_committed=25215 journal_unknown=0 PASS
2026-12-28 00:35:19 RESOURCE cycle=2 epoch=1 kind=hard a_rss_mb=16 a_fds=17 a_age_s=964 b_rss_mb=17 b_fds=38 b_age_s=959 slot_a_mb=0 slot_b_mb=0 source_mb=353 sink_mb=1414 brokers_mb=1300 events_a=659386 topics=47 a_restarts=10 b_restarts=5 a_rows=216371 b_rows=215781
2026-12-28 00:41:58 CYCLE cycle=2 epoch=1 kind=hard seconds=1426 runs=2 online=4 unmade=0 events=b state_a=386824/659386 state_b=386824/659986 kafka_records=1046457 duplicated=0 position_back=0 journal_committed=25074 journal_unknown=0 PASS
2026-12-28 00:59:32 RESOURCE cycle=3 epoch=1 kind=steady a_rss_mb=15 a_fds=17 a_age_s=1256 b_rss_mb=16 b_fds=38 b_age_s=1256 slot_a_mb=5 slot_b_mb=0 source_mb=441 sink_mb=2000 brokers_mb=2403 events_a=1266289 topics=63 a_restarts=9 b_restarts=5 a_rows=233566 b_rows=232766
2026-12-28 01:04:19 CYCLE cycle=3 epoch=1 kind=steady seconds=1341 runs=2 online=4 unmade=0 events=a state_a=579635/1266289 state_b=579635/1267489 kafka_records=1273179 duplicated=0 position_back=0 journal_committed=25105 journal_unknown=0 PASS
2026-12-28 01:30:05 RESOURCE cycle=4 epoch=1 kind=steady a_rss_mb=17 a_fds=17 a_age_s=3091 b_rss_mb=19 b_fds=38 b_age_s=3091 slot_a_mb=0 slot_b_mb=0 source_mb=642 sink_mb=2633 brokers_mb=3121 events_a=1611188 topics=87 a_restarts=17 b_restarts=10 a_rows=578465 b_rows=577665
2026-12-28 01:36:36 CYCLE cycle=4 epoch=1 kind=steady seconds=1937 runs=3 online=4 unmade=0 events=b state_a=856653/1611188 state_b=856653/1612388 kafka_records=1621074 duplicated=0 position_back=0 journal_committed=37772 journal_unknown=0 PASS
2026-12-28 02:02:35 RESOURCE cycle=5 epoch=1 kind=steady a_rss_mb=16 a_fds=17 a_age_s=5040 b_rss_mb=19 b_fds=38 b_age_s=5040 slot_a_mb=0 slot_b_mb=0 source_mb=745 sink_mb=2867 brokers_mb=3862 events_a=1947715 topics=111 a_restarts=26 b_restarts=16 a_rows=914992 b_rows=914192
2026-12-28 02:10:49 CYCLE cycle=5 epoch=1 kind=steady seconds=2053 runs=3 online=4 unmade=0 events=a state_a=1125369/1947715 state_b=1125369/1948915 kafka_records=1960629 duplicated=0 position_back=0 journal_committed=37720 journal_unknown=0 PASS
2026-12-28 02:45:13 RESOURCE cycle=6 epoch=1 kind=steady a_rss_mb=16 a_fds=17 a_age_s=7598 b_rss_mb=17 b_fds=38 b_age_s=7598 slot_a_mb=0 slot_b_mb=0 source_mb=979 sink_mb=4094 brokers_mb=4816 events_a=2402259 topics=143 a_restarts=35 b_restarts=21 a_rows=1369536 b_rows=1368736
2026-12-28 02:56:13 CYCLE cycle=6 epoch=1 kind=steady seconds=2724 runs=4 online=4 unmade=0 events=b state_a=1488607/2402259 state_b=1488607/2403459 kafka_records=2419285 duplicated=0 position_back=0 journal_committed=50560 journal_unknown=0 PASS
2026-12-28 03:14:31 RESOURCE cycle=7 epoch=2 kind=hard a_rss_mb=26 a_fds=17 a_age_s=981 b_rss_mb=29 b_fds=39 b_age_s=976 slot_a_mb=0 slot_b_mb=0 source_mb=262 sink_mb=452 brokers_mb=489 events_a=220539 topics=31 a_restarts=9 b_restarts=5 a_rows=203096 b_rows=202127
2026-12-28 03:17:49 CYCLE cycle=7 epoch=2 kind=hard seconds=1296 runs=2 online=4 unmade=0 events=a state_a=175073/220539 state_b=175073/220539 kafka_records=396234 duplicated=0 position_back=0 journal_committed=25055 journal_unknown=0 PASS
2026-12-28 03:35:08 RESOURCE cycle=8 epoch=2 kind=hard a_rss_mb=22 a_fds=17 a_age_s=976 b_rss_mb=26 b_fds=38 b_age_s=971 slot_a_mb=0 slot_b_mb=0 source_mb=352 sink_mb=1409 brokers_mb=1281 events_a=630383 topics=47 a_restarts=10 b_restarts=5 a_rows=221073 b_rows=219231
2026-12-28 03:41:33 CYCLE cycle=8 epoch=2 kind=hard seconds=1424 runs=2 online=4 unmade=0 events=b state_a=372808/630383 state_b=372808/630983 kafka_records=1001830 duplicated=0 position_back=0 journal_committed=25231 journal_unknown=0 PASS
2026-12-28 03:58:53 RESOURCE cycle=9 epoch=2 kind=steady a_rss_mb=16 a_fds=17 a_age_s=1235 b_rss_mb=19 b_fds=40 b_age_s=1235 slot_a_mb=0 slot_b_mb=0 source_mb=440 sink_mb=1944 brokers_mb=2379 events_a=1223665 topics=63 a_restarts=9 b_restarts=5 a_rows=235203 b_rows=234203
2026-12-28 04:03:31 CYCLE cycle=9 epoch=2 kind=steady seconds=1318 runs=2 online=4 unmade=0 events=a state_a=565373/1223665 state_b=565373/1225065 kafka_records=1231179 duplicated=0 position_back=0 journal_committed=25202 journal_unknown=0 PASS
2026-12-28 04:29:10 RESOURCE cycle=10 epoch=2 kind=steady a_rss_mb=17 a_fds=17 a_age_s=3052 b_rss_mb=20 b_fds=39 b_age_s=3052 slot_a_mb=0 slot_b_mb=0 source_mb=638 sink_mb=2642 brokers_mb=3088 events_a=1561198 topics=87 a_restarts=17 b_restarts=10 a_rows=572736 b_rows=571736
2026-12-28 04:35:38 CYCLE cycle=10 epoch=2 kind=steady seconds=1927 runs=3 online=4 unmade=0 events=b state_a=834991/1561198 state_b=834991/1562598 kafka_records=1571782 duplicated=0 position_back=0 journal_committed=37821 journal_unknown=0 PASS
2026-12-28 05:01:15 RESOURCE cycle=11 epoch=2 kind=steady a_rss_mb=17 a_fds=17 a_age_s=4977 b_rss_mb=20 b_fds=38 b_age_s=4977 slot_a_mb=0 slot_b_mb=0 source_mb=733 sink_mb=2871 brokers_mb=3832 events_a=1900303 topics=111 a_restarts=26 b_restarts=15 a_rows=911841 b_rows=910841
2026-12-28 05:09:28 CYCLE cycle=11 epoch=2 kind=steady seconds=2029 runs=3 online=4 unmade=0 events=a state_a=1105579/1900303 state_b=1105579/1901703 kafka_records=1913729 duplicated=0 position_back=0 journal_committed=37862 journal_unknown=0 PASS
2026-12-28 05:43:52 RESOURCE cycle=12 epoch=2 kind=steady a_rss_mb=15 a_fds=17 a_age_s=7534 b_rss_mb=17 b_fds=38 b_age_s=7534 slot_a_mb=0 slot_b_mb=0 source_mb=985 sink_mb=4084 brokers_mb=4789 events_a=2355338 topics=143 a_restarts=35 b_restarts=20 a_rows=1366876 b_rows=1365876
2026-12-28 05:54:47 CYCLE cycle=12 epoch=2 kind=steady seconds=2719 runs=4 online=4 unmade=0 events=b state_a=1470526/2355338 state_b=1470526/2356738 kafka_records=2372502 duplicated=0 position_back=0 journal_committed=50306 journal_unknown=0 PASS
2026-12-28 06:12:59 RESOURCE cycle=13 epoch=3 kind=hard a_rss_mb=24 a_fds=17 a_age_s=970 b_rss_mb=28 b_fds=39 b_age_s=965 slot_a_mb=0 slot_b_mb=0 source_mb=283 sink_mb=473 brokers_mb=516 events_a=234607 topics=31 a_restarts=10 b_restarts=5 a_rows=215153 b_rows=214452
2026-12-28 06:16:27 CYCLE cycle=13 epoch=3 kind=hard seconds=1299 runs=2 online=4 unmade=0 events=a state_a=189214/234607 state_b=189214/234607 kafka_records=425828 duplicated=0 position_back=0 journal_committed=25182 journal_unknown=0 PASS
2026-12-28 06:16:27 END passed=13 seconds=22792
```

CI run 52172764645 (the record of the 6-hour run): all ten jobs succeeded.

### The 72-hour run (2026-12-28 06:16 – 2026-12-30 23:59, continuing the 13 cycles of the 6-hour run)

`BIN=target/rc1-bin HOURS=72 make soak`. SHA-256 of the binaries (`1.0.0-rc.1`, commit `0f3ab4d`):

```text
041290b28de21af3f950de54d3976672bb48ec1fb9eb57ec31ae352d76d81ab0  cdc
1998417a8aa6835d0a1e4cfed44b0f67d66df6c3d6d3a11b6b5d3ac2b1947450  producer
0f5b704254e09ce1e35a5c216be6f344594f649ce019fbada7be051e4f34b4e1  verifier
```

```text
2026-12-28 06:16:45 START hours=72 epoch=6 hard=2 gap=60 load_tx=4000 passed=13 seconds=22792
2026-12-28 06:34:51 RESOURCE cycle=14 epoch=4 kind=hard a_rss_mb=23 a_fds=17 a_age_s=976 b_rss_mb=27 b_fds=39 b_age_s=971 slot_a_mb=1 slot_b_mb=1 source_mb=262 sink_mb=457 brokers_mb=495 events_a=230827 topics=31 a_restarts=10 b_restarts=5 a_rows=210764 b_rows=209783
2026-12-28 06:38:13 CYCLE cycle=14 epoch=4 kind=hard seconds=1288 runs=2 online=4 unmade=0 events=b state_a=185436/230827 state_b=185436/230827 kafka_records=418992 duplicated=0 position_back=0 journal_committed=25183 journal_unknown=0 PASS
2026-12-28 06:55:42 RESOURCE cycle=15 epoch=4 kind=hard a_rss_mb=17 a_fds=17 a_age_s=987 b_rss_mb=19 b_fds=38 b_age_s=981 slot_a_mb=0 slot_b_mb=0 source_mb=346 sink_mb=1054 brokers_mb=1260 events_a=632227 topics=47 a_restarts=10 b_restarts=5 a_rows=202381 b_rows=201336
2026-12-28 07:01:57 CYCLE cycle=15 epoch=4 kind=hard seconds=1424 runs=2 online=4 unmade=0 events=a state_a=365625/632227 state_b=365625/632827 kafka_records=995208 duplicated=0 position_back=0 journal_committed=25111 journal_unknown=0 PASS
2026-12-28 07:19:19 RESOURCE cycle=16 epoch=4 kind=steady a_rss_mb=16 a_fds=17 a_age_s=1234 b_rss_mb=19 b_fds=38 b_age_s=1234 slot_a_mb=0 slot_b_mb=0 source_mb=432 sink_mb=2197 brokers_mb=2317 events_a=1217032 topics=63 a_restarts=8 b_restarts=5 a_rows=234732 b_rows=233532
2026-12-28 07:23:55 CYCLE cycle=16 epoch=4 kind=steady seconds=1318 runs=2 online=4 unmade=0 events=b state_a=558471/1217032 state_b=558471/1218232 kafka_records=1223986 duplicated=0 position_back=0 journal_committed=25141 journal_unknown=0 PASS
2026-12-28 07:49:44 RESOURCE cycle=17 epoch=4 kind=steady a_rss_mb=16 a_fds=17 a_age_s=3059 b_rss_mb=19 b_fds=39 b_age_s=3059 slot_a_mb=0 slot_b_mb=0 source_mb=614 sink_mb=2196 brokers_mb=3016 events_a=1550524 topics=87 a_restarts=17 b_restarts=10 a_rows=568224 b_rows=567024
2026-12-28 07:56:03 CYCLE cycle=17 epoch=4 kind=steady seconds=1928 runs=3 online=4 unmade=0 events=a state_a=823654/1550524 state_b=823654/1551724 kafka_records=1560592 duplicated=0 position_back=0 journal_committed=37760 journal_unknown=1 PASS
2026-12-28 08:22:08 RESOURCE cycle=18 epoch=4 kind=steady a_rss_mb=15 a_fds=17 a_age_s=5003 b_rss_mb=19 b_fds=38 b_age_s=5003 slot_a_mb=0 slot_b_mb=0 source_mb=748 sink_mb=3316 brokers_mb=3757 events_a=1885746 topics=111 a_restarts=26 b_restarts=15 a_rows=903446 b_rows=902246
2026-12-28 08:30:09 CYCLE cycle=18 epoch=4 kind=steady seconds=2046 runs=3 online=4 unmade=0 events=b state_a=1090887/1885746 state_b=1090887/1886946 kafka_records=1898962 duplicated=0 position_back=0 journal_committed=37754 journal_unknown=0 PASS
2026-12-28 08:56:09 RESOURCE cycle=19 epoch=4 kind=steady a_rss_mb=14 a_fds=17 a_age_s=7044 b_rss_mb=17 b_fds=38 b_age_s=7044 slot_a_mb=0 slot_b_mb=0 source_mb=828 sink_mb=3406 brokers_mb=4469 events_a=2221532 topics=135 a_restarts=34 b_restarts=20 a_rows=1239232 b_rows=1238032
2026-12-28 09:06:18 CYCLE cycle=19 epoch=4 kind=steady seconds=2168 runs=3 online=4 unmade=0 events=a state_a=1358156/2221532 state_b=1358156/2222732 kafka_records=2237848 duplicated=0 position_back=0 journal_committed=37851 journal_unknown=0 PASS
2026-12-28 09:24:42 RESOURCE cycle=20 epoch=5 kind=hard a_rss_mb=25 a_fds=17 a_age_s=992 b_rss_mb=29 b_fds=39 b_age_s=987 slot_a_mb=0 slot_b_mb=0 source_mb=283 sink_mb=476 brokers_mb=519 events_a=236983 topics=31 a_restarts=10 b_restarts=5 a_rows=217185 b_rows=216019
2026-12-28 09:28:09 CYCLE cycle=20 epoch=5 kind=hard seconds=1310 runs=2 online=4 unmade=0 events=b state_a=191459/236983 state_b=191459/236983 kafka_records=429429 duplicated=0 position_back=0 journal_committed=25061 journal_unknown=0 PASS
2026-12-28 09:45:28 RESOURCE cycle=21 epoch=5 kind=hard a_rss_mb=19 a_fds=17 a_age_s=977 b_rss_mb=26 b_fds=38 b_age_s=972 slot_a_mb=0 slot_b_mb=0 source_mb=350 sink_mb=1122 brokers_mb=1296 events_a=640263 topics=47 a_restarts=9 b_restarts=5 a_rows=200995 b_rows=199464
2026-12-28 09:51:48 CYCLE cycle=21 epoch=5 kind=hard seconds=1419 runs=2 online=4 unmade=0 events=a state_a=367686/640263 state_b=367686/641063 kafka_records=1006523 duplicated=0 position_back=0 journal_committed=25177 journal_unknown=0 PASS
2026-12-28 10:09:12 RESOURCE cycle=22 epoch=5 kind=steady a_rss_mb=16 a_fds=17 a_age_s=1239 b_rss_mb=19 b_fds=40 b_age_s=1239 slot_a_mb=0 slot_b_mb=0 source_mb=436 sink_mb=2254 brokers_mb=2383 events_a=1223342 topics=63 a_restarts=8 b_restarts=5 a_rows=230283 b_rows=229283
2026-12-28 10:13:54 CYCLE cycle=22 epoch=5 kind=steady seconds=1326 runs=2 online=4 unmade=0 events=b state_a=555334/1223342 state_b=555334/1224942 kafka_records=1231036 duplicated=0 position_back=0 journal_committed=25211 journal_unknown=0 PASS
2026-12-28 10:39:48 RESOURCE cycle=23 epoch=5 kind=steady a_rss_mb=17 a_fds=17 a_age_s=3074 b_rss_mb=19 b_fds=39 b_age_s=3074 slot_a_mb=0 slot_b_mb=0 source_mb=626 sink_mb=2277 brokers_mb=3108 events_a=1576203 topics=87 a_restarts=16 b_restarts=10 a_rows=583144 b_rows=582144
2026-12-28 10:46:14 CYCLE cycle=23 epoch=5 kind=steady seconds=1940 runs=3 online=4 unmade=0 events=a state_a=840055/1576203 state_b=840055/1577803 kafka_records=1586819 duplicated=0 position_back=0 journal_committed=37796 journal_unknown=0 PASS
2026-12-28 11:11:57 RESOURCE cycle=24 epoch=5 kind=steady a_rss_mb=17 a_fds=17 a_age_s=5003 b_rss_mb=19 b_fds=38 b_age_s=5003 slot_a_mb=0 slot_b_mb=0 source_mb=742 sink_mb=3437 brokers_mb=3857 events_a=1915345 topics=111 a_restarts=25 b_restarts=15 a_rows=922286 b_rows=921286
2026-12-28 11:20:08 CYCLE cycle=24 epoch=5 kind=steady seconds=2034 runs=3 online=4 unmade=0 events=b state_a=1110790/1915345 state_b=1110790/1916945 kafka_records=1928913 duplicated=0 position_back=0 journal_committed=37884 journal_unknown=0 PASS
2026-12-28 11:54:43 RESOURCE cycle=25 epoch=5 kind=steady a_rss_mb=17 a_fds=17 a_age_s=7569 b_rss_mb=20 b_fds=40 b_age_s=7569 slot_a_mb=0 slot_b_mb=0 source_mb=964 sink_mb=3575 brokers_mb=4823 events_a=2367569 topics=143 a_restarts=33 b_restarts=20 a_rows=1374510 b_rows=1373510
2026-12-28 12:05:41 CYCLE cycle=25 epoch=5 kind=steady seconds=2733 runs=4 online=4 unmade=0 events=a state_a=1472752/2367569 state_b=1472752/2369169 kafka_records=2384915 duplicated=0 position_back=0 journal_committed=50229 journal_unknown=0 PASS
2026-12-28 12:24:05 RESOURCE cycle=26 epoch=6 kind=hard a_rss_mb=24 a_fds=17 a_age_s=984 b_rss_mb=29 b_fds=38 b_age_s=979 slot_a_mb=1 slot_b_mb=1 source_mb=280 sink_mb=458 brokers_mb=495 events_a=227242 topics=31 a_restarts=12 b_restarts=5 a_rows=210953 b_rows=209936
2026-12-28 12:27:29 CYCLE cycle=26 epoch=6 kind=hard seconds=1308 runs=2 online=4 unmade=0 events=b state_a=182356/227242 state_b=182356/227242 kafka_records=412923 duplicated=0 position_back=0 journal_committed=25223 journal_unknown=0 PASS
2026-12-28 12:44:48 RESOURCE cycle=27 epoch=6 kind=hard a_rss_mb=19 a_fds=17 a_age_s=975 b_rss_mb=28 b_fds=39 b_age_s=970 slot_a_mb=0 slot_b_mb=0 source_mb=353 sink_mb=1110 brokers_mb=1275 events_a=631836 topics=47 a_restarts=11 b_restarts=5 a_rows=209239 b_rows=207874
2026-12-28 12:51:05 CYCLE cycle=27 epoch=6 kind=hard seconds=1416 runs=2 online=4 unmade=0 events=a state_a=368935/631836 state_b=368935/632436 kafka_records=999026 duplicated=0 position_back=0 journal_committed=25218 journal_unknown=0 PASS
2026-12-28 13:08:29 RESOURCE cycle=28 epoch=6 kind=steady a_rss_mb=16 a_fds=17 a_age_s=1238 b_rss_mb=19 b_fds=38 b_age_s=1238 slot_a_mb=0 slot_b_mb=0 source_mb=420 sink_mb=2257 brokers_mb=2338 events_a=1206516 topics=63 a_restarts=9 b_restarts=5 a_rows=220882 b_rows=220082
2026-12-28 13:13:07 CYCLE cycle=28 epoch=6 kind=steady seconds=1322 runs=2 online=4 unmade=0 events=b state_a=548367/1206516 state_b=548367/1207916 kafka_records=1214214 duplicated=0 position_back=0 journal_committed=25175 journal_unknown=0 PASS
2026-12-28 13:38:47 RESOURCE cycle=29 epoch=6 kind=steady a_rss_mb=16 a_fds=17 a_age_s=3055 b_rss_mb=19 b_fds=40 b_age_s=3055 slot_a_mb=0 slot_b_mb=0 source_mb=639 sink_mb=2252 brokers_mb=3061 events_a=1549693 topics=87 a_restarts=18 b_restarts=10 a_rows=564059 b_rows=563259
2026-12-28 13:45:07 CYCLE cycle=29 epoch=6 kind=steady seconds=1920 runs=3 online=4 unmade=0 events=a state_a=823429/1549693 state_b=823429/1551093 kafka_records=1560433 duplicated=0 position_back=0 journal_committed=37770 journal_unknown=0 PASS
2026-12-28 14:11:06 RESOURCE cycle=30 epoch=6 kind=steady a_rss_mb=17 a_fds=17 a_age_s=4994 b_rss_mb=19 b_fds=38 b_age_s=4994 slot_a_mb=0 slot_b_mb=0 source_mb=777 sink_mb=3428 brokers_mb=3820 events_a=1895909 topics=111 a_restarts=27 b_restarts=15 a_rows=910275 b_rows=909475
2026-12-28 14:19:14 CYCLE cycle=30 epoch=6 kind=steady seconds=2047 runs=3 online=4 unmade=0 events=b state_a=1101506/1895909 state_b=1101506/1897309 kafka_records=1909609 duplicated=0 position_back=0 journal_committed=37663 journal_unknown=0 PASS
2026-12-28 14:53:37 RESOURCE cycle=31 epoch=6 kind=steady a_rss_mb=15 a_fds=17 a_age_s=7544 b_rss_mb=17 b_fds=39 b_age_s=7544 slot_a_mb=0 slot_b_mb=0 source_mb=966 sink_mb=3534 brokers_mb=4769 events_a=2342627 topics=143 a_restarts=36 b_restarts=20 a_rows=1356993 b_rows=1356193
2026-12-28 15:04:40 CYCLE cycle=31 epoch=6 kind=steady seconds=2726 runs=4 online=4 unmade=0 events=a state_a=1457734/2342627 state_b=1457734/2344027 kafka_records=2360193 duplicated=0 position_back=0 journal_committed=50254 journal_unknown=0 PASS
2026-12-28 15:22:53 RESOURCE cycle=32 epoch=7 kind=hard a_rss_mb=26 a_fds=17 a_age_s=976 b_rss_mb=29 b_fds=38 b_age_s=971 slot_a_mb=0 slot_b_mb=0 source_mb=279 sink_mb=455 brokers_mb=496 events_a=225508 topics=31 a_restarts=10 b_restarts=5 a_rows=207673 b_rows=206927
2026-12-28 15:26:13 CYCLE cycle=32 epoch=7 kind=hard seconds=1293 runs=2 online=4 unmade=0 events=b state_a=180197/225508 state_b=180197/225508 kafka_records=407310 duplicated=0 position_back=0 journal_committed=25205 journal_unknown=0 PASS
2026-12-28 15:43:45 RESOURCE cycle=33 epoch=7 kind=hard a_rss_mb=19 a_fds=17 a_age_s=990 b_rss_mb=28 b_fds=39 b_age_s=985 slot_a_mb=0 slot_b_mb=0 source_mb=349 sink_mb=1074 brokers_mb=1276 events_a=633825 topics=47 a_restarts=8 b_restarts=6 a_rows=215760 b_rows=214714
2026-12-28 15:50:04 CYCLE cycle=33 epoch=7 kind=hard seconds=1431 runs=2 online=4 unmade=0 events=a state_a=372839/633825 state_b=372839/634425 kafka_records=1005763 duplicated=0 position_back=0 journal_committed=25190 journal_unknown=0 PASS
2026-12-28 16:07:11 RESOURCE cycle=34 epoch=7 kind=steady a_rss_mb=15 a_fds=17 a_age_s=1219 b_rss_mb=17 b_fds=39 b_age_s=1219 slot_a_mb=0 slot_b_mb=0 source_mb=432 sink_mb=2286 brokers_mb=2350 events_a=1227963 topics=63 a_restarts=8 b_restarts=5 a_rows=235204 b_rows=234204
2026-12-28 16:11:51 CYCLE cycle=34 epoch=7 kind=steady seconds=1307 runs=2 online=4 unmade=0 events=b state_a=567686/1227963 state_b=567686/1229163 kafka_records=1235267 duplicated=0 position_back=0 journal_committed=25133 journal_unknown=0 PASS
2026-12-28 16:37:35 RESOURCE cycle=35 epoch=7 kind=steady a_rss_mb=15 a_fds=17 a_age_s=3042 b_rss_mb=17 b_fds=39 b_age_s=3042 slot_a_mb=0 slot_b_mb=0 source_mb=618 sink_mb=2231 brokers_mb=3052 events_a=1566627 topics=87 a_restarts=17 b_restarts=10 a_rows=573868 b_rows=572868
2026-12-28 16:44:00 CYCLE cycle=35 epoch=7 kind=steady seconds=1929 runs=3 online=4 unmade=0 events=a state_a=838693/1566627 state_b=838693/1567827 kafka_records=1576805 duplicated=0 position_back=0 journal_committed=37612 journal_unknown=0 PASS
2026-12-28 17:09:49 RESOURCE cycle=36 epoch=7 kind=steady a_rss_mb=15 a_fds=17 a_age_s=4976 b_rss_mb=18 b_fds=39 b_age_s=4976 slot_a_mb=0 slot_b_mb=0 source_mb=728 sink_mb=3363 brokers_mb=3811 events_a=1913264 topics=111 a_restarts=25 b_restarts=16 a_rows=920505 b_rows=919505
2026-12-28 17:17:59 CYCLE cycle=36 epoch=7 kind=steady seconds=2039 runs=3 online=4 unmade=0 events=b state_a=1117418/1913264 state_b=1117418/1914464 kafka_records=1926294 duplicated=0 position_back=0 journal_committed=37751 journal_unknown=0 PASS
2026-12-28 17:52:25 RESOURCE cycle=37 epoch=7 kind=steady a_rss_mb=15 a_fds=17 a_age_s=7532 b_rss_mb=17 b_fds=38 b_age_s=7532 slot_a_mb=0 slot_b_mb=0 source_mb=989 sink_mb=3506 brokers_mb=4760 events_a=2353497 topics=143 a_restarts=34 b_restarts=21 a_rows=1360738 b_rows=1359738
2026-12-28 18:03:35 CYCLE cycle=37 epoch=7 kind=steady seconds=2736 runs=4 online=4 unmade=0 events=a state_a=1467191/2353497 state_b=1467191/2354697 kafka_records=2370465 duplicated=0 position_back=0 journal_committed=50380 journal_unknown=0 PASS
2026-12-28 18:22:00 RESOURCE cycle=38 epoch=8 kind=hard a_rss_mb=25 a_fds=17 a_age_s=982 b_rss_mb=30 b_fds=38 b_age_s=977 slot_a_mb=1 slot_b_mb=1 source_mb=283 sink_mb=476 brokers_mb=516 events_a=231966 topics=31 a_restarts=10 b_restarts=5 a_rows=212718 b_rows=211992
2026-12-28 18:25:33 CYCLE cycle=38 epoch=8 kind=hard seconds=1318 runs=2 online=4 unmade=0 events=b state_a=186672/231966 state_b=186672/231966 kafka_records=425306 duplicated=0 position_back=0 journal_committed=25180 journal_unknown=0 PASS
2026-12-28 18:43:02 RESOURCE cycle=39 epoch=8 kind=hard a_rss_mb=16 a_fds=17 a_age_s=985 b_rss_mb=19 b_fds=38 b_age_s=980 slot_a_mb=0 slot_b_mb=0 source_mb=371 sink_mb=1095 brokers_mb=1326 events_a=648895 topics=47 a_restarts=10 b_restarts=5 a_rows=214125 b_rows=213328
2026-12-28 18:49:35 CYCLE cycle=39 epoch=8 kind=hard seconds=1442 runs=2 online=4 unmade=0 events=a state_a=381088/648895 state_b=381088/650495 kafka_records=1030902 duplicated=0 position_back=0 journal_committed=25210 journal_unknown=1 PASS
2026-12-28 19:06:56 RESOURCE cycle=40 epoch=8 kind=steady a_rss_mb=16 a_fds=17 a_age_s=1240 b_rss_mb=19 b_fds=38 b_age_s=1240 slot_a_mb=0 slot_b_mb=0 source_mb=442 sink_mb=2370 brokers_mb=2430 events_a=1253349 topics=63 a_restarts=8 b_restarts=5 a_rows=236871 b_rows=236071
2026-12-28 19:11:40 CYCLE cycle=40 epoch=8 kind=steady seconds=1324 runs=2 online=4 unmade=0 events=b state_a=577738/1253349 state_b=577738/1255349 kafka_records=1261319 duplicated=0 position_back=0 journal_committed=25027 journal_unknown=0 PASS
2026-12-28 19:37:27 RESOURCE cycle=41 epoch=8 kind=steady a_rss_mb=17 a_fds=17 a_age_s=3071 b_rss_mb=20 b_fds=38 b_age_s=3071 slot_a_mb=0 slot_b_mb=0 source_mb=639 sink_mb=2302 brokers_mb=3132 events_a=1585829 topics=87 a_restarts=18 b_restarts=10 a_rows=569351 b_rows=568551
2026-12-28 19:44:03 CYCLE cycle=41 epoch=8 kind=steady seconds=1943 runs=3 online=4 unmade=0 events=a state_a=842323/1585829 state_b=842323/1587829 kafka_records=1596869 duplicated=0 position_back=0 journal_committed=37603 journal_unknown=0 PASS
2026-12-28 20:09:52 RESOURCE cycle=42 epoch=8 kind=steady a_rss_mb=17 a_fds=17 a_age_s=5015 b_rss_mb=20 b_fds=38 b_age_s=5015 slot_a_mb=0 slot_b_mb=0 source_mb=740 sink_mb=3425 brokers_mb=3865 events_a=1918649 topics=111 a_restarts=28 b_restarts=17 a_rows=902171 b_rows=901371
2026-12-28 20:18:08 CYCLE cycle=42 epoch=8 kind=steady seconds=2045 runs=3 online=4 unmade=0 events=b state_a=1107334/1918649 state_b=1107334/1920649 kafka_records=1932687 duplicated=0 position_back=0 journal_committed=37754 journal_unknown=0 PASS
2026-12-28 20:52:32 RESOURCE cycle=43 epoch=8 kind=steady a_rss_mb=14 a_fds=17 a_age_s=7575 b_rss_mb=17 b_fds=38 b_age_s=7575 slot_a_mb=0 slot_b_mb=0 source_mb=980 sink_mb=3585 brokers_mb=4850 events_a=2380791 topics=143 a_restarts=36 b_restarts=22 a_rows=1364313 b_rows=1363513
2026-12-28 21:03:48 CYCLE cycle=43 epoch=8 kind=steady seconds=2740 runs=4 online=4 unmade=0 events=a state_a=1478899/2380791 state_b=1478899/2382791 kafka_records=2398659 duplicated=0 position_back=0 journal_committed=50340 journal_unknown=0 PASS
2026-12-28 21:21:58 RESOURCE cycle=44 epoch=9 kind=hard a_rss_mb=24 a_fds=17 a_age_s=974 b_rss_mb=29 b_fds=39 b_age_s=969 slot_a_mb=1 slot_b_mb=1 source_mb=279 sink_mb=462 brokers_mb=505 events_a=223964 topics=31 a_restarts=10 b_restarts=5 a_rows=207837 b_rows=206511
2026-12-28 21:25:19 CYCLE cycle=44 epoch=9 kind=hard seconds=1291 runs=2 online=4 unmade=0 events=b state_a=178597/223964 state_b=178597/223964 kafka_records=404162 duplicated=0 position_back=0 journal_committed=25133 journal_unknown=0 PASS
2026-12-28 21:42:40 RESOURCE cycle=45 epoch=9 kind=hard a_rss_mb=16 a_fds=17 a_age_s=979 b_rss_mb=20 b_fds=39 b_age_s=974 slot_a_mb=0 slot_b_mb=0 source_mb=351 sink_mb=1128 brokers_mb=1281 events_a=625164 topics=47 a_restarts=8 b_restarts=7 a_rows=211038 b_rows=210207
2026-12-28 21:49:04 CYCLE cycle=45 epoch=9 kind=hard seconds=1425 runs=2 online=4 unmade=0 events=a state_a=365075/625164 state_b=365075/625964 kafka_records=988773 duplicated=0 position_back=0 journal_committed=25288 journal_unknown=0 PASS
2026-12-28 22:06:16 RESOURCE cycle=46 epoch=9 kind=steady a_rss_mb=16 a_fds=17 a_age_s=1229 b_rss_mb=19 b_fds=38 b_age_s=1229 slot_a_mb=0 slot_b_mb=0 source_mb=453 sink_mb=2273 brokers_mb=2361 events_a=1209862 topics=63 a_restarts=8 b_restarts=5 a_rows=234677 b_rows=233877
2026-12-28 22:10:59 CYCLE cycle=46 epoch=9 kind=steady seconds=1315 runs=2 online=4 unmade=0 events=b state_a=557552/1209862 state_b=557552/1211662 kafka_records=1217764 duplicated=0 position_back=0 journal_committed=25240 journal_unknown=0 PASS
2026-12-28 22:36:55 RESOURCE cycle=47 epoch=9 kind=steady a_rss_mb=16 a_fds=17 a_age_s=3067 b_rss_mb=19 b_fds=39 b_age_s=3067 slot_a_mb=0 slot_b_mb=0 source_mb=623 sink_mb=2238 brokers_mb=3060 events_a=1544655 topics=87 a_restarts=17 b_restarts=10 a_rows=569470 b_rows=568670
2026-12-28 22:43:18 CYCLE cycle=47 epoch=9 kind=steady seconds=1939 runs=3 online=4 unmade=0 events=a state_a=824349/1544655 state_b=824349/1546455 kafka_records=1555381 duplicated=0 position_back=0 journal_committed=37568 journal_unknown=0 PASS
2026-12-28 23:09:19 RESOURCE cycle=48 epoch=9 kind=steady a_rss_mb=16 a_fds=17 a_age_s=5011 b_rss_mb=18 b_fds=38 b_age_s=5011 slot_a_mb=4 slot_b_mb=4 source_mb=741 sink_mb=3380 brokers_mb=3820 events_a=1889154 topics=111 a_restarts=26 b_restarts=15 a_rows=913969 b_rows=913169
2026-12-28 23:17:38 CYCLE cycle=48 epoch=9 kind=steady seconds=2060 runs=3 online=4 unmade=0 events=b state_a=1100481/1889154 state_b=1100481/1890954 kafka_records=1902738 duplicated=0 position_back=0 journal_committed=37669 journal_unknown=0 PASS
2026-12-28 23:52:02 RESOURCE cycle=49 epoch=9 kind=steady a_rss_mb=16 a_fds=17 a_age_s=7574 b_rss_mb=18 b_fds=39 b_age_s=7574 slot_a_mb=0 slot_b_mb=0 source_mb=944 sink_mb=3520 brokers_mb=4775 events_a=2337640 topics=143 a_restarts=35 b_restarts=20 a_rows=1362455 b_rows=1361655
2026-12-29 00:03:00 CYCLE cycle=49 epoch=9 kind=steady seconds=2721 runs=4 online=4 unmade=0 events=a state_a=1458048/2337640 state_b=1458048/2339440 kafka_records=2355310 duplicated=0 position_back=0 journal_committed=50315 journal_unknown=0 PASS
2026-12-29 00:21:10 RESOURCE cycle=50 epoch=10 kind=hard a_rss_mb=25 a_fds=17 a_age_s=975 b_rss_mb=29 b_fds=38 b_age_s=970 slot_a_mb=0 slot_b_mb=0 source_mb=284 sink_mb=478 brokers_mb=515 events_a=230533 topics=31 a_restarts=10 b_restarts=5 a_rows=211924 b_rows=211169
2026-12-29 00:24:37 CYCLE cycle=50 epoch=10 kind=hard seconds=1297 runs=2 online=4 unmade=0 events=b state_a=184663/230533 state_b=184663/230533 kafka_records=418110 duplicated=0 position_back=0 journal_committed=25210 journal_unknown=0 PASS
2026-12-29 00:42:01 RESOURCE cycle=51 epoch=10 kind=hard a_rss_mb=17 a_fds=17 a_age_s=981 b_rss_mb=18 b_fds=38 b_age_s=976 slot_a_mb=0 slot_b_mb=0 source_mb=372 sink_mb=1128 brokers_mb=1315 events_a=646766 topics=47 a_restarts=10 b_restarts=5 a_rows=216673 b_rows=215560
2026-12-29 00:48:30 CYCLE cycle=51 epoch=10 kind=hard seconds=1433 runs=2 online=4 unmade=0 events=a state_a=380046/646766 state_b=380046/647366 kafka_records=1026082 duplicated=0 position_back=0 journal_committed=25123 journal_unknown=0 PASS
2026-12-29 01:05:53 RESOURCE cycle=52 epoch=10 kind=steady a_rss_mb=16 a_fds=17 a_age_s=1242 b_rss_mb=19 b_fds=39 b_age_s=1242 slot_a_mb=0 slot_b_mb=0 source_mb=463 sink_mb=2348 brokers_mb=2442 events_a=1267344 topics=63 a_restarts=8 b_restarts=5 a_rows=255076 b_rows=254276
2026-12-29 01:10:40 CYCLE cycle=52 epoch=10 kind=steady seconds=1330 runs=2 online=4 unmade=0 events=b state_a=593921/1267344 state_b=593921/1268544 kafka_records=1274680 duplicated=0 position_back=0 journal_committed=25187 journal_unknown=0 PASS
2026-12-29 01:36:38 RESOURCE cycle=53 epoch=10 kind=steady a_rss_mb=17 a_fds=17 a_age_s=3086 b_rss_mb=22 b_fds=38 b_age_s=3086 slot_a_mb=0 slot_b_mb=0 source_mb=628 sink_mb=2296 brokers_mb=3145 events_a=1602585 topics=87 a_restarts=17 b_restarts=10 a_rows=590317 b_rows=589517
2026-12-29 01:43:10 CYCLE cycle=53 epoch=10 kind=steady seconds=1950 runs=3 online=4 unmade=0 events=a state_a=861618/1602585 state_b=861618/1603785 kafka_records=1612845 duplicated=0 position_back=0 journal_committed=37772 journal_unknown=0 PASS
2026-12-29 02:09:01 RESOURCE cycle=54 epoch=10 kind=steady a_rss_mb=17 a_fds=17 a_age_s=5028 b_rss_mb=20 b_fds=38 b_age_s=5028 slot_a_mb=0 slot_b_mb=0 source_mb=743 sink_mb=3420 brokers_mb=3871 events_a=1931328 topics=111 a_restarts=26 b_restarts=16 a_rows=919060 b_rows=918260
2026-12-29 02:17:14 CYCLE cycle=54 epoch=10 kind=steady seconds=2044 runs=3 online=4 unmade=0 events=b state_a=1122643/1931328 state_b=1122643/1932528 kafka_records=1944496 duplicated=0 position_back=0 journal_committed=37727 journal_unknown=0 PASS
2026-12-29 02:51:52 RESOURCE cycle=55 epoch=10 kind=steady a_rss_mb=15 a_fds=17 a_age_s=7600 b_rss_mb=19 b_fds=40 b_age_s=7600 slot_a_mb=0 slot_b_mb=0 source_mb=962 sink_mb=3536 brokers_mb=4826 events_a=2390549 topics=143 a_restarts=34 b_restarts=21 a_rows=1378281 b_rows=1377481
2026-12-29 03:02:49 CYCLE cycle=55 epoch=10 kind=steady seconds=2735 runs=4 online=4 unmade=0 events=a state_a=1491239/2390549 state_b=1491239/2391749 kafka_records=2407545 duplicated=0 position_back=0 journal_committed=50234 journal_unknown=0 PASS
2026-12-29 03:20:50 RESOURCE cycle=56 epoch=11 kind=hard a_rss_mb=24 a_fds=17 a_age_s=968 b_rss_mb=28 b_fds=39 b_age_s=963 slot_a_mb=1 slot_b_mb=1 source_mb=282 sink_mb=463 brokers_mb=510 events_a=229006 topics=31 a_restarts=10 b_restarts=5 a_rows=209478 b_rows=208567
2026-12-29 03:24:13 CYCLE cycle=56 epoch=11 kind=hard seconds=1284 runs=2 online=4 unmade=0 events=b state_a=184553/229006 state_b=184553/229006 kafka_records=414375 duplicated=0 position_back=0 journal_committed=25129 journal_unknown=0 PASS
2026-12-29 03:41:33 RESOURCE cycle=57 epoch=11 kind=hard a_rss_mb=16 a_fds=17 a_age_s=977 b_rss_mb=19 b_fds=39 b_age_s=972 slot_a_mb=0 slot_b_mb=0 source_mb=367 sink_mb=1120 brokers_mb=1297 events_a=634018 topics=47 a_restarts=10 b_restarts=5 a_rows=209982 b_rows=208171
2026-12-29 03:47:59 CYCLE cycle=57 epoch=11 kind=hard seconds=1426 runs=2 online=4 unmade=0 events=a state_a=369390/634018 state_b=369390/634818 kafka_records=1000991 duplicated=0 position_back=0 journal_committed=25202 journal_unknown=0 PASS
2026-12-29 04:05:09 RESOURCE cycle=58 epoch=11 kind=steady a_rss_mb=16 a_fds=17 a_age_s=1226 b_rss_mb=18 b_fds=40 b_age_s=1226 slot_a_mb=0 slot_b_mb=0 source_mb=436 sink_mb=2284 brokers_mb=2376 events_a=1230424 topics=63 a_restarts=8 b_restarts=5 a_rows=242379 b_rows=241579
2026-12-29 04:09:53 CYCLE cycle=58 epoch=11 kind=steady seconds=1313 runs=2 online=4 unmade=0 events=b state_a=569994/1230424 state_b=569994/1231824 kafka_records=1237662 duplicated=0 position_back=0 journal_committed=25219 journal_unknown=0 PASS
2026-12-29 04:35:44 RESOURCE cycle=59 epoch=11 kind=steady a_rss_mb=17 a_fds=17 a_age_s=3061 b_rss_mb=20 b_fds=39 b_age_s=3061 slot_a_mb=0 slot_b_mb=0 source_mb=623 sink_mb=2260 brokers_mb=3082 events_a=1570920 topics=87 a_restarts=17 b_restarts=10 a_rows=582875 b_rows=582075
2026-12-29 04:42:11 CYCLE cycle=59 epoch=11 kind=steady seconds=1938 runs=3 online=4 unmade=0 events=a state_a=842499/1570920 state_b=842499/1572320 kafka_records=1581044 duplicated=0 position_back=0 journal_committed=37749 journal_unknown=0 PASS
2026-12-29 05:07:59 RESOURCE cycle=60 epoch=11 kind=steady a_rss_mb=17 a_fds=17 a_age_s=4996 b_rss_mb=19 b_fds=38 b_age_s=4996 slot_a_mb=0 slot_b_mb=0 source_mb=740 sink_mb=3377 brokers_mb=3821 events_a=1912514 topics=111 a_restarts=25 b_restarts=17 a_rows=924469 b_rows=923669
2026-12-29 05:16:09 CYCLE cycle=60 epoch=11 kind=steady seconds=2038 runs=3 online=4 unmade=0 events=b state_a=1116086/1912514 state_b=1116086/1913914 kafka_records=1925532 duplicated=0 position_back=0 journal_committed=37876 journal_unknown=0 PASS
2026-12-29 05:50:33 RESOURCE cycle=61 epoch=11 kind=steady a_rss_mb=15 a_fds=17 a_age_s=7550 b_rss_mb=17 b_fds=40 b_age_s=7550 slot_a_mb=0 slot_b_mb=0 source_mb=975 sink_mb=3521 brokers_mb=4783 events_a=2365807 topics=143 a_restarts=33 b_restarts=22 a_rows=1377762 b_rows=1376962
2026-12-29 06:01:33 CYCLE cycle=61 epoch=11 kind=steady seconds=2724 runs=4 online=4 unmade=0 events=a state_a=1478734/2365807 state_b=1478734/2367207 kafka_records=2382715 duplicated=0 position_back=0 journal_committed=50336 journal_unknown=0 PASS
2026-12-29 06:19:30 RESOURCE cycle=62 epoch=12 kind=hard a_rss_mb=25 a_fds=17 a_age_s=965 b_rss_mb=28 b_fds=38 b_age_s=960 slot_a_mb=0 slot_b_mb=0 source_mb=281 sink_mb=467 brokers_mb=501 events_a=226089 topics=31 a_restarts=10 b_restarts=5 a_rows=206244 b_rows=205095
2026-12-29 06:22:54 CYCLE cycle=62 epoch=12 kind=hard seconds=1281 runs=2 online=4 unmade=0 events=b state_a=180863/226089 state_b=180863/226089 kafka_records=409319 duplicated=0 position_back=0 journal_committed=25063 journal_unknown=0 PASS
2026-12-29 06:40:10 RESOURCE cycle=63 epoch=12 kind=hard a_rss_mb=16 a_fds=17 a_age_s=974 b_rss_mb=19 b_fds=38 b_age_s=969 slot_a_mb=0 slot_b_mb=0 source_mb=353 sink_mb=1088 brokers_mb=1287 events_a=629528 topics=47 a_restarts=10 b_restarts=5 a_rows=207839 b_rows=206576
2026-12-29 06:46:35 CYCLE cycle=63 epoch=12 kind=hard seconds=1421 runs=2 online=4 unmade=0 events=a state_a=367150/629528 state_b=367150/630128 kafka_records=994760 duplicated=0 position_back=0 journal_committed=25318 journal_unknown=0 PASS
2026-12-29 07:03:52 RESOURCE cycle=64 epoch=12 kind=steady a_rss_mb=16 a_fds=17 a_age_s=1232 b_rss_mb=18 b_fds=39 b_age_s=1232 slot_a_mb=0 slot_b_mb=0 source_mb=437 sink_mb=2298 brokers_mb=2359 events_a=1215243 topics=63 a_restarts=8 b_restarts=5 a_rows=233417 b_rows=232217
2026-12-29 07:08:28 CYCLE cycle=64 epoch=12 kind=steady seconds=1313 runs=2 online=4 unmade=0 events=b state_a=560249/1215243 state_b=560249/1216443 kafka_records=1222305 duplicated=0 position_back=0 journal_committed=25091 journal_unknown=0 PASS
2026-12-29 07:34:15 RESOURCE cycle=65 epoch=12 kind=steady a_rss_mb=17 a_fds=17 a_age_s=3055 b_rss_mb=19 b_fds=39 b_age_s=3055 slot_a_mb=0 slot_b_mb=0 source_mb=637 sink_mb=2265 brokers_mb=3079 events_a=1556480 topics=87 a_restarts=17 b_restarts=11 a_rows=574654 b_rows=573454
2026-12-29 07:40:45 CYCLE cycle=65 epoch=12 kind=steady seconds=1937 runs=3 online=4 unmade=0 events=a state_a=833356/1556480 state_b=833356/1557680 kafka_records=1566470 duplicated=0 position_back=0 journal_committed=37757 journal_unknown=0 PASS
2026-12-29 08:06:22 RESOURCE cycle=66 epoch=12 kind=steady a_rss_mb=17 a_fds=17 a_age_s=4982 b_rss_mb=19 b_fds=38 b_age_s=4982 slot_a_mb=0 slot_b_mb=0 source_mb=742 sink_mb=3418 brokers_mb=3826 events_a=1901261 topics=111 a_restarts=26 b_restarts=16 a_rows=919435 b_rows=918235
2026-12-29 08:14:31 CYCLE cycle=66 epoch=12 kind=steady seconds=2026 runs=3 online=4 unmade=0 events=b state_a=1110396/1901261 state_b=1110396/1902461 kafka_records=1914179 duplicated=0 position_back=0 journal_committed=37861 journal_unknown=0 PASS
2026-12-29 08:48:44 RESOURCE cycle=67 epoch=12 kind=steady a_rss_mb=17 a_fds=17 a_age_s=7524 b_rss_mb=19 b_fds=39 b_age_s=7524 slot_a_mb=0 slot_b_mb=0 source_mb=948 sink_mb=3515 brokers_mb=4778 events_a=2339308 topics=143 a_restarts=34 b_restarts=21 a_rows=1357482 b_rows=1356282
2026-12-29 08:59:46 CYCLE cycle=67 epoch=12 kind=steady seconds=2715 runs=4 online=4 unmade=0 events=a state_a=1458159/2339308 state_b=1458159/2340508 kafka_records=2356378 duplicated=0 position_back=0 journal_committed=50277 journal_unknown=0 PASS
2026-12-29 09:17:51 RESOURCE cycle=68 epoch=13 kind=hard a_rss_mb=27 a_fds=17 a_age_s=975 b_rss_mb=30 b_fds=38 b_age_s=970 slot_a_mb=0 slot_b_mb=0 source_mb=282 sink_mb=471 brokers_mb=510 events_a=230676 topics=31 a_restarts=10 b_restarts=5 a_rows=213834 b_rows=212394
2026-12-29 09:21:14 CYCLE cycle=68 epoch=13 kind=hard seconds=1288 runs=2 online=4 unmade=0 events=b state_a=185042/230676 state_b=185042/230676 kafka_records=415935 duplicated=0 position_back=0 journal_committed=25125 journal_unknown=0 PASS
2026-12-29 09:38:36 RESOURCE cycle=69 epoch=13 kind=hard a_rss_mb=16 a_fds=17 a_age_s=979 b_rss_mb=19 b_fds=39 b_age_s=974 slot_a_mb=0 slot_b_mb=0 source_mb=374 sink_mb=1089 brokers_mb=1315 events_a=644901 topics=47 a_restarts=10 b_restarts=5 a_rows=217123 b_rows=216250
2026-12-29 09:45:07 CYCLE cycle=69 epoch=13 kind=hard seconds=1433 runs=2 online=4 unmade=0 events=a state_a=378224/644901 state_b=378224/645301 kafka_records=1021717 duplicated=0 position_back=0 journal_committed=25199 journal_unknown=0 PASS
2026-12-29 10:02:20 RESOURCE cycle=70 epoch=13 kind=steady a_rss_mb=15 a_fds=17 a_age_s=1232 b_rss_mb=17 b_fds=40 b_age_s=1232 slot_a_mb=0 slot_b_mb=0 source_mb=443 sink_mb=2403 brokers_mb=2413 events_a=1241301 topics=63 a_restarts=8 b_restarts=5 a_rows=233274 b_rows=232474
2026-12-29 10:07:03 CYCLE cycle=70 epoch=13 kind=steady seconds=1316 runs=2 online=4 unmade=0 events=b state_a=569354/1241301 state_b=569354/1242501 kafka_records=1248543 duplicated=0 position_back=0 journal_committed=25217 journal_unknown=0 PASS
2026-12-29 10:32:47 RESOURCE cycle=71 epoch=13 kind=steady a_rss_mb=16 a_fds=17 a_age_s=3059 b_rss_mb=19 b_fds=38 b_age_s=3059 slot_a_mb=0 slot_b_mb=0 source_mb=642 sink_mb=2292 brokers_mb=3133 events_a=1592085 topics=87 a_restarts=17 b_restarts=10 a_rows=584058 b_rows=583258
2026-12-29 10:39:24 CYCLE cycle=71 epoch=13 kind=steady seconds=1941 runs=3 online=4 unmade=0 events=a state_a=852228/1592085 state_b=852228/1593285 kafka_records=1602327 duplicated=0 position_back=0 journal_committed=37701 journal_unknown=0 PASS
2026-12-29 11:05:14 RESOURCE cycle=72 epoch=13 kind=steady a_rss_mb=14 a_fds=17 a_age_s=5006 b_rss_mb=16 b_fds=38 b_age_s=5006 slot_a_mb=0 slot_b_mb=0 source_mb=763 sink_mb=3452 brokers_mb=3877 events_a=1923454 topics=111 a_restarts=26 b_restarts=15 a_rows=915427 b_rows=914627
2026-12-29 11:13:33 CYCLE cycle=72 epoch=13 kind=steady seconds=2049 runs=3 online=4 unmade=0 events=b state_a=1115057/1923454 state_b=1115057/1924654 kafka_records=1936770 duplicated=0 position_back=0 journal_committed=37780 journal_unknown=0 PASS
2026-12-29 11:47:59 RESOURCE cycle=73 epoch=13 kind=steady a_rss_mb=17 a_fds=17 a_age_s=7571 b_rss_mb=19 b_fds=40 b_age_s=7571 slot_a_mb=0 slot_b_mb=0 source_mb=968 sink_mb=3595 brokers_mb=4852 events_a=2380343 topics=143 a_restarts=34 b_restarts=20 a_rows=1372316 b_rows=1371516
2026-12-29 11:59:03 CYCLE cycle=73 epoch=13 kind=steady seconds=2730 runs=4 online=4 unmade=0 events=a state_a=1480591/2380343 state_b=1480591/2381543 kafka_records=2397401 duplicated=0 position_back=0 journal_committed=50554 journal_unknown=0 PASS
2026-12-29 12:17:06 RESOURCE cycle=74 epoch=14 kind=hard a_rss_mb=26 a_fds=17 a_age_s=969 b_rss_mb=28 b_fds=39 b_age_s=964 slot_a_mb=0 slot_b_mb=0 source_mb=283 sink_mb=475 brokers_mb=510 events_a=231001 topics=31 a_restarts=10 b_restarts=5 a_rows=213526 b_rows=212555
2026-12-29 12:20:31 CYCLE cycle=74 epoch=14 kind=hard seconds=1288 runs=2 online=4 unmade=0 events=b state_a=185180/231001 state_b=185180/231001 kafka_records=416151 duplicated=0 position_back=0 journal_committed=25198 journal_unknown=0 PASS
2026-12-29 12:37:48 RESOURCE cycle=75 epoch=14 kind=hard a_rss_mb=16 a_fds=17 a_age_s=975 b_rss_mb=19 b_fds=39 b_age_s=970 slot_a_mb=0 slot_b_mb=0 source_mb=368 sink_mb=1098 brokers_mb=1305 events_a=641563 topics=47 a_restarts=11 b_restarts=5 a_rows=214089 b_rows=213535
2026-12-29 12:44:13 CYCLE cycle=75 epoch=14 kind=hard seconds=1422 runs=2 online=4 unmade=0 events=a state_a=374783/641563 state_b=374783/641963 kafka_records=1014190 duplicated=0 position_back=0 journal_committed=25250 journal_unknown=0 PASS
2026-12-29 13:01:21 RESOURCE cycle=76 epoch=14 kind=steady a_rss_mb=14 a_fds=17 a_age_s=1224 b_rss_mb=16 b_fds=39 b_age_s=1224 slot_a_mb=1 slot_b_mb=1 source_mb=443 sink_mb=2352 brokers_mb=2413 events_a=1241933 topics=63 a_restarts=8 b_restarts=5 a_rows=241075 b_rows=240275
2026-12-29 13:06:04 CYCLE cycle=76 epoch=14 kind=steady seconds=1311 runs=2 online=4 unmade=0 events=b state_a=573096/1241933 state_b=573096/1243333 kafka_records=1249509 duplicated=0 position_back=0 journal_committed=25202 journal_unknown=0 PASS
2026-12-29 13:31:53 RESOURCE cycle=77 epoch=14 kind=steady a_rss_mb=17 a_fds=17 a_age_s=3056 b_rss_mb=19 b_fds=39 b_age_s=3056 slot_a_mb=0 slot_b_mb=0 source_mb=649 sink_mb=2314 brokers_mb=3145 events_a=1600205 topics=87 a_restarts=17 b_restarts=11 a_rows=599347 b_rows=598547
2026-12-29 13:38:24 CYCLE cycle=77 epoch=14 kind=steady seconds=1940 runs=3 online=4 unmade=0 events=a state_a=863677/1600205 state_b=863677/1601605 kafka_records=1610701 duplicated=0 position_back=0 journal_committed=37624 journal_unknown=0 PASS
2026-12-29 14:04:21 RESOURCE cycle=78 epoch=14 kind=steady a_rss_mb=17 a_fds=17 a_age_s=5004 b_rss_mb=21 b_fds=38 b_age_s=5004 slot_a_mb=2 slot_b_mb=2 source_mb=752 sink_mb=3475 brokers_mb=3880 events_a=1929666 topics=111 a_restarts=26 b_restarts=17 a_rows=928808 b_rows=928008
2026-12-29 14:12:39 CYCLE cycle=78 epoch=14 kind=steady seconds=2055 runs=3 online=4 unmade=0 events=b state_a=1124431/1929666 state_b=1124431/1931066 kafka_records=1943402 duplicated=0 position_back=0 journal_committed=37842 journal_unknown=0 PASS
2026-12-29 14:47:03 RESOURCE cycle=79 epoch=14 kind=steady a_rss_mb=15 a_fds=17 a_age_s=7566 b_rss_mb=17 b_fds=40 b_age_s=7566 slot_a_mb=0 slot_b_mb=0 source_mb=983 sink_mb=3587 brokers_mb=4840 events_a=2377132 topics=143 a_restarts=35 b_restarts=22 a_rows=1376274 b_rows=1375474
2026-12-29 14:58:04 CYCLE cycle=79 epoch=14 kind=steady seconds=2725 runs=4 online=4 unmade=0 events=a state_a=1481055/2377132 state_b=1481055/2378532 kafka_records=2394890 duplicated=0 position_back=0 journal_committed=50556 journal_unknown=0 PASS
2026-12-29 15:16:25 RESOURCE cycle=80 epoch=15 kind=hard a_rss_mb=29 a_fds=17 a_age_s=986 b_rss_mb=29 b_fds=38 b_age_s=981 slot_a_mb=0 slot_b_mb=0 source_mb=283 sink_mb=471 brokers_mb=511 events_a=235771 topics=31 a_restarts=10 b_restarts=5 a_rows=218535 b_rows=217175
2026-12-29 15:19:51 CYCLE cycle=80 epoch=15 kind=hard seconds=1307 runs=2 online=4 unmade=0 events=b state_a=190718/235771 state_b=190718/235771 kafka_records=428933 duplicated=0 position_back=0 journal_committed=25142 journal_unknown=0 PASS
2026-12-29 15:37:03 RESOURCE cycle=81 epoch=15 kind=hard a_rss_mb=18 a_fds=17 a_age_s=969 b_rss_mb=21 b_fds=40 b_age_s=963 slot_a_mb=0 slot_b_mb=0 source_mb=367 sink_mb=1132 brokers_mb=1309 events_a=652418 topics=47 a_restarts=11 b_restarts=5 a_rows=212064 b_rows=210441
2026-12-29 15:43:27 CYCLE cycle=81 epoch=15 kind=hard seconds=1416 runs=2 online=4 unmade=0 events=a state_a=379864/652418 state_b=379864/653818 kafka_records=1031075 duplicated=0 position_back=0 journal_committed=25109 journal_unknown=1 PASS
2026-12-29 16:00:36 RESOURCE cycle=82 epoch=15 kind=steady a_rss_mb=15 a_fds=17 a_age_s=1226 b_rss_mb=17 b_fds=39 b_age_s=1226 slot_a_mb=0 slot_b_mb=0 source_mb=439 sink_mb=2315 brokers_mb=2401 events_a=1250138 topics=63 a_restarts=8 b_restarts=5 a_rows=232923 b_rows=232123
2026-12-29 16:05:18 CYCLE cycle=82 epoch=15 kind=steady seconds=1311 runs=2 online=4 unmade=0 events=b state_a=570648/1250138 state_b=570648/1252138 kafka_records=1258280 duplicated=0 position_back=0 journal_committed=25241 journal_unknown=0 PASS
2026-12-29 16:31:15 RESOURCE cycle=83 epoch=15 kind=steady a_rss_mb=17 a_fds=17 a_age_s=3064 b_rss_mb=19 b_fds=38 b_age_s=3064 slot_a_mb=0 slot_b_mb=0 source_mb=624 sink_mb=2253 brokers_mb=3103 events_a=1582884 topics=87 a_restarts=17 b_restarts=10 a_rows=565669 b_rows=564869
2026-12-29 16:37:45 CYCLE cycle=83 epoch=15 kind=steady seconds=1947 runs=3 online=4 unmade=0 events=a state_a=835681/1582884 state_b=835681/1584884 kafka_records=1594056 duplicated=0 position_back=0 journal_committed=37638 journal_unknown=0 PASS
2026-12-29 17:03:35 RESOURCE cycle=84 epoch=15 kind=steady a_rss_mb=17 a_fds=17 a_age_s=5004 b_rss_mb=18 b_fds=38 b_age_s=5004 slot_a_mb=0 slot_b_mb=0 source_mb=743 sink_mb=3397 brokers_mb=3850 events_a=1922911 topics=111 a_restarts=27 b_restarts=15 a_rows=905696 b_rows=904896
2026-12-29 17:11:51 CYCLE cycle=84 epoch=15 kind=steady seconds=2046 runs=3 online=4 unmade=0 events=b state_a=1107754/1922911 state_b=1107754/1924911 kafka_records=1937245 duplicated=0 position_back=0 journal_committed=37812 journal_unknown=0 PASS
2026-12-29 17:46:22 RESOURCE cycle=85 epoch=15 kind=steady a_rss_mb=17 a_fds=17 a_age_s=7571 b_rss_mb=19 b_fds=40 b_age_s=7571 slot_a_mb=0 slot_b_mb=0 source_mb=978 sink_mb=3527 brokers_mb=4808 events_a=2373819 topics=143 a_restarts=36 b_restarts=21 a_rows=1356604 b_rows=1355804
2026-12-29 17:57:19 CYCLE cycle=85 epoch=15 kind=steady seconds=2728 runs=4 online=4 unmade=0 events=a state_a=1467814/2373819 state_b=1467814/2375819 kafka_records=2392229 duplicated=0 position_back=0 journal_committed=50276 journal_unknown=0 PASS
2026-12-29 18:15:24 RESOURCE cycle=86 epoch=16 kind=hard a_rss_mb=24 a_fds=17 a_age_s=970 b_rss_mb=30 b_fds=39 b_age_s=964 slot_a_mb=1 slot_b_mb=1 source_mb=285 sink_mb=474 brokers_mb=513 events_a=237431 topics=31 a_restarts=10 b_restarts=5 a_rows=218475 b_rows=216919
2026-12-29 18:18:50 CYCLE cycle=86 epoch=16 kind=hard seconds=1291 runs=2 online=4 unmade=0 events=b state_a=191864/237431 state_b=191864/237431 kafka_records=430127 duplicated=0 position_back=0 journal_committed=25261 journal_unknown=0 PASS
2026-12-29 18:36:07 RESOURCE cycle=87 epoch=16 kind=hard a_rss_mb=17 a_fds=17 a_age_s=974 b_rss_mb=19 b_fds=38 b_age_s=969 slot_a_mb=0 slot_b_mb=0 source_mb=370 sink_mb=1122 brokers_mb=1318 events_a=652486 topics=47 a_restarts=10 b_restarts=5 a_rows=213892 b_rows=212378
2026-12-29 18:42:40 CYCLE cycle=87 epoch=16 kind=hard seconds=1430 runs=2 online=4 unmade=0 events=a state_a=378554/652486 state_b=378554/653086 kafka_records=1031094 duplicated=0 position_back=0 journal_committed=25232 journal_unknown=1 PASS
2026-12-29 18:59:51 RESOURCE cycle=88 epoch=16 kind=steady a_rss_mb=17 a_fds=17 a_age_s=1230 b_rss_mb=19 b_fds=38 b_age_s=1230 slot_a_mb=0 slot_b_mb=0 source_mb=445 sink_mb=2362 brokers_mb=2427 events_a=1259023 topics=63 a_restarts=8 b_restarts=5 a_rows=241295 b_rows=240495
2026-12-29 19:04:35 CYCLE cycle=88 epoch=16 kind=steady seconds=1315 runs=2 online=4 unmade=0 events=b state_a=579304/1259023 state_b=579304/1260423 kafka_records=1266443 duplicated=0 position_back=0 journal_committed=25226 journal_unknown=0 PASS
2026-12-29 19:30:19 RESOURCE cycle=89 epoch=16 kind=steady a_rss_mb=17 a_fds=17 a_age_s=3058 b_rss_mb=19 b_fds=39 b_age_s=3058 slot_a_mb=0 slot_b_mb=0 source_mb=632 sink_mb=2324 brokers_mb=3151 events_a=1602846 topics=87 a_restarts=16 b_restarts=10 a_rows=585118 b_rows=584318
2026-12-29 19:36:52 CYCLE cycle=89 epoch=16 kind=steady seconds=1937 runs=3 online=4 unmade=0 events=a state_a=854626/1602846 state_b=854626/1604246 kafka_records=1613226 duplicated=0 position_back=0 journal_committed=37779 journal_unknown=0 PASS
2026-12-29 20:02:33 RESOURCE cycle=90 epoch=16 kind=steady a_rss_mb=16 a_fds=17 a_age_s=4992 b_rss_mb=18 b_fds=38 b_age_s=4992 slot_a_mb=0 slot_b_mb=0 source_mb=749 sink_mb=3462 brokers_mb=3889 events_a=1936908 topics=111 a_restarts=25 b_restarts=15 a_rows=919180 b_rows=918380
2026-12-29 20:10:47 CYCLE cycle=90 epoch=16 kind=steady seconds=2035 runs=3 online=4 unmade=0 events=b state_a=1121253/1936908 state_b=1121253/1938308 kafka_records=1950094 duplicated=0 position_back=0 journal_committed=37754 journal_unknown=0 PASS
2026-12-29 20:45:06 RESOURCE cycle=91 epoch=16 kind=steady a_rss_mb=17 a_fds=17 a_age_s=7545 b_rss_mb=19 b_fds=39 b_age_s=7545 slot_a_mb=0 slot_b_mb=0 source_mb=967 sink_mb=3598 brokers_mb=4855 events_a=2388174 topics=143 a_restarts=33 b_restarts=20 a_rows=1370446 b_rows=1369646
2026-12-29 20:56:06 CYCLE cycle=91 epoch=16 kind=steady seconds=2719 runs=4 online=4 unmade=0 events=a state_a=1480751/2388174 state_b=1480751/2389574 kafka_records=2405478 duplicated=0 position_back=0 journal_committed=50369 journal_unknown=0 PASS
2026-12-29 21:14:21 RESOURCE cycle=92 epoch=17 kind=hard a_rss_mb=26 a_fds=17 a_age_s=978 b_rss_mb=30 b_fds=39 b_age_s=973 slot_a_mb=1 slot_b_mb=1 source_mb=283 sink_mb=465 brokers_mb=502 events_a=230579 topics=31 a_restarts=11 b_restarts=5 a_rows=212155 b_rows=210943
2026-12-29 21:17:44 CYCLE cycle=92 epoch=17 kind=hard seconds=1298 runs=2 online=4 unmade=0 events=b state_a=185664/230579 state_b=185664/230579 kafka_records=416602 duplicated=0 position_back=0 journal_committed=25180 journal_unknown=0 PASS
2026-12-29 21:35:03 RESOURCE cycle=93 epoch=17 kind=hard a_rss_mb=18 a_fds=17 a_age_s=975 b_rss_mb=20 b_fds=40 b_age_s=970 slot_a_mb=0 slot_b_mb=0 source_mb=351 sink_mb=1111 brokers_mb=1285 events_a=640404 topics=47 a_restarts=10 b_restarts=5 a_rows=211940 b_rows=210514
2026-12-29 21:41:31 CYCLE cycle=93 epoch=17 kind=hard seconds=1427 runs=2 online=4 unmade=0 events=a state_a=373529/640404 state_b=373529/640804 kafka_records=1013823 duplicated=0 position_back=0 journal_committed=25205 journal_unknown=0 PASS
2026-12-29 21:58:44 RESOURCE cycle=94 epoch=17 kind=steady a_rss_mb=15 a_fds=17 a_age_s=1228 b_rss_mb=17 b_fds=40 b_age_s=1228 slot_a_mb=0 slot_b_mb=0 source_mb=441 sink_mb=2319 brokers_mb=2377 events_a=1239043 topics=63 a_restarts=8 b_restarts=5 a_rows=238054 b_rows=237254
2026-12-29 22:03:29 CYCLE cycle=94 epoch=17 kind=steady seconds=1318 runs=2 online=4 unmade=0 events=b state_a=571949/1239043 state_b=571949/1240243 kafka_records=1246129 duplicated=0 position_back=0 journal_committed=25231 journal_unknown=0 PASS
2026-12-29 22:29:20 RESOURCE cycle=95 epoch=17 kind=steady a_rss_mb=17 a_fds=17 a_age_s=3064 b_rss_mb=19 b_fds=39 b_age_s=3064 slot_a_mb=0 slot_b_mb=0 source_mb=629 sink_mb=2273 brokers_mb=3094 events_a=1581155 topics=87 a_restarts=17 b_restarts=10 a_rows=580166 b_rows=579366
2026-12-29 22:35:55 CYCLE cycle=95 epoch=17 kind=steady seconds=1946 runs=3 online=4 unmade=0 events=a state_a=846012/1581155 state_b=846012/1582355 kafka_records=1591207 duplicated=0 position_back=0 journal_committed=37895 journal_unknown=0 PASS
2026-12-29 23:01:40 RESOURCE cycle=96 epoch=17 kind=steady a_rss_mb=15 a_fds=17 a_age_s=5004 b_rss_mb=16 b_fds=38 b_age_s=5004 slot_a_mb=0 slot_b_mb=0 source_mb=769 sink_mb=3446 brokers_mb=3853 events_a=1932030 topics=111 a_restarts=25 b_restarts=15 a_rows=931041 b_rows=930241
2026-12-29 23:09:57 CYCLE cycle=96 epoch=17 kind=steady seconds=2042 runs=3 online=4 unmade=0 events=b state_a=1128342/1932030 state_b=1128342/1933230 kafka_records=1945130 duplicated=0 position_back=0 journal_committed=37879 journal_unknown=0 PASS
2026-12-29 23:44:23 RESOURCE cycle=97 epoch=17 kind=steady a_rss_mb=16 a_fds=17 a_age_s=7566 b_rss_mb=19 b_fds=39 b_age_s=7566 slot_a_mb=0 slot_b_mb=0 source_mb=959 sink_mb=3574 brokers_mb=4801 events_a=2381956 topics=143 a_restarts=33 b_restarts=20 a_rows=1380967 b_rows=1380167
2026-12-29 23:55:29 CYCLE cycle=97 epoch=17 kind=steady seconds=2732 runs=4 online=4 unmade=0 events=a state_a=1487623/2381956 state_b=1487623/2383156 kafka_records=2398892 duplicated=0 position_back=0 journal_committed=50461 journal_unknown=0 PASS
2026-12-30 00:13:45 RESOURCE cycle=98 epoch=18 kind=hard a_rss_mb=19 a_fds=17 a_age_s=976 b_rss_mb=25 b_fds=38 b_age_s=971 slot_a_mb=0 slot_b_mb=0 source_mb=284 sink_mb=474 brokers_mb=507 events_a=229863 topics=31 a_restarts=10 b_restarts=5 a_rows=211391 b_rows=210665
2026-12-30 00:17:10 CYCLE cycle=98 epoch=18 kind=hard seconds=1301 runs=2 online=4 unmade=0 events=b state_a=185007/229863 state_b=185007/229863 kafka_records=416115 duplicated=0 position_back=0 journal_committed=25228 journal_unknown=0 PASS
2026-12-30 00:34:31 RESOURCE cycle=99 epoch=18 kind=hard a_rss_mb=17 a_fds=17 a_age_s=977 b_rss_mb=20 b_fds=39 b_age_s=972 slot_a_mb=0 slot_b_mb=0 source_mb=370 sink_mb=1122 brokers_mb=1314 events_a=642802 topics=47 a_restarts=8 b_restarts=5 a_rows=214706 b_rows=213839
2026-12-30 00:40:59 CYCLE cycle=99 epoch=18 kind=hard seconds=1429 runs=2 online=4 unmade=0 events=a state_a=377166/642802 state_b=377166/643202 kafka_records=1018616 duplicated=0 position_back=0 journal_committed=25265 journal_unknown=0 PASS
2026-12-30 00:58:15 RESOURCE cycle=100 epoch=18 kind=steady a_rss_mb=15 a_fds=17 a_age_s=1234 b_rss_mb=18 b_fds=39 b_age_s=1234 slot_a_mb=0 slot_b_mb=0 source_mb=440 sink_mb=2354 brokers_mb=2407 events_a=1239048 topics=63 a_restarts=8 b_restarts=5 a_rows=233968 b_rows=232968
2026-12-30 01:02:59 CYCLE cycle=100 epoch=18 kind=steady seconds=1320 runs=2 online=4 unmade=0 events=b state_a=569362/1239048 state_b=569362/1240248 kafka_records=1246204 duplicated=0 position_back=0 journal_committed=25295 journal_unknown=0 PASS
2026-12-30 01:28:41 RESOURCE cycle=101 epoch=18 kind=steady a_rss_mb=16 a_fds=17 a_age_s=3060 b_rss_mb=19 b_fds=39 b_age_s=3060 slot_a_mb=0 slot_b_mb=0 source_mb=622 sink_mb=2295 brokers_mb=3118 events_a=1575501 topics=87 a_restarts=17 b_restarts=10 a_rows=570421 b_rows=569421
2026-12-30 01:35:04 CYCLE cycle=101 epoch=18 kind=steady seconds=1925 runs=3 online=4 unmade=0 events=a state_a=838090/1575501 state_b=838090/1576701 kafka_records=1585617 duplicated=0 position_back=0 journal_committed=37786 journal_unknown=0 PASS
2026-12-30 02:00:53 RESOURCE cycle=102 epoch=18 kind=steady a_rss_mb=16 a_fds=17 a_age_s=4991 b_rss_mb=19 b_fds=38 b_age_s=4991 slot_a_mb=0 slot_b_mb=0 source_mb=744 sink_mb=3445 brokers_mb=3865 events_a=1917487 topics=111 a_restarts=26 b_restarts=15 a_rows=912407 b_rows=911407
2026-12-30 02:09:05 CYCLE cycle=102 epoch=18 kind=steady seconds=2041 runs=3 online=4 unmade=0 events=b state_a=1112079/1917487 state_b=1112079/1918687 kafka_records=1930633 duplicated=0 position_back=0 journal_committed=37652 journal_unknown=0 PASS
2026-12-30 02:43:19 RESOURCE cycle=103 epoch=18 kind=steady a_rss_mb=17 a_fds=17 a_age_s=7538 b_rss_mb=19 b_fds=39 b_age_s=7538 slot_a_mb=0 slot_b_mb=0 source_mb=981 sink_mb=3568 brokers_mb=4819 events_a=2371163 topics=143 a_restarts=35 b_restarts=21 a_rows=1366083 b_rows=1365083
2026-12-30 02:54:16 CYCLE cycle=103 epoch=18 kind=steady seconds=2711 runs=4 online=4 unmade=0 events=a state_a=1475321/2371163 state_b=1475321/2372363 kafka_records=2388197 duplicated=0 position_back=0 journal_committed=50406 journal_unknown=0 PASS
2026-12-30 03:12:29 RESOURCE cycle=104 epoch=19 kind=hard a_rss_mb=25 a_fds=17 a_age_s=977 b_rss_mb=29 b_fds=38 b_age_s=972 slot_a_mb=1 slot_b_mb=1 source_mb=282 sink_mb=472 brokers_mb=513 events_a=231477 topics=31 a_restarts=10 b_restarts=5 a_rows=211931 b_rows=210286
2026-12-30 03:15:52 CYCLE cycle=104 epoch=19 kind=hard seconds=1296 runs=2 online=4 unmade=0 events=b state_a=186176/231477 state_b=186176/231477 kafka_records=418724 duplicated=0 position_back=0 journal_committed=25039 journal_unknown=0 PASS
2026-12-30 03:33:06 RESOURCE cycle=105 epoch=19 kind=hard a_rss_mb=18 a_fds=17 a_age_s=971 b_rss_mb=27 b_fds=39 b_age_s=966 slot_a_mb=0 slot_b_mb=0 source_mb=368 sink_mb=1127 brokers_mb=1305 events_a=644083 topics=47 a_restarts=9 b_restarts=5 a_rows=215082 b_rows=213422
2026-12-30 03:39:29 CYCLE cycle=105 epoch=19 kind=hard seconds=1417 runs=2 online=4 unmade=0 events=a state_a=376072/644083 state_b=376072/644483 kafka_records=1018361 duplicated=0 position_back=0 journal_committed=25074 journal_unknown=0 PASS
2026-12-30 03:56:40 RESOURCE cycle=106 epoch=19 kind=steady a_rss_mb=16 a_fds=17 a_age_s=1227 b_rss_mb=19 b_fds=40 b_age_s=1227 slot_a_mb=0 slot_b_mb=0 source_mb=438 sink_mb=2316 brokers_mb=2395 events_a=1245351 topics=63 a_restarts=8 b_restarts=5 a_rows=239900 b_rows=238900
2026-12-30 04:01:22 CYCLE cycle=106 epoch=19 kind=steady seconds=1313 runs=2 online=4 unmade=0 events=b state_a=574375/1245351 state_b=574375/1246551 kafka_records=1252373 duplicated=0 position_back=0 journal_committed=25262 journal_unknown=1 PASS
2026-12-30 04:27:16 RESOURCE cycle=107 epoch=19 kind=steady a_rss_mb=18 a_fds=17 a_age_s=3062 b_rss_mb=20 b_fds=39 b_age_s=3062 slot_a_mb=0 slot_b_mb=0 source_mb=642 sink_mb=2293 brokers_mb=3121 events_a=1593643 topics=87 a_restarts=18 b_restarts=10 a_rows=588192 b_rows=587192
2026-12-30 04:33:41 CYCLE cycle=107 epoch=19 kind=steady seconds=1939 runs=3 online=4 unmade=0 events=a state_a=855027/1593643 state_b=855027/1594843 kafka_records=1603571 duplicated=0 position_back=0 journal_committed=37972 journal_unknown=0 PASS
2026-12-30 04:59:33 RESOURCE cycle=108 epoch=19 kind=steady a_rss_mb=17 a_fds=17 a_age_s=4999 b_rss_mb=20 b_fds=38 b_age_s=4999 slot_a_mb=0 slot_b_mb=0 source_mb=745 sink_mb=3454 brokers_mb=3871 events_a=1940664 topics=111 a_restarts=27 b_restarts=15 a_rows=935213 b_rows=934213
2026-12-30 05:07:42 CYCLE cycle=108 epoch=19 kind=steady seconds=2041 runs=3 online=4 unmade=0 events=b state_a=1134064/1940664 state_b=1134064/1941864 kafka_records=1953548 duplicated=0 position_back=0 journal_committed=37750 journal_unknown=0 PASS
2026-12-30 05:41:53 RESOURCE cycle=109 epoch=19 kind=steady a_rss_mb=18 a_fds=17 a_age_s=7538 b_rss_mb=20 b_fds=38 b_age_s=7538 slot_a_mb=0 slot_b_mb=0 source_mb=981 sink_mb=3580 brokers_mb=4834 events_a=2403167 topics=143 a_restarts=36 b_restarts=20 a_rows=1397716 b_rows=1396716
2026-12-30 05:52:48 CYCLE cycle=109 epoch=19 kind=steady seconds=2706 runs=4 online=4 unmade=0 events=a state_a=1505863/2403167 state_b=1505863/2404367 kafka_records=2419973 duplicated=0 position_back=0 journal_committed=50272 journal_unknown=0 PASS
2026-12-30 06:11:09 RESOURCE cycle=110 epoch=20 kind=hard a_rss_mb=17 a_fds=17 a_age_s=977 b_rss_mb=20 b_fds=39 b_age_s=972 slot_a_mb=1 slot_b_mb=1 source_mb=281 sink_mb=461 brokers_mb=496 events_a=225196 topics=31 a_restarts=10 b_restarts=6 a_rows=206010 b_rows=205093
2026-12-30 06:14:29 CYCLE cycle=110 epoch=20 kind=hard seconds=1301 runs=2 online=4 unmade=0 events=b state_a=179880/225196 state_b=179880/225196 kafka_records=406090 duplicated=0 position_back=0 journal_committed=25137 journal_unknown=0 PASS
2026-12-30 06:31:47 RESOURCE cycle=111 epoch=20 kind=hard a_rss_mb=17 a_fds=17 a_age_s=975 b_rss_mb=18 b_fds=38 b_age_s=969 slot_a_mb=0 slot_b_mb=0 source_mb=370 sink_mb=1090 brokers_mb=1291 events_a=631615 topics=47 a_restarts=10 b_restarts=5 a_rows=215006 b_rows=213919
2026-12-30 06:38:14 CYCLE cycle=111 epoch=20 kind=hard seconds=1425 runs=2 online=4 unmade=0 events=a state_a=369988/631615 state_b=369988/632415 kafka_records=1000350 duplicated=0 position_back=0 journal_committed=25185 journal_unknown=0 PASS
2026-12-30 06:55:29 RESOURCE cycle=112 epoch=20 kind=steady a_rss_mb=15 a_fds=17 a_age_s=1231 b_rss_mb=18 b_fds=38 b_age_s=1231 slot_a_mb=0 slot_b_mb=0 source_mb=442 sink_mb=2325 brokers_mb=2382 events_a=1225341 topics=63 a_restarts=11 b_restarts=5 a_rows=238639 b_rows=237839
2026-12-30 07:00:11 CYCLE cycle=112 epoch=20 kind=steady seconds=1317 runs=2 online=4 unmade=0 events=b state_a=568131/1225341 state_b=568131/1226741 kafka_records=1232823 duplicated=0 position_back=0 journal_committed=25033 journal_unknown=1 PASS
2026-12-30 07:25:54 RESOURCE cycle=113 epoch=20 kind=steady a_rss_mb=17 a_fds=17 a_age_s=3056 b_rss_mb=19 b_fds=39 b_age_s=3056 slot_a_mb=0 slot_b_mb=0 source_mb=644 sink_mb=2265 brokers_mb=3097 events_a=1567070 topics=87 a_restarts=20 b_restarts=10 a_rows=580368 b_rows=579568
2026-12-30 07:32:25 CYCLE cycle=113 epoch=20 kind=steady seconds=1933 runs=3 online=4 unmade=0 events=a state_a=842151/1567070 state_b=842151/1568470 kafka_records=1577522 duplicated=0 position_back=0 journal_committed=37726 journal_unknown=0 PASS
2026-12-30 07:58:25 RESOURCE cycle=114 epoch=20 kind=steady a_rss_mb=16 a_fds=17 a_age_s=5007 b_rss_mb=18 b_fds=38 b_age_s=5007 slot_a_mb=2 slot_b_mb=2 source_mb=759 sink_mb=3410 brokers_mb=3832 events_a=1901247 topics=111 a_restarts=28 b_restarts=15 a_rows=914545 b_rows=913745
2026-12-30 08:06:37 CYCLE cycle=114 epoch=20 kind=steady seconds=2052 runs=3 online=4 unmade=0 events=b state_a=1108995/1901247 state_b=1108995/1902647 kafka_records=1914667 duplicated=0 position_back=0 journal_committed=37758 journal_unknown=0 PASS
2026-12-30 08:41:29 RESOURCE cycle=115 epoch=20 kind=steady a_rss_mb=17 a_fds=17 a_age_s=7591 b_rss_mb=21 b_fds=38 b_age_s=7591 slot_a_mb=0 slot_b_mb=0 source_mb=965 sink_mb=3526 brokers_mb=4786 events_a=2351553 topics=143 a_restarts=37 b_restarts=20 a_rows=1364851 b_rows=1364051
2026-12-30 08:52:27 CYCLE cycle=115 epoch=20 kind=steady seconds=2750 runs=4 online=4 unmade=0 events=a state_a=1468261/2351553 state_b=1468261/2352953 kafka_records=2368955 duplicated=0 position_back=0 journal_committed=50465 journal_unknown=0 PASS
2026-12-30 09:10:39 RESOURCE cycle=116 epoch=21 kind=hard a_rss_mb=26 a_fds=17 a_age_s=973 b_rss_mb=30 b_fds=39 b_age_s=968 slot_a_mb=2 slot_b_mb=2 source_mb=285 sink_mb=482 brokers_mb=516 events_a=235121 topics=31 a_restarts=11 b_restarts=5 a_rows=219909 b_rows=218421
2026-12-30 09:14:06 CYCLE cycle=116 epoch=21 kind=hard seconds=1299 runs=2 online=4 unmade=0 events=b state_a=190182/235121 state_b=190182/235121 kafka_records=425793 duplicated=0 position_back=0 journal_committed=25246 journal_unknown=0 PASS
2026-12-30 09:31:36 RESOURCE cycle=117 epoch=21 kind=hard a_rss_mb=17 a_fds=17 a_age_s=987 b_rss_mb=20 b_fds=39 b_age_s=982 slot_a_mb=2 slot_b_mb=0 source_mb=377 sink_mb=1137 brokers_mb=1341 events_a=656619 topics=47 a_restarts=10 b_restarts=5 a_rows=219446 b_rows=218668
2026-12-30 09:38:13 CYCLE cycle=117 epoch=21 kind=hard seconds=1447 runs=2 online=4 unmade=0 events=a state_a=384925/656619 state_b=384925/657419 kafka_records=1040368 duplicated=0 position_back=0 journal_committed=25291 journal_unknown=0 PASS
2026-12-30 10:03:55 RESOURCE cycle=118 epoch=21 kind=steady a_rss_mb=17 a_fds=17 a_age_s=1744 b_rss_mb=29 b_fds=40 b_age_s=1744 slot_a_mb=0 slot_b_mb=0 source_mb=563 sink_mb=2358 brokers_mb=2670 events_a=1378954 topics=71 a_restarts=8 b_restarts=6 a_rows=352308 b_rows=351108
2026-12-30 10:09:22 CYCLE cycle=118 epoch=21 kind=steady seconds=1869 runs=3 online=4 unmade=0 events=b state_a=672609/1378954 state_b=672609/1380154 kafka_records=1387424 duplicated=0 position_back=0 journal_committed=37751 journal_unknown=0 PASS
2026-12-30 10:35:18 RESOURCE cycle=119 epoch=21 kind=steady a_rss_mb=17 a_fds=17 a_age_s=3627 b_rss_mb=20 b_fds=38 b_age_s=3627 slot_a_mb=0 slot_b_mb=0 source_mb=697 sink_mb=2509 brokers_mb=3413 events_a=1710349 topics=95 a_restarts=16 b_restarts=12 a_rows=683703 b_rows=682503
2026-12-30 10:42:30 CYCLE cycle=119 epoch=21 kind=steady seconds=1988 runs=3 online=4 unmade=0 events=a state_a=935336/1710349 state_b=935336/1711549 kafka_records=1721915 duplicated=0 position_back=0 journal_committed=37894 journal_unknown=0 PASS
2026-12-30 11:08:10 RESOURCE cycle=120 epoch=21 kind=steady a_rss_mb=17 a_fds=17 a_age_s=5599 b_rss_mb=19 b_fds=38 b_age_s=5599 slot_a_mb=0 slot_b_mb=0 source_mb=772 sink_mb=3675 brokers_mb=4123 events_a=2049114 topics=119 a_restarts=25 b_restarts=17 a_rows=1022468 b_rows=1021268
2026-12-30 11:17:09 CYCLE cycle=120 epoch=21 kind=steady seconds=2079 runs=3 online=4 unmade=0 events=b state_a=1205515/2049114 state_b=1205515/2050314 kafka_records=2063732 duplicated=0 position_back=0 journal_committed=37670 journal_unknown=0 PASS
2026-12-30 11:51:29 RESOURCE cycle=121 epoch=21 kind=steady a_rss_mb=15 a_fds=17 a_age_s=8198 b_rss_mb=17 b_fds=39 b_age_s=8198 slot_a_mb=0 slot_b_mb=0 source_mb=1059 sink_mb=3824 brokers_mb=5138 events_a=2510361 topics=151 a_restarts=33 b_restarts=22 a_rows=1483715 b_rows=1482515
2026-12-30 12:03:23 CYCLE cycle=121 epoch=21 kind=steady seconds=2774 runs=4 online=4 unmade=0 events=a state_a=1576498/2510361 state_b=1576498/2511561 kafka_records=2529073 duplicated=0 position_back=0 journal_committed=50378 journal_unknown=1 PASS
2026-12-30 12:21:33 RESOURCE cycle=122 epoch=22 kind=hard a_rss_mb=24 a_fds=17 a_age_s=976 b_rss_mb=29 b_fds=39 b_age_s=971 slot_a_mb=0 slot_b_mb=0 source_mb=279 sink_mb=455 brokers_mb=493 events_a=227202 topics=31 a_restarts=12 b_restarts=5 a_rows=208506 b_rows=207323
2026-12-30 12:24:55 CYCLE cycle=122 epoch=22 kind=hard seconds=1292 runs=2 online=4 unmade=0 events=b state_a=181999/227202 state_b=181999/227202 kafka_records=410829 duplicated=0 position_back=0 journal_committed=25268 journal_unknown=0 PASS
2026-12-30 12:42:12 RESOURCE cycle=123 epoch=22 kind=hard a_rss_mb=19 a_fds=17 a_age_s=974 b_rss_mb=26 b_fds=38 b_age_s=969 slot_a_mb=0 slot_b_mb=0 source_mb=366 sink_mb=1088 brokers_mb=1272 events_a=633771 topics=47 a_restarts=8 b_restarts=7 a_rows=213756 b_rows=212496
2026-12-30 12:48:32 CYCLE cycle=123 epoch=22 kind=hard seconds=1417 runs=2 online=4 unmade=0 events=a state_a=370890/633771 state_b=370890/634371 kafka_records=1001939 duplicated=0 position_back=0 journal_committed=25243 journal_unknown=0 PASS
2026-12-30 13:05:51 RESOURCE cycle=124 epoch=22 kind=steady a_rss_mb=17 a_fds=17 a_age_s=1233 b_rss_mb=20 b_fds=38 b_age_s=1233 slot_a_mb=0 slot_b_mb=0 source_mb=438 sink_mb=2261 brokers_mb=2353 events_a=1226216 topics=63 a_restarts=8 b_restarts=5 a_rows=237319 b_rows=236319
2026-12-30 13:10:35 CYCLE cycle=124 epoch=22 kind=steady seconds=1323 runs=2 online=4 unmade=0 events=b state_a=565804/1226216 state_b=565804/1227216 kafka_records=1233176 duplicated=0 position_back=0 journal_committed=25154 journal_unknown=0 PASS
2026-12-30 13:36:23 RESOURCE cycle=125 epoch=22 kind=steady a_rss_mb=17 a_fds=17 a_age_s=3065 b_rss_mb=19 b_fds=39 b_age_s=3065 slot_a_mb=0 slot_b_mb=0 source_mb=638 sink_mb=2248 brokers_mb=3067 events_a=1561052 topics=87 a_restarts=17 b_restarts=10 a_rows=572155 b_rows=571155
2026-12-30 13:42:55 CYCLE cycle=125 epoch=22 kind=steady seconds=1939 runs=3 online=4 unmade=0 events=a state_a=833058/1561052 state_b=833058/1562052 kafka_records=1570922 duplicated=0 position_back=0 journal_committed=37802 journal_unknown=0 PASS
2026-12-30 14:08:44 RESOURCE cycle=126 epoch=22 kind=steady a_rss_mb=17 a_fds=17 a_age_s=5006 b_rss_mb=19 b_fds=38 b_age_s=5006 slot_a_mb=0 slot_b_mb=0 source_mb=757 sink_mb=3415 brokers_mb=3830 events_a=1910616 topics=111 a_restarts=26 b_restarts=15 a_rows=921719 b_rows=920719
2026-12-30 14:17:04 CYCLE cycle=126 epoch=22 kind=steady seconds=2049 runs=3 online=4 unmade=0 events=b state_a=1114310/1910616 state_b=1114310/1911616 kafka_records=1923468 duplicated=0 position_back=0 journal_committed=37816 journal_unknown=0 PASS
2026-12-30 14:51:36 RESOURCE cycle=127 epoch=22 kind=steady a_rss_mb=18 a_fds=17 a_age_s=7578 b_rss_mb=22 b_fds=40 b_age_s=7578 slot_a_mb=0 slot_b_mb=0 source_mb=961 sink_mb=3532 brokers_mb=4781 events_a=2358337 topics=143 a_restarts=34 b_restarts=20 a_rows=1369440 b_rows=1368440
2026-12-30 15:02:49 CYCLE cycle=127 epoch=22 kind=steady seconds=2745 runs=4 online=4 unmade=0 events=a state_a=1471590/2358337 state_b=1471590/2359337 kafka_records=2375259 duplicated=0 position_back=0 journal_committed=50325 journal_unknown=1 PASS
2026-12-30 15:20:53 RESOURCE cycle=128 epoch=23 kind=hard a_rss_mb=21 a_fds=17 a_age_s=973 b_rss_mb=27 b_fds=39 b_age_s=968 slot_a_mb=0 slot_b_mb=0 source_mb=283 sink_mb=475 brokers_mb=525 events_a=245743 topics=31 a_restarts=10 b_restarts=5 a_rows=226984 b_rows=225757
2026-12-30 15:24:20 CYCLE cycle=128 epoch=23 kind=hard seconds=1291 runs=2 online=4 unmade=0 events=b state_a=199895/245743 state_b=199895/245743 kafka_records=446418 duplicated=0 position_back=0 journal_committed=25237 journal_unknown=0 PASS
2026-12-30 15:41:41 RESOURCE cycle=129 epoch=23 kind=hard a_rss_mb=16 a_fds=17 a_age_s=977 b_rss_mb=19 b_fds=39 b_age_s=972 slot_a_mb=0 slot_b_mb=0 source_mb=367 sink_mb=1139 brokers_mb=1326 events_a=667845 topics=47 a_restarts=8 b_restarts=5 a_rows=211709 b_rows=210905
2026-12-30 15:48:12 CYCLE cycle=129 epoch=23 kind=hard seconds=1432 runs=2 online=4 unmade=0 events=a state_a=386622/667845 state_b=386622/668645 kafka_records=1055336 duplicated=0 position_back=0 journal_committed=25146 journal_unknown=0 PASS
2026-12-30 16:05:33 RESOURCE cycle=130 epoch=23 kind=steady a_rss_mb=16 a_fds=17 a_age_s=1239 b_rss_mb=19 b_fds=39 b_age_s=1239 slot_a_mb=0 slot_b_mb=0 source_mb=439 sink_mb=2338 brokers_mb=2422 events_a=1276141 topics=63 a_restarts=8 b_restarts=5 a_rows=235101 b_rows=233901
2026-12-30 16:10:14 CYCLE cycle=130 epoch=23 kind=steady seconds=1322 runs=2 online=4 unmade=0 events=b state_a=581095/1276141 state_b=581095/1277741 kafka_records=1283851 duplicated=0 position_back=0 journal_committed=25265 journal_unknown=0 PASS
2026-12-30 16:36:03 RESOURCE cycle=131 epoch=23 kind=steady a_rss_mb=17 a_fds=17 a_age_s=3069 b_rss_mb=20 b_fds=39 b_age_s=3069 slot_a_mb=0 slot_b_mb=0 source_mb=640 sink_mb=2272 brokers_mb=3133 events_a=1618031 topics=87 a_restarts=16 b_restarts=10 a_rows=576991 b_rows=575791
2026-12-30 16:42:32 CYCLE cycle=131 epoch=23 kind=steady seconds=1938 runs=3 online=4 unmade=0 events=a state_a=854829/1618031 state_b=854829/1619631 kafka_records=1628843 duplicated=0 position_back=0 journal_committed=37911 journal_unknown=0 PASS
2026-12-30 17:08:20 RESOURCE cycle=132 epoch=23 kind=steady a_rss_mb=15 a_fds=17 a_age_s=5006 b_rss_mb=18 b_fds=40 b_age_s=5006 slot_a_mb=0 slot_b_mb=0 source_mb=739 sink_mb=3414 brokers_mb=3877 events_a=1964196 topics=111 a_restarts=25 b_restarts=16 a_rows=923156 b_rows=921956
2026-12-30 17:16:32 CYCLE cycle=132 epoch=23 kind=steady seconds=2040 runs=3 online=4 unmade=0 events=b state_a=1133225/1964196 state_b=1133225/1965796 kafka_records=1977974 duplicated=0 position_back=0 journal_committed=37721 journal_unknown=0 PASS
2026-12-30 17:50:52 RESOURCE cycle=133 epoch=23 kind=steady a_rss_mb=16 a_fds=17 a_age_s=7558 b_rss_mb=18 b_fds=39 b_age_s=7558 slot_a_mb=0 slot_b_mb=0 source_mb=995 sink_mb=3570 brokers_mb=4852 events_a=2418463 topics=143 a_restarts=34 b_restarts=21 a_rows=1377423 b_rows=1376223
2026-12-30 18:01:53 CYCLE cycle=133 epoch=23 kind=steady seconds=2721 runs=4 online=4 unmade=0 events=a state_a=1495961/2418463 state_b=1495961/2420063 kafka_records=2436227 duplicated=0 position_back=0 journal_committed=50487 journal_unknown=0 PASS
2026-12-30 18:20:06 RESOURCE cycle=134 epoch=24 kind=hard a_rss_mb=26 a_fds=17 a_age_s=978 b_rss_mb=29 b_fds=38 b_age_s=973 slot_a_mb=1 slot_b_mb=1 source_mb=283 sink_mb=469 brokers_mb=505 events_a=225492 topics=31 a_restarts=10 b_restarts=5 a_rows=206768 b_rows=205693
2026-12-30 18:23:30 CYCLE cycle=134 epoch=24 kind=hard seconds=1297 runs=2 online=4 unmade=0 events=b state_a=179937/225492 state_b=179937/225492 kafka_records=407000 duplicated=0 position_back=0 journal_committed=25174 journal_unknown=0 PASS
2026-12-30 18:40:52 RESOURCE cycle=135 epoch=24 kind=hard a_rss_mb=18 a_fds=17 a_age_s=980 b_rss_mb=19 b_fds=39 b_age_s=974 slot_a_mb=0 slot_b_mb=0 source_mb=370 sink_mb=1077 brokers_mb=1294 events_a=632647 topics=47 a_restarts=10 b_restarts=5 a_rows=215571 b_rows=214265
2026-12-30 18:47:15 CYCLE cycle=135 epoch=24 kind=hard seconds=1425 runs=2 online=4 unmade=0 events=a state_a=371280/632647 state_b=371280/633247 kafka_records=1002044 duplicated=0 position_back=0 journal_committed=25118 journal_unknown=0 PASS
2026-12-30 19:04:31 RESOURCE cycle=136 epoch=24 kind=steady a_rss_mb=16 a_fds=17 a_age_s=1230 b_rss_mb=19 b_fds=38 b_age_s=1230 slot_a_mb=0 slot_b_mb=0 source_mb=457 sink_mb=2337 brokers_mb=2400 events_a=1236063 topics=63 a_restarts=8 b_restarts=5 a_rows=247145 b_rows=246345
2026-12-30 19:09:11 CYCLE cycle=136 epoch=24 kind=steady seconds=1316 runs=2 online=4 unmade=0 events=b state_a=577248/1236063 state_b=577248/1237463 kafka_records=1243555 duplicated=0 position_back=0 journal_committed=25160 journal_unknown=0 PASS
2026-12-30 19:35:06 RESOURCE cycle=137 epoch=24 kind=steady a_rss_mb=16 a_fds=17 a_age_s=3065 b_rss_mb=19 b_fds=40 b_age_s=3065 slot_a_mb=0 slot_b_mb=0 source_mb=642 sink_mb=2270 brokers_mb=3105 events_a=1575036 topics=87 a_restarts=17 b_restarts=10 a_rows=586118 b_rows=585318
2026-12-30 19:41:30 CYCLE cycle=137 epoch=24 kind=steady seconds=1939 runs=3 online=4 unmade=0 events=a state_a=848379/1575036 state_b=848379/1576436 kafka_records=1585306 duplicated=0 position_back=0 journal_committed=37711 journal_unknown=0 PASS
2026-12-30 20:07:11 RESOURCE cycle=138 epoch=24 kind=steady a_rss_mb=16 a_fds=17 a_age_s=4990 b_rss_mb=19 b_fds=38 b_age_s=4990 slot_a_mb=0 slot_b_mb=0 source_mb=763 sink_mb=3434 brokers_mb=3862 events_a=1920585 topics=111 a_restarts=26 b_restarts=15 a_rows=931667 b_rows=930867
2026-12-30 20:15:21 CYCLE cycle=138 epoch=24 kind=steady seconds=2031 runs=3 online=4 unmade=0 events=b state_a=1125966/1920585 state_b=1125966/1921985 kafka_records=1933847 duplicated=0 position_back=0 journal_committed=37639 journal_unknown=0 PASS
2026-12-30 20:49:38 RESOURCE cycle=139 epoch=24 kind=steady a_rss_mb=15 a_fds=17 a_age_s=7537 b_rss_mb=18 b_fds=39 b_age_s=7537 slot_a_mb=0 slot_b_mb=0 source_mb=940 sink_mb=3551 brokers_mb=4811 events_a=2374467 topics=143 a_restarts=34 b_restarts=20 a_rows=1385549 b_rows=1384749
2026-12-30 21:00:34 CYCLE cycle=139 epoch=24 kind=steady seconds=2713 runs=4 online=4 unmade=0 events=a state_a=1489351/2374467 state_b=1489351/2375867 kafka_records=2391861 duplicated=0 position_back=0 journal_committed=50228 journal_unknown=0 PASS
2026-12-30 21:18:42 RESOURCE cycle=140 epoch=25 kind=hard a_rss_mb=25 a_fds=17 a_age_s=977 b_rss_mb=29 b_fds=40 b_age_s=971 slot_a_mb=0 slot_b_mb=0 source_mb=282 sink_mb=473 brokers_mb=507 events_a=227412 topics=31 a_restarts=11 b_restarts=5 a_rows=210749 b_rows=209692
2026-12-30 21:22:08 CYCLE cycle=140 epoch=25 kind=hard seconds=1294 runs=2 online=4 unmade=0 events=b state_a=182340/227412 state_b=182340/227412 kafka_records=412146 duplicated=0 position_back=0 journal_committed=25160 journal_unknown=0 PASS
2026-12-30 21:39:28 RESOURCE cycle=141 epoch=25 kind=hard a_rss_mb=18 a_fds=17 a_age_s=978 b_rss_mb=26 b_fds=39 b_age_s=973 slot_a_mb=0 slot_b_mb=0 source_mb=373 sink_mb=1089 brokers_mb=1312 events_a=642080 topics=47 a_restarts=8 b_restarts=5 a_rows=218687 b_rows=217516
2026-12-30 21:45:58 CYCLE cycle=141 epoch=25 kind=hard seconds=1430 runs=2 online=4 unmade=0 events=a state_a=378892/642080 state_b=378892/642680 kafka_records=1019974 duplicated=0 position_back=0 journal_committed=25111 journal_unknown=0 PASS
2026-12-30 22:03:17 RESOURCE cycle=142 epoch=25 kind=steady a_rss_mb=16 a_fds=17 a_age_s=1237 b_rss_mb=19 b_fds=40 b_age_s=1237 slot_a_mb=3 slot_b_mb=0 source_mb=440 sink_mb=2359 brokers_mb=2406 events_a=1236121 topics=63 a_restarts=8 b_restarts=5 a_rows=230045 b_rows=228845
2026-12-30 22:07:56 CYCLE cycle=142 epoch=25 kind=steady seconds=1318 runs=2 online=4 unmade=0 events=b state_a=567036/1236121 state_b=567036/1237521 kafka_records=1243597 duplicated=0 position_back=0 journal_committed=25167 journal_unknown=0 PASS
2026-12-30 22:33:49 RESOURCE cycle=143 epoch=25 kind=steady a_rss_mb=18 a_fds=17 a_age_s=3069 b_rss_mb=20 b_fds=39 b_age_s=3069 slot_a_mb=0 slot_b_mb=0 source_mb=649 sink_mb=2312 brokers_mb=3136 events_a=1584686 topics=87 a_restarts=17 b_restarts=10 a_rows=578610 b_rows=577410
2026-12-30 22:40:23 CYCLE cycle=143 epoch=25 kind=steady seconds=1947 runs=3 online=4 unmade=0 events=a state_a=846861/1584686 state_b=846861/1586086 kafka_records=1595132 duplicated=0 position_back=0 journal_committed=37789 journal_unknown=0 PASS
2026-12-30 23:06:16 RESOURCE cycle=144 epoch=25 kind=steady a_rss_mb=18 a_fds=17 a_age_s=5016 b_rss_mb=20 b_fds=38 b_age_s=5016 slot_a_mb=0 slot_b_mb=0 source_mb=765 sink_mb=3479 brokers_mb=3884 events_a=1929060 topics=111 a_restarts=26 b_restarts=15 a_rows=922984 b_rows=921784
2026-12-30 23:14:29 CYCLE cycle=144 epoch=25 kind=steady seconds=2046 runs=3 online=4 unmade=0 events=b state_a=1121919/1929060 state_b=1121919/1930460 kafka_records=1942592 duplicated=0 position_back=0 journal_committed=37828 journal_unknown=0 PASS
2026-12-30 23:48:45 RESOURCE cycle=145 epoch=25 kind=steady a_rss_mb=17 a_fds=17 a_age_s=7565 b_rss_mb=19 b_fds=38 b_age_s=7565 slot_a_mb=0 slot_b_mb=0 source_mb=952 sink_mb=3583 brokers_mb=4835 events_a=2381693 topics=143 a_restarts=34 b_restarts=20 a_rows=1375617 b_rows=1374417
2026-12-30 23:59:44 CYCLE cycle=145 epoch=25 kind=steady seconds=2715 runs=4 online=4 unmade=0 events=a state_a=1484516/2381693 state_b=1484516/2383093 kafka_records=2399379 duplicated=0 position_back=0 journal_committed=50278 journal_unknown=0 PASS
2026-12-30 23:59:44 END passed=145 seconds=259364
```

### `1.0.0` (only the number changed)

`make check`: exit code 0. `make deny`: `advisories ok, bans ok, licenses ok, sources ok`. `cdc --version`: `cdc 1.0.0`.

CI runs 52776244782, 52776299865 (PR #13): all ten jobs succeeded. 52875075917 (the merge commit `8382a8c` on `main`, tag `v1.0.0`): all ten jobs succeeded.
