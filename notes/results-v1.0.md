# v1.0(Phase 10) 실행 결과

각 Step의 dev-log 항목이 근거로 삼는 실행의 결과 줄(`PASS`, `FAIL`, `ALL PASS`, `RESULT`)을 명령과 함께 그대로 둔다. 실패한 실행도 둔다. 커밋별 CI 실행은 끝에 있다. 장비는 맥미니(Apple M1 8코어, 16 GB, 컨테이너에 12 GB)다.

## Step 1: 장비의 확인과 선행 확인 (2026-12-27)

**`make check`**: 통과(`the experiments build`, 3분 29초). **`make smoke`**, **`make live`**: 통과(`PASS order=3 INSERT,UPDATE,DELETE`). **`make verifier-check`**: `PASS` 62줄, `ALL PASS`.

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

**`sh experiments/v10-precheck/q1-debezium-records/run.sh`**: 두 번, 레코드 47개씩. 둘째 실행의 원문이 `records.txt`다.

**`cargo deny check advisories`**(0.22.3; 작업 공간, `debezium-compare`, `kafka-contract`, `kafka-precheck`): `advisories ok` 네 번. **`gitleaks git --redact .`**(8.30.1): `93 commits scanned`, `no leaks found`.

## Step 3: 삭제 표식, 지정한 키 (2026-12-27)

**`make check`**: 통과. **`make sim SEEDS=20000 START=1`**: `simulation: seeds 1..20001 run, 0 failed`.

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

`make check` 종료 코드 0. `make sim SEEDS=20000 START=20001`:

```text
simulation: seeds 20001..40001 run, 0 failed
```

`sh experiments/debezium-compare/records.sh`. 인코더를 고치기 전의 실행은 `RESULT records tables=9 compared=59 different=99`, `FAIL  the records differ`였다. 고친 뒤:

```text
RESULT records tables=9 compared=59 different=0
PASS  the records are those of Debezium but for the differences that are listed
```

`make kafka-sink ONLY="format"`(`contract`는 같은 트리에서 앞서 PASS):

```text
PASS  format: a sink keeps its format: another one is refused by the pipeline, `cdc setup sink` and `cdc snapshot`, and the sink is unchanged; two snapshots in the Debezium format: 4 rows as r, no marker in the table's topic, 4 of them in fdeb.snapshots
ALL PASS: format
```

`make kafka-sink ONLY="tombstones"`, 미리 빌드된 `kafka_put`을 지운 뒤:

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

실행 52097459317(커밋 `ff55d53`, Step 3): `check`, `sim`, `verify`, `faults`, `snapshot`, `ops` 성공, **`kafka-sink` 실패**. 이 기록을 쓸 때 `kafka-faults`, `kafka-cluster`는 실행 중이었다.

```text
PASS  tombstones: another key for a table the sink has events of, and none, are refused; the position record is unchanged
make: *** [Makefile:95: kafka-sink] Error 127
```

원인은 스크립트다. `tombstones`가 쓰는 `kafka_put`을 뒤의 부분만 빌드했다. 그 부분 뒤의 `damage`, `snapshot`은 이 실행에서 돌지 않았다.

## Step 4 (2026-12-27, 맥미니)

`sh experiments/debezium-compare/records.sh`

```text
RESULT records tables=9 compared=59 different=0
PASS  the records are those of Debezium but for the differences that are listed
```

`make kafka-sink ONLY="contract format"`의 첫 실행은 부분 `format`에서 실패했다. 기대한 레코드 수가 틀렸다(슬롯이 먼저 있어 앞의 두 행도 전달된다). `contract`는 통과했다. 기대값을 고친 뒤 `ONLY="format"`:

```text
FAIL  format: the records of accounts are: 2 - 4 c 2 d
PASS  format: a sink keeps its format: another one is refused by the pipeline, `cdc setup sink` and `cdc snapshot`, and the sink is unchanged; two snapshots in the Debezium format: 4 rows as r, no marker in the table's topic, 4 of them in fdeb.snapshots
ALL PASS: format
```

`make check`: 종료 코드 0. `make sim SEEDS=20000 START=20001`:

```text
simulation: seeds 20001..40001 run, 0 failed
```

**Step 3의 커밋 `ff55d53`의 CI(실행 52097459317)에서 `kafka-sink`가 실패했다.** 부분 `tombstones`가 쓰는 프로그램 `kafka_put`을 그 뒤의 부분이 빌드한다. 새 장비에는 없으므로 종료 코드 127로 끝났다. 이 장비에는 앞의 실행이 남긴 것이 있어 드러나지 않았다. 스크립트의 시작에서 빌드하게 고치고, 파일을 지운 뒤 다시 돌렸다. `make kafka-sink ONLY="tombstones"`:

```text
make: *** [Makefile:95: kafka-sink] Error 127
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
