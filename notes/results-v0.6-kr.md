# Phase 6 (v0.6) 테스트·검증·측정 결과

[English](results-v0.6.md) | 한국어

Phase 6의 각 Step에서 실행한 검증과 측정의 결과 줄을 원문 그대로 모은 기록이다. 해석은 `notes/dev-log-v0.6.md`와 `notes/v0.6-spec.md`에 있다.

## CI

| 커밋 | 내용 | 실행 번호 | 결과 |
|---|---|---|---|
| `dda8538` | PR #7의 병합(`main`) | 50598793810 | 네 작업 통과 |
| `16a7a82` | 명세 초안 | 50598612782 | 통과 |
| `b7d3d4b` | Step 1의 선행 확인 | 50602251616 | 통과 |
| `3d91e2d` | Step 2의 인코더 | 50607152491 | 네 작업 통과 |
| `da68972` | README의 테이블 종류 | 50608518074 | 통과 |
| `0c8ba6e` | Step 3의 Kafka Sink | 50615670770 | 네 작업 통과(`rdkafka`의 첫 CI 빌드) |
| `84825e9` | Step 4의 Sink 인터페이스 점검 | 50624666213 | 네 작업 통과 |
| `8c4259c` | Step 5의 `verifier`가 Kafka에서 읽는다 | 50638756969 | 네 작업 통과 |
| `e282609` | Step 6의 Kafka 경로 고장 주입 | 50686818323 | 네 작업 통과 |
| `416c651` | Step 7의 측정 | 50704014149 | 네 작업 통과 |
| `de6fd81` | Step 8의 CI 작업 | 50706118130 | 여섯 작업 통과(`kafka-sink` 14분, `kafka-faults` 18분) |
| `070e296` | Phase 끝의 결과 기록 | 50720370082 (push) | **`kafka-faults` 실패**(`big`). 나머지 다섯 통과 |
| `070e296` | 같은 커밋, PR #8 | 50720395697 (pull_request) | 여섯 작업 통과 |

## Step 1: 선행 확인 (2026-12-20)

환경: Apache Kafka 4.4.0(`apache/kafka:4.4.0`, KRaft, 브로커 1대), rdkafka 0.40.0(librdkafka 2.16.0), 릴리스 빌드. `experiments/kafka-precheck`.

**첫 실행: 위치 레코드 2만 건이 18분이 지나도 끝나지 않아 멈췄다.** 결과 줄은 브로커의 버전 한 줄뿐이다. 원인은 아래 `cost`의 `flush` 시간이다. 건수를 300으로 줄였다.

**`kafka-precheck cost`, `PC_RECORDS=300 kafka-precheck p2`**

```text
RESULT cost one record per transaction, 30 transactions: flush 105.7 ms, commit_transaction 5.8 ms each
RESULT p2 300 position records, one transaction each: 33069.6 ms
RESULT p2 after commits: watermarks read_uncommitted (0, 600), read_committed (0, 600)
RESULT p2 after commits: from the beginning 300 records, last Some("position 299"), end signalled true: 1158.6 ms
RESULT p2 after commits: from the high watermark: last Some("position 299"), 2 offsets back, 1 reads: 635.4 ms
RESULT p2 after commits: from the read_committed watermark: last Some("position 299"), 2 offsets back, 1 reads: 621.2 ms
RESULT p2 after commits: OffsetTail(2): Some("position 299"), end signalled true: 1124.9 ms
RESULT p2 after 5000 aborted records: watermarks read_uncommitted (0, 5601), read_committed (0, 5601)
RESULT p2 after 5000 aborted records: from the beginning 300 records, last Some("position 299"), end signalled true: 1119.9 ms
RESULT p2 after 5000 aborted records: from the high watermark: last Some("position 299"), 8192 offsets back, 13 reads: 8159.8 ms
RESULT p2 after 5000 aborted records: from the read_committed watermark: last Some("position 299"), 8192 offsets back, 13 reads: 8136.0 ms
RESULT p2 after 5000 aborted records: OffsetTail(2): None, end signalled true: 1134.4 ms
RESULT p2 with a transaction of 10 records left open: watermarks read_uncommitted (0, 5611), read_committed (0, 5601)
RESULT p2 with a transaction of 10 records left open: from the beginning 300 records, last Some("position 299"), end signalled true: 1123.8 ms
RESULT p2 with a transaction of 10 records left open: from the high watermark: last Some("position 299"), 8192 offsets back, 13 reads: 21647.1 ms
RESULT p2 with a transaction of 10 records left open: from the read_committed watermark: last Some("position 299"), 8192 offsets back, 13 reads: 8099.3 ms
RESULT p2 with a transaction of 10 records left open: OffsetTail(2): None, end signalled true: 1125.1 ms
```

**`kafka-precheck p3`, `p5`, `p4`, `p7`, `PC_ROWS=3000000 kafka-precheck p4`(앞의 두 줄), `ONLY=p6 sh run.sh`**

```text
RESULT p3 topic 0: created in 147.4 ms, first transaction to it 113.5 ms
RESULT p3 topic 0: 3 of 3 records read back
RESULT p3 topic 1: created in 152.1 ms, first transaction to it 106.0 ms
RESULT p3 topic 1: 3 of 3 records read back
RESULT p3 topic 2: created in 151.4 ms, first transaction to it 114.1 ms
RESULT p3 topic 2: 3 of 3 records read back
RESULT p3 topic 3: created in 157.9 ms, first transaction to it 109.8 ms
RESULT p3 topic 3: 3 of 3 records read back
RESULT p3 topic 4: created in 158.6 ms, first transaction to it 113.3 ms
RESULT p3 topic 4: 3 of 3 records read back
RESULT p5 partition 0: 29 records, in order true, copies of the truncate 1, at place Some(14)
RESULT p5 partition 1: 19 records, in order true, copies of the truncate 1, at place Some(9)
RESULT p5 partition 2: 15 records, in order true, copies of the truncate 1, at place Some(7)
PASS  p5 explicit partitions and a record copied to every partition, one transaction
RESULT p4 one transaction of 1000000 records of 300 bytes: handed over in 395.0 ms, flush and commit 144.0 ms, 1855320 records/s, peak RSS 85 MB (queue limit 32 MB)
RESULT p4 end offsets of the three partitions together: 1000003
RESULT p4 transaction.timeout.ms=900000: accepted
RESULT p4 transaction.timeout.ms=900001: refused: Transaction error: Failed to acquire transactional PID from broker TxnCoordinator/1: Broker: Transaction timeout is larger than the maximum value allowed by the broker's max.transaction.timeout.ms
RESULT p4 transaction.timeout.ms=3600000: refused: Transaction error: Failed to acquire transactional PID from broker TxnCoordinator/1: Broker: Transaction timeout is larger than the maximum value allowed by the broker's max.transaction.timeout.ms
RESULT p7 takeover=false: 5 records committed behind an open transaction: a reader of committed records sees 0, end signalled true; watermarks read_uncommitted (0, 16), read_committed (0, 0)
RESULT p7 takeover=false: the 5 records became readable 20.1 s after the first look (transaction.timeout.ms=10000)
RESULT p7 takeover=true: 5 records committed behind an open transaction: a reader of committed records sees 0, end signalled true; watermarks read_uncommitted (0, 16), read_committed (0, 0)
RESULT p7 takeover=true: a new producer with the same transactional.id initialised in 594.8 ms
RESULT p7 takeover=true: the 5 records became readable 4.4 s after the first look (transaction.timeout.ms=10000)
RESULT p4 one transaction of 3000000 records of 300 bytes: handed over in 1251.9 ms, flush and commit 113.1 ms, 2197752 records/s, peak RSS 106 MB (queue limit 32 MB)
RESULT p4 end offsets of the three partitions together: 3000003
RESULT broker 4.4.0, image apache/kafka:4.4.0
RESULT p6 through the proxy:
RESULT ping committed in 1179.2 ms through 127.0.0.1:55495
RESULT p6 with the proxy closed (a failure is expected):
RESULT ping failed in 30038.5 ms: Transaction error: Timed out waiting for operation to finish, retry call to resume
RESULT p6 directly, while the proxy is closed:
RESULT ping committed in 193.8 ms through 127.0.0.1:55493
RESULT p6 through the proxy with 20 ms added each way downstream:
RESULT ping committed in 786.4 ms through 127.0.0.1:55495
```

**처음 빌드(`rm -rf target; cargo build --release --locked`)**: 9.66초.

**`make kafka-precheck` (전체를 한 번에, 스크립트를 고친 뒤)**

```text
RESULT broker 4.4.0, image apache/kafka:4.4.0
RESULT cost one record per transaction, 30 transactions: flush 106.2 ms, commit_transaction 6.6 ms each
RESULT p2 300 position records, one transaction each: 32498.3 ms
RESULT p2 after commits: watermarks read_uncommitted (0, 600), read_committed (0, 600)
RESULT p2 after commits: from the beginning 300 records, last Some("position 299"), end signalled true: 1133.6 ms
RESULT p2 after commits: from the high watermark: last Some("position 299"), 2 offsets back, 1 reads: 611.8 ms
RESULT p2 after commits: from the read_committed watermark: last Some("position 299"), 2 offsets back, 1 reads: 620.9 ms
RESULT p2 after commits: OffsetTail(2): Some("position 299"), end signalled true: 1120.3 ms
RESULT p2 after 5000 aborted records: watermarks read_uncommitted (0, 5601), read_committed (0, 5601)
RESULT p2 after 5000 aborted records: from the beginning 300 records, last Some("position 299"), end signalled true: 1120.0 ms
RESULT p2 after 5000 aborted records: from the high watermark: last Some("position 299"), 8192 offsets back, 13 reads: 8072.4 ms
RESULT p2 after 5000 aborted records: from the read_committed watermark: last Some("position 299"), 8192 offsets back, 13 reads: 8080.1 ms
RESULT p2 after 5000 aborted records: OffsetTail(2): None, end signalled true: 1116.2 ms
RESULT p2 with a transaction of 10 records left open: watermarks read_uncommitted (0, 5611), read_committed (0, 5601)
RESULT p2 with a transaction of 10 records left open: from the beginning 300 records, last Some("position 299"), end signalled true: 1122.0 ms
RESULT p2 with a transaction of 10 records left open: from the high watermark: last Some("position 299"), 8192 offsets back, 13 reads: 21559.8 ms
RESULT p2 with a transaction of 10 records left open: from the read_committed watermark: last Some("position 299"), 8192 offsets back, 13 reads: 8035.9 ms
RESULT p2 with a transaction of 10 records left open: OffsetTail(2): None, end signalled true: 1117.9 ms
RESULT p3 topic 0: created in 142.8 ms, first transaction to it 109.0 ms
RESULT p3 topic 0: 3 of 3 records read back
RESULT p3 topic 1: created in 143.7 ms, first transaction to it 108.5 ms
RESULT p3 topic 1: 3 of 3 records read back
RESULT p3 topic 2: created in 148.1 ms, first transaction to it 107.3 ms
RESULT p3 topic 2: 3 of 3 records read back
RESULT p3 topic 3: created in 142.4 ms, first transaction to it 107.7 ms
RESULT p3 topic 3: 3 of 3 records read back
RESULT p3 topic 4: created in 142.4 ms, first transaction to it 108.9 ms
RESULT p3 topic 4: 3 of 3 records read back
RESULT p4 one transaction of 1000000 records of 300 bytes: handed over in 405.2 ms, flush and commit 131.2 ms, 1864237 records/s, peak RSS 81 MB (queue limit 32 MB)
RESULT p4 end offsets of the three partitions together: 1000003
RESULT p4 transaction.timeout.ms=900000: accepted
RESULT p4 transaction.timeout.ms=900001: refused: Transaction error: Failed to acquire transactional PID from broker TxnCoordinator/1: Broker: Transaction timeout is larger than the maximum value allowed by the broker's max.transaction.timeout.ms
RESULT p4 transaction.timeout.ms=3600000: refused: Transaction error: Failed to acquire transactional PID from broker TxnCoordinator/1: Broker: Transaction timeout is larger than the maximum value allowed by the broker's max.transaction.timeout.ms
RESULT p5 partition 0: 29 records, in order true, copies of the truncate 1, at place Some(14)
RESULT p5 partition 1: 19 records, in order true, copies of the truncate 1, at place Some(9)
RESULT p5 partition 2: 15 records, in order true, copies of the truncate 1, at place Some(7)
PASS  p5 explicit partitions and a record copied to every partition, one transaction
RESULT p7 takeover=false: 5 records committed behind an open transaction: a reader of committed records sees 0, end signalled true; watermarks read_uncommitted (0, 16), read_committed (0, 0)
RESULT p7 takeover=false: the 5 records became readable 13.3 s after the first look (transaction.timeout.ms=10000)
RESULT p7 takeover=true: 5 records committed behind an open transaction: a reader of committed records sees 0, end signalled true; watermarks read_uncommitted (0, 16), read_committed (0, 0)
RESULT p7 takeover=true: a new producer with the same transactional.id initialised in 1025.9 ms
RESULT p7 takeover=true: the 5 records became readable 3.5 s after the first look (transaction.timeout.ms=10000)
RESULT p6 through the proxy:
RESULT ping committed in 169.9 ms through 127.0.0.1:55495
RESULT p6 with the proxy closed (a failure is expected):
RESULT ping failed in 30077.6 ms: Transaction error: Timed out waiting for operation to finish, retry call to resume
RESULT p6 directly, while the proxy is closed:
RESULT ping committed in 177.5 ms through 127.0.0.1:55493
RESULT p6 through the proxy with 20 ms added each way downstream:
RESULT ping committed in 308.6 ms through 127.0.0.1:55495
DONE
```

## Step 2: 인코더 인터페이스와 `cdc-json` (2026-12-20)

옮긴 뒤의 코드로 실행했다. PostgreSQL 17.

**`make sim`** (5,000 시드)

```text
test seeds_hold_the_invariants ... ok
test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 3 filtered out; finished in 2.30s
```

**`make verifier-check`**

```text
PASS  undamaged events: state tables=4 source_rows=41 events=79 rebuilt_rows=41 missing=0 extra=0 different=0
PASS  a changed value in the last event of a row is reported as different
PASS  a removed DELETE is reported as an extra row
PASS  a removed INSERT is reported as a missing row
PASS  a removed UPDATE is reported as different
PASS  a comparison that cannot be made ends with code 2, not with a verdict
PASS  undamaged events: events from=0/19AB370 upto=0/1AC7708 reference_transactions=201 reference_events=2381 sink_transactions=201 sink_events=2381 missing=0 extra=0 different=0 misordered=0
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
PASS  undamaged state of the load: state tables=10 source_rows=2077 events=2460 rebuilt_rows=2077 missing=0 extra=0 different=0
PASS  a removed TRUNCATE is reported as the rows that are still there
PASS  a row whose value was not delivered and is in no earlier event is reported as different
PASS  a made-up value in the last event of a row is reported as different
PASS  undamaged schemas: schemas tables=10 versions=20 events=2460 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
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

**`make verify BIG_ROWS=100000 ROUNDS=6 QUIET_SECS=120`**

```text
PASS  4 idle advance: slot moved from 0/199BE70 to 0/19EA460 with no row events
PASS  msg: four logical messages, in and outside transactions, were dropped; the row beside them was stored
PASS  6 reconnect: recovered from walsender, sink connection, source restart and sink restart (4 restarts)
PASS  5 backpressure: sink blocked 15 s, same connection, 30000 rows stored afterwards
PASS  graceful stop: exit 0, slot position equals checkpoint
PASS  3 crash safety: 6 crashes under load, 31406 events, state identical
PASS  9 large transaction: 100000 rows in 5 s, peak RSS 12 MB
PASS  separation: no row_events or row_checkpoint in the source
PASS  schema: 131406 events of format 2, numbers as numbers, all pointing to one version that equals the catalog
PASS  role: the pipeline ran as cdc_replicator; the server refuses it reading and writing the table and creating objects; the roles own nothing
PASS  match: refused an empty sink, a sink of another source, another timeline, a source taken back, the source as its own sink, and a source without the publication
PASS  one: second pipeline ended after 30 s, start right after kill -9, superseded pipeline ended at its commit, and while idle at its restart
PASS  8 start check: refused, slot ahead of checkpoint
PASS  7 slot invalidation: running consumer exited with 1, restart refused
PASS  hang: source frozen, then sink frozen, each until 15 s after the pipeline noticed (limits: 10 s of silence, 30 s for a call); restarted 2 and 2 times, caught up, state identical
PASS  quiet: 120 s on an idle source with wal_sender_timeout=10s: no restart, same connection
PASS  multi: 4 rows of 26 typed columns; a transaction over three kinds of identity in order (orders UPDATE, order_items UPDATE, order_items UPDATE, accounts UPDATE, accounts UPDATE, order_items DELETE, accounts DELETE); TRUNCATE of two published tables as two events
PASS  multi: events from=0/199BE70 upto=0/19A1360 reference_transactions=5 reference_events=21 sink_transactions=5 sink_events=21 missing=0 extra=0 different=0 misordered=0
PASS  multi: state tables=4 source_rows=2 events=21 rebuilt_rows=2 missing=0 extra=0 different=0; schemas tables=4 versions=4 events=21 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  ddl: a crash at each of four points of the transaction that uses a schema first left one version each; 13 versions of one table through added, dropped and re-added columns, a wider type, two identities and a new name; events from=0/19A2890 upto=0/19B12A0 reference_transactions=13 reference_events=17 sink_transactions=13 sink_events=17 missing=0 extra=0 different=0 misordered=0; state tables=5 source_rows=8 events=17 rebuilt_rows=8 missing=0 extra=0 different=0
PASS  ddl: after ADD COLUMN DEFAULT and RENAME COLUMN the events are still the server's (reference_events=19 sink_transactions=15 sink_events=19 missing=0 extra=0 different=0 misordered=0); the rebuilt state differs, as the spec says
PASS  load: two runs of seed 1 sent the same SQL; load seed=1 run=1 sessions=6 transactions=1800 committed=1547 rolled_back=253 failed=27 unknown=0 reconnects=0 ddl=55 seconds=9.5; 186766 events, state identical; 387 transactions spilled to disk, 340 long values
PASS  load: events from=0/199BE70 upto=0/452A7C8 reference_transactions=1421 reference_events=186766 sink_transactions=1421 sink_events=186766 missing=0 extra=0 different=0 misordered=0
PASS  load: journal transactions=1674 committed=1421 rolled_back=253 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0
PASS  load: 14 not delivered, 68 changed keys, 47 TRUNCATE, 16 tables, 272 transactions of three tables or more; schemas tables=16 versions=71 events=186766 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  i7 idle source: 0 bytes of WAL in 45 s without the pipeline, 0 with it; the slot advanced meanwhile
ALL PASS: 4 msg 6 5 stop 3 9 match one 8 7 hang quiet multi ddl load i7
```

**`make faults`**

```text
PASS  crash: the pipeline died at four points and by a signal, and went on each time
PASS  servers: walsender ended, source restarted with 1 transactions open, sink restarted; 3 restarts so far
PASS  down: sink unreachable for 60 s, the pipeline kept trying; the log reported up to 6026232 bytes of WAL kept
PASS  net source: silent both ways, one way each, 300 ms late, 20 kB/s, reset; 11 restarts so far
PASS  net sink: silent both ways, one way each, 300 ms late, 20 kB/s, reset; 15 restarts so far
PASS  load: 25 runs, 4 reconnects of its sessions, 0 transactions with unknown outcome; the pipeline restarted 15 times
PASS  state tables=204 source_rows=84540 events=104212 rebuilt_rows=84540 missing=0 extra=0 different=0
PASS  events from=0/1999530 upto=0/5A5B698 reference_transactions=11824 reference_events=104212 sink_transactions=11824 sink_events=104212 missing=0 extra=0 different=0 misordered=0
PASS  journal transactions=13778 committed=11824 rolled_back=1954 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0
PASS  schemas tables=204 versions=698 events=104212 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
ALL PASS: crash servers down net
```


## Step 3: Kafka Sink (2026-12-20)

PostgreSQL 17, Kafka 4.4.0(`apache/kafka:4.4.0`, 브로커 한 대), `rdkafka` 0.40.

**`make kafka-sink`** — 첫 두 번의 실행(실패). `one`의 세 번째 경우를 실제 인수와 다르게 만든 검사의 잘못이었다(`notes/dev-log-v0.6.md` Step 3의 실수).

```text
PASS  contract: 10 scenarios on the broker: commit, what is not committed, a position that moved, one writer, a transaction open for too long, schema versions, partitions and TRUNCATE, a sink that was not set up, a record that is too large, two tables for one topic
PASS  setup: two compacted topics and the first position record at the slot's position 0/19994F8; a second setup changes nothing; a sink that was not set up, a prefix with a dot and a broker that does not answer (5 s) are refused
PASS  events: 46 events of three tables in topics of 3 partitions; no key and partition 0 for identity FULL; 30 keys in the partitions Kafka's Java client chooses; a changed key is one event under the old key; order within each partition; TRUNCATE once in every partition; a changed schema is version 2, once
PASS  crash: the pipeline ended at each of the four points and the next run went on: 28 events are read, none twice; before the commit none of them was read, after it all; the 6 events of the commit that was interrupted are in the log twice for a consumer that does not ask for committed records
FAIL  one: a superseded pipeline kept running (restarted)
```

```text
PASS  contract: 10 scenarios on the broker: commit, what is not committed, a position that moved, one writer, a transaction open for too long, schema versions, partitions and TRUNCATE, a sink that was not set up, a record that is too large, two tables for one topic
PASS  setup: two compacted topics and the first position record at the slot's position 0/19994F8; a second setup changes nothing; a sink that was not set up, a prefix with a dot and a broker that does not answer (5 s) are refused
PASS  events: 46 events of three tables in topics of 3 partitions; no key and partition 0 for identity FULL; 30 keys in the partitions Kafka's Java client chooses; a changed key is one event under the old key; order within each partition; TRUNCATE once in every partition; a changed schema is version 2, once
PASS  crash: the pipeline ended at each of the four points and the next run went on: 28 events are read, none twice; before the commit none of them was read, after it all; the 6 events of the commit that was interrupted are in the log twice for a consumer that does not ask for committed records
FAIL  one: a superseded pipeline kept running (restarted)
```

**`make kafka-sink`** — 검사를 고친 뒤 두 번 연속.

```text
PASS  contract: 10 scenarios on the broker: commit, what is not committed, a position that moved, one writer, a transaction open for too long, schema versions, partitions and TRUNCATE, a sink that was not set up, a record that is too large, two tables for one topic
PASS  setup: two compacted topics and the first position record at the slot's position 0/19994F8; a second setup changes nothing; a sink that was not set up, a prefix with a dot and a broker that does not answer (5 s) are refused
PASS  events: 46 events of three tables in topics of 3 partitions; no key and partition 0 for identity FULL; 30 keys in the partitions Kafka's Java client chooses; a changed key is one event under the old key; order within each partition; TRUNCATE once in every partition; a changed schema is version 2, once
PASS  crash: the pipeline ended at each of the four points and the next run went on: 28 events are read, none twice; before the commit none of them was read, after it all; the 6 events of the commit that was interrupted are in the log twice for a consumer that does not ask for committed records
PASS  one: a pipeline whose sink another pipeline opened ended as superseded at its next commit, at its next idle advance, and at its restart before opening the sink; it did not start again and did not write the position record; the next pipeline went on and no event is read twice
ALL PASS: contract setup events crash one
```

```text
PASS  contract: 10 scenarios on the broker: commit, what is not committed, a position that moved, one writer, a transaction open for too long, schema versions, partitions and TRUNCATE, a sink that was not set up, a record that is too large, two tables for one topic
PASS  setup: two compacted topics and the first position record at the slot's position 0/19994F8; a second setup changes nothing; a sink that was not set up, a prefix with a dot and a broker that does not answer (5 s) are refused
PASS  events: 46 events of three tables in topics of 3 partitions; no key and partition 0 for identity FULL; 30 keys in the partitions Kafka's Java client chooses; a changed key is one event under the old key; order within each partition; TRUNCATE once in every partition; a changed schema is version 2, once
PASS  crash: the pipeline ended at each of the four points and the next run went on: 28 events are read, none twice; before the commit none of them was read, after it all; the 6 events of the commit that was interrupted are in the log twice for a consumer that does not ask for committed records
PASS  one: a pipeline whose sink another pipeline opened ended as superseded at its next commit, at its next idle advance, and at its restart before opening the sink; it did not start again and did not write the position record; the next pipeline went on and no event is read twice
ALL PASS: contract setup events crash one
```

그 전에 일부만 실행한 것: `ONLY="setup events"`는 `setup` 통과 뒤 `events`에서 실패했다(스크립트가 이벤트의 키를 뽑지 못했다). `ONLY="events crash one"`은 `events`, `crash` 통과 뒤 `one`에서 실패했다(위치 레코드를 복사하는 사이에 파이프라인이 위치를 옮겼다).

```text
PASS  setup: two compacted topics and the first position record at the slot's position 0/19994F8; a second setup changes nothing; a sink that was not set up, a prefix with a dot and a broker that does not answer (5 s) are refused
FAIL  events: order_items holds 0 transactions, expected 2
```

```text
PASS  events: 46 events of three tables in topics of 3 partitions; no key and partition 0 for identity FULL; 30 keys in the partitions Kafka's Java client chooses; a changed key is one event under the old key; order within each partition; TRUNCATE once in every partition; a changed schema is version 2, once
PASS  crash: the pipeline ended at each of the four points and the next run went on: 28 events are read, none twice; before the commit none of them was read, after it all; the 6 events of the commit that was interrupted are in the log twice for a consumer that does not ask for committed records
FAIL  one: the next pipeline did not start (3)
```

그 뒤 `ONLY="one"`은 한 번 통과했으나(아래), 전체 실행에서는 위의 두 번이 실패했다. 통과한 것은 유휴 전진이 그 사이에 일어나지 않았기 때문이다.

```text
PASS  one: a pipeline whose sink another pipeline opened ended as superseded at its next commit, at its next idle advance, and at its restart before opening the sink; it did not start again and did not write the position record; the next pipeline went on and no event is read twice
ALL PASS: one
```

**`KAFKA_TEST_BROKERS=127.0.0.1:55497 cargo test -p sink-kafka --test broker`** (스크립트 없이 한 첫 실행)

```text
test result: ok. 10 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 28.13s
```

**`make check`**

```text
test result: ok. 5 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 9 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 7 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 12 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 14 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.09s
test result: ok. 4 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 14.72s
test result: ok. 4 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 10.97s
test result: ok. 6 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.35s
test result: ok. 8 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 10 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 26 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 1.92s
test result: ok. 22 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
dependency rules hold
```

**`make sim`** (5,000 시드)

```text
simulation: seeds 1..5001 run, 0 failed
test seeds_hold_the_invariants ... ok
test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 3 filtered out; finished in 2.35s
```

**`make verifier-check`**

```text
PASS  undamaged events: state tables=4 source_rows=41 events=79 rebuilt_rows=41 missing=0 extra=0 different=0
PASS  a changed value in the last event of a row is reported as different
PASS  a removed DELETE is reported as an extra row
PASS  a removed INSERT is reported as a missing row
PASS  a removed UPDATE is reported as different
PASS  a comparison that cannot be made ends with code 2, not with a verdict
PASS  undamaged events: events from=0/19AB370 upto=0/1AC85E0 reference_transactions=201 reference_events=2378 sink_transactions=201 sink_events=2378 missing=0 extra=0 different=0 misordered=0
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
PASS  undamaged state of the load: state tables=10 source_rows=2076 events=2457 rebuilt_rows=2076 missing=0 extra=0 different=0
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

**`make verify BIG_ROWS=100000 ROUNDS=6 QUIET_SECS=120`**

```text
PASS  4 idle advance: slot moved from 0/199BE38 to 0/19EA460 with no row events
PASS  msg: four logical messages, in and outside transactions, were dropped; the row beside them was stored
PASS  6 reconnect: recovered from walsender, sink connection, source restart and sink restart (4 restarts)
PASS  5 backpressure: sink blocked 15 s, same connection, 30000 rows stored afterwards
PASS  graceful stop: exit 0, slot position equals checkpoint
PASS  3 crash safety: 6 crashes under load, 31405 events, state identical
PASS  9 large transaction: 100000 rows in 6 s, peak RSS 13 MB
PASS  separation: no row_events or row_checkpoint in the source
PASS  schema: 131405 events of format 2, numbers as numbers, all pointing to one version that equals the catalog
PASS  role: the pipeline ran as cdc_replicator; the server refuses it reading and writing the table and creating objects; the roles own nothing
PASS  match: refused an empty sink, a sink of another source, another timeline, a source taken back, the source as its own sink, and a source without the publication
PASS  one: second pipeline ended after 31 s, start right after kill -9, superseded pipeline ended at its commit, and while idle at its restart
PASS  8 start check: refused, slot ahead of checkpoint
PASS  7 slot invalidation: running consumer exited with 1, restart refused
PASS  hang: source frozen, then sink frozen, each until 15 s after the pipeline noticed (limits: 10 s of silence, 30 s for a call); restarted 2 and 2 times, caught up, state identical
PASS  quiet: 120 s on an idle source with wal_sender_timeout=10s: no restart, same connection
PASS  multi: 4 rows of 26 typed columns; a transaction over three kinds of identity in order (orders UPDATE, order_items UPDATE, order_items UPDATE, accounts UPDATE, accounts UPDATE, order_items DELETE, accounts DELETE); TRUNCATE of two published tables as two events
PASS  multi: events from=0/199BE70 upto=0/19A1360 reference_transactions=5 reference_events=21 sink_transactions=5 sink_events=21 missing=0 extra=0 different=0 misordered=0
PASS  multi: state tables=4 source_rows=2 events=21 rebuilt_rows=2 missing=0 extra=0 different=0; schemas tables=4 versions=4 events=21 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  ddl: a crash at each of four points of the transaction that uses a schema first left one version each; 13 versions of one table through added, dropped and re-added columns, a wider type, two identities and a new name; events from=0/19A2890 upto=0/19B12A0 reference_transactions=13 reference_events=17 sink_transactions=13 sink_events=17 missing=0 extra=0 different=0 misordered=0; state tables=5 source_rows=8 events=17 rebuilt_rows=8 missing=0 extra=0 different=0
PASS  ddl: after ADD COLUMN DEFAULT and RENAME COLUMN the events are still the server's (reference_events=19 sink_transactions=15 sink_events=19 missing=0 extra=0 different=0 misordered=0); the rebuilt state differs, as the spec says
PASS  load: two runs of seed 1 sent the same SQL; load seed=1 run=1 sessions=6 transactions=1800 committed=1555 rolled_back=245 failed=17 unknown=0 reconnects=0 ddl=55 seconds=8.4; 186817 events, state identical; 394 transactions spilled to disk, 343 long values
PASS  load: events from=0/199BE70 upto=0/44EFE30 reference_transactions=1429 reference_events=186817 sink_transactions=1429 sink_events=186817 missing=0 extra=0 different=0 misordered=0
PASS  load: journal transactions=1674 committed=1429 rolled_back=245 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0
PASS  load: 14 not delivered, 70 changed keys, 47 TRUNCATE, 16 tables, 272 transactions of three tables or more; schemas tables=16 versions=71 events=186817 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  i7 idle source: 0 bytes of WAL in 45 s without the pipeline, 0 with it; the slot advanced meanwhile
ALL PASS: 4 msg 6 5 stop 3 9 match one 8 7 hang quiet multi ddl load i7
```

**`make faults`**

```text
PASS  crash: the pipeline died at four points and by a signal, and went on each time
PASS  servers: walsender ended, source restarted with 1 transactions open, sink restarted; 3 restarts so far
PASS  down: sink unreachable for 60 s, the pipeline kept trying; the log reported up to 5267408 bytes of WAL kept
PASS  net source: silent both ways, one way each, 300 ms late, 20 kB/s, reset; 11 restarts so far
PASS  net sink: silent both ways, one way each, 300 ms late, 20 kB/s, reset; 15 restarts so far
PASS  load: 25 runs, 4 reconnects of its sessions, 0 transactions with unknown outcome; the pipeline restarted 15 times
PASS  state tables=204 source_rows=84556 events=104201 rebuilt_rows=84556 missing=0 extra=0 different=0
PASS  events from=0/1999530 upto=0/59FE4F8 reference_transactions=11823 reference_events=104201 sink_transactions=11823 sink_events=104201 missing=0 extra=0 different=0 misordered=0
PASS  journal transactions=13778 committed=11823 rolled_back=1955 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0
PASS  schemas tables=204 versions=698 events=104201 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
ALL PASS: crash servers down net
```

## Step 4: Sink 인터페이스 점검과 묶음 상한 (2026-12-20)

PostgreSQL 17, Kafka 4.4.0.

**`make sim`** (5,000 시드. 시드마다 메모리 Sink의 세 방식 가운데 하나, 묶음 상한 다섯 값 가운데 하나)

```text
simulation: seeds 1..5001 run, 0 failed
test seeds_hold_the_invariants ... ok
test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 4 filtered out; finished in 2.56s
```

**`cargo test -p cdc-testkit --test simulation a_sink_that -- --nocapture`** (규칙을 어긴 Sink)

```text
careless sink: an event stored twice in 7 of 300 seeds
test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 4 filtered out; finished in 11.53s
```

같은 테스트의 첫 실행(실패. 기준이 5개였고 빈도를 높이기 전이다):

```text
careless sink: an event stored twice in 4 of 300 seeds
test result: FAILED. 4 passed; 1 failed; 0 ignored; 0 measured; 0 filtered out; finished in 11.64s
```

규칙 둘 가운데 하나만 남긴 메모리 Sink(코드를 잠시 고쳐 실행했고 저장소에는 없다). 위치 비교를 뺀 것, 앞선 트랜잭션 건너뛰기를 뺀 것의 순서다. `SIM_SEEDS=5000 cargo test --release -p cdc-testkit --test simulation seeds`:

```text
simulation: seeds 1..5001 run, 0 failed
simulation: seeds 1..5001 run, 0 failed
```

**`make kafka-sink`**

```text
PASS  contract: 10 scenarios on the broker: commit, what is not committed, a position that moved, one writer, a transaction open for too long, schema versions, partitions and TRUNCATE, a sink that was not set up, a record that is too large, two tables for one topic
PASS  setup: two compacted topics and the first position record at the slot's position 0/19994F8; a second setup changes nothing; a sink that was not set up, a prefix with a dot and a broker that does not answer (5 s) are refused
PASS  events: 46 events of three tables in topics of 3 partitions; no key and partition 0 for identity FULL; 30 keys in the partitions Kafka's Java client chooses; a changed key is one event under the old key; order within each partition; TRUNCATE once in every partition; a changed schema is version 2, once
PASS  crash: the pipeline ended at each of the four points and the next run went on: 28 events are read, none twice; before the commit none of them was read, after it all; the 6 events of the commit that was interrupted are in the log twice for a consumer that does not ask for committed records
PASS  batch: 40 waiting source transactions of 25 rows were 40 Kafka transactions with CDC_BATCH_ROWS=1 and 1 with the default of 1000; 4000 events are read, none twice; a limit of 0 is refused
PASS  one: a pipeline whose sink another pipeline opened ended as superseded at its next commit, at its next idle advance, and at its restart before opening the sink; it did not start again and did not write the position record; the next pipeline went on and no event is read twice
ALL PASS: contract setup events crash batch one
```

그 전에 `ONLY=batch`로 한 번:

```text
PASS  batch: 40 waiting source transactions of 25 rows were 40 Kafka transactions with CDC_BATCH_ROWS=1 and 1 with the default of 1000; 4000 events are read, none twice; a limit of 0 is refused
ALL PASS: batch
```

**`make check`**

```text
test result: ok. 5 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 11 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 7 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 12 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 15 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.06s
test result: ok. 5 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 21.82s
test result: ok. 5 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 12.47s
test result: ok. 6 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.35s
test result: ok. 8 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 10 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 26 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 1.86s
test result: ok. 22 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
test result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s
dependency rules hold
```

**`make verifier-check`**

```text
PASS  undamaged events: state tables=4 source_rows=41 events=79 rebuilt_rows=41 missing=0 extra=0 different=0
PASS  a changed value in the last event of a row is reported as different
PASS  a removed DELETE is reported as an extra row
PASS  a removed INSERT is reported as a missing row
PASS  a removed UPDATE is reported as different
PASS  a comparison that cannot be made ends with code 2, not with a verdict
PASS  undamaged events: events from=0/19AB370 upto=0/1AC8288 reference_transactions=201 reference_events=2380 sink_transactions=201 sink_events=2380 missing=0 extra=0 different=0 misordered=0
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
PASS  undamaged state of the load: state tables=10 source_rows=2079 events=2459 rebuilt_rows=2079 missing=0 extra=0 different=0
PASS  a removed TRUNCATE is reported as the rows that are still there
PASS  a row whose value was not delivered and is in no earlier event is reported as different
PASS  a made-up value in the last event of a row is reported as different
PASS  undamaged schemas: schemas tables=10 versions=20 events=2459 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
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

**`make verify BIG_ROWS=100000 ROUNDS=6 QUIET_SECS=120`**

```text
PASS  4 idle advance: slot moved from 0/199BE70 to 0/19EA460 with no row events
PASS  msg: four logical messages, in and outside transactions, were dropped; the row beside them was stored
PASS  6 reconnect: recovered from walsender, sink connection, source restart and sink restart (4 restarts)
PASS  5 backpressure: sink blocked 15 s, same connection, 30000 rows stored afterwards
PASS  graceful stop: exit 0, slot position equals checkpoint
PASS  3 crash safety: 6 crashes under load, 31388 events, state identical
PASS  9 large transaction: 100000 rows in 6 s, peak RSS 13 MB
PASS  separation: no row_events or row_checkpoint in the source
PASS  schema: 131388 events of format 2, numbers as numbers, all pointing to one version that equals the catalog
PASS  role: the pipeline ran as cdc_replicator; the server refuses it reading and writing the table and creating objects; the roles own nothing
PASS  match: refused an empty sink, a sink of another source, another timeline, a source taken back, the source as its own sink, and a source without the publication
PASS  one: second pipeline ended after 31 s, start right after kill -9, superseded pipeline ended at its commit, and while idle at its restart
PASS  8 start check: refused, slot ahead of checkpoint
PASS  7 slot invalidation: running consumer exited with 1, restart refused
PASS  hang: source frozen, then sink frozen, each until 15 s after the pipeline noticed (limits: 10 s of silence, 30 s for a call); restarted 2 and 2 times, caught up, state identical
PASS  quiet: 120 s on an idle source with wal_sender_timeout=10s: no restart, same connection
PASS  multi: 4 rows of 26 typed columns; a transaction over three kinds of identity in order (orders UPDATE, order_items UPDATE, order_items UPDATE, accounts UPDATE, accounts UPDATE, order_items DELETE, accounts DELETE); TRUNCATE of two published tables as two events
PASS  multi: events from=0/199BE70 upto=0/19A1360 reference_transactions=5 reference_events=21 sink_transactions=5 sink_events=21 missing=0 extra=0 different=0 misordered=0
PASS  multi: state tables=4 source_rows=2 events=21 rebuilt_rows=2 missing=0 extra=0 different=0; schemas tables=4 versions=4 events=21 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  ddl: a crash at each of four points of the transaction that uses a schema first left one version each; 13 versions of one table through added, dropped and re-added columns, a wider type, two identities and a new name; events from=0/19A2890 upto=0/19B12A0 reference_transactions=13 reference_events=17 sink_transactions=13 sink_events=17 missing=0 extra=0 different=0 misordered=0; state tables=5 source_rows=8 events=17 rebuilt_rows=8 missing=0 extra=0 different=0
PASS  ddl: after ADD COLUMN DEFAULT and RENAME COLUMN the events are still the server's (reference_events=19 sink_transactions=15 sink_events=19 missing=0 extra=0 different=0 misordered=0); the rebuilt state differs, as the spec says
PASS  load: two runs of seed 1 sent the same SQL; load seed=1 run=1 sessions=6 transactions=1800 committed=1555 rolled_back=245 failed=20 unknown=0 reconnects=0 ddl=55 seconds=8.5; 186836 events, state identical; 540 transactions spilled to disk, 341 long values
PASS  load: events from=0/199BE70 upto=0/453B170 reference_transactions=1429 reference_events=186836 sink_transactions=1429 sink_events=186836 missing=0 extra=0 different=0 misordered=0
PASS  load: journal transactions=1674 committed=1429 rolled_back=245 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0
PASS  load: 14 not delivered, 69 changed keys, 45 TRUNCATE, 16 tables, 273 transactions of three tables or more; schemas tables=16 versions=71 events=186836 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  i7 idle source: 0 bytes of WAL in 45 s without the pipeline, 0 with it; the slot advanced meanwhile
ALL PASS: 4 msg 6 5 stop 3 9 match one 8 7 hang quiet multi ddl load i7
```

**`make faults`**

```text
PASS  crash: the pipeline died at four points and by a signal, and went on each time
PASS  servers: walsender ended, source restarted with 2 transactions open, sink restarted; 3 restarts so far
PASS  down: sink unreachable for 60 s, the pipeline kept trying; the log reported up to 6447088 bytes of WAL kept
PASS  net source: silent both ways, one way each, 300 ms late, 20 kB/s, reset; 11 restarts so far
PASS  net sink: silent both ways, one way each, 300 ms late, 20 kB/s, reset; 15 restarts so far
PASS  load: 24 runs, 4 reconnects of its sessions, 1 transactions with unknown outcome; the pipeline restarted 15 times
PASS  state tables=196 source_rows=79580 events=98437 rebuilt_rows=79580 missing=0 extra=0 different=0
PASS  events from=0/1999530 upto=0/57768D0 reference_transactions=11356 reference_events=98437 sink_transactions=11356 sink_events=98437 missing=0 extra=0 different=0 misordered=0
PASS  journal transactions=13227 committed=11355 rolled_back=1871 unknown=1 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0
PASS  schemas tables=196 versions=674 events=98437 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
ALL PASS: crash servers down net
```

## Step 5: `verifier`가 Kafka에서 읽는다 (2026-12-20)

PostgreSQL 17, Kafka 4.4.0.

**`make check`** (종료 코드 0. `verifier`가 rdkafka에 의존한 뒤의 의존 규칙 검사를 포함한다)

```text
dependency rules hold
```

**`make sim`** (5,000 시드)

```text
		--test simulation seeds_hold_the_invariants -- --nocapture
simulation: seeds 1..5001 run, 0 failed
test seeds_hold_the_invariants ... ok
test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 4 filtered out; finished in 2.59s
```

**`make kafka-sink`** (아홉 항목. 고친 뒤의 전체 실행)

```text
PASS  contract: 10 scenarios on the broker: commit, what is not committed, a position that moved, one writer, a transaction open for too long, schema versions, partitions and TRUNCATE, a sink that was not set up, a record that is too large, two tables for one topic
PASS  setup: two compacted topics and the first position record at the slot's position 0/19994F8; a second setup changes nothing; a sink that was not set up, a prefix with a dot and a broker that does not answer (5 s) are refused
PASS  events: 46 events of three tables in topics of 3 partitions; no key and partition 0 for identity FULL; 30 keys in the partitions Kafka's Java client chooses; a changed key is one event under the old key; order within each partition; TRUNCATE once in every partition; a changed schema is version 2, once
PASS  crash: the pipeline ended at each of the four points and the next run went on: 28 events are read, none twice; before the commit none of them was read, after it all; the 6 events of the commit that was interrupted are in the log twice for a consumer that does not ask for committed records; the verifier refuses to read while that transaction is open
PASS  crash: kafka topics=4 partitions=8 records=28 events=28 schemas=2 position=0/19EEF30 uncommitted=7 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  batch: 40 waiting source transactions of 25 rows were 40 Kafka transactions with CDC_BATCH_ROWS=1 and 1 with the default of 1000; 4000 events are read, none twice; a limit of 0 is refused
PASS  one: a pipeline whose sink another pipeline opened ended as superseded at its next commit, at its next idle advance, and at its restart before opening the sink; it did not start again and did not write the position record; the next pipeline went on and no event is read twice
PASS  multi: 4 rows of 26 typed columns; a transaction over three kinds of identity in order (orders UPDATE, order_items UPDATE, order_items UPDATE, accounts UPDATE, accounts UPDATE, order_items DELETE, accounts DELETE); TRUNCATE of two published tables as two events, each in every partition
PASS  multi: kafka topics=6 partitions=14 records=27 events=21 schemas=4 position=0/19A1398 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  multi: events from=0/199BE70 upto=0/19A1398 reference_transactions=5 reference_events=21 sink_transactions=5 sink_events=21 missing=0 extra=0 different=0 misordered=0
PASS  multi: state tables=4 source_rows=2 events=21 rebuilt_rows=2 missing=0 extra=0 different=0; schemas tables=4 versions=4 events=21 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  load (1 partition(s)): load seed=1 run=1 sessions=6 transactions=1800 committed=1558 rolled_back=242 failed=15 unknown=0 reconnects=0 ddl=55 seconds=8.6
PASS  load (1 partition(s)): kafka topics=18 partitions=18 records=186851 events=186851 schemas=71 position=0/4526B60 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  load (1 partition(s)): state tables=16 source_rows=184318 events=186851 rebuilt_rows=184318 missing=0 extra=0 different=0
PASS  load (1 partition(s)): events from=0/1999530 upto=0/4526B60 reference_transactions=1432 reference_events=186851 sink_transactions=1432 sink_events=186851 missing=0 extra=0 different=0 misordered=0
PASS  load (1 partition(s)): journal transactions=1674 committed=1432 rolled_back=242 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0
PASS  load (1 partition(s)): 14 not delivered, 70 changed keys, 47 TRUNCATE, 16 tables; schemas tables=16 versions=71 events=186851 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  load (3 partition(s)): load seed=1 run=1 sessions=6 transactions=1800 committed=1548 rolled_back=252 failed=25 unknown=0 reconnects=0 ddl=55 seconds=9.0
PASS  load (3 partition(s)): kafka topics=18 partitions=50 records=186893 events=186807 schemas=71 position=0/4508A70 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  load (3 partition(s)): state tables=16 source_rows=184330 events=186807 rebuilt_rows=184330 missing=0 extra=0 different=0
PASS  load (3 partition(s)): events from=0/1999530 upto=0/4508A70 reference_transactions=1422 reference_events=186807 sink_transactions=1422 sink_events=186807 missing=0 extra=0 different=0 misordered=0
PASS  load (3 partition(s)): journal transactions=1674 committed=1422 rolled_back=252 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0
PASS  load (3 partition(s)): 15 not delivered, 69 changed keys, 43 TRUNCATE, 16 tables; schemas tables=16 versions=71 events=186807 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  undamaged: kafka topics=5 partitions=11 records=94 events=92 schemas=3 position=0/199CFD0 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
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
ALL PASS: contract setup events crash batch one multi load damage
```

같은 명령의 앞선 전체 실행(실패. `crash` 항목에 넣은 기대값이 틀렸다. `uncommitted=7`이 옳은 값이다):

```text
PASS  contract: 10 scenarios on the broker: commit, what is not committed, a position that moved, one writer, a transaction open for too long, schema versions, partitions and TRUNCATE, a sink that was not set up, a record that is too large, two tables for one topic
PASS  setup: two compacted topics and the first position record at the slot's position 0/19994F8; a second setup changes nothing; a sink that was not set up, a prefix with a dot and a broker that does not answer (6 s) are refused
PASS  events: 46 events of three tables in topics of 3 partitions; no key and partition 0 for identity FULL; 30 keys in the partitions Kafka's Java client chooses; a changed key is one event under the old key; order within each partition; TRUNCATE once in every partition; a changed schema is version 2, once
FAIL  crash: kafka topics=4 partitions=8 records=28 events=28 schemas=2 position=0/19EEF30 uncommitted=7 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
```

**`make kafka-sink ONLY="multi"`** 의 첫 두 실행(실패. 첫 번째는 스크립트가 표 `other`를 만들지 않아 결과 줄 없이 끝났다. 아래는 두 번째이고, 기대한 개수가 틀렸다):

```text
FAIL  multi: expected 22 events in 28 records: kafka topics=6 partitions=14 records=27 events=21 schemas=4 position=0/19A1398 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
```

**`make kafka-sink ONLY="multi damage"`** (실패. 다른 파티션에 넣은 레코드는 순서 위반으로도 보고되는데 기대값에 넣지 않았다)

```text
PASS  multi: 4 rows of 26 typed columns; a transaction over three kinds of identity in order (orders UPDATE, order_items UPDATE, order_items UPDATE, accounts UPDATE, accounts UPDATE, order_items DELETE, accounts DELETE); TRUNCATE of two published tables as two events, each in every partition
PASS  multi: kafka topics=6 partitions=14 records=27 events=21 schemas=4 position=0/19A1398 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  multi: events from=0/199BE70 upto=0/19A1398 reference_transactions=5 reference_events=21 sink_transactions=5 sink_events=21 missing=0 extra=0 different=0 misordered=0
PASS  multi: state tables=4 source_rows=2 events=21 rebuilt_rows=2 missing=0 extra=0 different=0; schemas tables=4 versions=4 events=21 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  undamaged: kafka topics=5 partitions=11 records=94 events=92 schemas=3 position=0/199CFD0 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  an event that is in its partition twice is reported: duplicated=1
FAIL  damage, a record in another partition: expected misordered=0: kafka topics=5 partitions=11 records=96 events=92 schemas=3 position=0/199CFD0 uncommitted=0 duplicated=2 misordered=1 misplaced=1 split=1 truncate_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
```

**`make kafka-sink ONLY="damage"`**, 이어서 **`ONLY="load"`** (각각 통과. 전체 실행 앞의 것)

```text
PASS  undamaged: kafka topics=5 partitions=11 records=94 events=92 schemas=3 position=0/199CFD0 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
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
ALL PASS: damage
PASS  load (1 partition(s)): load seed=1 run=1 sessions=6 transactions=1800 committed=1554 rolled_back=246 failed=21 unknown=0 reconnects=0 ddl=55 seconds=9.0
PASS  load (1 partition(s)): kafka topics=18 partitions=18 records=186699 events=186699 schemas=71 position=0/44FF850 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  load (1 partition(s)): state tables=16 source_rows=184177 events=186699 rebuilt_rows=184177 missing=0 extra=0 different=0
PASS  load (1 partition(s)): events from=0/1999530 upto=0/44FF850 reference_transactions=1428 reference_events=186699 sink_transactions=1428 sink_events=186699 missing=0 extra=0 different=0 misordered=0
PASS  load (1 partition(s)): journal transactions=1674 committed=1428 rolled_back=246 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0
PASS  load (1 partition(s)): 14 not delivered, 69 changed keys, 45 TRUNCATE, 16 tables; schemas tables=16 versions=71 events=186699 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  load (3 partition(s)): load seed=1 run=1 sessions=6 transactions=1800 committed=1556 rolled_back=244 failed=17 unknown=0 reconnects=0 ddl=55 seconds=9.0
PASS  load (3 partition(s)): kafka topics=18 partitions=50 records=186777 events=186687 schemas=71 position=0/4536768 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  load (3 partition(s)): state tables=16 source_rows=184169 events=186687 rebuilt_rows=184169 missing=0 extra=0 different=0
PASS  load (3 partition(s)): events from=0/1999530 upto=0/4536768 reference_transactions=1430 reference_events=186687 sink_transactions=1430 sink_events=186687 missing=0 extra=0 different=0 misordered=0
PASS  load (3 partition(s)): journal transactions=1674 committed=1430 rolled_back=244 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0
PASS  load (3 partition(s)): 14 not delivered, 69 changed keys, 45 TRUNCATE, 16 tables; schemas tables=16 versions=71 events=186687 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
ALL PASS: load
```

**`make verifier-check`**

```text
PASS  undamaged events: state tables=4 source_rows=41 events=79 rebuilt_rows=41 missing=0 extra=0 different=0
PASS  a changed value in the last event of a row is reported as different
PASS  a removed DELETE is reported as an extra row
PASS  a removed INSERT is reported as a missing row
PASS  a removed UPDATE is reported as different
PASS  a comparison that cannot be made ends with code 2, not with a verdict
PASS  undamaged events: events from=0/19AB370 upto=0/1AC75C0 reference_transactions=201 reference_events=2379 sink_transactions=201 sink_events=2379 missing=0 extra=0 different=0 misordered=0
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
PASS  undamaged state of the load: state tables=10 source_rows=2077 events=2458 rebuilt_rows=2077 missing=0 extra=0 different=0
PASS  a removed TRUNCATE is reported as the rows that are still there
PASS  a row whose value was not delivered and is in no earlier event is reported as different
PASS  a made-up value in the last event of a row is reported as different
PASS  undamaged schemas: schemas tables=10 versions=20 events=2458 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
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

**`make verify BIG_ROWS=100000 ROUNDS=6 QUIET_SECS=120`**

```text
PASS  4 idle advance: slot moved from 0/199BE70 to 0/19EA460 with no row events
PASS  msg: four logical messages, in and outside transactions, were dropped; the row beside them was stored
PASS  6 reconnect: recovered from walsender, sink connection, source restart and sink restart (4 restarts)
PASS  5 backpressure: sink blocked 15 s, same connection, 30000 rows stored afterwards
PASS  graceful stop: exit 0, slot position equals checkpoint
PASS  3 crash safety: 6 crashes under load, 31405 events, state identical
PASS  9 large transaction: 100000 rows in 5 s, peak RSS 13 MB
PASS  separation: no row_events or row_checkpoint in the source
PASS  schema: 131405 events of format 2, numbers as numbers, all pointing to one version that equals the catalog
PASS  role: the pipeline ran as cdc_replicator; the server refuses it reading and writing the table and creating objects; the roles own nothing
PASS  match: refused an empty sink, a sink of another source, another timeline, a source taken back, the source as its own sink, and a source without the publication
PASS  one: second pipeline ended after 31 s, start right after kill -9, superseded pipeline ended at its commit, and while idle at its restart
PASS  8 start check: refused, slot ahead of checkpoint
PASS  7 slot invalidation: running consumer exited with 1, restart refused
PASS  hang: source frozen, then sink frozen, each until 15 s after the pipeline noticed (limits: 10 s of silence, 30 s for a call); restarted 2 and 2 times, caught up, state identical
PASS  quiet: 120 s on an idle source with wal_sender_timeout=10s: no restart, same connection
PASS  multi: 4 rows of 26 typed columns; a transaction over three kinds of identity in order (orders UPDATE, order_items UPDATE, order_items UPDATE, accounts UPDATE, accounts UPDATE, order_items DELETE, accounts DELETE); TRUNCATE of two published tables as two events
PASS  multi: events from=0/199BE70 upto=0/19A1360 reference_transactions=5 reference_events=21 sink_transactions=5 sink_events=21 missing=0 extra=0 different=0 misordered=0
PASS  multi: state tables=4 source_rows=2 events=21 rebuilt_rows=2 missing=0 extra=0 different=0; schemas tables=4 versions=4 events=21 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  ddl: a crash at each of four points of the transaction that uses a schema first left one version each; 13 versions of one table through added, dropped and re-added columns, a wider type, two identities and a new name; events from=0/19A2890 upto=0/19B12A0 reference_transactions=13 reference_events=17 sink_transactions=13 sink_events=17 missing=0 extra=0 different=0 misordered=0; state tables=5 source_rows=8 events=17 rebuilt_rows=8 missing=0 extra=0 different=0
PASS  ddl: after ADD COLUMN DEFAULT and RENAME COLUMN the events are still the server's (reference_events=19 sink_transactions=15 sink_events=19 missing=0 extra=0 different=0 misordered=0); the rebuilt state differs, as the spec says
PASS  load: two runs of seed 1 sent the same SQL; load seed=1 run=1 sessions=6 transactions=1800 committed=1552 rolled_back=248 failed=22 unknown=0 reconnects=0 ddl=55 seconds=9.9; 186788 events, state identical; 417 transactions spilled to disk, 339 long values
PASS  load: events from=0/199BE70 upto=0/44C62E8 reference_transactions=1426 reference_events=186788 sink_transactions=1426 sink_events=186788 missing=0 extra=0 different=0 misordered=0
PASS  load: journal transactions=1674 committed=1426 rolled_back=248 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0
PASS  load: 14 not delivered, 68 changed keys, 47 TRUNCATE, 16 tables, 269 transactions of three tables or more; schemas tables=16 versions=71 events=186788 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  i7 idle source: 0 bytes of WAL in 45 s without the pipeline, 0 with it; the slot advanced meanwhile
ALL PASS: 4 msg 6 5 stop 3 9 match one 8 7 hang quiet multi ddl load i7
```

**`make faults`**

```text
PASS  crash: the pipeline died at four points and by a signal, and went on each time
PASS  servers: walsender ended, source restarted with 1 transactions open, sink restarted; 3 restarts so far
PASS  down: sink unreachable for 60 s, the pipeline kept trying; the log reported up to 6097176 bytes of WAL kept
PASS  net source: silent both ways, one way each, 300 ms late, 20 kB/s, reset; 11 restarts so far
PASS  net sink: silent both ways, one way each, 300 ms late, 20 kB/s, reset; 15 restarts so far
PASS  load: 23 runs, 4 reconnects of its sessions, 0 transactions with unknown outcome; the pipeline restarted 15 times
PASS  state tables=188 source_rows=76036 events=94114 rebuilt_rows=76036 missing=0 extra=0 different=0
PASS  events from=0/1999530 upto=0/557E1A0 reference_transactions=10895 reference_events=94114 sink_transactions=10895 sink_events=94114 missing=0 extra=0 different=0 misordered=0
PASS  journal transactions=12682 committed=10895 rolled_back=1787 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0
PASS  schemas tables=188 versions=642 events=94114 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
ALL PASS: crash servers down net
```

## Step 6: Kafka 경로의 고장 주입 (2026-12-21)

PostgreSQL 17, Kafka 4.4.0, Toxiproxy 2.12.0.

**`make kafka-faults`** (100만 행. 첫 전체 통과)

```text
PASS  crash: the pipeline died at four points and by a signal, and went on each time
PASS  servers: walsender ended, source restarted with 2 transactions open, broker restarted (0 restarts of the pipeline) and killed (0); 2 restarts so far
PASS  down: broker unreachable for 60 s, the pipeline stayed and went on afterwards (4 restarts meanwhile)
PASS  net source: silent both ways, one way each, 300 ms late, 20 kB/s, reset; 10 restarts so far
PASS  net sink: silent both ways, one way each, 300 ms late, 20 kB/s, reset; 13 restarts so far
PASS  two: a second pipeline opened the sink of a pipeline that was frozen; when that one woke up it ended as superseded (exit code 1), and the second went on
PASS  big: 1000000 rows in one transaction while the broker was frozen for 40 s; stored 71 s after the transaction, 2 restarts; peak RSS 86 MB while frozen, 87 MB in all
PASS  load: 28 runs, 4 reconnects of its sessions, 0 transactions with unknown outcome; the pipeline restarted 16 times
PASS  kafka topics=230 partitions=686 records=1117475 events=1116459 schemas=786 position=0/106EF258 uncommitted=22 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  state tables=228 source_rows=1094676 events=1116459 rebuilt_rows=1094676 missing=0 extra=0 different=0
PASS  events from=0/1999530 upto=0/106EF258 reference_transactions=13202 reference_events=1116459 sink_transactions=13202 sink_events=1116459 missing=0 extra=0 different=0 misordered=0
PASS  journal transactions=15430 committed=13201 rolled_back=2229 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0
PASS  schemas tables=228 versions=786 events=1116459 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
ALL PASS: crash servers down net two big
```

같은 명령의 두 번째 실행:

```text
PASS  crash: the pipeline died at four points and by a signal, and went on each time
PASS  servers: walsender ended, source restarted with 1 transactions open, broker restarted (0 restarts of the pipeline) and killed (0); 2 restarts so far
PASS  down: broker unreachable for 60 s, the pipeline stayed and went on afterwards (3 restarts meanwhile)
PASS  net source: silent both ways, one way each, 300 ms late, 20 kB/s, reset; 9 restarts so far
PASS  net sink: silent both ways, one way each, 300 ms late, 20 kB/s, reset; 12 restarts so far
PASS  two: a second pipeline opened the sink of a pipeline that was frozen; when that one woke up it ended as superseded (exit code 1), and the second went on
PASS  big: 1000000 rows in one transaction while the broker was frozen for 40 s; stored 71 s after the transaction, 2 restarts; peak RSS 86 MB while frozen, 87 MB in all
PASS  load: 25 runs, 4 reconnects of its sessions, 0 transactions with unknown outcome; the pipeline restarted 15 times
PASS  kafka topics=206 partitions=614 records=1104921 events=1104007 schemas=698 position=0/FEF2868 uncommitted=394 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  state tables=204 source_rows=1084403 events=1104007 rebuilt_rows=1084403 missing=0 extra=0 different=0
PASS  events from=0/1999530 upto=0/FEF2868 reference_transactions=11822 reference_events=1104007 sink_transactions=11822 sink_events=1104007 missing=0 extra=0 different=0 misordered=0
PASS  journal transactions=13778 committed=11821 rolled_back=1957 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0
PASS  schemas tables=204 versions=698 events=1104007 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
ALL PASS: crash servers down net two big
```

**`BIG_ROWS=100000 make kafka-faults`** 의 첫 실행(실패. `two`가 슬롯을 쥔 파이프라인 옆에서 두 번째 `cdc`를 그냥 시작했고, 그것은 시작 검사에서 끝나 Sink를 열지 않았다):

```text
PASS  crash: the pipeline died at four points and by a signal, and went on each time
PASS  servers: walsender ended, source restarted with 2 transactions open, broker restarted (0 restarts of the pipeline) and killed (0); 2 restarts so far
PASS  down: broker unreachable for 60 s, the pipeline stayed and went on afterwards (4 restarts meanwhile)
PASS  net source: silent both ways, one way each, 300 ms late, 20 kB/s, reset; 10 restarts so far
PASS  net sink: silent both ways, one way each, 300 ms late, 20 kB/s, reset; 13 restarts so far
FAIL  two: the first pipeline is still running after 60 s
```

**`ONLY="two big" BIG_ROWS=100000 make kafka-faults`** (`two`를 고친 뒤. `big`은 브로커를 3초 뒤에 20초 멈추는 앞선 방식이다)

```text
PASS  two: a second pipeline opened the sink of a pipeline that was frozen; when that one woke up it ended as superseded (exit code 1), and the second went on
PASS  big: 100000 rows in one transaction in 25 s, the broker frozen for 20 s of them; peak RSS 17 MB
PASS  load: 1 runs, 0 reconnects of its sessions, 0 transactions with unknown outcome; the pipeline restarted 1 times
PASS  kafka topics=14 partitions=38 records=103499 events=103469 schemas=28 position=0/2C85098 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  state tables=12 source_rows=102633 events=103469 rebuilt_rows=102633 missing=0 extra=0 different=0
PASS  events from=0/1999530 upto=0/2C85098 reference_transactions=494 reference_events=103469 sink_transactions=494 sink_events=103469 missing=0 extra=0 different=0 misordered=0
PASS  journal transactions=563 committed=493 rolled_back=70 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0
PASS  schemas tables=12 versions=28 events=103469 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
ALL PASS: two big
```

**`make check`** (종료 코드 0), **`make sim`**

```text
dependency rules hold
simulation: seeds 1..5001 run, 0 failed
test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 4 filtered out; finished in 2.38s
```

**`make kafka-sink`** (`verifier kafka`가 레코드를 흘려 읽게 한 뒤)

```text
PASS  contract: 10 scenarios on the broker: commit, what is not committed, a position that moved, one writer, a transaction open for too long, schema versions, partitions and TRUNCATE, a sink that was not set up, a record that is too large, two tables for one topic
PASS  setup: two compacted topics and the first position record at the slot's position 0/19994F8; a second setup changes nothing; a sink that was not set up, a prefix with a dot and a broker that does not answer (5 s) are refused
PASS  events: 46 events of three tables in topics of 3 partitions; no key and partition 0 for identity FULL; 30 keys in the partitions Kafka's Java client chooses; a changed key is one event under the old key; order within each partition; TRUNCATE once in every partition; a changed schema is version 2, once
PASS  crash: the pipeline ended at each of the four points and the next run went on: 28 events are read, none twice; before the commit none of them was read, after it all; the 6 events of the commit that was interrupted are in the log twice for a consumer that does not ask for committed records; the verifier refuses to read while that transaction is open
PASS  crash: kafka topics=4 partitions=8 records=28 events=28 schemas=2 position=0/19EEF30 uncommitted=7 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  batch: 40 waiting source transactions of 25 rows were 40 Kafka transactions with CDC_BATCH_ROWS=1 and 1 with the default of 1000; 4000 events are read, none twice; a limit of 0 is refused
PASS  one: a pipeline whose sink another pipeline opened ended as superseded at its next commit, at its next idle advance, and at its restart before opening the sink; it did not start again and did not write the position record; the next pipeline went on and no event is read twice
PASS  multi: 4 rows of 26 typed columns; a transaction over three kinds of identity in order (orders UPDATE, order_items UPDATE, order_items UPDATE, accounts UPDATE, accounts UPDATE, order_items DELETE, accounts DELETE); TRUNCATE of two published tables as two events, each in every partition
PASS  multi: kafka topics=6 partitions=14 records=27 events=21 schemas=4 position=0/19A1398 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  multi: events from=0/199BE70 upto=0/19A1398 reference_transactions=5 reference_events=21 sink_transactions=5 sink_events=21 missing=0 extra=0 different=0 misordered=0
PASS  multi: state tables=4 source_rows=2 events=21 rebuilt_rows=2 missing=0 extra=0 different=0; schemas tables=4 versions=4 events=21 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  load (1 partition(s)): load seed=1 run=1 sessions=6 transactions=1800 committed=1550 rolled_back=250 failed=25 unknown=0 reconnects=0 ddl=55 seconds=8.6
PASS  load (1 partition(s)): kafka topics=18 partitions=18 records=186771 events=186771 schemas=71 position=0/4508920 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  load (1 partition(s)): state tables=16 source_rows=184261 events=186771 rebuilt_rows=184261 missing=0 extra=0 different=0
PASS  load (1 partition(s)): events from=0/1999530 upto=0/4508920 reference_transactions=1424 reference_events=186771 sink_transactions=1424 sink_events=186771 missing=0 extra=0 different=0 misordered=0
PASS  load (1 partition(s)): journal transactions=1674 committed=1424 rolled_back=250 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0
PASS  load (1 partition(s)): 14 not delivered, 71 changed keys, 45 TRUNCATE, 16 tables; schemas tables=16 versions=71 events=186771 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  load (3 partition(s)): load seed=1 run=1 sessions=6 transactions=1800 committed=1557 rolled_back=243 failed=17 unknown=0 reconnects=0 ddl=55 seconds=8.9
PASS  load (3 partition(s)): kafka topics=18 partitions=50 records=186960 events=186866 schemas=71 position=0/4510C20 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  load (3 partition(s)): state tables=16 source_rows=184332 events=186866 rebuilt_rows=184332 missing=0 extra=0 different=0
PASS  load (3 partition(s)): events from=0/1999530 upto=0/4510C20 reference_transactions=1431 reference_events=186866 sink_transactions=1431 sink_events=186866 missing=0 extra=0 different=0 misordered=0
PASS  load (3 partition(s)): journal transactions=1674 committed=1431 rolled_back=243 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0
PASS  load (3 partition(s)): 14 not delivered, 69 changed keys, 47 TRUNCATE, 16 tables; schemas tables=16 versions=71 events=186866 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  undamaged: kafka topics=5 partitions=11 records=94 events=92 schemas=3 position=0/199CFD0 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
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
ALL PASS: contract setup events crash batch one multi load damage
```

**`make verifier-check`**

```text
PASS  undamaged events: state tables=4 source_rows=41 events=79 rebuilt_rows=41 missing=0 extra=0 different=0
PASS  a changed value in the last event of a row is reported as different
PASS  a removed DELETE is reported as an extra row
PASS  a removed INSERT is reported as a missing row
PASS  a removed UPDATE is reported as different
PASS  a comparison that cannot be made ends with code 2, not with a verdict
PASS  undamaged events: events from=0/19AB370 upto=0/1AC74E8 reference_transactions=201 reference_events=2380 sink_transactions=201 sink_events=2380 missing=0 extra=0 different=0 misordered=0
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
PASS  undamaged state of the load: state tables=10 source_rows=2078 events=2459 rebuilt_rows=2078 missing=0 extra=0 different=0
PASS  a removed TRUNCATE is reported as the rows that are still there
PASS  a row whose value was not delivered and is in no earlier event is reported as different
PASS  a made-up value in the last event of a row is reported as different
PASS  undamaged schemas: schemas tables=10 versions=20 events=2459 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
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

## Step 7: Kafka 경로의 측정 (2026-12-21)

PostgreSQL 17, Kafka 4.4.0, 릴리스 빌드.

**`make kafka-bench BATCHES="1000 1 100 10000 100000"`**

```text
RESULT	CDC_BATCH_ROWS	1000
RESULT	partitions / queue kbytes	1 / 32768
RESULT	start and one row: seconds	1.61
RESULT	start and one row: peak RSS MB	11
RESULT	pause between transactions ms	50
RESULT	latency ms p50 / p95 / max, from the answer to COMMIT	11.5 / 16.8 / 28.1
RESULT	latency ms p50 / p95 / max, from sending the INSERT	15.6 / 23.2 / 61.3
RESULT	idle 30s source CPU ms	0
RESULT	idle 30s broker CPU ms	1190
RESULT	idle 30s pipeline CPU ms	30
RESULT	idle 30s source WAL bytes	313880
RESULT	idle 30s broker CPU ms without the pipeline	1030
RESULT	100000 single-row transactions: seconds	2.59
RESULT	100000 single-row transactions: rows/s	38610
RESULT	100000 single-row transactions: rows/s after the start	102040
RESULT	100000 single-row transactions: peak RSS MB	14
RESULT	one transaction of 1000000 rows: seconds	5.55
RESULT	one transaction of 1000000 rows: rows/s	180180
RESULT	one transaction of 1000000 rows: rows/s after the start	253807
RESULT	one transaction of 1000000 rows: peak RSS MB	20
RESULT	events stored	1100201
RESULT	CDC_BATCH_ROWS	1
RESULT	partitions / queue kbytes	1 / 32768
RESULT	start and one row: seconds	2.06
RESULT	start and one row: peak RSS MB	11
RESULT	100000 single-row transactions: seconds	327.72
RESULT	100000 single-row transactions: rows/s	305
RESULT	100000 single-row transactions: rows/s after the start	307
RESULT	100000 single-row transactions: peak RSS MB	12
RESULT	one transaction of 1000000 rows: seconds	5.66
RESULT	one transaction of 1000000 rows: rows/s	176678
RESULT	one transaction of 1000000 rows: rows/s after the start	277777
RESULT	one transaction of 1000000 rows: peak RSS MB	18
RESULT	events stored	1100001
RESULT	CDC_BATCH_ROWS	100
RESULT	partitions / queue kbytes	1 / 32768
RESULT	start and one row: seconds	1.58
RESULT	start and one row: peak RSS MB	11
RESULT	100000 single-row transactions: seconds	6.49
RESULT	100000 single-row transactions: rows/s	15408
RESULT	100000 single-row transactions: rows/s after the start	20366
RESULT	100000 single-row transactions: peak RSS MB	12
RESULT	one transaction of 1000000 rows: seconds	5.60
RESULT	one transaction of 1000000 rows: rows/s	178571
RESULT	one transaction of 1000000 rows: rows/s after the start	248756
RESULT	one transaction of 1000000 rows: peak RSS MB	18
RESULT	events stored	1100001
RESULT	CDC_BATCH_ROWS	10000
RESULT	partitions / queue kbytes	1 / 32768
RESULT	start and one row: seconds	1.52
RESULT	start and one row: peak RSS MB	11
RESULT	100000 single-row transactions: seconds	2.48
RESULT	100000 single-row transactions: rows/s	40322
RESULT	100000 single-row transactions: rows/s after the start	104166
RESULT	100000 single-row transactions: peak RSS MB	14
RESULT	one transaction of 1000000 rows: seconds	5.78
RESULT	one transaction of 1000000 rows: rows/s	173010
RESULT	one transaction of 1000000 rows: rows/s after the start	234741
RESULT	one transaction of 1000000 rows: peak RSS MB	18
RESULT	events stored	1100001
RESULT	CDC_BATCH_ROWS	100000
RESULT	partitions / queue kbytes	1 / 32768
RESULT	start and one row: seconds	1.56
RESULT	start and one row: peak RSS MB	11
RESULT	100000 single-row transactions: seconds	2.36
RESULT	100000 single-row transactions: rows/s	42372
RESULT	100000 single-row transactions: rows/s after the start	125000
RESULT	100000 single-row transactions: peak RSS MB	14
RESULT	one transaction of 1000000 rows: seconds	5.70
RESULT	one transaction of 1000000 rows: rows/s	175438
RESULT	one transaction of 1000000 rows: rows/s after the start	241545
RESULT	one transaction of 1000000 rows: peak RSS MB	17
RESULT	events stored	1100001
DONE
```

**`make bench SMALL_TX=100000 BIG_ROWS=1000000`** (PostgreSQL Sink, 비교용)

```text
RESULT	added round trip ms	0
RESULT	pause between transactions ms	50
RESULT	latency ms p50 / p95 / max	5.0 / 8.6 / 19.7
RESULT	idle 30s server CPU ms (source + sink)	0
RESULT	idle 30s consumer CPU ms	0
RESULT	idle 30s source WAL bytes	19080
RESULT	100000 single-row transactions: seconds	1.68
RESULT	100000 single-row transactions: rows/s	59524
RESULT	100000 single-row transactions: peak RSS MB	12
RESULT	one transaction of 1000000 rows: seconds	13.21
RESULT	one transaction of 1000000 rows: rows/s	75700
RESULT	one transaction of 1000000 rows: peak RSS MB	10
DONE
```

**`CDC_KAFKA_QUEUE_KBYTES=4096 ONLY=big make kafka-faults`** (디버그 빌드. 기본값 32768의 같은 항목은 Step 6에 있다)

```text
PASS  big: 1000000 rows in one transaction while the broker was frozen for 40 s; stored 71 s after the transaction, 2 restarts; peak RSS 26 MB while frozen, 27 MB in all
PASS  load: 1 runs, 0 reconnects of its sessions, 0 transactions with unknown outcome; the pipeline restarted 2 times
PASS  kafka topics=14 partitions=38 records=1003504 events=1003474 schemas=28 position=0/C0BDD90 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  state tables=12 source_rows=1002634 events=1003474 rebuilt_rows=1002634 missing=0 extra=0 different=0
PASS  events from=0/1999530 upto=0/C0BDD90 reference_transactions=495 reference_events=1003474 sink_transactions=495 sink_events=1003474 missing=0 extra=0 different=0 misordered=0
PASS  journal transactions=563 committed=494 rolled_back=69 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0
PASS  schemas tables=12 versions=28 events=1003474 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
ALL PASS: big
```

**`SMALL_TX=5000 BIG_ROWS=50000 IDLE_SECS=5 make kafka-bench`** (시험 실행 셋. 앞의 둘은 실패: 측정 도구가 실행되지 않았다. 원인은 dev-log의 "실수")

```text
RESULT	CDC_BATCH_ROWS	1000
RESULT	partitions / queue kbytes	1 / 32768
RESULT	start and one row: seconds	-1797813030.52
RESULT	start and one row: rows/s	0
RESULT	start and one row: peak RSS MB	8
FAIL  latency: the sample failed
--
RESULT	CDC_BATCH_ROWS	1000
RESULT	partitions / queue kbytes	1 / 32768
FAIL  start and one row:: scripts/kafka-bench.sh: line 78: topics: command not found
--
RESULT	CDC_BATCH_ROWS	1000
RESULT	partitions / queue kbytes	1 / 32768
RESULT	start and one row: seconds	1.68
RESULT	start and one row: rows/s	0
RESULT	start and one row: peak RSS MB	11
RESULT	pause between transactions ms	50
RESULT	latency ms p50 / p95 / max, from the answer to COMMIT	7.9 / 16.3 / 22.6
RESULT	latency ms p50 / p95 / max, from sending the INSERT	11.8 / 21.8 / 27.2
RESULT	idle 5s source CPU ms	20
RESULT	idle 5s broker CPU ms	180
RESULT	idle 5s pipeline CPU ms	10
RESULT	idle 5s source WAL bytes	19936
RESULT	idle 5s broker CPU ms without the pipeline	140
RESULT	5000 single-row transactions: seconds	1.54
RESULT	5000 single-row transactions: rows/s	3246
RESULT	5000 single-row transactions: peak RSS MB	13
RESULT	one transaction of 50000 rows: seconds	1.67
RESULT	one transaction of 50000 rows: rows/s	29940
RESULT	one transaction of 50000 rows: peak RSS MB	14
RESULT	events stored	55201
DONE
```

## Step 8: Phase의 끝 (2026-12-21)

**`make versions`** (PostgreSQL 15–19. 15 뒤에 이미지 받기가 실패했다. 이미지는 로컬에 있었다)

```text
PASS  PostgreSQL 15 verifier-check (24 s): ALL PASS
PASS  PostgreSQL 15 verify (624 s): ALL PASS: 4 msg 6 5 stop 3 9 match one 8 7 hang quiet multi ddl load i7
PASS  PostgreSQL 15 faults (1147 s): ALL PASS: crash servers down net
FAIL  PostgreSQL 16: no image
FAIL  PostgreSQL 17: no image
FAIL  PostgreSQL 18: no image
FAIL  PostgreSQL 19: no image
```

**`make versions VERSIONS="16 18 19"`** (`scripts/versions.sh`가 로컬의 이미지를 쓰도록 고친 뒤. 17은 다시 실행하지 않았다)

```text
PASS  PostgreSQL 16 verifier-check (24 s): ALL PASS
PASS  PostgreSQL 16 verify (622 s): ALL PASS: 4 msg 6 5 stop 3 9 match one 8 7 hang quiet multi ddl load i7
PASS  PostgreSQL 16 faults (521 s): ALL PASS: crash servers down net
PASS  PostgreSQL 18 verifier-check (21 s): ALL PASS
PASS  PostgreSQL 18 verify (623 s): ALL PASS: 4 msg 6 5 stop 3 9 match one 8 7 hang quiet multi ddl load i7
PASS  PostgreSQL 18 faults (529 s): ALL PASS: crash servers down net
PASS  PostgreSQL 19 verifier-check (20 s): ALL PASS
PASS  PostgreSQL 19 verify (616 s): ALL PASS: 4 msg 6 5 stop 3 9 match one 8 7 hang quiet multi ddl load i7
PASS  PostgreSQL 19 faults (539 s): ALL PASS: crash servers down net
```

**CI 실행 50720370082의 `kafka-faults`** (실패. 결과 줄과 파이프라인의 마지막 두 줄)

```text
PASS  crash: the pipeline died at four points and by a signal, and went on each time
PASS  servers: walsender ended, source restarted with 3 transactions open, broker restarted (0 restarts of the pipeline) and killed (0); 2 restarts so far
PASS  down: broker unreachable for 60 s, the pipeline stayed and went on afterwards (5 restarts meanwhile)
PASS  net source: silent both ways, one way each, 300 ms late, 20 kB/s, reset; 11 restarts so far
PASS  net sink: silent both ways, one way each, 300 ms late, 20 kB/s, reset; 14 restarts so far
PASS  two: a second pipeline opened the sink of a pipeline that was frozen; when that one woke up it ended as superseded (exit code 1), and the second went on
FAIL  big: the pipeline ended
2026-12-21 03:30:57.879  WARN stream{run=1}: cdc_engine::supervisor: restarting in 0.8s error=sink stopped: the sink did not answer `commit` within 30 s attempt=1
2026-12-21 03:31:03.377 ERROR cdc: asking for the end of a partition: Meta data fetch error: UnknownPartition (Local: Unknown partition) [Some(UnknownPartition)]
```

**고친 뒤**: `make check`(종료 코드 0), `make kafka-sink`, `ONLY=big BIG_ROWS=100000 make kafka-faults` 3회

```text
ALL PASS: contract setup events crash batch one multi load damage
PASS  big: 100000 rows in one transaction while the broker was frozen for 40 s; stored 46 s after the transaction, 2 restarts; peak RSS 85 MB while frozen, 85 MB in all
PASS  load: 1 runs, 0 reconnects of its sessions, 0 transactions with unknown outcome; the pipeline restarted 2 times
PASS  kafka topics=14 partitions=38 records=103506 events=103476 schemas=28 position=0/2CE5468 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  state tables=12 source_rows=102633 events=103476 rebuilt_rows=102633 missing=0 extra=0 different=0
PASS  events from=0/1999530 upto=0/2CE5468 reference_transactions=495 reference_events=103476 sink_transactions=495 sink_events=103476 missing=0 extra=0 different=0 misordered=0
PASS  journal transactions=563 committed=494 rolled_back=69 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0
PASS  schemas tables=12 versions=28 events=103476 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
ALL PASS: big
PASS  big: 100000 rows in one transaction while the broker was frozen for 40 s; stored 47 s after the transaction, 2 restarts; peak RSS 85 MB while frozen, 85 MB in all
PASS  load: 1 runs, 0 reconnects of its sessions, 0 transactions with unknown outcome; the pipeline restarted 2 times
PASS  kafka topics=14 partitions=38 records=103507 events=103477 schemas=28 position=0/2CBB358 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  state tables=12 source_rows=102634 events=103477 rebuilt_rows=102634 missing=0 extra=0 different=0
PASS  events from=0/1999530 upto=0/2CBB358 reference_transactions=495 reference_events=103477 sink_transactions=495 sink_events=103477 missing=0 extra=0 different=0 misordered=0
PASS  journal transactions=563 committed=494 rolled_back=69 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0
PASS  schemas tables=12 versions=28 events=103477 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
ALL PASS: big
PASS  big: 100000 rows in one transaction while the broker was frozen for 40 s; stored 46 s after the transaction, 2 restarts; peak RSS 84 MB while frozen, 85 MB in all
PASS  load: 1 runs, 0 reconnects of its sessions, 0 transactions with unknown outcome; the pipeline restarted 2 times
PASS  kafka topics=14 partitions=38 records=103509 events=103479 schemas=28 position=0/2CDA020 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  state tables=12 source_rows=102633 events=103479 rebuilt_rows=102633 missing=0 extra=0 different=0
PASS  events from=0/1999530 upto=0/2CDA020 reference_transactions=495 reference_events=103479 sink_transactions=495 sink_events=103479 missing=0 extra=0 different=0 misordered=0
PASS  journal transactions=563 committed=494 rolled_back=69 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0
PASS  schemas tables=12 versions=28 events=103479 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
ALL PASS: big
```
