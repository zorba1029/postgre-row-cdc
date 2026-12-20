# Phase 6 (v0.6) 테스트·검증·측정 결과

Phase 6의 각 Step에서 실행한 검증과 측정의 결과 줄을 원문 그대로 모은 기록이다. 해석은 `notes/dev-log-v0.6.md`와 `notes/v0.6-spec.md`에 있다.

## CI

| 커밋 | 내용 | 실행 번호 | 결과 |
|---|---|---|---|
| `dda8538` | PR #7의 병합(`main`) | 50598793810 | 네 작업 통과 |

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
