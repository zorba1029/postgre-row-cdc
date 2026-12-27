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
