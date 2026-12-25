# v0.9(Phase 9) 실행 결과

각 Step의 dev-log 항목이 근거로 삼는 실행의 결과 줄(`PASS`, `FAIL`, `ALL PASS`, `RESULT`)을 명령과 함께 그대로 둔다. 실패한 실행도 둔다. 커밋별 CI 실행은 끝에 있다.

## Step 1: 넘어온 수정 (2026-12-25)

**시뮬레이션, 순서를 바꾸기 전의 가짜 커넥터** (`SIM_SEEDS=2000 cargo test --release -p cdc-testkit --test simulation`; 원본을 먼저 확인하는 순서. 실패해야 새 성질이 그 순서를 가려낸다는 근거가 된다. 실패한 131개 중 앞의 셋)

```text
simulation: seeds 1..2001 run, 131 failed
  seed 1010 (TransactionalLog, SlotOnly, batch of 4000 rows, ...): life 0: a superseded pipeline that could not reach its source did not end as superseded: Stopped
  seed 104 (Transactional, Ready, batch of 50 rows, ...): life 1: a superseded pipeline that could not reach its source did not end as superseded: Stopped
  seed 105 (Transactional, SlotOnly, batch of 4000 rows, ...): life 0: a superseded pipeline that could not reach its source did not end as superseded: Stopped
```

**시뮬레이션, 순서를 바꾼 뒤, 멈춤 요청이 단절 뒤 300호출** (`SIM_SEEDS=5000 …`; 실패. 원인은 dev-log의 "실수")

```text
simulation: seeds 1..5001 run, 3 failed
  seed 2023 (Transactional, Snapshot { unlisted: None, chunk_rows: 1000 }, batch of 1000 rows, ...): life 3: a superseded pipeline that could not reach its source did not end as superseded: Stopped
  seed 2360 (TransactionalLog, SlotOnly, batch of 3 rows, ...): life 4: a superseded pipeline that could not reach its source did not end as superseded: Stopped
  seed 3348 (Transactional, Snapshot { unlisted: Some(16390), chunk_rows: 1000 }, batch of 1 rows, ...): life 1: a superseded pipeline that could not reach its source did not end as superseded: Stopped
```

**시뮬레이션, 멈춤 요청을 3,000호출로** (`SIM_SEEDS=20000 …`: 일곱 테스트 `ok`), **`make sim`**

```text
simulation: seeds 1..5001 run, 0 failed
```

**`make check`**: 종료 코드 0.

**`CUT_RUNS=2 CUT_TIMEOUTS="10" PG_VERSION=17 sh experiments/failover/run.sh cut`** (고친 바이너리를 `target/failover-bin`에 복사)

```text
RESULT pg=17.12 part=cut wal_sender_timeout=10s run=1 slot_free_s=9.08 second_stored_first_event_s=9.36 second_ended_before=""
RESULT pg=17.12 part=cut wal_sender_timeout=10s run=1 first pipeline: lost_the_stream_s=9.08 restarts=1 superseded_s=9.89 ended_by_itself=exit=1 last_said="ERROR cdc: superseded: another pipeline (18f47ebf886fb8b8-26315) opened this sink after this one (18f47ebe5418f008-26274). Only one pipeline may write to a sink"
RESULT pg=17.12 part=cut wal_sender_timeout=10s run=2 slot_free_s=10.03 second_stored_first_event_s=10.40 second_ended_before=""
RESULT pg=17.12 part=cut wal_sender_timeout=10s run=2 first pipeline: lost_the_stream_s=10.01 restarts=1 superseded_s=10.54 ended_by_itself=exit=1 last_said="ERROR cdc: superseded: another pipeline (18f47ec3af10b9f0-26436) opened this sink after this one (18f47ec279295a78-26403). Only one pipeline may write to a sink"
RESULT pg=17.12 part=cut wal_sender_timeout=10s runs=2 median_slot_free_s=9.55 median_second_stored_first_event_s=9.88
PASS  cut: with the first pipeline cut off from the source the slot stayed in use until the server's wal_sender_timeout; a second pipeline that was started again each time it ended took over after that
ALL PASS: PostgreSQL 17.12: cut
```

**`PG_VERSION=17 sh experiments/failover/run.sh resnap`** (고친 바이너리. 문구가 바뀐 줄과 끝의 판정만 둔다. 다른 줄은 `failover-report.md` 4.1의 것과 위치 값만 다르다)

```text
RESULT pg=17.12 part=resnap manual step: UPDATE row_checkpoint SET timeline = 2 (in the sink, by hand)
RESULT pg=17.12 part=resnap step=timeline_set command="cdc snapshot --all" exit=1 said="ERROR cdc: replication slot row_lab_slot does not exist, and the sink has a position: the pipeline cannot go on from it, with or without a snapshot. A source that lost its slot needs a new sink"
RESULT pg=17.12 part=resnap step=timeline_set command="cdc --once" exit=1 said="ERROR cdc: replication slot row_lab_slot does not exist; run `cdc setup`"
PASS  resnap: cdc and cdc snapshot refuse the promoted server; after three manual steps (timeline, a new slot, the sink's position) a snapshot of every table gives the tables to the verifier and to a consumer that empties a table at SNAPSHOT_BEGIN, and a consumer that does not keeps the 5 deleted rows; a new sink with a first start gives the tables too
ALL PASS: PostgreSQL 17.12: resnap
```

## Step 1: 선행 확인 (2026-12-25)

선행 확인의 스크립트가 낸 결과 줄이다. 설명과 서버의 로그 문구는 각 디렉터리의 `REPORT.md`(영문)에 있다. Q1은 결과 줄이 없다(`/usr/bin/sample`이 릴리스 실행 파일의 함수 이름을 낸 것을 확인했다).

**Q2: 브로커 세 대** (`sh experiments/v09-precheck/q2-cluster/run.sh`)

```text
RESULT layout host_sees="1 127.0.0.1 55551;2 127.0.0.1 55552;3 127.0.0.1 55553"
RESULT layout topic=q2.plain created_without_settings ReplicationFactor=3 min.insync.replicas=2
RESULT layout min_insync_origin="DYNAMIC_DEFAULT_BROKER_CONFIG:min.insync.replicas=2, STATIC_BROKER_CONFIG:min.insync.replicas=2, DEFAULT_CONFIG:min.insync.replicas=1"
RESULT layout eligible.leader.replicas.version=1 metadata.version=4.4-IV2 transaction.version=2
RESULT layout topic=__transaction_state partitions=50 replication=3 min.insync.replicas=2 partitions_fully_in_sync=50
RESULT layout topic=__consumer_offsets partitions=50 replication=3 min.insync.replicas=2 partitions_fully_in_sync=50
RESULT find topic=q2.l1 partition=0 leader_by_host=1 leader_by_tool=1 isr=1,2,3
RESULT find topic=q2.l2 partition=0 leader_by_host=2 leader_by_tool=2 isr=2,3,1
RESULT find topic=q2.l3 partition=0 leader_by_host=3 leader_by_tool=3 isr=3,1,2
RESULT find transactional_id=q2-txn-a partition=14 leader_of_partition=1 find_coordinator=1 kafka_transactions=1
RESULT find transactional_id=q2-txn-b partition=13 leader_of_partition=3 find_coordinator=3 kafka_transactions=3
RESULT find transactional_id=pg-row-cdc.some.id partition=30 leader_of_partition=1 find_coordinator=1 kafka_transactions=1
RESULT kill case=plain killed=1 active_controller_before=2 new_leader_after_ms=9344 leader=2 isr=2,3 active_controller_after=2
RESULT kill case=plain while_down acks=all isr=2,3 produced="1000 records sent" errors=""
RESULT kill case=plain started_again in_sync_after_ms=2231 answers_after_ms=3340 leader=2 isr=1,2,3
RESULT kill case=plain data leader_after_preferred_election=1 records_read_from_it=2150 expected=2150 log_bytes_per_broker=236725,236725,236725
RESULT kill case=controller killed=2 active_controller_before=2 new_leader_after_ms=10997 leader=3 isr=1,3 active_controller_after=3
RESULT kill case=controller while_down acks=all isr=1,3 produced="1000 records sent" errors=""
RESULT kill case=controller started_again in_sync_after_ms=2174 answers_after_ms=3279 leader=3 isr=1,2,3
RESULT kill case=controller data leader_after_preferred_election=2 records_read_from_it=2000 expected=2000 log_bytes_per_broker=219958,219958,219958
RESULT two case=at-once topic=q2.l1 leader_as_node_1_says=1/1,2,3 sent="0 records sent" broker_answers="2x REQUEST_TIMED_OUT" errors="20x org.apache.kafka.common.errors.TimeoutException: Expiring 20 record(s) for q2.l1-0:N ms has passed since batch creation. The request has not been sent, or no server response has been received yet."
RESULT two case=at-once topic=q2.l2 leader_as_node_1_says=2/1,2,3 sent="0 records sent" broker_answers="" errors="20x org.apache.kafka.common.errors.TimeoutException: Expiring 20 record(s) for q2.l2-0:N ms has passed since batch creation. The request has not been sent, or no server response has been received yet."
RESULT two case=in-turn topic=q2.l1 leader_as_node_1_says=1/1,3 sent="0 records sent" broker_answers="2x REQUEST_TIMED_OUT" errors="20x org.apache.kafka.common.errors.TimeoutException: Expiring 20 record(s) for q2.l1-0:N ms has passed since batch creation. The request has not been sent, or no server response has been received yet."
RESULT two case=in-turn topic=q2.l2 leader_as_node_1_says=3/1,3 sent="0 records sent" broker_answers="" errors="20x org.apache.kafka.common.errors.TimeoutException: Expiring 20 record(s) for q2.l2-0:N ms has passed since batch creation. The request has not been sent, or no server response has been received yet."
RESULT two case=at-once transactional topic=q2.l1 sent="" broker_answers="" errors="1x org.apache.kafka.common.errors.TimeoutException: Timeout expired after 10000ms while awaiting InitProducerId. InitTransactions timed out - did not complete coordinator discovery or receive the InitProducerId response within max.block.ms."
RESULT two case=fresh topic=q2.l1 leader_as_node_1_says=1/1,2,3 sent="" broker_answers="" errors="1x org.apache.kafka.NoException: the producer was still waiting after 60 s and was ended"
RESULT two case=fresh enable.idempotence=false topic=q2.l1 sent="0 records sent" broker_answers="2x REQUEST_TIMED_OUT" errors="20x org.apache.kafka.common.errors.TimeoutException: Expiring 20 record(s) for q2.l1-0:N ms has passed since batch creation. The request has not been sent, or no server response has been received yet."
RESULT two case=at-once recovered_after_ms=18768 then q2.l1="500 records sent" q2.l2="500 records sent" transactional="100 records sent" errors=""
RESULT two case=in-turn recovered_after_ms=18257 then q2.l1="500 records sent" q2.l2="500 records sent" transactional="100 records sent" errors=""
RESULT two case=fresh recovered_after_ms=19916 then q2.l1="500 records sent" q2.l2="500 records sent" transactional="100 records sent" errors=""
RESULT two case=min-3-one-down topic=q2.m3 state=1/1,2 sent="0 records sent" broker_answers="18x NOT_ENOUGH_REPLICAS" errors="20x org.apache.kafka.common.errors.TimeoutException: Expiring 20 record(s) for q2.m3-0:N ms has passed since batch creation. The request has not been sent, or no server response has been received yet."
RESULT two case=min-3-one-down back sent="20 records sent"
RESULT ready node=1 container_started=2026-12-25T13:00:21.081415823Z server_started="2026-12-25 13:00:23,981" answers_after_ms=4243
RESULT ready node=2 container_started=2026-12-25T13:00:21.217661369Z server_started="2026-12-25 13:00:23,947" answers_after_ms=5145
RESULT ready node=3 container_started=2026-12-25T13:00:21.394316659Z server_started="2026-12-25 13:00:23,946" answers_after_ms=6040
RESULT ready image=apache/kafka:4.4.0 heap="-Xmx512m -Xms512m" three_registered_after_ms=9559 topics_created_after_ms=12435
RESULT ready image=apache/kafka:4.4.0 heap="-Xmx1G -Xms1G" three_registered_after_ms=7579
RESULT memory when=idle heap="-Xmx512m -Xms512m" k1=343.6MiB k2=358.1MiB k3=341.9MiB
RESULT memory when=end heap="-Xmx512m -Xms512m" k1=639.9MiB k2=454.7MiB k3=358.1MiB
RESULT memory when=after_600000_records heap="-Xmx1G -Xms1G" k1=566.9MiB k2=552.7MiB k3=550.9MiB
```

**Q3: 디스크 부족** (`sh experiments/v09-precheck/q3-disk/run.sh`)

```text
RESULT part=methods method=tmpfs works=yes enospc=yes content_after_stop_start=no privileged=no
RESULT part=methods method=volume-tmpfs works=yes enospc=yes content_after_stop_start=no privileged=no
RESULT part=methods method=storage-opt works=no
RESULT part=methods method=loop works=yes enospc=yes content_after_stop_start=yes privileged=yes needs=mke2fs,a-loop-device-of-the-vm
RESULT part=data step=full client_sqlstate=53100 server=up postmaster_restarted=no walsender=ended-with-error
RESULT part=data step=checkpoint panics=1 server_after=up postmaster_restarted=no
RESULT part=data step=freed insert_after=ok rows=99991 rows_committed=99991 postmaster_restarted=no walsender_streaming=1
RESULT part=wal step=plain client_sqlstate=53100 severity=PANIC server=container-exited exit_code=1 data=lost-with-the-tmpfs
RESULT part=wal step=full severity=PANIC server=server-exited rows_committed=200000
RESULT part=wal step=start-while-full server=server-exited
RESULT part=wal step=freed server=up rows=250000 rows_committed=250000 insert_after=ok slot=reserved
RESULT part=one run=default step=full first_error=PANIC sqlstate=53100 what=pg_wal server=server-exited rows_committed=440000
RESULT part=one run=default step=freed server=up rows=460000 rows_committed=460000 insert_after=ok
RESULT part=one run=small step=full first_error=PANIC sqlstate=53100 what=pg_wal server=server-exited rows_committed=880000
RESULT part=one run=small step=freed server=up rows=900000 rows_committed=900000 insert_after=ok
RESULT part=slot run=keep wal_status=lost statuses=reserved,lost wal_written_mb=160 disk_used_max_mb=94 disk_mb=300 server=up writes_failed=no
RESULT part=slot run=nokeep step=full severity=PANIC sqlstate=53100 server=server-exited wal_written_mb=130 used=292/300MB
RESULT part=slot run=nokeep step=freed server=up rows=14 rows_committed=14 slot=extended kept_wal_mb=128.0943908691406250
RESULT part=kafka step=plain transactions_before_failure=7 server=container-exited exit_code=1 data=lost-with-the-tmpfs
RESULT part=kafka step=full transactions_committed_while_filling=7 server=server-exited used=300/300MB producer_error=Error,org.apache.kafka.common.errors.KafkaStorageException,org.apache.kafka.common.errors.TimeoutException,org.apache.kafka.common.errors.NetworkException,Exception
RESULT part=kafka step=start-while-full server=server-exited
RESULT part=kafka step=freed server=up produce_after=ok committed=36000 expected=36000 end_offset=t:0:37320
```

**Q5: Debezium 3.8.0.Final** (`sh experiments/v09-precheck/q5-debezium/run.sh`)

```text
RESULT versions postgres=17.12 kafka_image=apache/kafka:4.4.0 debezium_image=quay.io/debezium/connect:3.8.0.Final connect=4.4.0 rows=1000000
RESULT basic mode=alo topic_records=4 records=3 key_bytes=8 value_bytes=578
RESULT basic mode=alo converters=default records=1 key_bytes=159 value_bytes=3776
RESULT snapshot mode=alo rows=1000000 end_offset=1000000 post_to_first_record_ms=3264 post_to_last_record_ms=12894 container_start_to_first_record_ms=14244 cpu_ms=19881 memory_now="1.982GiB / 23.5GiB" memory_peak_mb=2621
RESULT snapshot mode=eos rows=1000000 end_offset=1000489 post_to_first_record_ms=3330 post_to_last_record_ms=15504 container_start_to_first_record_ms=13341 cpu_ms=17679 memory_now="649.6MiB / 23.5GiB" memory_peak_mb=2476
RESULT basic mode=alo exactly.once.support=required http=400 answer="{"error_code":400,"message":"Connector configuration is invalid and contains the following 1 error(s):
RESULT kill mode=eos batches=8778 transactional=8778 control=142 records_not_committed=0
RESULT idle mode=alo cpu_ms_in_30s=691 cpu_now=2.85% memory_now="1020MiB / 23.5GiB" memory_peak_mb=2011
RESULT worker mode=alo start_to_rest_ms=8465 java="-Xms256M -Xmx2G"
RESULT worker mode=alo start_to_rest_ms=10752 java="-Xms256M -Xmx2G"
RESULT worker mode=alo start_to_rest_ms=8460 java="-Xms256M -Xmx2G"
RESULT worker mode=alo start_to_rest_ms=8668 java="-Xms256M -Xmx2G"
RESULT worker mode=eos start_to_rest_ms=13986 java="-Xms256M -Xmx2G"
RESULT worker mode=eos start_to_rest_ms=9808 java="-Xms256M -Xmx2G"
RESULT worker mode=eos start_to_rest_ms=8429 java="-Xms256M -Xmx2G"
RESULT kill mode=alo first_position_stored_after_ms=60057 offsets={"offsets":[{"partition":{"server":"alo_load"},"offset":{"lsn_proc":221806040,"lsn_events_processed":1,"messageType":"INSERT","lsn":221806040,"txId":773,"ts_usec":1798202205418553}}]}
RESULT kill mode=alo offsets_at_kill=17837 end_offset=258149 transactions=60000 ids=60000 records=258149 expected=240001 missing=0 duplicates=18148 keys_twice_c=4539 keys_twice_u=4537 keys_twice_d=4536 keys_twice_tombstone=4536 most_copies=2 start_to_first_record_ms=13199 tps=763.410858
RESULT kill mode=eos first_position_stored_after_ms=1123 offsets={"offsets":[{"partition":{"server":"eos_load"},"offset":{"lsn_proc":249695448,"lsn_events_processed":1,"messageType":"INSERT","lsn":249695448,"txId":180799,"ts_usec":1798202593059499}}]}
RESULT kill mode=eos offsets_at_kill=45080 end_offset=240158 transactions=60000 ids=60000 records=240001 expected=240001 missing=0 duplicates=0 keys_twice_c=0 keys_twice_u=0 keys_twice_d=0 keys_twice_tombstone=0 most_copies=1 start_to_first_record_ms=14333 tps=886.459975
RESULT kill mode=eos offsets_at_kill=46294 end_offset=240143 transactions=60000 ids=60000 records=240001 expected=240001 missing=0 duplicates=0 keys_twice_c=0 keys_twice_u=0 keys_twice_d=0 keys_twice_tombstone=0 most_copies=1 start_to_first_record_ms=14359 tps=1040.952674
```

## Step 2: 구간별 시간 (2026-12-25)

**`make stages`** (릴리스 빌드, rustc 1.101.0, PostgreSQL 17, Kafka 4.4.0 한 대; 종료 코드 0)

```text
RESULT	pg rtt=0 small (50000 single-row transactions): process seconds	2.09
RESULT	pg rtt=0 small (50000 single-row transactions): seconds of the phase, without its beginning and end / rows / rows per second	1.089 / 50000 / 45930
RESULT	pg rtt=0 small (50000 single-row transactions): seconds of its beginning and end	0.934
RESULT	pg rtt=0 small (50000 single-row transactions): transactions / commits	50000 / 51
RESULT	pg rtt=0 small (50000 single-row transactions): receiver: waits for the source	0.096 (9%)
RESULT	pg rtt=0 small (50000 single-row transactions): receiver:   of it decoding	0.019 (2%)
RESULT	pg rtt=0 small (50000 single-row transactions): receiver: waits for room in the mailbox	0.935 (86%)
RESULT	pg rtt=0 small (50000 single-row transactions): receiver: has stopped reading and waits for the sink actor	0.009 (1%)
RESULT	pg rtt=0 small (50000 single-row transactions): receiver: accounted for	96%
RESULT	pg rtt=0 small (50000 single-row transactions): sink actor: waits for the mailbox	0.026 (2%)
RESULT	pg rtt=0 small (50000 single-row transactions): sink actor: writes	0.563 (52%)
RESULT	pg rtt=0 small (50000 single-row transactions): sink actor:   of it encoding	0.039 (4%)
RESULT	pg rtt=0 small (50000 single-row transactions): sink actor: commits	0.485 (45%)
RESULT	pg rtt=0 small (50000 single-row transactions): sink actor:   of writes and commits, exchanges with the store	0.502 (46%)
RESULT	pg rtt=0 small (50000 single-row transactions): sink actor:   of commits, the store's commit	0.129 (12%)
RESULT	pg rtt=0 small (50000 single-row transactions): sink actor: accounted for	99%
RESULT	pg rtt=0 big (one transaction of 500000 rows): process seconds	8.08
RESULT	pg rtt=0 big (one transaction of 500000 rows): seconds of the phase, without its beginning and end / rows / rows per second	7.760 / 500000 / 64430
RESULT	pg rtt=0 big (one transaction of 500000 rows): seconds of its beginning and end	0.259
RESULT	pg rtt=0 big (one transaction of 500000 rows): transactions / commits	1 / 1
RESULT	pg rtt=0 big (one transaction of 500000 rows): receiver: waits for the source	1.170 (15%)
RESULT	pg rtt=0 big (one transaction of 500000 rows): receiver:   of it decoding	0.288 (4%)
RESULT	pg rtt=0 big (one transaction of 500000 rows): receiver: waits for room in the mailbox	6.279 (81%)
RESULT	pg rtt=0 big (one transaction of 500000 rows): receiver: has stopped reading and waits for the sink actor	0.024 (0%)
RESULT	pg rtt=0 big (one transaction of 500000 rows): receiver: accounted for	96%
RESULT	pg rtt=0 big (one transaction of 500000 rows): sink actor: waits for the mailbox	0.927 (12%)
RESULT	pg rtt=0 big (one transaction of 500000 rows): sink actor: writes	6.727 (87%)
RESULT	pg rtt=0 big (one transaction of 500000 rows): sink actor:   of it encoding	0.803 (10%)
RESULT	pg rtt=0 big (one transaction of 500000 rows): sink actor: commits	0.004 (0%)
RESULT	pg rtt=0 big (one transaction of 500000 rows): sink actor:   of writes and commits, exchanges with the store	5.124 (66%)
RESULT	pg rtt=0 big (one transaction of 500000 rows): sink actor:   of commits, the store's commit	0.003 (0%)
RESULT	pg rtt=0 big (one transaction of 500000 rows): sink actor: accounted for	99%
RESULT	pg rtt=0 wide (one transaction of 100000 rows of 30 columns): process seconds	4.08
RESULT	pg rtt=0 wide (one transaction of 100000 rows of 30 columns): seconds of the phase, without its beginning and end / rows / rows per second	3.812 / 100000 / 26231
RESULT	pg rtt=0 wide (one transaction of 100000 rows of 30 columns): seconds of its beginning and end	0.197
RESULT	pg rtt=0 wide (one transaction of 100000 rows of 30 columns): transactions / commits	1 / 1
RESULT	pg rtt=0 wide (one transaction of 100000 rows of 30 columns): receiver: waits for the source	0.885 (23%)
RESULT	pg rtt=0 wide (one transaction of 100000 rows of 30 columns): receiver:   of it decoding	0.197 (5%)
RESULT	pg rtt=0 wide (one transaction of 100000 rows of 30 columns): receiver: waits for room in the mailbox	2.832 (74%)
RESULT	pg rtt=0 wide (one transaction of 100000 rows of 30 columns): receiver: has stopped reading and waits for the sink actor	0.055 (1%)
RESULT	pg rtt=0 wide (one transaction of 100000 rows of 30 columns): receiver: accounted for	99%
RESULT	pg rtt=0 wide (one transaction of 100000 rows of 30 columns): sink actor: waits for the mailbox	0.789 (21%)
RESULT	pg rtt=0 wide (one transaction of 100000 rows of 30 columns): sink actor: writes	2.985 (78%)
RESULT	pg rtt=0 wide (one transaction of 100000 rows of 30 columns): sink actor:   of it encoding	0.806 (21%)
RESULT	pg rtt=0 wide (one transaction of 100000 rows of 30 columns): sink actor: commits	0.024 (1%)
RESULT	pg rtt=0 wide (one transaction of 100000 rows of 30 columns): sink actor:   of writes and commits, exchanges with the store	1.917 (50%)
RESULT	pg rtt=0 wide (one transaction of 100000 rows of 30 columns): sink actor:   of commits, the store's commit	0.024 (1%)
RESULT	pg rtt=0 wide (one transaction of 100000 rows of 30 columns): sink actor: accounted for	100%
RESULT	pg rtt=0 snapshot (a table of 1000000 rows): process seconds	14.22
RESULT	pg rtt=0 snapshot (a table of 1000000 rows): seconds of the phase, without its beginning and end / rows / rows per second	13.038 / 1000000 / 76696
RESULT	pg rtt=0 snapshot (a table of 1000000 rows): seconds of its beginning and end	0.099
RESULT	pg rtt=0 snapshot (a table of 1000000 rows): transactions / commits	0 / 0
RESULT	pg rtt=0 snapshot (a table of 1000000 rows): reader: waits for the next piece	0.011 (0%)
RESULT	pg rtt=0 snapshot (a table of 1000000 rows): sink actor: writes	12.744 (98%)
RESULT	pg rtt=0 snapshot (a table of 1000000 rows): sink actor:   of it encoding	1.642 (13%)
RESULT	pg rtt=0 snapshot (a table of 1000000 rows): sink actor: commits	0.137 (1%)
RESULT	pg rtt=0 snapshot (a table of 1000000 rows): sink actor:   of writes and commits, exchanges with the store	9.574 (73%)
RESULT	pg rtt=0 snapshot (a table of 1000000 rows): sink actor:   of commits, the store's commit	0.095 (1%)
RESULT	pg rtt=0 snapshot (a table of 1000000 rows): sink actor: accounted for	99%
RESULT	pg rtt=20 small (50000 single-row transactions): process seconds	8.16
RESULT	pg rtt=20 small (50000 single-row transactions): seconds of the phase, without its beginning and end / rows / rows per second	6.475 / 50000 / 7721
RESULT	pg rtt=20 small (50000 single-row transactions): seconds of its beginning and end	0.177
RESULT	pg rtt=20 small (50000 single-row transactions): transactions / commits	50000 / 51
RESULT	pg rtt=20 small (50000 single-row transactions): receiver: waits for the source	0.154 (2%)
RESULT	pg rtt=20 small (50000 single-row transactions): receiver:   of it decoding	0.035 (1%)
RESULT	pg rtt=20 small (50000 single-row transactions): receiver: waits for room in the mailbox	6.168 (95%)
RESULT	pg rtt=20 small (50000 single-row transactions): receiver: has stopped reading and waits for the sink actor	0.070 (1%)
RESULT	pg rtt=20 small (50000 single-row transactions): receiver: accounted for	99%
RESULT	pg rtt=20 small (50000 single-row transactions): sink actor: waits for the mailbox	0.040 (1%)
RESULT	pg rtt=20 small (50000 single-row transactions): sink actor: writes	3.444 (53%)
RESULT	pg rtt=20 small (50000 single-row transactions): sink actor:   of it encoding	0.081 (1%)
RESULT	pg rtt=20 small (50000 single-row transactions): sink actor: commits	2.966 (46%)
RESULT	pg rtt=20 small (50000 single-row transactions): sink actor:   of writes and commits, exchanges with the store	4.456 (69%)
RESULT	pg rtt=20 small (50000 single-row transactions): sink actor:   of commits, the store's commit	1.337 (21%)
RESULT	pg rtt=20 small (50000 single-row transactions): sink actor: accounted for	100%
RESULT	pg rtt=20 big (one transaction of 500000 rows): process seconds	36.23
RESULT	pg rtt=20 big (one transaction of 500000 rows): seconds of the phase, without its beginning and end / rows / rows per second	34.491 / 500000 / 14496
RESULT	pg rtt=20 big (one transaction of 500000 rows): seconds of its beginning and end	0.197
RESULT	pg rtt=20 big (one transaction of 500000 rows): transactions / commits	1 / 1
RESULT	pg rtt=20 big (one transaction of 500000 rows): receiver: waits for the source	0.860 (2%)
RESULT	pg rtt=20 big (one transaction of 500000 rows): receiver:   of it decoding	0.345 (1%)
RESULT	pg rtt=20 big (one transaction of 500000 rows): receiver: waits for room in the mailbox	33.173 (96%)
RESULT	pg rtt=20 big (one transaction of 500000 rows): receiver: has stopped reading and waits for the sink actor	0.162 (0%)
RESULT	pg rtt=20 big (one transaction of 500000 rows): receiver: accounted for	99%
RESULT	pg rtt=20 big (one transaction of 500000 rows): sink actor: waits for the mailbox	0.586 (2%)
RESULT	pg rtt=20 big (one transaction of 500000 rows): sink actor: writes	33.748 (98%)
RESULT	pg rtt=20 big (one transaction of 500000 rows): sink actor:   of it encoding	0.925 (3%)
RESULT	pg rtt=20 big (one transaction of 500000 rows): sink actor: commits	0.054 (0%)
RESULT	pg rtt=20 big (one transaction of 500000 rows): sink actor:   of writes and commits, exchanges with the store	31.942 (93%)
RESULT	pg rtt=20 big (one transaction of 500000 rows): sink actor:   of commits, the store's commit	0.026 (0%)
RESULT	pg rtt=20 big (one transaction of 500000 rows): sink actor: accounted for	100%
RESULT	pg rtt=20 wide (one transaction of 100000 rows of 30 columns): process seconds	11.13
RESULT	pg rtt=20 wide (one transaction of 100000 rows of 30 columns): seconds of the phase, without its beginning and end / rows / rows per second	9.018 / 100000 / 11088
RESULT	pg rtt=20 wide (one transaction of 100000 rows of 30 columns): seconds of its beginning and end	0.605
RESULT	pg rtt=20 wide (one transaction of 100000 rows of 30 columns): transactions / commits	1 / 1
RESULT	pg rtt=20 wide (one transaction of 100000 rows of 30 columns): receiver: waits for the source	0.550 (6%)
RESULT	pg rtt=20 wide (one transaction of 100000 rows of 30 columns): receiver:   of it decoding	0.232 (3%)
RESULT	pg rtt=20 wide (one transaction of 100000 rows of 30 columns): receiver: waits for room in the mailbox	8.253 (92%)
RESULT	pg rtt=20 wide (one transaction of 100000 rows of 30 columns): receiver: has stopped reading and waits for the sink actor	0.167 (2%)
RESULT	pg rtt=20 wide (one transaction of 100000 rows of 30 columns): receiver: accounted for	99%
RESULT	pg rtt=20 wide (one transaction of 100000 rows of 30 columns): sink actor: waits for the mailbox	0.429 (5%)
RESULT	pg rtt=20 wide (one transaction of 100000 rows of 30 columns): sink actor: writes	8.516 (94%)
RESULT	pg rtt=20 wide (one transaction of 100000 rows of 30 columns): sink actor:   of it encoding	0.996 (11%)
RESULT	pg rtt=20 wide (one transaction of 100000 rows of 30 columns): sink actor: commits	0.056 (1%)
RESULT	pg rtt=20 wide (one transaction of 100000 rows of 30 columns): sink actor:   of writes and commits, exchanges with the store	7.175 (80%)
RESULT	pg rtt=20 wide (one transaction of 100000 rows of 30 columns): sink actor:   of commits, the store's commit	0.033 (0%)
RESULT	pg rtt=20 wide (one transaction of 100000 rows of 30 columns): sink actor: accounted for	100%
RESULT	pg rtt=20 snapshot (a table of 1000000 rows): process seconds	73.99
RESULT	pg rtt=20 snapshot (a table of 1000000 rows): seconds of the phase, without its beginning and end / rows / rows per second	68.374 / 1000000 / 14625
RESULT	pg rtt=20 snapshot (a table of 1000000 rows): seconds of its beginning and end	3.131
RESULT	pg rtt=20 snapshot (a table of 1000000 rows): transactions / commits	0 / 0
RESULT	pg rtt=20 snapshot (a table of 1000000 rows): reader: waits for the next piece	0.001 (0%)
RESULT	pg rtt=20 snapshot (a table of 1000000 rows): sink actor: writes	66.240 (97%)
RESULT	pg rtt=20 snapshot (a table of 1000000 rows): sink actor:   of it encoding	1.700 (2%)
RESULT	pg rtt=20 snapshot (a table of 1000000 rows): sink actor: commits	2.054 (3%)
RESULT	pg rtt=20 snapshot (a table of 1000000 rows): sink actor:   of writes and commits, exchanges with the store	63.608 (93%)
RESULT	pg rtt=20 snapshot (a table of 1000000 rows): sink actor:   of commits, the store's commit	0.745 (1%)
RESULT	pg rtt=20 snapshot (a table of 1000000 rows): sink actor: accounted for	100%
RESULT	kafka rtt=0 small (50000 single-row transactions): process seconds	3.53
RESULT	kafka rtt=0 small (50000 single-row transactions): seconds of the phase, without its beginning and end / rows / rows per second	0.525 / 50000 / 95305
RESULT	kafka rtt=0 small (50000 single-row transactions): seconds of its beginning and end	0.813
RESULT	kafka rtt=0 small (50000 single-row transactions): transactions / commits	50000 / 50
RESULT	kafka rtt=0 small (50000 single-row transactions): receiver: waits for the source	0.074 (14%)
RESULT	kafka rtt=0 small (50000 single-row transactions): receiver:   of it decoding	0.019 (4%)
RESULT	kafka rtt=0 small (50000 single-row transactions): receiver: waits for room in the mailbox	0.399 (76%)
RESULT	kafka rtt=0 small (50000 single-row transactions): receiver: has stopped reading and waits for the sink actor	0.006 (1%)
RESULT	kafka rtt=0 small (50000 single-row transactions): receiver: accounted for	91%
RESULT	kafka rtt=0 small (50000 single-row transactions): sink actor: waits for the mailbox	0.043 (8%)
RESULT	kafka rtt=0 small (50000 single-row transactions): sink actor: writes	0.150 (29%)
RESULT	kafka rtt=0 small (50000 single-row transactions): sink actor:   of it encoding	0.098 (19%)
RESULT	kafka rtt=0 small (50000 single-row transactions): sink actor: commits	0.319 (61%)
RESULT	kafka rtt=0 small (50000 single-row transactions): sink actor:   of writes and commits, exchanges with the store	0.175 (33%)
RESULT	kafka rtt=0 small (50000 single-row transactions): sink actor:   of commits, the store's commit	0.035 (7%)
RESULT	kafka rtt=0 small (50000 single-row transactions): sink actor: accounted for	98%
RESULT	kafka rtt=0 big (one transaction of 500000 rows): process seconds	4.92
RESULT	kafka rtt=0 big (one transaction of 500000 rows): seconds of the phase, without its beginning and end / rows / rows per second	1.411 / 500000 / 354351
RESULT	kafka rtt=0 big (one transaction of 500000 rows): seconds of its beginning and end	0.930
RESULT	kafka rtt=0 big (one transaction of 500000 rows): transactions / commits	1 / 1
RESULT	kafka rtt=0 big (one transaction of 500000 rows): receiver: waits for the source	0.250 (18%)
RESULT	kafka rtt=0 big (one transaction of 500000 rows): receiver:   of it decoding	0.105 (7%)
RESULT	kafka rtt=0 big (one transaction of 500000 rows): receiver: waits for room in the mailbox	1.018 (72%)
RESULT	kafka rtt=0 big (one transaction of 500000 rows): receiver: has stopped reading and waits for the sink actor	0.006 (0%)
RESULT	kafka rtt=0 big (one transaction of 500000 rows): receiver: accounted for	90%
RESULT	kafka rtt=0 big (one transaction of 500000 rows): sink actor: waits for the mailbox	0.214 (15%)
RESULT	kafka rtt=0 big (one transaction of 500000 rows): sink actor: writes	1.149 (81%)
RESULT	kafka rtt=0 big (one transaction of 500000 rows): sink actor:   of it encoding	0.853 (60%)
RESULT	kafka rtt=0 big (one transaction of 500000 rows): sink actor: commits	0.004 (0%)
RESULT	kafka rtt=0 big (one transaction of 500000 rows): sink actor:   of writes and commits, exchanges with the store	0.139 (10%)
RESULT	kafka rtt=0 big (one transaction of 500000 rows): sink actor:   of commits, the store's commit	0.001 (0%)
RESULT	kafka rtt=0 big (one transaction of 500000 rows): sink actor: accounted for	97%
RESULT	kafka rtt=0 wide (one transaction of 100000 rows of 30 columns): process seconds	3.49
RESULT	kafka rtt=0 wide (one transaction of 100000 rows of 30 columns): seconds of the phase, without its beginning and end / rows / rows per second	0.836 / 100000 / 119673
RESULT	kafka rtt=0 wide (one transaction of 100000 rows of 30 columns): seconds of its beginning and end	0.510
RESULT	kafka rtt=0 wide (one transaction of 100000 rows of 30 columns): transactions / commits	1 / 1
RESULT	kafka rtt=0 wide (one transaction of 100000 rows of 30 columns): receiver: waits for the source	0.132 (16%)
RESULT	kafka rtt=0 wide (one transaction of 100000 rows of 30 columns): receiver:   of it decoding	0.103 (12%)
RESULT	kafka rtt=0 wide (one transaction of 100000 rows of 30 columns): receiver: waits for room in the mailbox	0.665 (80%)
RESULT	kafka rtt=0 wide (one transaction of 100000 rows of 30 columns): receiver: has stopped reading and waits for the sink actor	0.010 (1%)
RESULT	kafka rtt=0 wide (one transaction of 100000 rows of 30 columns): receiver: accounted for	97%
RESULT	kafka rtt=0 wide (one transaction of 100000 rows of 30 columns): sink actor: waits for the mailbox	0.080 (10%)
RESULT	kafka rtt=0 wide (one transaction of 100000 rows of 30 columns): sink actor: writes	0.744 (89%)
RESULT	kafka rtt=0 wide (one transaction of 100000 rows of 30 columns): sink actor:   of it encoding	0.619 (74%)
RESULT	kafka rtt=0 wide (one transaction of 100000 rows of 30 columns): sink actor: commits	0.004 (0%)
RESULT	kafka rtt=0 wide (one transaction of 100000 rows of 30 columns): sink actor:   of writes and commits, exchanges with the store	0.044 (5%)
RESULT	kafka rtt=0 wide (one transaction of 100000 rows of 30 columns): sink actor:   of commits, the store's commit	0.001 (0%)
RESULT	kafka rtt=0 wide (one transaction of 100000 rows of 30 columns): sink actor: accounted for	99%
RESULT	kafka rtt=0 snapshot (a table of 1000000 rows): process seconds	7.05
RESULT	kafka rtt=0 snapshot (a table of 1000000 rows): seconds of the phase, without its beginning and end / rows / rows per second	2.416 / 1000000 / 413987
RESULT	kafka rtt=0 snapshot (a table of 1000000 rows): seconds of its beginning and end	1.473
RESULT	kafka rtt=0 snapshot (a table of 1000000 rows): transactions / commits	0 / 0
RESULT	kafka rtt=0 snapshot (a table of 1000000 rows): reader: waits for the next piece	0.001 (0%)
RESULT	kafka rtt=0 snapshot (a table of 1000000 rows): sink actor: writes	2.162 (90%)
RESULT	kafka rtt=0 snapshot (a table of 1000000 rows): sink actor:   of it encoding	1.470 (61%)
RESULT	kafka rtt=0 snapshot (a table of 1000000 rows): sink actor: commits	0.224 (9%)
RESULT	kafka rtt=0 snapshot (a table of 1000000 rows): sink actor:   of writes and commits, exchanges with the store	0.478 (20%)
RESULT	kafka rtt=0 snapshot (a table of 1000000 rows): sink actor:   of commits, the store's commit	0.020 (1%)
RESULT	kafka rtt=0 snapshot (a table of 1000000 rows): sink actor: accounted for	99%
RESULT	kafka rtt=20 small (50000 single-row transactions): process seconds	9.78
RESULT	kafka rtt=20 small (50000 single-row transactions): seconds of the phase, without its beginning and end / rows / rows per second	5.888 / 50000 / 8492
RESULT	kafka rtt=20 small (50000 single-row transactions): seconds of its beginning and end	0.186
RESULT	kafka rtt=20 small (50000 single-row transactions): transactions / commits	50000 / 50
RESULT	kafka rtt=20 small (50000 single-row transactions): receiver: waits for the source	0.135 (2%)
RESULT	kafka rtt=20 small (50000 single-row transactions): receiver:   of it decoding	0.038 (1%)
RESULT	kafka rtt=20 small (50000 single-row transactions): receiver: waits for room in the mailbox	5.567 (95%)
RESULT	kafka rtt=20 small (50000 single-row transactions): receiver: has stopped reading and waits for the sink actor	0.111 (2%)
RESULT	kafka rtt=20 small (50000 single-row transactions): receiver: accounted for	99%
RESULT	kafka rtt=20 small (50000 single-row transactions): sink actor: waits for the mailbox	0.099 (2%)
RESULT	kafka rtt=20 small (50000 single-row transactions): sink actor: writes	0.374 (6%)
RESULT	kafka rtt=20 small (50000 single-row transactions): sink actor:   of it encoding	0.241 (4%)
RESULT	kafka rtt=20 small (50000 single-row transactions): sink actor: commits	5.393 (92%)
RESULT	kafka rtt=20 small (50000 single-row transactions): sink actor:   of writes and commits, exchanges with the store	3.602 (61%)
RESULT	kafka rtt=20 small (50000 single-row transactions): sink actor:   of commits, the store's commit	1.255 (21%)
RESULT	kafka rtt=20 small (50000 single-row transactions): sink actor: accounted for	100%
RESULT	kafka rtt=20 big (one transaction of 500000 rows): process seconds	8.83
RESULT	kafka rtt=20 big (one transaction of 500000 rows): seconds of the phase, without its beginning and end / rows / rows per second	5.064 / 500000 / 98733
RESULT	kafka rtt=20 big (one transaction of 500000 rows): seconds of its beginning and end	0.095
RESULT	kafka rtt=20 big (one transaction of 500000 rows): transactions / commits	1 / 1
RESULT	kafka rtt=20 big (one transaction of 500000 rows): receiver: waits for the source	0.234 (5%)
RESULT	kafka rtt=20 big (one transaction of 500000 rows): receiver:   of it decoding	0.099 (2%)
RESULT	kafka rtt=20 big (one transaction of 500000 rows): receiver: waits for room in the mailbox	3.638 (72%)
RESULT	kafka rtt=20 big (one transaction of 500000 rows): receiver: has stopped reading and waits for the sink actor	1.062 (21%)
RESULT	kafka rtt=20 big (one transaction of 500000 rows): receiver: accounted for	97%
RESULT	kafka rtt=20 big (one transaction of 500000 rows): sink actor: waits for the mailbox	0.203 (4%)
RESULT	kafka rtt=20 big (one transaction of 500000 rows): sink actor: writes	3.762 (74%)
RESULT	kafka rtt=20 big (one transaction of 500000 rows): sink actor:   of it encoding	0.801 (16%)
RESULT	kafka rtt=20 big (one transaction of 500000 rows): sink actor: commits	1.060 (21%)
RESULT	kafka rtt=20 big (one transaction of 500000 rows): sink actor:   of writes and commits, exchanges with the store	3.810 (75%)
RESULT	kafka rtt=20 big (one transaction of 500000 rows): sink actor:   of commits, the store's commit	0.023 (0%)
RESULT	kafka rtt=20 big (one transaction of 500000 rows): sink actor: accounted for	99%
RESULT	kafka rtt=20 wide (one transaction of 100000 rows of 30 columns): process seconds	7.08
RESULT	kafka rtt=20 wide (one transaction of 100000 rows of 30 columns): seconds of the phase, without its beginning and end / rows / rows per second	3.761 / 100000 / 26590
RESULT	kafka rtt=20 wide (one transaction of 100000 rows of 30 columns): seconds of its beginning and end	0.094
RESULT	kafka rtt=20 wide (one transaction of 100000 rows of 30 columns): transactions / commits	1 / 1
RESULT	kafka rtt=20 wide (one transaction of 100000 rows of 30 columns): receiver: waits for the source	0.118 (3%)
RESULT	kafka rtt=20 wide (one transaction of 100000 rows of 30 columns): receiver:   of it decoding	0.092 (2%)
RESULT	kafka rtt=20 wide (one transaction of 100000 rows of 30 columns): receiver: waits for room in the mailbox	2.506 (67%)
RESULT	kafka rtt=20 wide (one transaction of 100000 rows of 30 columns): receiver: has stopped reading and waits for the sink actor	1.112 (30%)
RESULT	kafka rtt=20 wide (one transaction of 100000 rows of 30 columns): receiver: accounted for	99%
RESULT	kafka rtt=20 wide (one transaction of 100000 rows of 30 columns): sink actor: waits for the mailbox	0.071 (2%)
RESULT	kafka rtt=20 wide (one transaction of 100000 rows of 30 columns): sink actor: writes	2.596 (69%)
RESULT	kafka rtt=20 wide (one transaction of 100000 rows of 30 columns): sink actor:   of it encoding	0.570 (15%)
RESULT	kafka rtt=20 wide (one transaction of 100000 rows of 30 columns): sink actor: commits	1.087 (29%)
RESULT	kafka rtt=20 wide (one transaction of 100000 rows of 30 columns): sink actor:   of writes and commits, exchanges with the store	2.987 (79%)
RESULT	kafka rtt=20 wide (one transaction of 100000 rows of 30 columns): sink actor:   of commits, the store's commit	0.023 (1%)
RESULT	kafka rtt=20 wide (one transaction of 100000 rows of 30 columns): sink actor: accounted for	100%
RESULT	kafka rtt=20 snapshot (a table of 1000000 rows): process seconds	23.26
RESULT	kafka rtt=20 snapshot (a table of 1000000 rows): seconds of the phase, without its beginning and end / rows / rows per second	14.295 / 1000000 / 69956
RESULT	kafka rtt=20 snapshot (a table of 1000000 rows): seconds of its beginning and end	4.497
RESULT	kafka rtt=20 snapshot (a table of 1000000 rows): transactions / commits	0 / 0
RESULT	kafka rtt=20 snapshot (a table of 1000000 rows): reader: waits for the next piece	0.001 (0%)
RESULT	kafka rtt=20 snapshot (a table of 1000000 rows): sink actor: writes	3.912 (27%)
RESULT	kafka rtt=20 snapshot (a table of 1000000 rows): sink actor:   of it encoding	2.506 (18%)
RESULT	kafka rtt=20 snapshot (a table of 1000000 rows): sink actor: commits	10.466 (73%)
RESULT	kafka rtt=20 snapshot (a table of 1000000 rows): sink actor:   of writes and commits, exchanges with the store	10.238 (72%)
RESULT	kafka rtt=20 snapshot (a table of 1000000 rows): sink actor:   of commits, the store's commit	0.729 (5%)
RESULT	kafka rtt=20 snapshot (a table of 1000000 rows): sink actor: accounted for	101%
DONE
```

**측정을 켠 비용, PostgreSQL 경로** (`CDC_STAGE_TIMES=0|1 SMALL_TX=50000 BIG_ROWS=500000 IDLE_SECS=5 sh scripts/bench.sh`, 번갈아 세 번씩)

```text
RUN stage_times=0 round=1
RESULT	added round trip ms	0
RESULT	pause between transactions ms	50
RESULT	latency ms p50 / p95 / max	3.2 / 6.5 / 9.4
RESULT	idle 5s server CPU ms (source + sink)	0
RESULT	idle 5s consumer CPU ms	0
RESULT	idle 5s source WAL bytes	56
RESULT	50000 single-row transactions: seconds	1.39
RESULT	50000 single-row transactions: rows/s	35971
RESULT	50000 single-row transactions: peak RSS MB	14
RESULT	one transaction of 500000 rows: seconds	6.84
RESULT	one transaction of 500000 rows: rows/s	73099
RESULT	one transaction of 500000 rows: peak RSS MB	13
RUN stage_times=1 round=1
RESULT	added round trip ms	0
RESULT	pause between transactions ms	50
RESULT	latency ms p50 / p95 / max	3.6 / 6.5 / 10.3
RESULT	idle 5s server CPU ms (source + sink)	0
RESULT	idle 5s consumer CPU ms	0
RESULT	idle 5s source WAL bytes	56
RESULT	50000 single-row transactions: seconds	0.83
RESULT	50000 single-row transactions: rows/s	60241
RESULT	50000 single-row transactions: peak RSS MB	14
RESULT	one transaction of 500000 rows: seconds	6.72
RESULT	one transaction of 500000 rows: rows/s	74405
RESULT	one transaction of 500000 rows: peak RSS MB	13
RUN stage_times=0 round=2
RESULT	added round trip ms	0
RESULT	pause between transactions ms	50
RESULT	latency ms p50 / p95 / max	3.4 / 5.5 / 12.6
RESULT	idle 5s server CPU ms (source + sink)	0
RESULT	idle 5s consumer CPU ms	0
RESULT	idle 5s source WAL bytes	56
RESULT	50000 single-row transactions: seconds	0.83
RESULT	50000 single-row transactions: rows/s	60241
RESULT	50000 single-row transactions: peak RSS MB	15
RESULT	one transaction of 500000 rows: seconds	6.50
RESULT	one transaction of 500000 rows: rows/s	76923
RESULT	one transaction of 500000 rows: peak RSS MB	13
RUN stage_times=1 round=2
RESULT	added round trip ms	0
RESULT	pause between transactions ms	50
RESULT	latency ms p50 / p95 / max	3.5 / 6.6 / 10.8
RESULT	idle 5s server CPU ms (source + sink)	0
RESULT	idle 5s consumer CPU ms	0
RESULT	idle 5s source WAL bytes	56
RESULT	50000 single-row transactions: seconds	0.77
RESULT	50000 single-row transactions: rows/s	64935
RESULT	50000 single-row transactions: peak RSS MB	14
RESULT	one transaction of 500000 rows: seconds	6.00
RESULT	one transaction of 500000 rows: rows/s	83333
RESULT	one transaction of 500000 rows: peak RSS MB	13
RUN stage_times=0 round=3
RESULT	added round trip ms	0
RESULT	pause between transactions ms	50
RESULT	latency ms p50 / p95 / max	3.3 / 6.0 / 45.1
RESULT	idle 5s server CPU ms (source + sink)	0
RESULT	idle 5s consumer CPU ms	0
RESULT	idle 5s source WAL bytes	56
RESULT	50000 single-row transactions: seconds	0.80
RESULT	50000 single-row transactions: rows/s	62500
RESULT	50000 single-row transactions: peak RSS MB	14
RESULT	one transaction of 500000 rows: seconds	5.56
RESULT	one transaction of 500000 rows: rows/s	89928
RESULT	one transaction of 500000 rows: peak RSS MB	13
RUN stage_times=1 round=3
RESULT	added round trip ms	0
RESULT	pause between transactions ms	50
RESULT	latency ms p50 / p95 / max	3.5 / 7.3 / 11.5
RESULT	idle 5s server CPU ms (source + sink)	0
RESULT	idle 5s consumer CPU ms	0
RESULT	idle 5s source WAL bytes	0
RESULT	50000 single-row transactions: seconds	0.78
RESULT	50000 single-row transactions: rows/s	64103
RESULT	50000 single-row transactions: peak RSS MB	14
RESULT	one transaction of 500000 rows: seconds	5.94
RESULT	one transaction of 500000 rows: rows/s	84175
RESULT	one transaction of 500000 rows: peak RSS MB	13
```

**측정을 켠 비용, Kafka 경로** (`CDC_STAGE_TIMES=0|1 ONLY_BACKLOGS=1 sh scripts/kafka-bench.sh`, 번갈아 세 번씩)

```text
RUN stage_times=0 round=1
RESULT	CDC_BATCH_ROWS	1000
RESULT	partitions / queue kbytes	1 / 32768
RESULT	start and one row: seconds	2.34
RESULT	start and one row: peak RSS MB	16
RESULT	100000 single-row transactions: seconds	3.05
RESULT	100000 single-row transactions: rows/s	32786
RESULT	100000 single-row transactions: rows/s after the start	140845
RESULT	100000 single-row transactions: peak RSS MB	19
RESULT	one transaction of 1000000 rows: seconds	5.54
RESULT	one transaction of 1000000 rows: rows/s	180505
RESULT	one transaction of 1000000 rows: rows/s after the start	312500
RESULT	one transaction of 1000000 rows: peak RSS MB	24
RESULT	events stored	1100001
RUN stage_times=1 round=1
RESULT	CDC_BATCH_ROWS	1000
RESULT	partitions / queue kbytes	1 / 32768
RESULT	start and one row: seconds	2.33
RESULT	start and one row: peak RSS MB	16
RESULT	100000 single-row transactions: seconds	3.46
RESULT	100000 single-row transactions: rows/s	28901
RESULT	100000 single-row transactions: rows/s after the start	88495
RESULT	100000 single-row transactions: peak RSS MB	19
RESULT	one transaction of 1000000 rows: seconds	5.34
RESULT	one transaction of 1000000 rows: rows/s	187265
RESULT	one transaction of 1000000 rows: rows/s after the start	332225
RESULT	one transaction of 1000000 rows: peak RSS MB	25
RESULT	events stored	1100001
RUN stage_times=0 round=2
RESULT	CDC_BATCH_ROWS	1000
RESULT	partitions / queue kbytes	1 / 32768
RESULT	start and one row: seconds	2.21
RESULT	start and one row: peak RSS MB	16
RESULT	100000 single-row transactions: seconds	3.10
RESULT	100000 single-row transactions: rows/s	32258
RESULT	100000 single-row transactions: rows/s after the start	112359
RESULT	100000 single-row transactions: peak RSS MB	19
RESULT	one transaction of 1000000 rows: seconds	5.02
RESULT	one transaction of 1000000 rows: rows/s	199203
RESULT	one transaction of 1000000 rows: rows/s after the start	355871
RESULT	one transaction of 1000000 rows: peak RSS MB	24
RESULT	events stored	1100001
RUN stage_times=1 round=2
RESULT	CDC_BATCH_ROWS	1000
RESULT	partitions / queue kbytes	1 / 32768
RESULT	start and one row: seconds	2.20
RESULT	start and one row: peak RSS MB	16
RESULT	100000 single-row transactions: seconds	3.53
RESULT	100000 single-row transactions: rows/s	28328
RESULT	100000 single-row transactions: rows/s after the start	75187
RESULT	100000 single-row transactions: peak RSS MB	19
RESULT	one transaction of 1000000 rows: seconds	5.34
RESULT	one transaction of 1000000 rows: rows/s	187265
RESULT	one transaction of 1000000 rows: rows/s after the start	318471
RESULT	one transaction of 1000000 rows: peak RSS MB	25
RESULT	events stored	1100001
RUN stage_times=0 round=3
RESULT	CDC_BATCH_ROWS	1000
RESULT	partitions / queue kbytes	1 / 32768
RESULT	start and one row: seconds	2.20
RESULT	start and one row: peak RSS MB	16
RESULT	100000 single-row transactions: seconds	3.05
RESULT	100000 single-row transactions: rows/s	32786
RESULT	100000 single-row transactions: rows/s after the start	117647
RESULT	100000 single-row transactions: peak RSS MB	19
RESULT	one transaction of 1000000 rows: seconds	5.20
RESULT	one transaction of 1000000 rows: rows/s	192307
RESULT	one transaction of 1000000 rows: rows/s after the start	333333
RESULT	one transaction of 1000000 rows: peak RSS MB	25
RESULT	events stored	1100001
RUN stage_times=1 round=3
RESULT	CDC_BATCH_ROWS	1000
RESULT	partitions / queue kbytes	1 / 32768
RESULT	start and one row: seconds	2.33
RESULT	start and one row: peak RSS MB	16
RESULT	100000 single-row transactions: seconds	3.60
RESULT	100000 single-row transactions: rows/s	27777
RESULT	100000 single-row transactions: rows/s after the start	78740
RESULT	100000 single-row transactions: peak RSS MB	19
RESULT	one transaction of 1000000 rows: seconds	5.34
RESULT	one transaction of 1000000 rows: rows/s	187265
RESULT	one transaction of 1000000 rows: rows/s after the start	332225
RESULT	one transaction of 1000000 rows: peak RSS MB	28
RESULT	events stored	1100001
```

**같은 것, 단일 행 30만 건** (`CDC_STAGE_TIMES=0|1 ONLY_BACKLOGS=1 SMALL_TX=300000 BIG_ROWS=1000 sh scripts/kafka-bench.sh`; 걸러 낸 줄만 남겼다)

```text
RUN stage_times=0
start and one row: seconds	2.32
300000 single-row transactions: seconds	4.67
RUN stage_times=1
start and one row: seconds	2.18
300000 single-row transactions: seconds	4.74
RUN stage_times=0
start and one row: seconds	2.30
300000 single-row transactions: seconds	4.48
RUN stage_times=1
start and one row: seconds	2.26
300000 single-row transactions: seconds	5.31
```

**같은 부하를 `cdc --once`로** (`STAGE_TIMES=0|1 SINKS=kafka RTTS=0 LOADS=small SMALL_TX=200000 sh scripts/stages.sh`, 번갈아 세 번씩 가운데 출력을 읽은 두 번; 걸러 낸 줄만 남겼다)

```text
kafka rtt=0 small (200000 single-row transactions): process seconds, stages not measured	4.54
kafka rtt=0 small (200000 single-row transactions): process seconds	4.56
kafka rtt=0 small (200000 single-row transactions): transactions / commits	200000 / 200
kafka rtt=0 small (200000 single-row transactions): process seconds, stages not measured	4.52
kafka rtt=0 small (200000 single-row transactions): process seconds	4.52
kafka rtt=0 small (200000 single-row transactions): transactions / commits	200000 / 200
```

**한 번에 보내는 행 수** (`CDC_SINK_INSERT_ROWS=N SINKS=pg LOADS=big RTTS="0 20" sh scripts/stages.sh`; 걸러 낸 줄만 남겼다)

```text
RUN insert_rows=100
pg rtt=0 big (one transaction of 500000 rows): seconds of the phase, without its beginning and end / rows / rows per second	7.186 / 500000 / 69584
pg rtt=0 big (one transaction of 500000 rows): sink actor:   of it encoding	0.749 (10%)
pg rtt=0 big (one transaction of 500000 rows): sink actor:   of writes and commits, exchanges with the store	5.049 (70%)
pg rtt=20 big (one transaction of 500000 rows): seconds of the phase, without its beginning and end / rows / rows per second	137.438 / 500000 / 3638
pg rtt=20 big (one transaction of 500000 rows): sink actor:   of it encoding	1.147 (1%)
pg rtt=20 big (one transaction of 500000 rows): sink actor:   of writes and commits, exchanges with the store	134.888 (98%)
RUN insert_rows=2000
pg rtt=0 big (one transaction of 500000 rows): seconds of the phase, without its beginning and end / rows / rows per second	5.084 / 500000 / 98345
pg rtt=0 big (one transaction of 500000 rows): sink actor:   of it encoding	0.412 (8%)
pg rtt=0 big (one transaction of 500000 rows): sink actor:   of writes and commits, exchanges with the store	3.524 (69%)
pg rtt=20 big (one transaction of 500000 rows): seconds of the phase, without its beginning and end / rows / rows per second	12.164 / 500000 / 41103
pg rtt=20 big (one transaction of 500000 rows): sink actor:   of it encoding	0.693 (6%)
pg rtt=20 big (one transaction of 500000 rows): sink actor:   of writes and commits, exchanges with the store	10.126 (83%)
RUN insert_rows=10000
pg rtt=0 big (one transaction of 500000 rows): seconds of the phase, without its beginning and end / rows / rows per second	5.043 / 500000 / 99144
pg rtt=0 big (one transaction of 500000 rows): sink actor:   of it encoding	0.357 (7%)
pg rtt=0 big (one transaction of 500000 rows): sink actor:   of writes and commits, exchanges with the store	3.599 (71%)
pg rtt=20 big (one transaction of 500000 rows): seconds of the phase, without its beginning and end / rows / rows per second	6.136 / 500000 / 81491
pg rtt=20 big (one transaction of 500000 rows): sink actor:   of it encoding	0.397 (6%)
pg rtt=20 big (one transaction of 500000 rows): sink actor:   of writes and commits, exchanges with the store	4.842 (79%)
```

**CPU 프로파일** (`PROFILE=6 RTTS=0 LOADS="big wide snapshot" BIG_ROWS=1000000 WIDE_ROWS=300000 SNAP_ROWS=2000000 sh scripts/stages.sh`; 종료 코드 0. 표본을 묶은 비율은 `measurement.md`에 있다. 호출 트리의 파일은 저장소에 두지 않았다)

**운영 중 대조의 비용** (`make online-bench`; 종료 코드 0)

```text
RESULT	storing 10000000 rows seconds	126.2
RESULT	source table MB / sink events MB	788 / 2995
boundary xmin=788 xmax=788 running=0 position=0/5FE80318 events_after=27
state tables=4 source_rows=10000022 events=10000022 rebuilt_rows=10000022 missing=0 extra=0 different=0
RESULT	verifier state --online seconds	58.3
RESULT	verifier peak RSS MB	9
RESULT	seconds a session of the verifier held an xmin / its greatest age in transactions	2.2 / 25
RESULT	rows written to the source meanwhile	534
RESULT	work database of the verifier MB	3130
DONE
```

**`make check`** (구간 측정의 코드를 넣은 뒤): 종료 코드 0. **`make sim`**:

```text
simulation: seeds 1..5001 run, 0 failed
```


## Step 3: 한 번에 보내는 행 수 (2026-12-25)

**값마다 네 부하** (`CDC_SINK_INSERT_ROWS=N SINKS=pg sh scripts/stages.sh`; 처리량의 줄만 남겼다. 종료 코드 0)

```text
RUN insert_rows=500
RESULT	pg rtt=0 small (50000 single-row transactions): seconds of the phase, without its beginning and end / rows / rows per second	0.819 / 50000 / 61023
RESULT	pg rtt=0 big (one transaction of 500000 rows): seconds of the phase, without its beginning and end / rows / rows per second	7.590 / 500000 / 65879
RESULT	pg rtt=0 wide (one transaction of 100000 rows of 30 columns): seconds of the phase, without its beginning and end / rows / rows per second	3.015 / 100000 / 33166
RESULT	pg rtt=0 snapshot (a table of 1000000 rows): seconds of the phase, without its beginning and end / rows / rows per second	12.672 / 1000000 / 78913
RESULT	pg rtt=20 small (50000 single-row transactions): seconds of the phase, without its beginning and end / rows / rows per second	6.675 / 50000 / 7490
RESULT	pg rtt=20 big (one transaction of 500000 rows): seconds of the phase, without its beginning and end / rows / rows per second	36.800 / 500000 / 13587
RESULT	pg rtt=20 wide (one transaction of 100000 rows of 30 columns): seconds of the phase, without its beginning and end / rows / rows per second	8.958 / 100000 / 11163
RESULT	pg rtt=20 snapshot (a table of 1000000 rows): seconds of the phase, without its beginning and end / rows / rows per second	71.002 / 1000000 / 14084
RUN insert_rows=1000
RESULT	pg rtt=0 small (50000 single-row transactions): seconds of the phase, without its beginning and end / rows / rows per second	0.779 / 50000 / 64145
RESULT	pg rtt=0 big (one transaction of 500000 rows): seconds of the phase, without its beginning and end / rows / rows per second	7.079 / 500000 / 70628
RESULT	pg rtt=0 wide (one transaction of 100000 rows of 30 columns): seconds of the phase, without its beginning and end / rows / rows per second	3.194 / 100000 / 31306
RESULT	pg rtt=0 snapshot (a table of 1000000 rows): seconds of the phase, without its beginning and end / rows / rows per second	11.576 / 1000000 / 86382
RESULT	pg rtt=20 small (50000 single-row transactions): seconds of the phase, without its beginning and end / rows / rows per second	5.413 / 50000 / 9237
RESULT	pg rtt=20 big (one transaction of 500000 rows): seconds of the phase, without its beginning and end / rows / rows per second	20.190 / 500000 / 24765
RESULT	pg rtt=20 wide (one transaction of 100000 rows of 30 columns): seconds of the phase, without its beginning and end / rows / rows per second	6.055 / 100000 / 16514
RESULT	pg rtt=20 snapshot (a table of 1000000 rows): seconds of the phase, without its beginning and end / rows / rows per second	40.279 / 1000000 / 24826
RUN insert_rows=2000
RESULT	pg rtt=0 small (50000 single-row transactions): seconds of the phase, without its beginning and end / rows / rows per second	0.916 / 50000 / 54594
RESULT	pg rtt=0 big (one transaction of 500000 rows): seconds of the phase, without its beginning and end / rows / rows per second	6.140 / 500000 / 81431
RESULT	pg rtt=0 wide (one transaction of 100000 rows of 30 columns): seconds of the phase, without its beginning and end / rows / rows per second	2.571 / 100000 / 38890
RESULT	pg rtt=0 snapshot (a table of 1000000 rows): seconds of the phase, without its beginning and end / rows / rows per second	10.897 / 1000000 / 91764
RESULT	pg rtt=20 small (50000 single-row transactions): seconds of the phase, without its beginning and end / rows / rows per second	4.224 / 50000 / 11836
RESULT	pg rtt=20 big (one transaction of 500000 rows): seconds of the phase, without its beginning and end / rows / rows per second	13.085 / 500000 / 38210
RESULT	pg rtt=20 wide (one transaction of 100000 rows of 30 columns): seconds of the phase, without its beginning and end / rows / rows per second	4.083 / 100000 / 24492
RESULT	pg rtt=20 snapshot (a table of 1000000 rows): seconds of the phase, without its beginning and end / rows / rows per second	26.653 / 1000000 / 37519
RUN insert_rows=5000
RESULT	pg rtt=0 small (50000 single-row transactions): seconds of the phase, without its beginning and end / rows / rows per second	0.884 / 50000 / 56592
RESULT	pg rtt=0 big (one transaction of 500000 rows): seconds of the phase, without its beginning and end / rows / rows per second	5.821 / 500000 / 85889
RESULT	pg rtt=0 wide (one transaction of 100000 rows of 30 columns): seconds of the phase, without its beginning and end / rows / rows per second	2.882 / 100000 / 34700
RESULT	pg rtt=0 snapshot (a table of 1000000 rows): seconds of the phase, without its beginning and end / rows / rows per second	10.629 / 1000000 / 94085
RESULT	pg rtt=20 small (50000 single-row transactions): seconds of the phase, without its beginning and end / rows / rows per second	4.219 / 50000 / 11851
RESULT	pg rtt=20 big (one transaction of 500000 rows): seconds of the phase, without its beginning and end / rows / rows per second	8.788 / 500000 / 56895
RESULT	pg rtt=20 wide (one transaction of 100000 rows of 30 columns): seconds of the phase, without its beginning and end / rows / rows per second	3.060 / 100000 / 32676
RESULT	pg rtt=20 snapshot (a table of 1000000 rows): seconds of the phase, without its beginning and end / rows / rows per second	17.378 / 1000000 / 57544
RUN insert_rows=500
RESULT	pg rtt=0 small (50000 single-row transactions): seconds of the phase, without its beginning and end / rows / rows per second	1.038 / 50000 / 48158
RESULT	pg rtt=0 big (one transaction of 500000 rows): seconds of the phase, without its beginning and end / rows / rows per second	8.107 / 500000 / 61674
RESULT	pg rtt=0 wide (one transaction of 100000 rows of 30 columns): seconds of the phase, without its beginning and end / rows / rows per second	3.565 / 100000 / 28052
RESULT	pg rtt=0 snapshot (a table of 1000000 rows): seconds of the phase, without its beginning and end / rows / rows per second	13.786 / 1000000 / 72536
RESULT	pg rtt=20 small (50000 single-row transactions): seconds of the phase, without its beginning and end / rows / rows per second	6.960 / 50000 / 7183
RESULT	pg rtt=20 big (one transaction of 500000 rows): seconds of the phase, without its beginning and end / rows / rows per second	36.080 / 500000 / 13858
RESULT	pg rtt=20 wide (one transaction of 100000 rows of 30 columns): seconds of the phase, without its beginning and end / rows / rows per second	9.766 / 100000 / 10239
RESULT	pg rtt=20 snapshot (a table of 1000000 rows): seconds of the phase, without its beginning and end / rows / rows per second	73.774 / 1000000 / 13554
RUN insert_rows=2000
RESULT	pg rtt=0 small (50000 single-row transactions): seconds of the phase, without its beginning and end / rows / rows per second	0.853 / 50000 / 58589
RESULT	pg rtt=0 big (one transaction of 500000 rows): seconds of the phase, without its beginning and end / rows / rows per second	6.278 / 500000 / 79644
RESULT	pg rtt=0 wide (one transaction of 100000 rows of 30 columns): seconds of the phase, without its beginning and end / rows / rows per second	2.987 / 100000 / 33473
RESULT	pg rtt=0 snapshot (a table of 1000000 rows): seconds of the phase, without its beginning and end / rows / rows per second	11.028 / 1000000 / 90677
RESULT	pg rtt=20 small (50000 single-row transactions): seconds of the phase, without its beginning and end / rows / rows per second	4.278 / 50000 / 11688
RESULT	pg rtt=20 big (one transaction of 500000 rows): seconds of the phase, without its beginning and end / rows / rows per second	13.532 / 500000 / 36950
RESULT	pg rtt=20 wide (one transaction of 100000 rows of 30 columns): seconds of the phase, without its beginning and end / rows / rows per second	4.245 / 100000 / 23557
RESULT	pg rtt=20 snapshot (a table of 1000000 rows): seconds of the phase, without its beginning and end / rows / rows per second	26.411 / 1000000 / 37863
```

**기본값을 2,000으로 바꾼 뒤의 검사** (차례로 실행. 모두 종료 코드 0)

```text
START check 23:51:02
END check rc=0 23:52:28
START sim 23:52:28
END sim rc=0 23:52:51
START bench 23:52:51
END bench rc=0 23:54:17
START bench20 23:54:17
END bench20 rc=0 23:55:56
START frozen 23:55:56
END frozen rc=0 23:57:00
START verify 23:57:00
END verify rc=0 00:07:21
START faults 00:07:21
END faults rc=0 00:16:03
START snapshot 00:16:03
END snapshot rc=0 00:20:33
START ops 00:20:33
END ops rc=0 00:29:52
START verifier-check 00:29:52
END verifier-check rc=0 00:30:38
```

**`make sim SEEDS=20000`**

```text
simulation: seeds 1..20001 run, 0 failed
```

**`make bench SMALL_TX=50000 BIG_ROWS=500000`**

```text
RESULT	added round trip ms	0
RESULT	pause between transactions ms	50
RESULT	latency ms p50 / p95 / max	3.6 / 7.8 / 21.2
RESULT	idle 30s server CPU ms (source + sink)	0
RESULT	idle 30s consumer CPU ms	0
RESULT	idle 30s source WAL bytes	19120
RESULT	50000 single-row transactions: seconds	0.80
RESULT	50000 single-row transactions: rows/s	62500
RESULT	50000 single-row transactions: peak RSS MB	17
RESULT	one transaction of 500000 rows: seconds	5.69
RESULT	one transaction of 500000 rows: rows/s	87873
RESULT	one transaction of 500000 rows: peak RSS MB	17
```

**`make bench SMALL_TX=50000 BIG_ROWS=500000 RTT_MS=20`**

```text
RESULT	added round trip ms	20
RESULT	pause between transactions ms	50
RESULT	latency ms p50 / p95 / max	49.4 / 80.3 / 377.8
RESULT	idle 30s server CPU ms (source + sink)	20
RESULT	idle 30s consumer CPU ms	10
RESULT	idle 30s source WAL bytes	19120
RESULT	50000 single-row transactions: seconds	5.28
RESULT	50000 single-row transactions: rows/s	9470
RESULT	50000 single-row transactions: peak RSS MB	16
RESULT	one transaction of 500000 rows: seconds	13.89
RESULT	one transaction of 500000 rows: rows/s	35997
RESULT	one transaction of 500000 rows: peak RSS MB	17
```

**`make snapshot-bench ROWS=2000000 ONLY=frozen`**

```text
RESULT	rows	2000000
RESULT	4 readers, the sink paused for 20 s: seconds	44.871
RESULT	4 readers, the sink paused for 20 s: rows/s	44572
RESULT	4 readers, the sink paused for 20 s: peak RSS MB	70
PASS  frozen: 2000000 rows with the sink paused for 20 s: peak RSS 70 MB, below 300 MB; no restart
```

**`make verify BIG_ROWS=100000 ROUNDS=6 QUIET_SECS=120`** (PASS 26줄, FAIL 0줄; 끝의 줄)

```text
ALL PASS: 4 msg 6 5 stop 3 9 match one 8 7 hang quiet multi ddl load i7
```

**`make faults`** (PASS 10줄, FAIL 0줄; 끝의 줄)

```text
ALL PASS: crash servers down net
```

**`make snapshot`** (PASS 41줄, FAIL 0줄; 끝의 줄)

```text
ALL PASS: rows never ddl wait load i7 crash again
```

**`make ops`** (PASS 39줄, FAIL 0줄; 끝의 줄)

```text
ALL PASS: config names metrics status idle kafka online tls ktls
```

**`make verifier-check`** (PASS 62줄, FAIL 0줄; 끝의 줄)

```text
ALL PASS
```

## Step 4: 브로커 세 대 (`make kafka-cluster`)

전체 실행의 결과 줄을 실행 순서대로 둔다. 실패한 실행도 둔다. 줄은 460자에서 잘랐다.

**실행 1** — `make kafka-cluster`. 첫 전체 실행. `minisr`의 끝에서 스크립트의 결함(`min.insync.replicas`를 지울 수 없다)으로 실패. 다시 시작의 사유는 대부분 `reading: … BrokerTransportFailure`였다.

```text
PASS  start: three brokers, the topics of the sink with three replicas; the pipeline stores the load
PASS  leader: the leader of a partition of cluster.public.orders killed and started again 3 times (nodes 2 3 1); the pipeline started again 15 times: 14x reading: Message consumption error: BrokerTransportFailure (Local: Broker transport failure) [Some(BrokerTransportFailure)] attempt=N;1x sink stopped: creating a topic: Admin operation error: OperationTimedOut (Local: Timed out) [None] attempt=N
PASS  coordinator: the coordinator of the pipeline's transactions killed and started again 3 times (nodes 2 1 2); the pipeline started again 10 times: 9x reading: Message consumption error: BrokerTransportFailure (Local: Broker transport failure) [Some(BrokerTransportFailure)] attempt=N;1x sink stopped: creating a topic: Admin operation error: OperationTimedOut (Local: Timed out) [None] attempt=N
PASS  two: two of three brokers down for 45 s (the sink was at 0/704D378); the pipeline started again 3 times meanwhile and went on when they were back: 3x asking for the end of a partition: Meta data fetch error: OperationTimedOut (Local: Timed out) [Some(OperationTimedOut)] attempt=N;1x sink stopped: the sink did not answer `commit` within N s attempt=N;1x asking for the end of a partition: Meta data fetch error: DestroyBroker (Local: Broker handle destr
PASS  two, after the survivor was restarted: two of three brokers down for 45 s (the sink was at 0/7B937B0); the pipeline started again 1 times meanwhile and went on when they were back: 2x asking for the end of a partition: Meta data fetch error: OperationTimedOut (Local: Timed out) [Some(OperationTimedOut)] attempt=N;1x sink stopped: asking for a topic: Meta data fetch error: OperationTimedOut (Local: Timed out) [Some(OperationTimedOut)] attempt=N
FAIL  minisr: min.insync.replicas was not set back: Caused by: org.apache.kafka.common.errors.InvalidConfigurationException: Cluster-level min.insync.replicas cannot be removed while ELR is enabled.
rc=2
```

**실행 2** — `make kafka-cluster`. 읽기에서 브로커 하나와의 연결 실패를 넘기도록 고친 뒤. 노드가 없는 동안 새 테이블을 만드는 단계를 더했다. `minisr`에서 파이프라인이 끝났다(`UNKNOWN_TOPIC_OR_PART`).

```text
PASS  start: three brokers, the topics of the sink with three replicas; the pipeline stores the load
PASS  leader: the leader of a partition of cluster.public.orders killed and started again 3 times (nodes 3 1 2); the pipeline started again 4 times: 4x sink stopped: creating a topic: Admin operation error: OperationTimedOut (Local: Timed out) [None] attempt=N
PASS  coordinator: the coordinator of the pipeline's transactions killed and started again 3 times (nodes 3 1 3); the pipeline started again 2 times: 2x sink stopped: creating a topic: Admin operation error: OperationTimedOut (Local: Timed out) [None] attempt=N
PASS  two: two of three brokers down for 45 s (the sink was at 0/49B72E8); the pipeline started again 3 times meanwhile and went on when they were back: 4x asking for the end of a partition: Meta data fetch error: OperationTimedOut (Local: Timed out) [Some(OperationTimedOut)] attempt=N;1x sink stopped: the sink did not answer `commit` within N s attempt=N
PASS  two, after the survivor was restarted: two of three brokers down for 45 s (the sink was at 0/52AA188); the pipeline started again 2 times meanwhile and went on when they were back: 2x asking for the end of a partition: Meta data fetch error: OperationTimedOut (Local: Timed out) [Some(OperationTimedOut)] attempt=N;1x sink stopped: creating a topic: Admin operation error: OperationTimedOut (Local: Timed out) [None] attempt=N
FAIL  minisr: the pipeline ended: 2026-12-26 01:07:12.070 ERROR cdc: sink stopped: committing: Failed to add partition(s) to transaction on broker TxnCoordinator/3: Broker: Unknown topic or partition (after 39 ms) [UNKNOWN_TOPIC_OR_PART fatal=false retriable=false requires_abort=true]
rc=2
```

**실행 3** — `make kafka-cluster`. 트랜잭션 안의 "unknown topic"을 일시적 오류로 분류한 뒤. `rolling`에서 파이프라인이 끝났다(`InvalidReplicationFactor`).

```text
PASS  start: three brokers, the topics of the sink with three replicas; the pipeline stores the load
PASS  leader: the leader of a partition of cluster.public.orders killed and started again 3 times (nodes 3 1 2); the pipeline started again 2 times: 2x sink stopped: creating a topic: Admin operation error: OperationTimedOut (Local: Timed out) [None] attempt=N
PASS  coordinator: the coordinator of the pipeline's transactions killed and started again 3 times (nodes 3 2 3); the pipeline started again 0 times: 
PASS  two: two of three brokers down for 45 s (the sink was at 0/49C77A8); the pipeline started again 3 times meanwhile and went on when they were back: 4x asking for the end of a partition: Meta data fetch error: OperationTimedOut (Local: Timed out) [Some(OperationTimedOut)] attempt=N;1x sink stopped: the sink did not answer `commit` within N s attempt=N
PASS  two, after the survivor was restarted: two of three brokers down for 45 s (the sink was at 0/52FF768); the pipeline started again 1 times meanwhile and went on when they were back: 2x asking for the end of a partition: Meta data fetch error: OperationTimedOut (Local: Timed out) [Some(OperationTimedOut)] attempt=N;1x sink stopped: asking for a topic: Meta data fetch error: OperationTimedOut (Local: Timed out) [Some(OperationTimedOut)] attempt=N
PASS  minisr: with min.insync.replicas=3 and node 1 down the pipeline started again 1 times (the sink was at 0/63FD660) and went on when the node was back: 1x sink stopped: the sink did not answer `commit` within N s attempt=N;1x asking for the end of a partition: Meta data fetch error: OffsetNotAvailable (Broker: Leader high watermark is not caught up) [Some(OffsetNo
FAIL  rolling, round 1: the pipeline ended: 2026-12-26 01:19:44.738 ERROR cdc: sink stopped: creating a topic: cluster.public.load_r35_s2_log: InvalidReplicationFactor (Broker: Invalid replication factor)
rc=2
```
**실행 4** — `make kafka-cluster`. 새 토픽의 `InvalidReplicationFactor`를 쓰는 중인 Sink에서는 일시적 오류로 분류한 뒤. 약 32분.

```text
PASS  start: three brokers, the topics of the sink with three replicas; the pipeline stores the load
PASS  leader: the leader of a partition of cluster.public.orders killed and started again 3 times (nodes 1 2 3); the pipeline started again 2 times: 2x sink stopped: creating a topic: Admin operation error: OperationTimedOut (Local: Timed out) [None] attempt=N
PASS  coordinator: the coordinator of the pipeline's transactions killed and started again 3 times (nodes 1 3 1); the pipeline started again 4 times: 3x sink stopped: creating a topic: Admin operation error: OperationTimedOut (Local: Timed out) [None] attempt=N;1x sink stopped: asking for a topic: Meta data fetch error: OperationTimedOut (Local: Timed out) [Some(OperationTimedOut)] attempt=N
PASS  two: two of three brokers down for 45 s (the sink was at 0/4AD8F60); the pipeline started again 3 times meanwhile and went on when they were back: 4x asking for the end of a partition: Meta data fetch error: OperationTimedOut (Local: Timed out) [Some(OperationTimedOut)] attempt=N;1x sink stopped: the sink did not answer `commit` within N s attempt=N
PASS  two, after the survivor was restarted: two of three brokers down for 45 s (the sink was at 0/5513C68); the pipeline started again 2 times meanwhile and went on when they were back: 1x sink stopped: the sink did not answer `commit` within N s attempt=N;1x asking for the end of a partition: Meta data fetch error: OperationTimedOut (Local: Timed out) [Some(OperationTimedOut)] attempt=N
PASS  minisr: with min.insync.replicas=3 and node 1 down the pipeline started again 1 times (the sink was at 0/6449FE8) and went on when the node was back: 1x sink stopped: asking for a topic: Meta data fetch error: OperationTimedOut (Local: Timed out) [Some(OperationTimedOut)] attempt=N
PASS  rolling: each broker stopped and started in turn, 3 times; the pipeline started again 3 times: 2x sink stopped: creating a topic: cluster.public.load_rN_sN_log: InvalidReplicationFactor (Broker: Invalid replication factor): N replicas nee;1x sink stopped: creating a topic: cluster.public.load_rN_sN: InvalidReplicationFactor (Broker: Invalid replication factor): N replicas need th
PASS  load: 40 runs; the pipeline restarted 17 times
PASS  kafka topics=333 partitions=993 records=167826 events=166410 schemas=1090 position=0/84E19C0 uncommitted=1762 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  state tables=330 source_rows=135363 events=166410 rebuilt_rows=135363 missing=0 extra=0 different=0
PASS  events from=0/19999D0 upto=0/84E19C0 reference_transactions=18840 reference_events=166410 sink_transactions=18840 sink_events=166410 missing=0 extra=0 different=0 misordered=0 before_snapshot=0
PASS  journal transactions=22088 committed=18834 rolled_back=3254 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0
PASS  schemas tables=330 versions=1090 events=166410 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  snapshot: 330 tables asked for again and read with node 1 killed meanwhile (all read before the kill: no; 1 restarts of the pipeline)
PASS  kafka topics=333 partitions=993 records=528897 events=526159 schemas=1090 position=0/9AF7D08 uncommitted=1762 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  snapshot tables=330 done=330 reads=259087 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  state tables=330 source_rows=235365 events=526159 rebuilt_rows=235365 missing=0 extra=0 different=0
ALL PASS: leader coordinator two minisr rolling snapshot
rc=0
```

**되풀이 1** — `ONLY="leader coordinator" KILLS=15 sh scripts/kafka-cluster.sh`. 브로커의 힙 512 MB. 리더 15회 뒤, 조정자를 종료하던 중 다시 시작한 브로커가 `java.lang.OutOfMemoryError: Java heap space`로 끝났다(부하의 실행 101번, 테이블의 토픽 713개). 끝의 대조에 이르지 못했다.

```text
PASS  start: three brokers, the topics of the sink with three replicas; the pipeline stores the load
PASS  leader: the leader of a partition of cluster.public.orders killed and started again 15 times (nodes 3 1 2 3 1 2 3 1 2 3 1 2 3 1 2); the pipeline started again 13 times: 13x sink stopped: creating a topic: Admin operation error: OperationTimedOut (Local: Timed out) [None] attempt=N
FAIL  coordinator: the cluster was not whole again within 180 s (running: 1 2 , registered: 2)
rc=1
```

**되풀이 2** — `KAFKA_HEAP="-Xmx1536m -Xms1536m" ONLY="leader coordinator" KILLS=15 sh scripts/kafka-cluster.sh`. 강제 종료 30회, 약 49분(그중 `verifier kafka`가 약 17분).

```text
PASS  start: three brokers, the topics of the sink with three replicas; the pipeline stores the load
PASS  leader: the leader of a partition of cluster.public.orders killed and started again 15 times (nodes 2 3 1 2 3 1 2 3 1 2 3 1 2 3 1); the pipeline started again 11 times: 11x sink stopped: creating a topic: Admin operation error: OperationTimedOut (Local: Timed out) [None] attempt=N
PASS  coordinator: the coordinator of the pipeline's transactions killed and started again 15 times (nodes 3 1 3 1 3 1 3 1 3 1 3 1 3 1 3); the pipeline started again 1 times: 1x sink stopped: creating a topic: Admin operation error: OperationTimedOut (Local: Timed out) [None] attempt=N
PASS  load: 92 runs; the pipeline restarted 12 times
PASS  kafka topics=773 partitions=2313 records=392627 events=389255 schemas=2453 position=0/1198F6D0 uncommitted=3936 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  state tables=770 source_rows=316442 events=389255 rebuilt_rows=316442 missing=0 extra=0 different=0
PASS  events from=0/19999D0 upto=0/1198F6D0 reference_transactions=43396 reference_events=389255 sink_transactions=43396 sink_events=389255 missing=0 extra=0 different=0 misordered=0 before_snapshot=0
PASS  journal transactions=50850 committed=43366 rolled_back=7484 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0
PASS  schemas tables=770 versions=2453 events=389255 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
ALL PASS: leader coordinator
rc=0
```

**`min.insync.replicas=3`만** — `ONLY=minisr sh scripts/kafka-cluster.sh`. 파이프라인의 로그에 `NOT_ENOUGH_REPLICAS`는 없다(0줄): 클라이언트가 그 답을 받고 안에서 다시 보내며, 파이프라인에는 커밋의 시간 초과와 `OffsetNotAvailable`로 보인다.

```text
PASS  start: three brokers, the topics of the sink with three replicas; the pipeline stores the load
PASS  minisr: with min.insync.replicas=3 and node 2 down the pipeline started again 5 times (the sink was at 0/1BFA220) and went on when the node was back: 3x asking for the end of a partition: Meta data fetch error: OffsetNotAvailable (Broker: Leader high watermark is not caught up) [Some(OffsetNo;1x sink stopped: creating a topic: Admin operation error: BrokerTransportFailure (Local: Broker transport failure) [None] attempt=N;1x opening the sink: Failed to initialize Producer ID: Broker: Producer attempted to update a transaction while another concurrent operation on
PASS  load: 4 runs; the pipeline restarted 5 times
PASS  kafka topics=39 partitions=111 records=16081 events=15911 schemas=105 position=0/23EC290 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  state tables=36 source_rows=12729 events=15911 rebuilt_rows=12729 missing=0 extra=0 different=0
PASS  events from=0/19999D0 upto=0/23EC290 reference_transactions=1903 reference_events=15911 sink_transactions=1903 sink_events=15911 missing=0 extra=0 different=0 misordered=0 before_snapshot=0
PASS  journal transactions=2213 committed=1903 rolled_back=310 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0
PASS  schemas tables=36 versions=105 events=15911 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
ALL PASS: minisr
rc=0
```

## Step 5: 디스크 부족 (`make disk-full`)

실행 순서대로 둔다. 실패한 실행도 둔다. 줄은 700자에서 잘랐다.

**수정 전의 바이너리로** — `BIN=target/old-bin ONLY=sinkwal sh scripts/disk-full.sh` (이때의 `sinkwal`은 지금의 `sinkdata`다: WAL이 다른 파일 시스템에 있고 데이터만 가득 찬다). SQLSTATE 53100을 치명적으로 분류하던 때다.

```text
FAIL  sinkwal: the pipeline ended when the disk of its sink was full: HINT: Check free disk space.
2026-12-26 01:53:59.951 ERROR cdc: sink stopped: db error: ERROR: could not extend file "base/16384/16391": No space left on device
```

**53100을 일시적으로 분류한 뒤, 같은 부분** — `ONLY=sinkwal sh scripts/disk-full.sh`

```text
PASS  sinkwal: after 13 transactions the sink's disk was full (0 MB free); the sink's server did not end; the pipeline started again 6 times and did not end: 6x sink stopped: db error: ERROR: could not extend file "base/N/N": No space left on device; the source kept up to 6 MB of WAL for it; after space was made it stored everything
PASS  state tables=4 source_rows=80000 events=80000 rebuilt_rows=80000 missing=0 extra=0 different=0
PASS  sinkwal: the sink's server reported the full disk to the pipeline (SQLSTATE 53100)
ALL PASS: sinkwal
```

**실행 1** — `sh scripts/disk-full.sh` 전체. `wal`에서 스크립트의 판정이 틀렸다: `pg_wal`의 크기를 쟀는데, 서버는 쓸 일이 없는 세그먼트도 `min_wal_size`만큼 남긴다. 슬롯이 붙잡은 WAL을 재도록 고쳤다.

```text
PASS  slot: nobody read the slot; `cdc status --max-lag-bytes 8000000` warned after 4 transactions, the server invalidated the slot (max_slot_wal_keep_size=32MB) after 19, and the pipeline refuses to run (exit code 1)
FAIL  wal: the source still keeps 80 MB of WAL after the pipeline stored everything (80 MB before)
rc=1
```

**실행 2** — `ONLY="wal sink broker" sh scripts/disk-full.sh`

```text
PASS  wal: nobody read the slot; `cdc status --max-lag-bytes 16000000` warned after 8 transactions; after 25 the source's disk was full (9 MB free): PANIC:  could not write to file "pg_wal/xlogtemp.276": No space left on device; the server ended (`cdc status` then: exit code 2); a pipeline started then tried 5 times and did not end; after space was made and the server was started again it stored everything, and the WAL the source keeps for the slot went from 54 MB to 0 MB
PASS  state tables=4 source_rows=130000 events=130000 rebuilt_rows=130000 missing=0 extra=0 different=0
PASS  sink: after 15 transactions the sink's disk was full (0 MB free); the sink's server did not end; the pipeline started again 6 times and did not end: 6x sink stopped: db error: ERROR: could not extend file "base/N/N": No space left on device; the source kept up to 6 MB of WAL for it; after space was made it stored everything
PASS  state tables=4 source_rows=90000 events=90000 rebuilt_rows=90000 missing=0 extra=0 different=0
PASS  broker: after 11 transactions the broker's disk was full (0 MB free); the broker ended; the pipeline started again 4 times and did not end: 3x asking for a topic: Meta data fetch error: BrokerTransportFailure (Local: Broker transport failure) [Some(BrokerTransportFailure)];1x sink stopped: the sink did not answer `commit` within N s; the source kept up to 4 MB of WAL for it; after space was made and the broker was started again it stored everything
PASS  kafka topics=4 partitions=4 records=65000 events=65000 schemas=1 position=0/343CDC8 uncommitted=718 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  state tables=4 source_rows=65000 events=65000 rebuilt_rows=65000 missing=0 extra=0 different=0
ALL PASS: wal sink broker
rc=0
```

**실행 3** — `ONLY="sinkdata sinkwal" sh scripts/disk-full.sh`. WAL의 파일 시스템이 차는 경우(`sinkwal`)를 더한 뒤. 파이프라인은 이어 갔으나 `verifier`의 작업 DB가 같은 서버의 400 MB 디스크에 들어가지 못했다(스크립트의 크기 문제). 데이터 디스크를 1,000 MB로 했다.

```text
PASS  sinkdata: after 13 transactions the sink's /disk was full (0 MB free); the sink's server did not end; the pipeline started again 6 times and did not end: 6x sink stopped: db error: ERROR: could not extend file "base/N/N": No space left on device; the source kept up to 6 MB of WAL for it; after space was made it stored everything
PASS  state tables=4 source_rows=80000 events=80000 rebuilt_rows=80000 missing=0 extra=0 different=0
PASS  sinkdata: the sink's server reported the full disk to the pipeline (SQLSTATE 53100) and went on
FAIL  sinkwal: the state differs: 2026-12-26 02:04:24.260 ERROR verifier: comparing public.orders: db error: ERROR: could not write to file "base/pgsql_tmp/pgsql_tmp533.1": No space left on device
rc=1
```

**실행 4** — `ONLY=sinkwal sh scripts/disk-full.sh`

```text
PASS  sinkwal: after 20 transactions the sink's /wal was full (0 MB free); the sink's server ended; the pipeline started again 6 times and did not end: 5x connection closed;1x sink stopped: db error: PANIC: could not write to file "pg_wal/xlogtemp.N": No space left on device; the source kept up to 6 MB of WAL for it; after space was made and the server was started again it stored everything
PASS  state tables=4 source_rows=115000 events=115000 rebuilt_rows=115000 missing=0 extra=0 different=0
PASS  sinkwal: the sink's server ended when it could not write its WAL; the pipeline tried again until the server was started
ALL PASS: sinkwal
rc=0
```

**실행 5** — `make disk-full` 전체. 6분 42초.

```text
PASS  slot: nobody read the slot; `cdc status --max-lag-bytes 8000000` warned after 4 transactions, the server invalidated the slot (max_slot_wal_keep_size=32MB) after 18, and the pipeline refuses to run (exit code 1)
PASS  wal: nobody read the slot; `cdc status --max-lag-bytes 16000000` warned after 8 transactions; after 25 the source's disk was full (9 MB free): PANIC:  could not write to file "pg_wal/xlogtemp.277": No space left on device; the server ended (`cdc status` then: exit code 2); a pipeline started then tried 5 times and did not end; after space was made and the server was started again it stored everything, and the WAL the source keeps for the slot went from 54 MB to 0 MB
PASS  state tables=4 source_rows=130000 events=130000 rebuilt_rows=130000 missing=0 extra=0 different=0
PASS  sink: after 15 transactions the sink's /disk was full (0 MB free); the sink's server did not end; the pipeline started again 6 times and did not end: 6x sink stopped: db error: ERROR: could not extend file "base/N/N": No space left on device; the source kept up to 6 MB of WAL for it; after space was made it stored everything
PASS  state tables=4 source_rows=90000 events=90000 rebuilt_rows=90000 missing=0 extra=0 different=0
PASS  sinkdata: after 13 transactions the sink's /disk was full (0 MB free); the sink's server did not end; the pipeline started again 5 times and did not end: 5x sink stopped: db error: ERROR: could not extend file "base/N/N": No space left on device; the source kept up to 6 MB of WAL for it; after space was made it stored everything
PASS  state tables=4 source_rows=80000 events=80000 rebuilt_rows=80000 missing=0 extra=0 different=0
PASS  sinkdata: the sink's server reported the full disk to the pipeline (SQLSTATE 53100) and went on
PASS  sinkwal: after 20 transactions the sink's /wal was full (0 MB free); the sink's server ended; the pipeline started again 6 times and did not end: 5x connection closed;1x sink stopped: db error: PANIC: could not write to file "pg_wal/xlogtemp.N": No space left on device; the source kept up to 6 MB of WAL for it; after space was made and the server was started again it stored everything
PASS  state tables=4 source_rows=115000 events=115000 rebuilt_rows=115000 missing=0 extra=0 different=0
PASS  sinkwal: the sink's server ended when it could not write its WAL; the pipeline tried again until the server was started
PASS  broker: after 11 transactions the broker's disk was full (0 MB free); the broker ended; the pipeline started again 4 times and did not end: 3x asking for a topic: Meta data fetch error: BrokerTransportFailure (Local: Broker transport failure) [Some(BrokerTransportFailure)];1x sink stopped: the sink did not answer `commit` within N s; the source kept up to 4 MB of WAL for it; after space was made and the broker was started again it stored everything
PASS  kafka topics=4 partitions=4 records=65000 events=65000 schemas=1 position=0/343CA88 uncommitted=838 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  state tables=4 source_rows=65000 events=65000 rebuilt_rows=65000 missing=0 extra=0 different=0
ALL PASS: slot wal sink sinkdata sinkwal broker
rc=0
```

## Step 4, 5: 고친 뒤의 기존 검사

`sink-kafka`, `sink-postgres`, `source-postgres`의 분류를 고친 뒤. 모두 종료 코드 0.

```text
make check                          rc=0 (04:13:25 – 04:14:57)
make kafka-sink                     PASS 49줄, FAIL 0줄   ALL PASS: contract new setup events crash batch one multi load damage snapshot
make kafka-faults BIG_ROWS=100000   PASS 17줄, FAIL 0줄   ALL PASS: crash servers down net two big snapshot
```

## Step 6: 장시간 실행의 스크립트 (짧은 시험)

`SOAK_DIR=target/soak-test CYCLES=2 EPOCH=2 HARD=1 GAP=5 LOAD_TX=1200 HOURS=1 sh scripts/soak.sh`. 스크립트가 도는지를 본 것이고 장시간 실행이 아니다.

```text
2026-12-26 03:54:25 START hours=1 epoch=2 hard=1 gap=5 load_tx=1200 passed=0 seconds=0
2026-12-26 04:00:14 RESOURCE cycle=1 epoch=1 kind=hard a_rss_mb=28 a_fds=17 a_age_s=302 b_rss_mb=31 b_fds=40 b_age_s=297 slot_a_mb=1 slot_b_mb=1 source_mb=120 sink_mb=215 brokers_mb=163 events_a=78227 topics=31 a_restarts=7 b_restarts=5 a_rows=73202 b_rows=72119
2026-12-26 04:02:45 CYCLE cycle=1 epoch=1 kind=hard seconds=500 runs=2 online=4 unmade=0 events=a state_a=64413/78227 state_b=64413/78227 kafka_records=146081 duplicated=0 position_back=0 journal_committed=7573 journal_unknown=0 PASS
2026-12-26 04:10:28 RESOURCE cycle=2 epoch=1 kind=steady a_rss_mb=17 a_fds=17 a_age_s=540 b_rss_mb=20 b_fds=38 b_age_s=540 slot_a_mb=0 slot_b_mb=0 source_mb=186 sink_mb=572 brokers_mb=498 events_a=250371 topics=55 a_restarts=7 b_restarts=5 a_rows=107492 b_rows=106492
2026-12-26 04:13:11 CYCLE cycle=2 epoch=1 kind=steady seconds=626 runs=3 online=4 unmade=0 events=b state_a=154583/250371 state_b=154583/250771 kafka_records=252235 duplicated=0 position_back=0 journal_committed=11347 journal_unknown=0 PASS
2026-12-26 04:13:11 END passed=2 seconds=1126
```

## Step 6: 6시간 실행, 첫 시도 (멈춤)

`BIN=target/soak-bin HOURS=6 sh scripts/soak.sh`(커밋 `8cc4540`의 바이너리). 둘째 주기의 대조 도중에 멈췄다: 실패가 아니라 `verifier state`의 이벤트 복사가 9분(이벤트 89만 건, 스키마 버전 3,118개), 그 뒤 약 15분(이벤트 144만 건)으로 늘어나서다. 기록(`target/soak/results`)은 다음과 같고, 둘째 주기는 `CYCLE` 줄 없이 끝났다(세지 않는다).

```text
2026-12-26 04:57:50 START hours=6 epoch=6 hard=2 gap=60 load_tx=4000 passed=0 seconds=0
2026-12-26 05:15:28 RESOURCE cycle=1 epoch=1 kind=hard a_rss_mb=25 a_fds=17 a_age_s=952 b_rss_mb=27 b_fds=39 b_age_s=947 slot_a_mb=0 slot_b_mb=0 source_mb=280 sink_mb=467 brokers_mb=507 events_a=236441 topics=31 a_restarts=9 b_restarts=5 a_rows=218810 b_rows=217636
2026-12-26 05:22:44 CYCLE cycle=1 epoch=1 kind=hard seconds=1494 runs=2 online=4 unmade=0 events=a state_a=191076/236441 state_b=191076/236441 kafka_records=428020 duplicated=0 position_back=0 journal_committed=25218 journal_unknown=0 PASS
2026-12-26 05:56:32 RESOURCE cycle=2 epoch=1 kind=hard a_rss_mb=18 a_fds=17 a_age_s=1965 b_rss_mb=19 b_fds=39 b_age_s=1959 slot_a_mb=0 slot_b_mb=0 source_mb=597 sink_mb=1628 brokers_mb=1776 events_a=888483 topics=63 a_restarts=8 b_restarts=6 a_rows=448066 b_rows=447445
```

둘째 주기에서 대조가 끝난 시각(로그 파일의 시각): 부하 끝 05:56:29, `a.state` 06:05:50, `b.kafka` 06:08:10, `b.state` 06:17:20, `b.events` 06:17:44. `a.state`의 9분 가운데 복사가 05:56:29–06:05:41이고 테이블을 다시 만들고 비교한 것은 9초다.

그 Sink에서 본 질의의 계획과 시간(이벤트 1,444,599건, 버전 3,118개, 테이블 60개):

```text
고치기 전 (EXPLAIN): SubPlan 4(없어진 열의 계산, 버전 전체의 CTE Scan)가 결과 행마다 실행된다
  Hash Join  (cost=4845.28..7870484.88 rows=94421 width=177)
고친 뒤 (EXPLAIN (ANALYZE, TIMING OFF), gone AS MATERIALIZED):
  CTE gone -> CTE Scan on versions a (actual rows=3118 loops=1)
  Execution Time: 6274.801 ms
```

고친 뒤 `cargo test -p verifier`와 `make verifier-check`:

```text
make verifier-check   PASS 62줄, FAIL 0줄   ALL PASS (47초)
```

## CI

| 커밋 | 실행 | 결과 |
|---|---|---|
| `21c5670` (Step 2) | 51799468691 | 여덟 작업 통과 |
| `21c5670` (Step 2) | 51799447855 | `ops` 실패(`failed to bind host port 127.0.0.1:55534/tcp: address already in use`), 나머지 일곱 통과 |
| `ff88a78` (Step 3) | 51807779337, 51807784215 | 여덟 작업 통과(두 실행 모두) |
| `8cc4540` (Step 4, 5) | 51839932754, 51839928291 | 아홉 작업 통과(두 실행 모두. `kafka-cluster`가 처음 돌았다) |
