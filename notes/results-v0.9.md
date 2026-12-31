# Results of the runs of v0.9 (Phase 9)

English | [한국어](results-v0.9-kr.md)

The result lines (`PASS`, `FAIL`, `ALL PASS`, `RESULT`) of the runs that the development log's entry of each step relies on, verbatim, with the command. Runs that failed are kept too. The CI runs of each commit are at the end.

## Step 1: fixes carried over (2026-12-25)

**Simulation, the fake connector before the order was changed** (`SIM_SEEDS=2000 cargo test --release -p cdc-testkit --test simulation`; the order that checks the source first. It has to fail, which shows that the new property detects that order. The first three of the 131 that failed)

```text
simulation: seeds 1..2001 run, 131 failed
  seed 1010 (TransactionalLog, SlotOnly, batch of 4000 rows, ...): life 0: a superseded pipeline that could not reach its source did not end as superseded: Stopped
  seed 104 (Transactional, Ready, batch of 50 rows, ...): life 1: a superseded pipeline that could not reach its source did not end as superseded: Stopped
  seed 105 (Transactional, SlotOnly, batch of 4000 rows, ...): life 0: a superseded pipeline that could not reach its source did not end as superseded: Stopped
```

**Simulation, after the order was changed, with the stop request 300 calls after the cut** (`SIM_SEEDS=5000 …`; failed; the cause is under "Mistakes" in the development log)

```text
simulation: seeds 1..5001 run, 3 failed
  seed 2023 (Transactional, Snapshot { unlisted: None, chunk_rows: 1000 }, batch of 1000 rows, ...): life 3: a superseded pipeline that could not reach its source did not end as superseded: Stopped
  seed 2360 (TransactionalLog, SlotOnly, batch of 3 rows, ...): life 4: a superseded pipeline that could not reach its source did not end as superseded: Stopped
  seed 3348 (Transactional, Snapshot { unlisted: Some(16390), chunk_rows: 1000 }, batch of 1 rows, ...): life 1: a superseded pipeline that could not reach its source did not end as superseded: Stopped
```

**Simulation, with the stop request at 3,000 calls** (`SIM_SEEDS=20000 …`: seven tests `ok`), **`make sim`**

```text
simulation: seeds 1..5001 run, 0 failed
```

**`make check`**: exit code 0.

**`CUT_RUNS=2 CUT_TIMEOUTS="10" PG_VERSION=17 sh experiments/failover/run.sh cut`** (the fixed binaries copied to `target/failover-bin`)

```text
RESULT pg=17.12 part=cut wal_sender_timeout=10s run=1 slot_free_s=9.08 second_stored_first_event_s=9.36 second_ended_before=""
RESULT pg=17.12 part=cut wal_sender_timeout=10s run=1 first pipeline: lost_the_stream_s=9.08 restarts=1 superseded_s=9.89 ended_by_itself=exit=1 last_said="ERROR cdc: superseded: another pipeline (18f47ebf886fb8b8-26315) opened this sink after this one (18f47ebe5418f008-26274). Only one pipeline may write to a sink"
RESULT pg=17.12 part=cut wal_sender_timeout=10s run=2 slot_free_s=10.03 second_stored_first_event_s=10.40 second_ended_before=""
RESULT pg=17.12 part=cut wal_sender_timeout=10s run=2 first pipeline: lost_the_stream_s=10.01 restarts=1 superseded_s=10.54 ended_by_itself=exit=1 last_said="ERROR cdc: superseded: another pipeline (18f47ec3af10b9f0-26436) opened this sink after this one (18f47ec279295a78-26403). Only one pipeline may write to a sink"
RESULT pg=17.12 part=cut wal_sender_timeout=10s runs=2 median_slot_free_s=9.55 median_second_stored_first_event_s=9.88
PASS  cut: with the first pipeline cut off from the source the slot stayed in use until the server's wal_sender_timeout; a second pipeline that was started again each time it ended took over after that
ALL PASS: PostgreSQL 17.12: cut
```

**`PG_VERSION=17 sh experiments/failover/run.sh resnap`** (the fixed binaries. Only the line whose text changed and the verdict at the end are kept. The other lines differ from those in 4.1 of `failover-report.md` only in the values of positions)

```text
RESULT pg=17.12 part=resnap manual step: UPDATE row_checkpoint SET timeline = 2 (in the sink, by hand)
RESULT pg=17.12 part=resnap step=timeline_set command="cdc snapshot --all" exit=1 said="ERROR cdc: replication slot row_lab_slot does not exist, and the sink has a position: the pipeline cannot go on from it, with or without a snapshot. A source that lost its slot needs a new sink"
RESULT pg=17.12 part=resnap step=timeline_set command="cdc --once" exit=1 said="ERROR cdc: replication slot row_lab_slot does not exist; run `cdc setup`"
PASS  resnap: cdc and cdc snapshot refuse the promoted server; after three manual steps (timeline, a new slot, the sink's position) a snapshot of every table gives the tables to the verifier and to a consumer that empties a table at SNAPSHOT_BEGIN, and a consumer that does not keeps the 5 deleted rows; a new sink with a first start gives the tables too
ALL PASS: PostgreSQL 17.12: resnap
```

## Step 1: prechecks (2026-12-25)

The result lines printed by the scripts of the prechecks. The explanations and the texts of the servers' logs are in the `REPORT.md` (in English) of each directory. Q1 has no result lines (it was confirmed that `/usr/bin/sample` shows the function names of the release binary).

**Q2: three brokers** (`sh experiments/v09-precheck/q2-cluster/run.sh`)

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

**Q3: no disk space** (`sh experiments/v09-precheck/q3-disk/run.sh`)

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

## Step 2: the times of the stages (2026-12-25)

**`make stages`** (release build, rustc 1.101.0, PostgreSQL 17, one Kafka 4.4.0; exit code 0)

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

**The cost of having the measurement on, PostgreSQL path** (`CDC_STAGE_TIMES=0|1 SMALL_TX=50000 BIG_ROWS=500000 IDLE_SECS=5 sh scripts/bench.sh`, alternating, three times each)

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

**The cost of having the measurement on, Kafka path** (`CDC_STAGE_TIMES=0|1 ONLY_BACKLOGS=1 sh scripts/kafka-bench.sh`, alternating, three times each)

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

**The same with 300,000 single rows** (`CDC_STAGE_TIMES=0|1 ONLY_BACKLOGS=1 SMALL_TX=300000 BIG_ROWS=1000 sh scripts/kafka-bench.sh`; only the filtered lines are kept)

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

**The same load with `cdc --once`** (`STAGE_TIMES=0|1 SINKS=kafka RTTS=0 LOADS=small SMALL_TX=200000 sh scripts/stages.sh`; of three times each, alternating, the two whose output was read; only the filtered lines are kept)

```text
kafka rtt=0 small (200000 single-row transactions): process seconds, stages not measured	4.54
kafka rtt=0 small (200000 single-row transactions): process seconds	4.56
kafka rtt=0 small (200000 single-row transactions): transactions / commits	200000 / 200
kafka rtt=0 small (200000 single-row transactions): process seconds, stages not measured	4.52
kafka rtt=0 small (200000 single-row transactions): process seconds	4.52
kafka rtt=0 small (200000 single-row transactions): transactions / commits	200000 / 200
```

**The number of rows sent at once** (`CDC_SINK_INSERT_ROWS=N SINKS=pg LOADS=big RTTS="0 20" sh scripts/stages.sh`; only the filtered lines are kept)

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

**CPU profiles** (`PROFILE=6 RTTS=0 LOADS="big wide snapshot" BIG_ROWS=1000000 WIDE_ROWS=300000 SNAP_ROWS=2000000 sh scripts/stages.sh`; exit code 0. The shares of the grouped samples are in `measurement.md`. The files with the call trees are not kept in the repository)

**The cost of a comparison while the source is written to** (`make online-bench`; exit code 0)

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

**`make check`** (after the code that measures the stages was added): exit code 0. **`make sim`**:

```text
simulation: seeds 1..5001 run, 0 failed
```


## Step 3: the number of rows sent at once (2026-12-25)

**Four loads for each value** (`CDC_SINK_INSERT_ROWS=N SINKS=pg sh scripts/stages.sh`; only the lines of the throughput are kept. Exit code 0)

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

**The checks after the default was changed to 2,000** (run one after the other; exit code 0 for all)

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

**`make verify BIG_ROWS=100000 ROUNDS=6 QUIET_SECS=120`** (26 lines PASS, 0 lines FAIL; the last lines)

```text
ALL PASS: 4 msg 6 5 stop 3 9 match one 8 7 hang quiet multi ddl load i7
```

**`make faults`** (10 lines PASS, 0 lines FAIL; the last lines)

```text
ALL PASS: crash servers down net
```

**`make snapshot`** (41 lines PASS, 0 lines FAIL; the last lines)

```text
ALL PASS: rows never ddl wait load i7 crash again
```

**`make ops`** (39 lines PASS, 0 lines FAIL; the last lines)

```text
ALL PASS: config names metrics status idle kafka online tls ktls
```

**`make verifier-check`** (62 lines PASS, 0 lines FAIL; the last lines)

```text
ALL PASS
```

## Step 4: three brokers (`make kafka-cluster`)

The result lines of the full runs in the order in which they were made. Runs that failed are kept too. Lines are cut at 460 characters.

**Run 1** — `make kafka-cluster`. The first full run. Failed at the end of `minisr` through a defect of the script (`min.insync.replicas` cannot be deleted). The reason for most restarts was `reading: … BrokerTransportFailure`.

```text
PASS  start: three brokers, the topics of the sink with three replicas; the pipeline stores the load
PASS  leader: the leader of a partition of cluster.public.orders killed and started again 3 times (nodes 2 3 1); the pipeline started again 15 times: 14x reading: Message consumption error: BrokerTransportFailure (Local: Broker transport failure) [Some(BrokerTransportFailure)] attempt=N;1x sink stopped: creating a topic: Admin operation error: OperationTimedOut (Local: Timed out) [None] attempt=N
PASS  coordinator: the coordinator of the pipeline's transactions killed and started again 3 times (nodes 2 1 2); the pipeline started again 10 times: 9x reading: Message consumption error: BrokerTransportFailure (Local: Broker transport failure) [Some(BrokerTransportFailure)] attempt=N;1x sink stopped: creating a topic: Admin operation error: OperationTimedOut (Local: Timed out) [None] attempt=N
PASS  two: two of three brokers down for 45 s (the sink was at 0/704D378); the pipeline started again 3 times meanwhile and went on when they were back: 3x asking for the end of a partition: Meta data fetch error: OperationTimedOut (Local: Timed out) [Some(OperationTimedOut)] attempt=N;1x sink stopped: the sink did not answer `commit` within N s attempt=N;1x asking for the end of a partition: Meta data fetch error: DestroyBroker (Local: Broker handle destr
PASS  two, after the survivor was restarted: two of three brokers down for 45 s (the sink was at 0/7B937B0); the pipeline started again 1 times meanwhile and went on when they were back: 2x asking for the end of a partition: Meta data fetch error: OperationTimedOut (Local: Timed out) [Some(OperationTimedOut)] attempt=N;1x sink stopped: asking for a topic: Meta data fetch error: OperationTimedOut (Local: Timed out) [Some(OperationTimedOut)] attempt=N
FAIL  minisr: min.insync.replicas was not set back: Caused by: org.apache.kafka.common.errors.InvalidConfigurationException: Cluster-level min.insync.replicas cannot be removed while ELR is enabled.
rc=2
```

**Run 2** — `make kafka-cluster`. After the reading was changed to pass over a failed connection to one broker. A step that creates a new table while a node is missing was added. The pipeline ended in `minisr` (`UNKNOWN_TOPIC_OR_PART`).

```text
PASS  start: three brokers, the topics of the sink with three replicas; the pipeline stores the load
PASS  leader: the leader of a partition of cluster.public.orders killed and started again 3 times (nodes 3 1 2); the pipeline started again 4 times: 4x sink stopped: creating a topic: Admin operation error: OperationTimedOut (Local: Timed out) [None] attempt=N
PASS  coordinator: the coordinator of the pipeline's transactions killed and started again 3 times (nodes 3 1 3); the pipeline started again 2 times: 2x sink stopped: creating a topic: Admin operation error: OperationTimedOut (Local: Timed out) [None] attempt=N
PASS  two: two of three brokers down for 45 s (the sink was at 0/49B72E8); the pipeline started again 3 times meanwhile and went on when they were back: 4x asking for the end of a partition: Meta data fetch error: OperationTimedOut (Local: Timed out) [Some(OperationTimedOut)] attempt=N;1x sink stopped: the sink did not answer `commit` within N s attempt=N
PASS  two, after the survivor was restarted: two of three brokers down for 45 s (the sink was at 0/52AA188); the pipeline started again 2 times meanwhile and went on when they were back: 2x asking for the end of a partition: Meta data fetch error: OperationTimedOut (Local: Timed out) [Some(OperationTimedOut)] attempt=N;1x sink stopped: creating a topic: Admin operation error: OperationTimedOut (Local: Timed out) [None] attempt=N
FAIL  minisr: the pipeline ended: 2026-12-26 01:07:12.070 ERROR cdc: sink stopped: committing: Failed to add partition(s) to transaction on broker TxnCoordinator/3: Broker: Unknown topic or partition (after 39 ms) [UNKNOWN_TOPIC_OR_PART fatal=false retriable=false requires_abort=true]
rc=2
```

**Run 3** — `make kafka-cluster`. After "unknown topic" inside a transaction was classified as transient. The pipeline ended in `rolling` (`InvalidReplicationFactor`).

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
**Run 4** — `make kafka-cluster`. After `InvalidReplicationFactor` for a new topic was classified as transient in a sink that is in use. About 32 minutes.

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

**Repetition 1** — `ONLY="leader coordinator" KILLS=15 sh scripts/kafka-cluster.sh`. Heap of the brokers 512 MB. After 15 leader kills, while the coordinator was being killed, a broker that had been started again ended with `java.lang.OutOfMemoryError: Java heap space` (run 101 of the load, 713 topics of tables). The comparison at the end was not reached.

```text
PASS  start: three brokers, the topics of the sink with three replicas; the pipeline stores the load
PASS  leader: the leader of a partition of cluster.public.orders killed and started again 15 times (nodes 3 1 2 3 1 2 3 1 2 3 1 2 3 1 2); the pipeline started again 13 times: 13x sink stopped: creating a topic: Admin operation error: OperationTimedOut (Local: Timed out) [None] attempt=N
FAIL  coordinator: the cluster was not whole again within 180 s (running: 1 2 , registered: 2)
rc=1
```

**Repetition 2** — `KAFKA_HEAP="-Xmx1536m -Xms1536m" ONLY="leader coordinator" KILLS=15 sh scripts/kafka-cluster.sh`. 30 kills, about 49 minutes (about 17 of them `verifier kafka`).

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

**Only `min.insync.replicas=3`** — `ONLY=minisr sh scripts/kafka-cluster.sh`. There is no `NOT_ENOUGH_REPLICAS` in the pipeline's log (0 lines): the client receives that answer and sends again by itself, and the pipeline sees a commit that timed out and `OffsetNotAvailable`.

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

## Step 5: no disk space (`make disk-full`)

In the order in which they were made. Runs that failed are kept too. Lines are cut at 700 characters.

**With the binaries of before the fix** — `BIN=target/old-bin ONLY=sinkwal sh scripts/disk-full.sh` (`sinkwal` at that time is what is now `sinkdata`: the WAL is on another filesystem and only the data is full). SQLSTATE 53100 was still classified as fatal.

```text
FAIL  sinkwal: the pipeline ended when the disk of its sink was full: HINT: Check free disk space.
2026-12-26 01:53:59.951 ERROR cdc: sink stopped: db error: ERROR: could not extend file "base/16384/16391": No space left on device
```

**The same part after 53100 was classified as transient** — `ONLY=sinkwal sh scripts/disk-full.sh`

```text
PASS  sinkwal: after 13 transactions the sink's disk was full (0 MB free); the sink's server did not end; the pipeline started again 6 times and did not end: 6x sink stopped: db error: ERROR: could not extend file "base/N/N": No space left on device; the source kept up to 6 MB of WAL for it; after space was made it stored everything
PASS  state tables=4 source_rows=80000 events=80000 rebuilt_rows=80000 missing=0 extra=0 different=0
PASS  sinkwal: the sink's server reported the full disk to the pipeline (SQLSTATE 53100)
ALL PASS: sinkwal
```

**Run 1** — `sh scripts/disk-full.sh`, all parts. The script's verdict in `wal` was wrong: it measured the size of `pg_wal`, but the server keeps segments it has no use for, up to `min_wal_size`. It was changed to measure the WAL held by the slot.

```text
PASS  slot: nobody read the slot; `cdc status --max-lag-bytes 8000000` warned after 4 transactions, the server invalidated the slot (max_slot_wal_keep_size=32MB) after 19, and the pipeline refuses to run (exit code 1)
FAIL  wal: the source still keeps 80 MB of WAL after the pipeline stored everything (80 MB before)
rc=1
```

**Run 2** — `ONLY="wal sink broker" sh scripts/disk-full.sh`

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

**Run 3** — `ONLY="sinkdata sinkwal" sh scripts/disk-full.sh`. After the case in which the filesystem of the WAL is full (`sinkwal`) was added. The pipeline went on, but the work database of `verifier` did not fit on the 400 MB disk of the same server (a matter of the sizes in the script). The data disk was set to 1,000 MB.

```text
PASS  sinkdata: after 13 transactions the sink's /disk was full (0 MB free); the sink's server did not end; the pipeline started again 6 times and did not end: 6x sink stopped: db error: ERROR: could not extend file "base/N/N": No space left on device; the source kept up to 6 MB of WAL for it; after space was made it stored everything
PASS  state tables=4 source_rows=80000 events=80000 rebuilt_rows=80000 missing=0 extra=0 different=0
PASS  sinkdata: the sink's server reported the full disk to the pipeline (SQLSTATE 53100) and went on
FAIL  sinkwal: the state differs: 2026-12-26 02:04:24.260 ERROR verifier: comparing public.orders: db error: ERROR: could not write to file "base/pgsql_tmp/pgsql_tmp533.1": No space left on device
rc=1
```

**Run 4** — `ONLY=sinkwal sh scripts/disk-full.sh`

```text
PASS  sinkwal: after 20 transactions the sink's /wal was full (0 MB free); the sink's server ended; the pipeline started again 6 times and did not end: 5x connection closed;1x sink stopped: db error: PANIC: could not write to file "pg_wal/xlogtemp.N": No space left on device; the source kept up to 6 MB of WAL for it; after space was made and the server was started again it stored everything
PASS  state tables=4 source_rows=115000 events=115000 rebuilt_rows=115000 missing=0 extra=0 different=0
PASS  sinkwal: the sink's server ended when it could not write its WAL; the pipeline tried again until the server was started
ALL PASS: sinkwal
rc=0
```

**Run 5** — `make disk-full`, all parts. 6 min 42 s.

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

## Steps 4 and 5: the existing checks after the fixes

After the classification in `sink-kafka`, `sink-postgres` and `source-postgres` was fixed. Exit code 0 for all.

```text
make check                          rc=0 (04:13:25 – 04:14:57)
make kafka-sink                     PASS 49 lines, FAIL 0 lines   ALL PASS: contract new setup events crash batch one multi load damage snapshot
make kafka-faults BIG_ROWS=100000   PASS 17 lines, FAIL 0 lines   ALL PASS: crash servers down net two big snapshot
```

## Step 6: the script of the long run (a short try)

`SOAK_DIR=target/soak-test CYCLES=2 EPOCH=2 HARD=1 GAP=5 LOAD_TX=1200 HOURS=1 sh scripts/soak.sh`. This shows that the script runs; it is not a long run.

```text
2026-12-26 03:54:25 START hours=1 epoch=2 hard=1 gap=5 load_tx=1200 passed=0 seconds=0
2026-12-26 04:00:14 RESOURCE cycle=1 epoch=1 kind=hard a_rss_mb=28 a_fds=17 a_age_s=302 b_rss_mb=31 b_fds=40 b_age_s=297 slot_a_mb=1 slot_b_mb=1 source_mb=120 sink_mb=215 brokers_mb=163 events_a=78227 topics=31 a_restarts=7 b_restarts=5 a_rows=73202 b_rows=72119
2026-12-26 04:02:45 CYCLE cycle=1 epoch=1 kind=hard seconds=500 runs=2 online=4 unmade=0 events=a state_a=64413/78227 state_b=64413/78227 kafka_records=146081 duplicated=0 position_back=0 journal_committed=7573 journal_unknown=0 PASS
2026-12-26 04:10:28 RESOURCE cycle=2 epoch=1 kind=steady a_rss_mb=17 a_fds=17 a_age_s=540 b_rss_mb=20 b_fds=38 b_age_s=540 slot_a_mb=0 slot_b_mb=0 source_mb=186 sink_mb=572 brokers_mb=498 events_a=250371 topics=55 a_restarts=7 b_restarts=5 a_rows=107492 b_rows=106492
2026-12-26 04:13:11 CYCLE cycle=2 epoch=1 kind=steady seconds=626 runs=3 online=4 unmade=0 events=b state_a=154583/250371 state_b=154583/250771 kafka_records=252235 duplicated=0 position_back=0 journal_committed=11347 journal_unknown=0 PASS
2026-12-26 04:13:11 END passed=2 seconds=1126
```

## Step 6: the 6-hour run, first attempt (stopped)

`BIN=target/soak-bin HOURS=6 sh scripts/soak.sh` (binaries of commit `8cc4540`). Stopped during the comparison of the second cycle: not because of a failure, but because the copy of the events by `verifier state` had grown to 9 minutes (890,000 events, 3,118 schema versions) and then to about 15 minutes (1.44 million events). The record (`target/soak/results`) follows; the second cycle ended without a `CYCLE` line (it does not count).

```text
2026-12-26 04:57:50 START hours=6 epoch=6 hard=2 gap=60 load_tx=4000 passed=0 seconds=0
2026-12-26 05:15:28 RESOURCE cycle=1 epoch=1 kind=hard a_rss_mb=25 a_fds=17 a_age_s=952 b_rss_mb=27 b_fds=39 b_age_s=947 slot_a_mb=0 slot_b_mb=0 source_mb=280 sink_mb=467 brokers_mb=507 events_a=236441 topics=31 a_restarts=9 b_restarts=5 a_rows=218810 b_rows=217636
2026-12-26 05:22:44 CYCLE cycle=1 epoch=1 kind=hard seconds=1494 runs=2 online=4 unmade=0 events=a state_a=191076/236441 state_b=191076/236441 kafka_records=428020 duplicated=0 position_back=0 journal_committed=25218 journal_unknown=0 PASS
2026-12-26 05:56:32 RESOURCE cycle=2 epoch=1 kind=hard a_rss_mb=18 a_fds=17 a_age_s=1965 b_rss_mb=19 b_fds=39 b_age_s=1959 slot_a_mb=0 slot_b_mb=0 source_mb=597 sink_mb=1628 brokers_mb=1776 events_a=888483 topics=63 a_restarts=8 b_restarts=6 a_rows=448066 b_rows=447445
```

When the comparisons of the second cycle finished (times of the log files): end of the load 05:56:29, `a.state` 06:05:50, `b.kafka` 06:08:10, `b.state` 06:17:20, `b.events` 06:17:44. Of the 9 minutes of `a.state` the copy took 05:56:29–06:05:41; rebuilding the tables and comparing them took 9 seconds.

The plan and the time of the query on that sink (1,444,599 events, 3,118 versions, 60 tables):

```text
Before the fix (EXPLAIN): SubPlan 4 (working out the dropped columns, a CTE Scan of all versions) runs for every row of the result
  Hash Join  (cost=4845.28..7870484.88 rows=94421 width=177)
After the fix (EXPLAIN (ANALYZE, TIMING OFF), gone AS MATERIALIZED):
  CTE gone -> CTE Scan on versions a (actual rows=3118 loops=1)
  Execution Time: 6274.801 ms
```

After the fix, `cargo test -p verifier` and `make verifier-check`:

```text
make verifier-check   PASS 62 lines, FAIL 0 lines   ALL PASS (47 s)
```

## Step 6: the 6-hour run (passed)

`BIN=target/soak-bin HOURS=6 sh scripts/soak.sh` (inside `caffeinate -i`; the binaries are the debug build of commit `87ca2a7`). 2026-12-26 06:26:58–12:32:38. The whole record `target/soak/results`:

```text
2026-12-26 06:26:58 START hours=6 epoch=6 hard=2 gap=60 load_tx=4000 passed=0 seconds=0
2026-12-26 06:44:49 RESOURCE cycle=1 epoch=1 kind=hard a_rss_mb=21 a_fds=17 a_age_s=967 b_rss_mb=26 b_fds=39 b_age_s=962 slot_a_mb=0 slot_b_mb=0 source_mb=279 sink_mb=462 brokers_mb=504 events_a=236511 topics=31 a_restarts=11 b_restarts=5 a_rows=218881 b_rows=217711
2026-12-26 06:47:49 CYCLE cycle=1 epoch=1 kind=hard seconds=1251 runs=2 online=4 unmade=0 events=a state_a=191084/236511 state_b=191084/236511 kafka_records=432100 duplicated=0 position_back=0 journal_committed=25219 journal_unknown=0 PASS
2026-12-26 07:04:50 RESOURCE cycle=2 epoch=1 kind=hard a_rss_mb=18 a_fds=17 a_age_s=958 b_rss_mb=20 b_fds=38 b_age_s=953 slot_a_mb=0 slot_b_mb=0 source_mb=369 sink_mb=1428 brokers_mb=1305 events_a=658616 topics=47 a_restarts=8 b_restarts=6 a_rows=216316 b_rows=215694
2026-12-26 07:10:11 CYCLE cycle=2 epoch=1 kind=hard seconds=1342 runs=2 online=4 unmade=0 events=b state_a=386037/658616 state_b=386037/661416 kafka_records=1042689 duplicated=0 position_back=0 journal_committed=25076 journal_unknown=0 PASS
2026-12-26 07:27:33 RESOURCE cycle=3 epoch=1 kind=steady a_rss_mb=19 a_fds=17 a_age_s=1204 b_rss_mb=23 b_fds=38 b_age_s=1204 slot_a_mb=0 slot_b_mb=0 source_mb=440 sink_mb=1893 brokers_mb=2415 events_a=1260165 topics=63 a_restarts=8 b_restarts=5 a_rows=231004 b_rows=230004
2026-12-26 07:31:28 CYCLE cycle=3 epoch=1 kind=steady seconds=1277 runs=2 online=4 unmade=0 events=a state_a=574314/1260165 state_b=574314/1263565 kafka_records=1269245 duplicated=0 position_back=0 journal_committed=25099 journal_unknown=0 PASS
2026-12-26 07:56:58 RESOURCE cycle=4 epoch=1 kind=steady a_rss_mb=19 a_fds=17 a_age_s=2969 b_rss_mb=26 b_fds=38 b_age_s=2969 slot_a_mb=0 slot_b_mb=0 source_mb=642 sink_mb=2636 brokers_mb=3126 events_a=1604998 topics=87 a_restarts=17 b_restarts=11 a_rows=575837 b_rows=574837
2026-12-26 08:02:15 CYCLE cycle=4 epoch=1 kind=steady seconds=1847 runs=3 online=4 unmade=0 events=b state_a=851256/1604998 state_b=851256/1608398 kafka_records=1617072 duplicated=0 position_back=0 journal_committed=37781 journal_unknown=0 PASS
2026-12-26 08:28:04 RESOURCE cycle=5 epoch=1 kind=steady a_rss_mb=19 a_fds=17 a_age_s=4835 b_rss_mb=21 b_fds=39 b_age_s=4835 slot_a_mb=2 slot_b_mb=2 source_mb=743 sink_mb=2865 brokers_mb=3835 events_a=1941019 topics=111 a_restarts=25 b_restarts=16 a_rows=911858 b_rows=910858
2026-12-26 08:34:49 CYCLE cycle=5 epoch=1 kind=steady seconds=1954 runs=3 online=4 unmade=0 events=a state_a=1119540/1941019 state_b=1119540/1944419 kafka_records=1956117 duplicated=0 position_back=0 journal_committed=37714 journal_unknown=0 PASS
2026-12-26 09:00:20 RESOURCE cycle=6 epoch=1 kind=steady a_rss_mb=19 a_fds=17 a_age_s=6771 b_rss_mb=21 b_fds=38 b_age_s=6771 slot_a_mb=0 slot_b_mb=0 source_mb=853 sink_mb=4000 brokers_mb=4591 events_a=2279725 topics=135 a_restarts=34 b_restarts=21 a_rows=1250564 b_rows=1249564
2026-12-26 09:08:39 CYCLE cycle=6 epoch=1 kind=steady seconds=2030 runs=3 online=4 unmade=0 events=b state_a=1389763/2279725 state_b=1389763/2283125 kafka_records=2297921 duplicated=0 position_back=0 journal_committed=37937 journal_unknown=0 PASS
2026-12-26 09:26:30 RESOURCE cycle=7 epoch=2 kind=hard a_rss_mb=25 a_fds=17 a_age_s=961 b_rss_mb=28 b_fds=39 b_age_s=956 slot_a_mb=0 slot_b_mb=0 source_mb=261 sink_mb=455 brokers_mb=493 events_a=220749 topics=31 a_restarts=8 b_restarts=5 a_rows=203236 b_rows=202230
2026-12-26 09:29:20 CYCLE cycle=7 epoch=2 kind=hard seconds=1241 runs=2 online=4 unmade=0 events=a state_a=175354/220749 state_b=175354/220749 kafka_records=395534 duplicated=0 position_back=0 journal_committed=25055 journal_unknown=0 PASS
2026-12-26 09:46:26 RESOURCE cycle=8 epoch=2 kind=hard a_rss_mb=21 a_fds=17 a_age_s=962 b_rss_mb=20 b_fds=39 b_age_s=957 slot_a_mb=0 slot_b_mb=0 source_mb=352 sink_mb=1428 brokers_mb=1285 events_a=630191 topics=47 a_restarts=8 b_restarts=5 a_rows=220826 b_rows=219436
2026-12-26 09:51:49 CYCLE cycle=8 epoch=2 kind=hard seconds=1349 runs=2 online=4 unmade=0 events=b state_a=372372/630191 state_b=372372/630591 kafka_records=1000811 duplicated=0 position_back=0 journal_committed=25233 journal_unknown=0 PASS
2026-12-26 10:08:52 RESOURCE cycle=9 epoch=2 kind=steady a_rss_mb=18 a_fds=17 a_age_s=1184 b_rss_mb=21 b_fds=38 b_age_s=1184 slot_a_mb=7 slot_b_mb=0 source_mb=456 sink_mb=1956 brokers_mb=2395 events_a=1222995 topics=63 a_restarts=8 b_restarts=5 a_rows=233758 b_rows=232758
2026-12-26 10:12:44 CYCLE cycle=9 epoch=2 kind=steady seconds=1255 runs=2 online=4 unmade=0 events=a state_a=564928/1222995 state_b=564928/1223995 kafka_records=1230115 duplicated=0 position_back=0 journal_committed=25199 journal_unknown=0 PASS
2026-12-26 10:38:02 RESOURCE cycle=10 epoch=2 kind=steady a_rss_mb=19 a_fds=17 a_age_s=2934 b_rss_mb=21 b_fds=39 b_age_s=2934 slot_a_mb=0 slot_b_mb=0 source_mb=621 sink_mb=2631 brokers_mb=3094 events_a=1560156 topics=87 a_restarts=18 b_restarts=10 a_rows=570919 b_rows=569919
2026-12-26 10:43:19 CYCLE cycle=10 epoch=2 kind=steady seconds=1835 runs=3 online=4 unmade=0 events=b state_a=834294/1560156 state_b=834294/1561156 kafka_records=1570354 duplicated=0 position_back=0 journal_committed=37814 journal_unknown=0 PASS
2026-12-26 11:08:49 RESOURCE cycle=11 epoch=2 kind=steady a_rss_mb=19 a_fds=17 a_age_s=4781 b_rss_mb=21 b_fds=39 b_age_s=4781 slot_a_mb=0 slot_b_mb=0 source_mb=729 sink_mb=2860 brokers_mb=3814 events_a=1899693 topics=111 a_restarts=26 b_restarts=15 a_rows=910456 b_rows=909456
2026-12-26 11:15:35 CYCLE cycle=11 epoch=2 kind=steady seconds=1936 runs=3 online=4 unmade=0 events=a state_a=1105199/1899693 state_b=1105199/1900693 kafka_records=1912731 duplicated=0 position_back=0 journal_committed=37857 journal_unknown=1 PASS
2026-12-26 11:41:14 RESOURCE cycle=12 epoch=2 kind=steady a_rss_mb=19 a_fds=17 a_age_s=6725 b_rss_mb=21 b_fds=38 b_age_s=6725 slot_a_mb=0 slot_b_mb=0 source_mb=850 sink_mb=4000 brokers_mb=4541 events_a=2233164 topics=135 a_restarts=35 b_restarts=21 a_rows=1243927 b_rows=1242927
2026-12-26 11:49:35 CYCLE cycle=12 epoch=2 kind=steady seconds=2039 runs=3 online=4 unmade=0 events=b state_a=1371375/2233164 state_b=1371375/2234164 kafka_records=2249032 duplicated=0 position_back=0 journal_committed=37668 journal_unknown=0 PASS
2026-12-26 12:07:12 RESOURCE cycle=13 epoch=3 kind=hard a_rss_mb=29 a_fds=17 a_age_s=952 b_rss_mb=31 b_fds=38 b_age_s=947 slot_a_mb=0 slot_b_mb=0 source_mb=284 sink_mb=472 brokers_mb=510 events_a=234455 topics=31 a_restarts=8 b_restarts=5 a_rows=214739 b_rows=214190
2026-12-26 12:10:08 CYCLE cycle=13 epoch=3 kind=hard seconds=1233 runs=2 online=4 unmade=0 events=a state_a=189154/234455 state_b=189154/234455 kafka_records=422819 duplicated=0 position_back=0 journal_committed=25171 journal_unknown=0 PASS
2026-12-26 12:27:14 RESOURCE cycle=14 epoch=3 kind=hard a_rss_mb=21 a_fds=17 a_age_s=963 b_rss_mb=21 b_fds=40 b_age_s=958 slot_a_mb=0 slot_b_mb=0 source_mb=353 sink_mb=1433 brokers_mb=1297 events_a=643264 topics=47 a_restarts=8 b_restarts=6 a_rows=208560 b_rows=206787
2026-12-26 12:32:38 CYCLE cycle=14 epoch=3 kind=hard seconds=1350 runs=2 online=4 unmade=0 events=b state_a=373459/643264 state_b=373459/643864 kafka_records=1014247 duplicated=0 position_back=0 journal_committed=25080 journal_unknown=0 PASS
2026-12-26 12:32:38 END passed=14 seconds=21939
```

In total: 14 cycles passed (6 with kills, 8 in which the processes are left alone), 21,939 seconds, 34 runs of the load, 56 comparisons while the source was written to (0 that could not be made), 14 broker kills (one a cycle, `duplicated=0 position_back=0`), 0 lines `INTERRUPTED` and `NOTE`.

## Step 7: the comparison with Debezium (`experiments/debezium-compare/run.sh`)

2026-12-26, 12:59–15:54. Release build (commit `87ca2a7`), Debezium 3.8.0.Final, Apache Kafka 4.4.0, PostgreSQL 17.12. Measured while no other checks were running. The report is `debezium-comparison.md`. The line `conditions` is given for the first run only: settings that differed in other runs are in the command.

### All, first run

`sh experiments/debezium-compare/run.sh` (12:59:19–14:23:44, exit code 1). In `kill` of `dbz-eos` the consumer waited for the 240,001st record until its time limit (3,600 s): after this run the consumer was changed to give up when it has received records after reaching the end and no more arrive for 60 seconds.

```text
RESULT conditions subject=all postgres_image=postgres:17-alpine kafka_image=apache/kafka:4.4.0 brokers=1 topic=cmp.public.items partitions=1 replication=1 topic_created="by the script, before the subject" table="items(id bigint identity primary key, customer text, cents int, note text), replica identity DEFAULT, about 60 bytes a row" publication="FOR TABLE public.items, made by the script; one slot" source_role=cdc_replicator consumer="on the host, isolation.level=read_committed, fetch.wait.max.ms=5; every time is the host's clock" docker="OrbStack, 14 CPUs, 25232084992 bytes" host="Darwin arm64, 14 CPUs" not_equal="cdc runs on the host and reaches the source and the broker through the published ports; Debezium runs in a container of their network. Memory is the resident set of the process for cdc and the peak of the container's cgroup for Debezium." sizes="LAT_N=200 LAT_GAP_MS=50 IDLE_SECS=30 SMALL_TX=50000 BIG_ROWS=500000 SNAP_ROWS=10000000 KILL_TX=60000 KILL_CLIENTS=4 KILL_RATE=0"
RESULT conditions subject=cdc runs=host binary=target/release/cdc commit=87ca2a7 sink.kafka.partitions=1 sink.kafka.replication=1 sink.kafka.txn_timeout_ms=900000 sink.kafka.queue_kbytes=32768 pipeline.batch_rows=1000 pipeline.batch_age_ms=50 snapshot.mode=initial snapshot.chunk_blocks=512 snapshot.workers=4  value="JSON, no schema in the record (a topic of schema versions)" tombstones=no kafka_transactions="one per commit of the pipeline: up to pipeline.batch_rows rows or pipeline.batch_age_ms, whole source transactions only; the position is a record of that transaction" source_role=cdc_replicator slot=cmp_slot publication=cmp_pub
RESULT subject=cdc measure=first-start group=stream seconds_to_first_record=1.62 note="an empty table, one row written right after the start; not a measure of its own"
RESULT subject=cdc measure=latency n=200 gap_ms=50 p50_ms=7.2 p95_ms=15.1 max_ms=23.7 from_sending_p50_ms=10.2 from_sending_p95_ms=19.5 from_sending_max_ms=27.9
RESULT subject=cdc measure=idle seconds=30 subject_cpu_ms=30 source_cpu_ms=72 broker_cpu_ms=913 source_wal_bytes=293944
RESULT subject=cdc measure=start seconds=2.60 peak_rss_mb=16 more_records=0
RESULT subject=cdc measure=small rows=50000 seconds=2.62 rows_per_s=19083 seconds_to_first_record=2.22 rows_per_s_after_start=2499999 peak_rss_mb=19 more_records=0
RESULT subject=cdc measure=big rows=500000 seconds=4.05 rows_per_s=123456 seconds_to_first_record=3.90 rows_per_s_after_start=344827 peak_rss_mb=27 more_records=0
RESULT subject=cdc measure=snapshot rows=10000000 table_bytes=1011671040 seconds=24.67 rows_per_s=405350 seconds_to_first_record=2.13  peak_rss_mb=93 more_records=0
RESULT subject=cdc measure=first-start group=kill seconds_to_first_record=2.03 note="an empty table, one row written right after the start; not a measure of its own"
RESULT subject=cdc measure=kill transactions=60000 records_per_transaction=3 killed_after_s=25.3 records_readable_before_restart=90462 catch_up_seconds=3.37 records=180001 distinct=180001 expected=180001 missing=0 duplicates=0 twice_c=0 twice_u=0 twice_d=0 twice_t=0 twice_r=0 most_copies=1 distinct_c=60000 distinct_u=60000 distinct_d=60000 distinct_t=0 distinct_r=1 other_records=2 peak_rss_mb=20 load_tps=1343.117557
RESULT conditions subject=dbz runs=container image=quay.io/debezium/connect:3.8.0.Final mode=distributed workers=1 tasks=1 java="-Xms256M -Xmx2G -XX:+UseG1GC -XX:MaxGCPauseMillis=20" offset.flush.interval.ms=60000 offset.flush.timeout.ms=5000 connector.class=io.debezium.connector.postgresql.PostgresConnector database.dbname=row_lab database.hostname=pg-row-cdc-dbz-pg database.port=5432 database.user=cdc_replicator key.converter=org.apache.kafka.connect.json.JsonConverter key.converter.schemas.enable=false name=cmp plugin.name=pgoutput publication.autocreate.mode=disabled publication.name=cmp_pub slot.name=cmp_slot table.include.list=public.items tasks.max=1 topic.creation.default.partitions=1 topic.creation.default.replication.factor=1 topic.prefix=cmp value.converter=org.apache.kafka.connect.json.JsonConverter value.converter.schemas.enable=false defaults_not_set="max.batch.size=2048 max.queue.size=8192 poll.interval.ms=500 snapshot.fetch.size=10240 snapshot.max.threads=1 tombstones.on.delete=true snapshot.mode=initial (documentation of Debezium 3.8); producer: linger.ms=5 batch.size=16384 compression.type=none acks=all (Kafka 4)" value="JSON, schemas.enable=false" tombstones=yes kafka_transactions="none; the position is stored every offset.flush.interval.ms"
RESULT subject=dbz measure=first-start group=stream seconds_to_first_record=12.37 note="an empty table, one row written right after the start; not a measure of its own"
RESULT subject=dbz measure=latency n=200 gap_ms=50 p50_ms=474.7 p95_ms=846.5 max_ms=935.7 from_sending_p50_ms=482.2 from_sending_p95_ms=854.6 from_sending_max_ms=939.7
RESULT subject=dbz measure=idle seconds=30 subject_cpu_ms=376 source_cpu_ms=55 broker_cpu_ms=791 source_wal_bytes=952
RESULT subject=dbz measure=start seconds=11.27 cgroup_memory_peak_mb=2690 more_records=0
RESULT subject=dbz measure=small rows=50000 seconds=11.88 rows_per_s=4208 seconds_to_first_record=10.78 rows_per_s_after_start=81967 cgroup_memory_peak_mb=2236 more_records=0
RESULT subject=dbz measure=big rows=500000 seconds=26.24 rows_per_s=19054 seconds_to_first_record=22.05 rows_per_s_after_start=33400 cgroup_memory_peak_mb=1994 more_records=0
RESULT subject=dbz measure=snapshot rows=10000000 table_bytes=1011671040 seconds=72.55 rows_per_s=137835 seconds_to_first_record=11.85 seconds_from_registering=64.06 cgroup_memory_peak_mb=2381 more_records=0
RESULT subject=dbz measure=first-start group=kill seconds_to_first_record=12.16 note="an empty table, one row written right after the start; not a measure of its own"
RESULT subject=dbz measure=kill transactions=60000 records_per_transaction=4 killed_after_s=20.1 records_readable_before_restart=118770 catch_up_seconds=13.33 records=358770 distinct=240001 expected=240001 missing=0 duplicates=118769 twice_c=29694 twice_u=29693 twice_d=29691 twice_t=29691 twice_r=0 most_copies=2 distinct_c=60000 distinct_u=60000 distinct_d=60000 distinct_t=60000 distinct_r=1 other_records=0 cgroup_memory_peak_mb=2132 load_tps=905.202079
RESULT conditions subject=dbz-tuned runs=container image=quay.io/debezium/connect:3.8.0.Final mode=distributed workers=1 tasks=1 java="-Xms256M -Xmx2G -XX:+UseG1GC -XX:MaxGCPauseMillis=20" offset.flush.interval.ms=60000 offset.flush.timeout.ms=5000 connector.class=io.debezium.connector.postgresql.PostgresConnector database.dbname=row_lab database.hostname=pg-row-cdc-dbz-pg database.port=5432 database.user=cdc_replicator key.converter=org.apache.kafka.connect.json.JsonConverter key.converter.schemas.enable=false max.batch.size=8192 max.queue.size=32768 name=cmp plugin.name=pgoutput poll.interval.ms=50 producer.override.batch.size=262144 producer.override.compression.type=lz4 producer.override.linger.ms=10 publication.autocreate.mode=disabled publication.name=cmp_pub slot.name=cmp_slot table.include.list=public.items tasks.max=1 topic.creation.default.partitions=1 topic.creation.default.replication.factor=1 topic.prefix=cmp value.converter=org.apache.kafka.connect.json.JsonConverter value.converter.schemas.enable=false defaults_not_set="max.batch.size=2048 max.queue.size=8192 poll.interval.ms=500 snapshot.fetch.size=10240 snapshot.max.threads=1 tombstones.on.delete=true snapshot.mode=initial (documentation of Debezium 3.8); producer: linger.ms=5 batch.size=16384 compression.type=none acks=all (Kafka 4)" value="JSON, schemas.enable=false" tombstones=yes kafka_transactions="none; the position is stored every offset.flush.interval.ms"
RESULT subject=dbz-tuned measure=first-start group=stream seconds_to_first_record=11.06 note="an empty table, one row written right after the start; not a measure of its own"
RESULT subject=dbz-tuned measure=latency n=200 gap_ms=50 p50_ms=64.0 p95_ms=104.9 max_ms=128.2 from_sending_p50_ms=67.1 from_sending_p95_ms=107.3 from_sending_max_ms=131.3
RESULT subject=dbz-tuned measure=idle seconds=30 subject_cpu_ms=762 source_cpu_ms=44 broker_cpu_ms=746 source_wal_bytes=1008
RESULT subject=dbz-tuned measure=start seconds=10.82 cgroup_memory_peak_mb=2111 more_records=0
RESULT subject=dbz-tuned measure=small rows=50000 seconds=11.48 rows_per_s=4355 seconds_to_first_record=10.80 rows_per_s_after_start=75757 cgroup_memory_peak_mb=2154 more_records=0
RESULT subject=dbz-tuned measure=big rows=500000 seconds=13.41 rows_per_s=37285 seconds_to_first_record=11.38 rows_per_s_after_start=193050 cgroup_memory_peak_mb=1817 more_records=0
RESULT subject=dbz-tuned measure=snapshot rows=10000000 table_bytes=1011671040 seconds=38.74 rows_per_s=258131 seconds_to_first_record=11.95 seconds_from_registering=30.14 cgroup_memory_peak_mb=2235 more_records=0
RESULT subject=dbz-tuned measure=first-start group=kill seconds_to_first_record=11.38 note="an empty table, one row written right after the start; not a measure of its own"
RESULT subject=dbz-tuned measure=kill transactions=60000 records_per_transaction=4 killed_after_s=19.1 records_readable_before_restart=120413 catch_up_seconds=12.24 records=360413 distinct=240001 expected=240001 missing=0 duplicates=120412 twice_c=30104 twice_u=30104 twice_d=30102 twice_t=30102 twice_r=0 most_copies=2 distinct_c=60000 distinct_u=60000 distinct_d=60000 distinct_t=60000 distinct_r=1 other_records=0 cgroup_memory_peak_mb=2183 load_tps=1463.594371
RESULT conditions subject=dbz-eos runs=container image=quay.io/debezium/connect:3.8.0.Final mode=distributed workers=1 tasks=1 java="-Xms256M -Xmx2G -XX:+UseG1GC -XX:MaxGCPauseMillis=20" offset.flush.interval.ms=60000 exactly.once.source.support=enabled offset.flush.timeout.ms=5000 connector.class=io.debezium.connector.postgresql.PostgresConnector database.dbname=row_lab database.hostname=pg-row-cdc-dbz-pg database.port=5432 database.user=cdc_replicator exactly.once.support=required key.converter=org.apache.kafka.connect.json.JsonConverter key.converter.schemas.enable=false name=cmp plugin.name=pgoutput publication.autocreate.mode=disabled publication.name=cmp_pub slot.name=cmp_slot table.include.list=public.items tasks.max=1 topic.creation.default.partitions=1 topic.creation.default.replication.factor=1 topic.prefix=cmp value.converter=org.apache.kafka.connect.json.JsonConverter value.converter.schemas.enable=false defaults_not_set="max.batch.size=2048 max.queue.size=8192 poll.interval.ms=500 snapshot.fetch.size=10240 snapshot.max.threads=1 tombstones.on.delete=true snapshot.mode=initial (documentation of Debezium 3.8); producer: linger.ms=5 batch.size=16384 compression.type=none acks=all (Kafka 4)" value="JSON, schemas.enable=false" tombstones=yes kafka_transactions="one per poll batch (up to max.batch.size records), with the position; not per source transaction"
RESULT subject=dbz-eos measure=first-start group=stream seconds_to_first_record=12.39 note="an empty table, one row written right after the start; not a measure of its own"
RESULT subject=dbz-eos measure=latency n=200 gap_ms=50 p50_ms=411.2 p95_ms=724.1 max_ms=1014.7 from_sending_p50_ms=417.5 from_sending_p95_ms=726.5 from_sending_max_ms=1017.3
RESULT subject=dbz-eos measure=idle seconds=30 subject_cpu_ms=1138 source_cpu_ms=104 broker_cpu_ms=1124 source_wal_bytes=294000
RESULT subject=dbz-eos measure=start seconds=11.41 cgroup_memory_peak_mb=2417 more_records=0
RESULT subject=dbz-eos measure=small rows=50000 seconds=12.73 rows_per_s=3927 seconds_to_first_record=11.37 rows_per_s_after_start=37878 cgroup_memory_peak_mb=2288 more_records=0
RESULT subject=dbz-eos measure=big rows=500000 seconds=17.06 rows_per_s=29308 seconds_to_first_record=11.71 rows_per_s_after_start=88495 cgroup_memory_peak_mb=2003 more_records=0
RESULT subject=dbz-eos measure=snapshot rows=10000000 table_bytes=1011671040 seconds=84.00 rows_per_s=119047 seconds_to_first_record=12.76 seconds_from_registering=75.19 cgroup_memory_peak_mb=2186 more_records=0
RESULT subject=dbz-eos measure=first-start group=kill seconds_to_first_record=12.85 note="an empty table, one row written right after the start; not a measure of its own"
FAIL  dbz-eos-kill: the records did not come: complete=none records=240000 distinct=240000 expected=240001 missing=1 duplicates=0 twice_c=0 twice_u=0 twice_d=0 twice_t=0 twice_r=0 most_copies=1 distinct_c=60000 distinct_u=60000 distinct_d=60000 distinct_t=59999 distinct_r=1 other_records=0 
RESULT SOME PARTS FAILED
```


### The snapshot of `cdc` with one reading connection

`CDC_SNAPSHOT_WORKERS=1 ONLY="cdc snapshot" sh experiments/debezium-compare/run.sh` (14:23:44–14:24:32, exit code 0)

```text
RESULT subject=cdc measure=snapshot rows=10000000 table_bytes=1011671040 seconds=23.54 rows_per_s=424808 seconds_to_first_record=1.69  peak_rss_mb=67 more_records=0
RESULT ALL PARTS RAN
```


### Debezium with a heap of 1 GB

`HEAP_OPTS="-Xms256M -Xmx1G" ONLY="dbz dbz-tuned dbz-eos start small big snapshot" sh experiments/debezium-compare/run.sh` (14:24:32–14:36:06, exit code 0)

```text
RESULT subject=dbz measure=first-start group=stream seconds_to_first_record=12.68 note="an empty table, one row written right after the start; not a measure of its own"
RESULT subject=dbz measure=start seconds=11.61 cgroup_memory_peak_mb=1374 more_records=0
RESULT subject=dbz measure=small rows=50000 seconds=12.31 rows_per_s=4061 seconds_to_first_record=11.18 rows_per_s_after_start=71428 cgroup_memory_peak_mb=1330 more_records=0
RESULT subject=dbz measure=big rows=500000 seconds=26.35 rows_per_s=18975 seconds_to_first_record=22.19 rows_per_s_after_start=33921 cgroup_memory_peak_mb=1437 more_records=0
RESULT subject=dbz measure=snapshot rows=10000000 table_bytes=1011671040 seconds=74.73 rows_per_s=133815 seconds_to_first_record=12.00 seconds_from_registering=66.13 cgroup_memory_peak_mb=1712 more_records=0
RESULT subject=dbz-tuned measure=first-start group=stream seconds_to_first_record=12.16 note="an empty table, one row written right after the start; not a measure of its own"
RESULT subject=dbz-tuned measure=start seconds=10.93 cgroup_memory_peak_mb=1283 more_records=0
RESULT subject=dbz-tuned measure=small rows=50000 seconds=11.74 rows_per_s=4258 seconds_to_first_record=11.03 rows_per_s_after_start=61728 cgroup_memory_peak_mb=1376 more_records=0
RESULT subject=dbz-tuned measure=big rows=500000 seconds=13.83 rows_per_s=36153 seconds_to_first_record=11.67 rows_per_s_after_start=172413 cgroup_memory_peak_mb=1477 more_records=0
RESULT subject=dbz-tuned measure=snapshot rows=10000000 table_bytes=1011671040 seconds=37.79 rows_per_s=264620 seconds_to_first_record=11.80 seconds_from_registering=29.61 cgroup_memory_peak_mb=1247 more_records=0
RESULT subject=dbz-eos measure=first-start group=stream seconds_to_first_record=12.42 note="an empty table, one row written right after the start; not a measure of its own"
RESULT subject=dbz-eos measure=start seconds=11.67 cgroup_memory_peak_mb=1408 more_records=0
RESULT subject=dbz-eos measure=small rows=50000 seconds=13.16 rows_per_s=3799 seconds_to_first_record=11.75 rows_per_s_after_start=33557 cgroup_memory_peak_mb=1532 more_records=0
RESULT subject=dbz-eos measure=big rows=500000 seconds=17.15 rows_per_s=29154 seconds_to_first_record=11.86 rows_per_s_after_start=91240 cgroup_memory_peak_mb=1188 more_records=0
RESULT subject=dbz-eos measure=snapshot rows=10000000 table_bytes=1011671040 seconds=84.94 rows_per_s=117730 seconds_to_first_record=12.38 seconds_from_registering=76.48 cgroup_memory_peak_mb=1311 more_records=0
RESULT ALL PARTS RAN
```


### All, second run

`sh experiments/debezium-compare/run.sh` (14:36:06–15:07:43, exit code 1). In `kill` of `dbz-eos` one record did not arrive, as in the first run. After this was confirmed by reading the topic separately (below) the waiting consumer was ended, so there is no result line of `kill`, and the `FAIL` line holds the consumer's last line (`ready …`).

```text
RESULT subject=cdc measure=first-start group=stream seconds_to_first_record=2.07 note="an empty table, one row written right after the start; not a measure of its own"
RESULT subject=cdc measure=latency n=200 gap_ms=50 p50_ms=7.5 p95_ms=16.6 max_ms=23.4 from_sending_p50_ms=11.0 from_sending_p95_ms=21.7 from_sending_max_ms=27.2
RESULT subject=cdc measure=idle seconds=30 subject_cpu_ms=20 source_cpu_ms=62 broker_cpu_ms=959 source_wal_bytes=293944
RESULT subject=cdc measure=start seconds=2.60 peak_rss_mb=16 more_records=0
RESULT subject=cdc measure=small rows=50000 seconds=3.03 rows_per_s=16501 seconds_to_first_record=2.61 rows_per_s_after_start=116279 peak_rss_mb=19 more_records=0
RESULT subject=cdc measure=big rows=500000 seconds=4.05 rows_per_s=123456 seconds_to_first_record=3.90 rows_per_s_after_start=344827 peak_rss_mb=26 more_records=0
RESULT subject=cdc measure=snapshot rows=10000000 table_bytes=1011671040 seconds=24.90 rows_per_s=401606 seconds_to_first_record=2.17  peak_rss_mb=93 more_records=0
RESULT subject=cdc measure=first-start group=kill seconds_to_first_record=1.99 note="an empty table, one row written right after the start; not a measure of its own"
RESULT subject=cdc measure=kill transactions=60000 records_per_transaction=3 killed_after_s=27.2 records_readable_before_restart=90140 catch_up_seconds=2.85 records=180001 distinct=180001 expected=180001 missing=0 duplicates=0 twice_c=0 twice_u=0 twice_d=0 twice_t=0 twice_r=0 most_copies=1 distinct_c=60000 distinct_u=60000 distinct_d=60000 distinct_t=0 distinct_r=1 other_records=2 peak_rss_mb=20 load_tps=1298.395810
RESULT subject=dbz measure=first-start group=stream seconds_to_first_record=12.25 note="an empty table, one row written right after the start; not a measure of its own"
RESULT subject=dbz measure=latency n=200 gap_ms=50 p50_ms=486.5 p95_ms=860.3 max_ms=961.0 from_sending_p50_ms=490.5 from_sending_p95_ms=863.9 from_sending_max_ms=963.8
RESULT subject=dbz measure=idle seconds=30 subject_cpu_ms=477 source_cpu_ms=40 broker_cpu_ms=725 source_wal_bytes=952
RESULT subject=dbz measure=start seconds=11.32 cgroup_memory_peak_mb=2051 more_records=0
RESULT subject=dbz measure=small rows=50000 seconds=11.82 rows_per_s=4230 seconds_to_first_record=10.78 rows_per_s_after_start=100000 cgroup_memory_peak_mb=2385 more_records=0
RESULT subject=dbz measure=big rows=500000 seconds=16.18 rows_per_s=30902 seconds_to_first_record=11.93 rows_per_s_after_start=102880 cgroup_memory_peak_mb=2242 more_records=0
RESULT subject=dbz measure=snapshot rows=10000000 table_bytes=1011671040 seconds=72.58 rows_per_s=137779 seconds_to_first_record=12.23 seconds_from_registering=63.68 cgroup_memory_peak_mb=2505 more_records=0
RESULT subject=dbz measure=first-start group=kill seconds_to_first_record=12.38 note="an empty table, one row written right after the start; not a measure of its own"
RESULT subject=dbz measure=kill transactions=60000 records_per_transaction=4 killed_after_s=18.8 records_readable_before_restart=116649 catch_up_seconds=13.16 records=356649 distinct=240001 expected=240001 missing=0 duplicates=116648 twice_c=29163 twice_u=29163 twice_d=29161 twice_t=29161 twice_r=0 most_copies=2 distinct_c=60000 distinct_u=60000 distinct_d=60000 distinct_t=60000 distinct_r=1 other_records=0 cgroup_memory_peak_mb=2466 load_tps=1110.585701
RESULT subject=dbz-tuned measure=first-start group=stream seconds_to_first_record=11.23 note="an empty table, one row written right after the start; not a measure of its own"
RESULT subject=dbz-tuned measure=latency n=200 gap_ms=50 p50_ms=65.7 p95_ms=102.3 max_ms=115.3 from_sending_p50_ms=69.9 from_sending_p95_ms=105.4 from_sending_max_ms=118.8
RESULT subject=dbz-tuned measure=idle seconds=30 subject_cpu_ms=725 source_cpu_ms=53 broker_cpu_ms=739 source_wal_bytes=952
RESULT subject=dbz-tuned measure=start seconds=10.85 cgroup_memory_peak_mb=2055 more_records=0
RESULT subject=dbz-tuned measure=small rows=50000 seconds=11.33 rows_per_s=4413 seconds_to_first_record=10.67 rows_per_s_after_start=104166 cgroup_memory_peak_mb=2488 more_records=0
RESULT subject=dbz-tuned measure=big rows=500000 seconds=13.51 rows_per_s=37009 seconds_to_first_record=11.32 rows_per_s_after_start=187969 cgroup_memory_peak_mb=2246 more_records=0
RESULT subject=dbz-tuned measure=snapshot rows=10000000 table_bytes=1011671040 seconds=37.53 rows_per_s=266453 seconds_to_first_record=11.77 seconds_from_registering=29.01 cgroup_memory_peak_mb=2325 more_records=0
RESULT subject=dbz-tuned measure=first-start group=kill seconds_to_first_record=11.22 note="an empty table, one row written right after the start; not a measure of its own"
RESULT subject=dbz-tuned measure=kill transactions=60000 records_per_transaction=4 killed_after_s=19.0 records_readable_before_restart=120548 catch_up_seconds=12.16 records=360548 distinct=240001 expected=240001 missing=0 duplicates=120547 twice_c=30138 twice_u=30137 twice_d=30136 twice_t=30136 twice_r=0 most_copies=2 distinct_c=60000 distinct_u=60000 distinct_d=60000 distinct_t=60000 distinct_r=1 other_records=0 cgroup_memory_peak_mb=2554 load_tps=1449.287545
RESULT subject=dbz-eos measure=first-start group=stream seconds_to_first_record=12.33 note="an empty table, one row written right after the start; not a measure of its own"
RESULT subject=dbz-eos measure=latency n=200 gap_ms=50 p50_ms=439.2 p95_ms=675.5 max_ms=794.5 from_sending_p50_ms=444.0 from_sending_p95_ms=678.7 from_sending_max_ms=797.9
RESULT subject=dbz-eos measure=idle seconds=30 subject_cpu_ms=846 source_cpu_ms=103 broker_cpu_ms=1163 source_wal_bytes=294000
RESULT subject=dbz-eos measure=start seconds=11.38 cgroup_memory_peak_mb=2347 more_records=0
RESULT subject=dbz-eos measure=small rows=50000 seconds=12.57 rows_per_s=3977 seconds_to_first_record=11.24 rows_per_s_after_start=42016 cgroup_memory_peak_mb=2127 more_records=0
RESULT subject=dbz-eos measure=big rows=500000 seconds=16.97 rows_per_s=29463 seconds_to_first_record=11.58 rows_per_s_after_start=89445 cgroup_memory_peak_mb=2335 more_records=0
RESULT subject=dbz-eos measure=snapshot rows=10000000 table_bytes=1011671040 seconds=82.51 rows_per_s=121197 seconds_to_first_record=12.34 seconds_from_registering=74.17 cgroup_memory_peak_mb=1960 more_records=0
RESULT subject=dbz-eos measure=first-start group=kill seconds_to_first_record=12.99 note="an empty table, one row written right after the start; not a measure of its own"
FAIL  dbz-eos-kill: the records did not come: ready records=119414 distinct=119414 
RESULT SOME PARTS FAILED
```


### The record that did not arrive in the two runs

`cmp.public.items-0` as shown by `kafka-dump-log.sh --print-data-log`, around the place where the worker died, and the line of a second consumer (`dbz-probe tally`) that read it again from the beginning. The tombstone of key 29861 is missing in the first run, that of key 29853 in the second.

```text
# run1, dbz-eos kill (2026-12-26): the records around the worker's kill, from kafka-dump-log of cmp.public.items-0
| offset: 119514 CreateTime=1798259001848 key={"id":29861} op=u
| offset: 119515 CreateTime=1798259001848 key={"id":29864} op=c
| offset: 119516 CreateTime=1798259001848 key={"id":29862} op=u
| offset: 119517 CreateTime=1798259001848 key={"id":29863} op=u
| offset: 119518 CreateTime=1798259001848 key={"id":29861} op=d
| offset: 119519 CreateTime: 1798259001858 endTxnMarker: COMMIT coordinatorEpoch: 0
| offset: 119520 CreateTime=1798259035597 key={"id":29862} op=d
| offset: 119521 CreateTime=1798259035599 keySize=12 value=null (tombstone)
| offset: 119522 CreateTime=1798259035599 key={"id":29864} op=u
| offset: 119523 CreateTime=1798259035599 key={"id":29863} op=d
| offset: 119524 CreateTime=1798259035599 keySize=12 value=null (tombstone)
| offset: 119525 CreateTime=1798259035599 key={"id":29865} op=c
# tombstones of the keys 29860-29865 in the whole partition (value null; the key is printed by --print-data-log)
offset=119511 key={"id":29860} tombstone
offset=119521 key={"id":29862} tombstone
offset=119524 key={"id":29863} tombstone
offset=119529 key={"id":29864} tombstone
offset=119534 key={"id":29865} tombstone
# end offset and transactions
cmp.public.items:0:240134
control records: 134  (no .txnindex file: no aborted transaction)
# a second consumer of committed records, from the beginning (dbz-probe tally ... 240001 5 90):
complete=none records=240000 distinct=240000 expected=240001 missing=1 duplicates=0 twice_c=0 twice_u=0 twice_d=0 twice_t=0 twice_r=0 most_copies=1 distinct_c=60000 distinct_u=60000 distinct_d=60000 distinct_t=59999 distinct_r=1 other_records=0

# run2, dbz-eos kill (2026-12-26): the records around the worker's kill (offsets 119473-119481)
| offset: 119473 CreateTime=1798264767813 key={"id":29855} op=u
| offset: 119474 CreateTime=1798264767813 key={"id":29856} op=u
| offset: 119475 CreateTime=1798264767813 key={"id":29854} op=u
| offset: 119476 CreateTime=1798264767813 key={"id":29853} op=d
| offset: 119477 CreateTime: 1798264767841 endTxnMarker: COMMIT coordinatorEpoch: 0
| offset: 119478 CreateTime=1798264826490 key={"id":29855} op=d
| offset: 119479 CreateTime=1798264826491 key={"id":29855} value=null (tombstone)
| offset: 119480 CreateTime=1798264826491 key={"id":29856} op=d
| offset: 119481 CreateTime=1798264826491 key={"id":29856} value=null (tombstone)
# end offset 240123, control records 123, row records 240000 (no .txnindex file)
# a second consumer of committed records, from the beginning (dbz-probe tally ... 240001 5 60):
complete=none records=240000 distinct=240000 expected=240001 missing=1 duplicates=0 twice_c=0 twice_u=0 twice_d=0 twice_t=0 twice_r=0 most_copies=1 distinct_c=60000 distinct_u=60000 distinct_d=60000 distinct_t=59999 distinct_r=1 other_records=0
# tombstones of the keys 29852-29856:
offset=119467 key={"id":29852} tombstone
offset=119479 key={"id":29855} tombstone
offset=119481 key={"id":29856} tombstone
offset=119484 key={"id":29854} tombstone
```


### The WAL of the idle interval

`KEEP=1 ONLY="cdc latency idle" sh experiments/debezium-compare/run.sh` (15:14:17–15:15:23, exit code 0); then that source was asked `SELECT now(), pg_postmaster_start_time(), pg_current_wal_lsn()` and `last_autoanalyze` of `pg_stat_all_tables`: start of the server 06:14:22 (UTC), automatic ANALYZE of `public.items` 06:14:52, time of the question 06:15:23.

```text
RESULT subject=cdc measure=first-start group=stream seconds_to_first_record=1.64 note="an empty table, one row written right after the start; not a measure of its own"
RESULT subject=cdc measure=latency n=200 gap_ms=50 p50_ms=7.7 p95_ms=15.5 max_ms=21.7 from_sending_p50_ms=10.9 from_sending_p95_ms=20.5 from_sending_max_ms=26.0
RESULT subject=cdc measure=idle seconds=30 subject_cpu_ms=30 source_cpu_ms=76 broker_cpu_ms=894 source_wal_bytes=293944
RESULT ALL PARTS RAN
```


### Backlogs ten times as large

`BUILD=0 SMALL_TX=500000 BIG_ROWS=5000000 ONLY="cdc dbz dbz-tuned dbz-eos start small big" sh experiments/debezium-compare/run.sh` (15:15:23–15:42:49, exit code 0)

```text
RESULT subject=cdc measure=first-start group=stream seconds_to_first_record=2.07 note="an empty table, one row written right after the start; not a measure of its own"
RESULT subject=cdc measure=start seconds=2.16 peak_rss_mb=16 more_records=0
RESULT subject=cdc measure=small rows=500000 seconds=6.49 rows_per_s=77041 seconds_to_first_record=2.64 rows_per_s_after_start=115473 peak_rss_mb=21 more_records=0
RESULT subject=cdc measure=big rows=5000000 seconds=23.64 rows_per_s=211505 seconds_to_first_record=20.14 rows_per_s_after_start=232774 peak_rss_mb=30 more_records=0
RESULT subject=dbz measure=first-start group=stream seconds_to_first_record=12.24 note="an empty table, one row written right after the start; not a measure of its own"
RESULT subject=dbz measure=start seconds=11.30 cgroup_memory_peak_mb=2444 more_records=0
RESULT subject=dbz measure=small rows=500000 seconds=15.36 rows_per_s=32552 seconds_to_first_record=10.91 rows_per_s_after_start=123152 cgroup_memory_peak_mb=2190 more_records=0
RESULT subject=dbz measure=big rows=5000000 seconds=48.98 rows_per_s=102082 seconds_to_first_record=16.64 rows_per_s_after_start=132696 cgroup_memory_peak_mb=2588 more_records=0
RESULT subject=dbz-tuned measure=first-start group=stream seconds_to_first_record=11.56 note="an empty table, one row written right after the start; not a measure of its own"
RESULT subject=dbz-tuned measure=start seconds=11.15 cgroup_memory_peak_mb=2002 more_records=0
RESULT subject=dbz-tuned measure=small rows=500000 seconds=13.61 rows_per_s=36737 seconds_to_first_record=11.14 rows_per_s_after_start=203252 cgroup_memory_peak_mb=2136 more_records=0
RESULT subject=dbz-tuned measure=big rows=5000000 seconds=35.22 rows_per_s=141964 seconds_to_first_record=16.57 rows_per_s_after_start=207727 cgroup_memory_peak_mb=1874 more_records=0
RESULT subject=dbz-eos measure=first-start group=stream seconds_to_first_record=12.30 note="an empty table, one row written right after the start; not a measure of its own"
RESULT subject=dbz-eos measure=start seconds=11.49 cgroup_memory_peak_mb=2440 more_records=0
RESULT subject=dbz-eos measure=small rows=500000 seconds=16.86 rows_per_s=29655 seconds_to_first_record=11.26 rows_per_s_after_start=93109 cgroup_memory_peak_mb=2597 more_records=0
RESULT subject=dbz-eos measure=big rows=5000000 seconds=56.39 rows_per_s=88668 seconds_to_first_record=17.91 rows_per_s_after_start=111358 cgroup_memory_peak_mb=2261 more_records=0
RESULT ALL PARTS RAN
```


### The kill with exactly-once, three more times

`BUILD=0 ONLY="dbz-eos kill" sh experiments/debezium-compare/run.sh` three times (15:42:49–15:49:02; exit codes 0, 0, 1)

```text
RESULT subject=dbz-eos measure=first-start group=kill seconds_to_first_record=12.52 note="an empty table, one row written right after the start; not a measure of its own"
RESULT subject=dbz-eos measure=kill transactions=60000 records_per_transaction=4 killed_after_s=31.3 records_readable_before_restart=120280 catch_up_seconds=13.41 records=240001 distinct=240001 expected=240001 missing=0 duplicates=0 twice_c=0 twice_u=0 twice_d=0 twice_t=0 twice_r=0 most_copies=1 distinct_c=60000 distinct_u=60000 distinct_d=60000 distinct_t=60000 distinct_r=1 other_records=0 cgroup_memory_peak_mb=2224 load_tps=1206.229548
RESULT ALL PARTS RAN
RESULT subject=dbz-eos measure=first-start group=kill seconds_to_first_record=12.23 note="an empty table, one row written right after the start; not a measure of its own"
RESULT subject=dbz-eos measure=kill transactions=60000 records_per_transaction=4 killed_after_s=31.5 records_readable_before_restart=119803 catch_up_seconds=13.27 records=240001 distinct=240001 expected=240001 missing=0 duplicates=0 twice_c=0 twice_u=0 twice_d=0 twice_t=0 twice_r=0 most_copies=1 distinct_c=60000 distinct_u=60000 distinct_d=60000 distinct_t=60000 distinct_r=1 other_records=0 cgroup_memory_peak_mb=2628 load_tps=1033.935896
RESULT ALL PARTS RAN
RESULT subject=dbz-eos measure=first-start group=kill seconds_to_first_record=12.12 note="an empty table, one row written right after the start; not a measure of its own"
RESULT subject=dbz-eos measure=kill transactions=60000 records_per_transaction=4 killed_after_s=23.4 records_readable_before_restart=116679 catch_up_seconds=none records=240000 distinct=240000 expected=240001 missing=1 duplicates=0 twice_c=0 twice_u=0 twice_d=0 twice_t=0 twice_r=0 most_copies=1 distinct_c=60000 distinct_u=60000 distinct_d=60000 distinct_t=59999 distinct_r=1 other_records=0 cgroup_memory_peak_mb=2414 load_tps=840.787369
FAIL  dbz-eos-kill: 1 of the expected records did not come
RESULT SOME PARTS FAILED
```


### The kill with exactly-once, without tombstones

`BUILD=0 DBZ_SETTINGS="tombstones.on.delete=false" ONLY="dbz-eos kill" sh experiments/debezium-compare/run.sh` three times (15:49:02–15:54:03; all with exit code 0)

```text
RESULT subject=dbz-eos measure=first-start group=kill seconds_to_first_record=12.20 note="an empty table, one row written right after the start; not a measure of its own"
RESULT subject=dbz-eos measure=kill transactions=60000 records_per_transaction=3 killed_after_s=20.2 records_readable_before_restart=87494 catch_up_seconds=13.05 records=180001 distinct=180001 expected=180001 missing=0 duplicates=0 twice_c=0 twice_u=0 twice_d=0 twice_t=0 twice_r=0 most_copies=1 distinct_c=60000 distinct_u=60000 distinct_d=60000 distinct_t=0 distinct_r=1 other_records=0 cgroup_memory_peak_mb=2376 load_tps=1568.136921
RESULT ALL PARTS RAN
RESULT subject=dbz-eos measure=first-start group=kill seconds_to_first_record=12.35 note="an empty table, one row written right after the start; not a measure of its own"
RESULT subject=dbz-eos measure=kill transactions=60000 records_per_transaction=3 killed_after_s=22.9 records_readable_before_restart=88604 catch_up_seconds=12.96 records=180001 distinct=180001 expected=180001 missing=0 duplicates=0 twice_c=0 twice_u=0 twice_d=0 twice_t=0 twice_r=0 most_copies=1 distinct_c=60000 distinct_u=60000 distinct_d=60000 distinct_t=0 distinct_r=1 other_records=0 cgroup_memory_peak_mb=1991 load_tps=901.024528
RESULT ALL PARTS RAN
RESULT subject=dbz-eos measure=first-start group=kill seconds_to_first_record=12.19 note="an empty table, one row written right after the start; not a measure of its own"
RESULT subject=dbz-eos measure=kill transactions=60000 records_per_transaction=3 killed_after_s=23.5 records_readable_before_restart=89294 catch_up_seconds=13.13 records=180001 distinct=180001 expected=180001 missing=0 duplicates=0 twice_c=0 twice_u=0 twice_d=0 twice_t=0 twice_r=0 most_copies=1 distinct_c=60000 distinct_u=60000 distinct_d=60000 distinct_t=0 distinct_r=1 other_records=0 cgroup_memory_peak_mb=2512 load_tps=1159.948532
RESULT ALL PARTS RAN
```


## Step 8: measurements for the questions judged again (`experiments/v09-rejudge/run.sh`)

`KEEP_LOGS=1 sh experiments/v09-rejudge/run.sh` (2026-12-26 15:07:43–15:13:50, exit code 0; release build, PostgreSQL sink, default settings)

```text
RESULT conditions postgres=17.12 sink=postgresql commit=87ca2a7 host="Darwin arm64, 14 CPUs" settings=default
RESULT big rows=1000000 write_seconds=0.89 first_row_after_commit_s=0.57 stored_after_commit_s=10.64 pipeline_peak_rss_mb=17 source_spill_txns=1 source_spill_count=3 source_spill_mb=160 logical_decoding_work_mem=64MB table_mb=57
RESULT big rows=5000000 write_seconds=4.61 first_row_after_commit_s=1.16 stored_after_commit_s=50.52 pipeline_peak_rss_mb=17 source_spill_txns=1 source_spill_count=13 source_spill_mb=801 logical_decoding_work_mem=64MB table_mb=287
RESULT snapshot rows=10000000 write_tps=500 snapshot_seconds=110.2 written_meanwhile=54814 slot_wal_at_end_mb=11.0 caught_up_after_s=0.9 table_mb=577
RESULT snapshot rows=10000000 write_tps=2000 snapshot_seconds=119.8 written_meanwhile=240052 slot_wal_at_end_mb=47.6 caught_up_after_s=5.3 table_mb=589
DONE
```

## Step 8: the runs for each version

`make versions` (2026-12-26 15:54–18:49, inside `caffeinate -i`; exit code 0; the code of commit `87ca2a7`)

```text
PASS  PostgreSQL 15 verifier-check (52 s): ALL PASS
PASS  PostgreSQL 15 verify (638 s): ALL PASS: 4 msg 6 5 stop 3 9 match one 8 7 hang quiet multi ddl load i7
PASS  PostgreSQL 15 faults (482 s): ALL PASS: crash servers down net
PASS  PostgreSQL 15 snapshot (265 s): ALL PASS: rows never ddl wait load i7 crash again
PASS  PostgreSQL 15 ops (600 s): ALL PASS: config names metrics status idle kafka online tls ktls
PASS  PostgreSQL 16 verifier-check (44 s): ALL PASS
PASS  PostgreSQL 16 verify (621 s): ALL PASS: 4 msg 6 5 stop 3 9 match one 8 7 hang quiet multi ddl load i7
PASS  PostgreSQL 16 faults (524 s): ALL PASS: crash servers down net
PASS  PostgreSQL 16 snapshot (279 s): ALL PASS: rows never ddl wait load i7 crash again
PASS  PostgreSQL 16 ops (555 s): ALL PASS: config names metrics status idle kafka online tls ktls
PASS  PostgreSQL 17 verifier-check (50 s): ALL PASS
PASS  PostgreSQL 17 verify (633 s): ALL PASS: 4 msg 6 5 stop 3 9 match one 8 7 hang quiet multi ddl load i7
PASS  PostgreSQL 17 faults (506 s): ALL PASS: crash servers down net
PASS  PostgreSQL 17 snapshot (268 s): ALL PASS: rows never ddl wait load i7 crash again
PASS  PostgreSQL 17 ops (539 s): ALL PASS: config names metrics status idle kafka online tls ktls
PASS  PostgreSQL 18 verifier-check (47 s): ALL PASS
PASS  PostgreSQL 18 verify (632 s): ALL PASS: 4 msg 6 5 stop 3 9 match one 8 7 hang quiet multi ddl load i7
PASS  PostgreSQL 18 faults (507 s): ALL PASS: crash servers down net
PASS  PostgreSQL 18 snapshot (277 s): ALL PASS: rows never ddl wait load i7 crash again
PASS  PostgreSQL 18 ops (554 s): ALL PASS: config names metrics status idle kafka online tls ktls
PASS  PostgreSQL 19 verifier-check (48 s): ALL PASS
PASS  PostgreSQL 19 verify (635 s): ALL PASS: 4 msg 6 5 stop 3 9 match one 8 7 hang quiet multi ddl load i7
PASS  PostgreSQL 19 faults (499 s): ALL PASS: crash servers down net
PASS  PostgreSQL 19 snapshot (274 s): ALL PASS: rows never ddl wait load i7 crash again
PASS  PostgreSQL 19 ops (642 s): ALL PASS: config names metrics status idle kafka online tls ktls
```

`PG_VERSION=15 make disk-full` (exit code 0)

```text
PASS  slot: nobody read the slot; `cdc status --max-lag-bytes 8000000` warned after 4 transactions, the server invalidated the slot (max_slot_wal_keep_size=32MB) after 18, and the pipeline refuses to run (exit code 1)
PASS  wal: nobody read the slot; `cdc status --max-lag-bytes 16000000` warned after 8 transactions; after 25 the source's disk was full (9 MB free): PANIC:  could not write to file "pg_wal/xlogtemp.276": No space left on device; the server ended (`cdc status` then: exit code 2); a pipeline started then tried 5 times and did not end; after space was made and the server was started again it stored everything, and the WAL the source keeps for the slot went from 54 MB to 0 MB
PASS  state tables=4 source_rows=130000 events=130000 rebuilt_rows=130000 missing=0 extra=0 different=0
PASS  sink: after 15 transactions the sink's /disk was full (0 MB free); the sink's server did not end; the pipeline started again 6 times and did not end: 6x sink stopped: db error: ERROR: could not extend file "base/N/N": No space left on device; the source kept up to 6 MB of WAL for it; after space was made it stored everything
PASS  state tables=4 source_rows=90000 events=90000 rebuilt_rows=90000 missing=0 extra=0 different=0
PASS  sinkdata: after 13 transactions the sink's /disk was full (0 MB free); the sink's server did not end; the pipeline started again 5 times and did not end: 5x sink stopped: db error: ERROR: could not extend file "base/N/N": No space left on device; the source kept up to 6 MB of WAL for it; after space was made it stored everything
PASS  state tables=4 source_rows=80000 events=80000 rebuilt_rows=80000 missing=0 extra=0 different=0
PASS  sinkdata: the sink's server reported the full disk to the pipeline (SQLSTATE 53100) and went on
PASS  sinkwal: after 20 transactions the sink's /wal was full (0 MB free); the sink's server ended; the pipeline started again 6 times and did not end: 5x connection closed;1x sink stopped: connection closed; the source kept up to 6 MB of WAL for it; after space was made and the server was started again it stored everything
PASS  state tables=4 source_rows=115000 events=115000 rebuilt_rows=115000 missing=0 extra=0 different=0
PASS  sinkwal: the sink's server ended when it could not write its WAL; the pipeline tried again until the server was started
PASS  broker: after 11 transactions the broker's disk was full (0 MB free); the broker ended; the pipeline started again 4 times and did not end: 3x asking for a topic: Meta data fetch error: BrokerTransportFailure (Local: Broker transport failure) [Some(BrokerTransportFailure)];1x sink stopped: the sink did not answer `commit` within N s; the source kept up to 4 MB of WAL for it; after space was made and the broker was started again it stored everything
PASS  kafka topics=4 partitions=4 records=65000 events=65000 schemas=1 position=0/3443B48 uncommitted=675 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  state tables=4 source_rows=65000 events=65000 rebuilt_rows=65000 missing=0 extra=0 different=0
ALL PASS: slot wal sink sinkdata sinkwal broker
```

`PG_VERSION=19 make disk-full` (exit code 0)

```text
PASS  slot: nobody read the slot; `cdc status --max-lag-bytes 8000000` warned after 4 transactions, the server invalidated the slot (max_slot_wal_keep_size=32MB) after 17, and the pipeline refuses to run (exit code 1)
PASS  wal: nobody read the slot; `cdc status --max-lag-bytes 16000000` warned after 8 transactions; after 24 the source's disk was full (10 MB free): PANIC:  could not write to file "pg_wal/xlogtemp.274": No space left on device; the server ended (`cdc status` then: exit code 2); a pipeline started then tried 5 times and did not end; after space was made and the server was started again it stored everything, and the WAL the source keeps for the slot went from 52 MB to 0 MB
PASS  state tables=4 source_rows=125000 events=125000 rebuilt_rows=125000 missing=0 extra=0 different=0
PASS  sink: after 15 transactions the sink's /disk was full (0 MB free); the sink's server did not end; the pipeline started again 6 times and did not end: 5x sink stopped: db error: ERROR: could not extend file "base/N/N_vm": No space left on device;1x sink stopped: db error: ERROR: could not extend file "base/N/N": No space left on device; the source kept up to 6 MB of WAL for it; after space was made it stored everything
PASS  state tables=4 source_rows=90000 events=90000 rebuilt_rows=90000 missing=0 extra=0 different=0
PASS  sinkdata: after 14 transactions the sink's /disk was full (0 MB free); the sink's server did not end; the pipeline started again 6 times and did not end: 5x sink stopped: db error: ERROR: could not extend file "base/N/N_vm": No space left on device;1x sink stopped: db error: ERROR: could not extend file "base/N/N": No space left on device; the source kept up to 6 MB of WAL for it; after space was made it stored everything
PASS  state tables=4 source_rows=85000 events=85000 rebuilt_rows=85000 missing=0 extra=0 different=0
PASS  sinkdata: the sink's server reported the full disk to the pipeline (SQLSTATE 53100) and went on
PASS  sinkwal: after 19 transactions the sink's /wal was full (0 MB free); the sink's server ended; the pipeline started again 6 times and did not end: 5x connection closed;1x sink stopped: connection closed; the source kept up to 6 MB of WAL for it; after space was made and the server was started again it stored everything
PASS  state tables=4 source_rows=110000 events=110000 rebuilt_rows=110000 missing=0 extra=0 different=0
PASS  sinkwal: the sink's server ended when it could not write its WAL; the pipeline tried again until the server was started
PASS  broker: after 11 transactions the broker's disk was full (0 MB free); the broker ended; the pipeline started again 4 times and did not end: 3x asking for a topic: Meta data fetch error: BrokerTransportFailure (Local: Broker transport failure) [Some(BrokerTransportFailure)];1x sink stopped: the sink did not answer `commit` within N s; the source kept up to 4 MB of WAL for it; after space was made and the broker was started again it stored everything
PASS  kafka topics=4 partitions=4 records=65000 events=65000 schemas=1 position=0/36D92E8 uncommitted=704 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  state tables=4 source_rows=65000 events=65000 rebuilt_rows=65000 missing=0 extra=0 different=0
ALL PASS: slot wal sink sinkdata sinkwal broker
```

## Step 6: the 72-hour run (stopped, moved to Phase 10)

`BIN=target/soak-bin HOURS=72 sh scripts/soak.sh` (inside `caffeinate -i`; the binaries are the debug build of commit `87ca2a7`). Started 2026-12-26 18:59:52 and ended from outside at 23:01: not because of a failure, but because it is a run that would have to be repeated when the code changes in Phase 10, so it was moved to the end of Phase 10 (`dev-log-v0.9.md`). The tenth cycle was ended while it was running and does not count. The whole record up to that point (`target/soak/results`):

```
2026-12-26 18:59:52 START hours=72 epoch=6 hard=2 gap=60 load_tx=4000 passed=0 seconds=0
2026-12-26 19:17:33 RESOURCE cycle=1 epoch=1 kind=hard a_rss_mb=22 a_fds=17 a_age_s=954 b_rss_mb=22 b_fds=38 b_age_s=949 slot_a_mb=0 slot_b_mb=0 source_mb=280 sink_mb=465 brokers_mb=508 events_a=236336 topics=31 a_restarts=9 b_restarts=6 a_rows=218713 b_rows=217528
2026-12-26 19:20:29 CYCLE cycle=1 epoch=1 kind=hard seconds=1237 runs=2 online=4 unmade=0 events=a state_a=190959/236336 state_b=190959/236336 kafka_records=427008 duplicated=0 position_back=0 journal_committed=25218 journal_unknown=0 PASS
2026-12-26 19:37:13 RESOURCE cycle=2 epoch=1 kind=hard a_rss_mb=22 a_fds=17 a_age_s=942 b_rss_mb=20 b_fds=39 b_age_s=937 slot_a_mb=0 slot_b_mb=0 source_mb=352 sink_mb=1470 brokers_mb=1308 events_a=655391 topics=47 a_restarts=8 b_restarts=6 a_rows=215980 b_rows=215358
2026-12-26 19:42:38 CYCLE cycle=2 epoch=1 kind=hard seconds=1329 runs=2 online=4 unmade=0 events=b state_a=382997/655391 state_b=382997/655991 kafka_records=1036050 duplicated=0 position_back=0 journal_committed=25071 journal_unknown=0 PASS
2026-12-26 19:59:46 RESOURCE cycle=3 epoch=1 kind=steady a_rss_mb=18 a_fds=17 a_age_s=1189 b_rss_mb=21 b_fds=38 b_age_s=1189 slot_a_mb=0 slot_b_mb=0 source_mb=439 sink_mb=1943 brokers_mb=2368 events_a=1255993 topics=63 a_restarts=8 b_restarts=5 a_rows=231279 b_rows=230279
2026-12-26 20:03:39 CYCLE cycle=3 epoch=1 kind=steady seconds=1261 runs=2 online=4 unmade=0 events=a state_a=573326/1255993 state_b=573326/1257193 kafka_records=1262881 duplicated=0 position_back=0 journal_committed=25094 journal_unknown=0 PASS
2026-12-26 20:28:58 RESOURCE cycle=4 epoch=1 kind=steady a_rss_mb=19 a_fds=17 a_age_s=2941 b_rss_mb=21 b_fds=38 b_age_s=2941 slot_a_mb=0 slot_b_mb=0 source_mb=637 sink_mb=2617 brokers_mb=3124 events_a=1600607 topics=87 a_restarts=16 b_restarts=10 a_rows=575893 b_rows=574893
2026-12-26 20:34:12 CYCLE cycle=4 epoch=1 kind=steady seconds=1832 runs=3 online=4 unmade=0 events=b state_a=850089/1600607 state_b=850089/1601807 kafka_records=1610491 duplicated=0 position_back=0 journal_committed=37775 journal_unknown=0 PASS
2026-12-26 20:59:51 RESOURCE cycle=5 epoch=1 kind=steady a_rss_mb=18 a_fds=17 a_age_s=4794 b_rss_mb=19 b_fds=39 b_age_s=4794 slot_a_mb=0 slot_b_mb=0 source_mb=728 sink_mb=2852 brokers_mb=3838 events_a=1937079 topics=111 a_restarts=24 b_restarts=15 a_rows=912365 b_rows=911365
2026-12-26 21:06:42 CYCLE cycle=5 epoch=1 kind=steady seconds=1950 runs=3 online=4 unmade=0 events=a state_a=1118696/1937079 state_b=1118696/1938279 kafka_records=1949995 duplicated=0 position_back=0 journal_committed=37725 journal_unknown=0 PASS
2026-12-26 21:32:10 RESOURCE cycle=6 epoch=1 kind=steady a_rss_mb=17 a_fds=17 a_age_s=6732 b_rss_mb=19 b_fds=38 b_age_s=6732 slot_a_mb=0 slot_b_mb=0 source_mb=826 sink_mb=4005 brokers_mb=4591 events_a=2276162 topics=135 a_restarts=34 b_restarts=20 a_rows=1251448 b_rows=1250448
2026-12-26 21:40:39 CYCLE cycle=6 epoch=1 kind=steady seconds=2037 runs=3 online=4 unmade=0 events=b state_a=1389271/2276162 state_b=1389271/2277362 kafka_records=2292170 duplicated=0 position_back=0 journal_committed=37937 journal_unknown=0 PASS
2026-12-26 21:58:26 RESOURCE cycle=7 epoch=2 kind=hard a_rss_mb=22 a_fds=17 a_age_s=958 b_rss_mb=27 b_fds=40 b_age_s=952 slot_a_mb=0 slot_b_mb=0 source_mb=262 sink_mb=452 brokers_mb=489 events_a=220661 topics=31 a_restarts=8 b_restarts=5 a_rows=203086 b_rows=202096
2026-12-26 22:01:16 CYCLE cycle=7 epoch=2 kind=hard seconds=1237 runs=2 online=4 unmade=0 events=a state_a=175218/220661 state_b=175218/220661 kafka_records=396295 duplicated=0 position_back=0 journal_committed=25059 journal_unknown=0 PASS
2026-12-26 22:18:10 RESOURCE cycle=8 epoch=2 kind=hard a_rss_mb=19 a_fds=17 a_age_s=952 b_rss_mb=21 b_fds=38 b_age_s=947 slot_a_mb=0 slot_b_mb=0 source_mb=352 sink_mb=1387 brokers_mb=1282 events_a=630695 topics=47 a_restarts=8 b_restarts=5 a_rows=220765 b_rows=219423
2026-12-26 22:23:35 CYCLE cycle=8 epoch=2 kind=hard seconds=1339 runs=2 online=4 unmade=0 events=b state_a=373078/630695 state_b=373078/631295 kafka_records=1002597 duplicated=0 position_back=0 journal_committed=25235 journal_unknown=0 PASS
2026-12-26 22:40:27 RESOURCE cycle=9 epoch=2 kind=steady a_rss_mb=19 a_fds=17 a_age_s=1174 b_rss_mb=20 b_fds=38 b_age_s=1174 slot_a_mb=4 slot_b_mb=4 source_mb=456 sink_mb=1888 brokers_mb=2347 events_a=1224724 topics=63 a_restarts=8 b_restarts=5 a_rows=233885 b_rows=232885
2026-12-26 22:44:17 CYCLE cycle=9 epoch=2 kind=steady seconds=1242 runs=2 online=4 unmade=0 events=a state_a=566180/1224724 state_b=566180/1225924 kafka_records=1232028 duplicated=0 position_back=0 journal_committed=25202 journal_unknown=0 PASS
```

In total: 9 cycles passed, 13,464 seconds (5.2% of 72 hours), `duplicated=0 position_back=0 journal_unknown=0 unmade=0` in every cycle, 0 lines `INTERRUPTED` and `NOTE`. This record is not a verdict on the 72 hours.

## The fix of the start check: `make kafka-cluster ONLY=unsettled` (2026-12-27)

The binaries of before the fix (`BIN=target/old-bin ONLY=unsettled sh scripts/kafka-cluster.sh`; only `apps/cdc/src/kafka.rs` as before the fix). Failed (as expected):

```
PASS  start: three brokers, the topics of the sink with three replicas; the pipeline stores the load
FAIL  unsettled: the pipeline ended while the commit could not be read: 2026-12-27 00:12:00.270 ERROR cdc: replication slot unsettled_slot is at 0/1EB9540, ahead of the sink checkpoint 0/1BFAB10: changes between the two were confirmed without being stored and may be missing
```

The fixed binaries (`ONLY=unsettled sh scripts/kafka-cluster.sh`). Passed:

```
PASS  start: three brokers, the topics of the sink with three replicas; the pipeline stores the load
PASS  unsettled: a commit the brokers had accepted and not made readable (the sink read 0/1C00D88, the slot was at 0/1EB7450): the second pipeline waited (5 starts given up) and went on from 0/1EB7450 when the markers were written
PASS  load: 5 runs; the pipeline restarted 0 times
PASS  kafka topics=47 partitions=135 records=20037 events=19829 schemas=137 position=0/278F760 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  state tables=44 source_rows=15922 events=19829 rebuilt_rows=15922 missing=0 extra=0 different=0
PASS  events from=0/19999D0 upto=0/278F760 reference_transactions=2378 reference_events=19829 sink_transactions=2378 sink_events=19829 missing=0 extra=0 different=0 misordered=0 before_snapshot=0
PASS  journal transactions=2768 committed=2378 rolled_back=390 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0
PASS  schemas tables=44 versions=137 events=19829 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
```

All parts (`BIN=target/cluster-bin KILLS=1 ROLLS=1 sh scripts/kafka-cluster.sh`, the fixed binaries, exit code 0):

```
PASS  start: three brokers, the topics of the sink with three replicas; the pipeline stores the load
PASS  leader: the leader of a partition of cluster.public.orders killed and started again 1 times (nodes 3); the pipeline started again 1 times: 1x sink stopped: the sink did not answer `commit` within N s attempt=N
PASS  coordinator: the coordinator of the pipeline's transactions killed and started again 1 times (nodes 2); the pipeline started again 1 times: 1x sink stopped: creating a topic: Admin operation error: OperationTimedOut (Local: Timed out) [None] attempt=N
PASS  two: two of three brokers down for 45 s (the sink was at 0/2D5E358); the pipeline started again 3 times meanwhile and went on when they were back: 3x asking for the end of a partition: Meta data fetch error: OperationTimedOut (Local: Timed out) [Some(OperationTimedOut)] attempt=N;1x sink stopped: the sink did not answer `commit` within N s attempt=N;1x asking for the end of a partition: Meta data fetch error: DestroyBroker (Local: Broker handle destroyed without termination) [Some(DestroyBr
PASS  two, after the survivor was restarted: two of three brokers down for 45 s (the sink was at 0/356FB60); the pipeline started again 1 times meanwhile and went on when they were back: 1x sink stopped: committing: Timed out waiting for operation to finish, retry call to resume [_TIMED_OUT fatal=false retriable=true requires_ab;1x asking for the end of a partition: Meta data fetch error: OperationTimedOut (Local: Timed out) [Some(OperationTimedOut)] attempt=N
PASS  minisr: with min.insync.replicas=3 and node 1 down the pipeline started again 1 times (the sink was at 0/4771FE0) and went on when the node was back: 1x sink stopped: the sink did not answer `commit` within N s attempt=N;1x opening the sink: Failed to initialize Producer ID: Broker: Producer attempted to update a transaction while another concurrent operation on
PASS  unsettled: a commit the brokers had accepted and not made readable (the sink read 0/5378FB8, the slot was at 0/55E3130): the second pipeline waited (5 starts given up) and went on from 0/55E3130 when the markers were written
PASS  rolling: each broker stopped and started in turn, 1 times; the pipeline started again 2 times: 1x sink stopped: creating a topic: cluster.public.load_rN_sN: InvalidReplicationFactor (Broker: Invalid replication factor): N replicas need th;1x sink stopped: creating a topic: cluster.public.load_rN_sN_log: InvalidReplicationFactor (Broker: Invalid replication factor): N replicas nee
PASS  load: 29 runs; the pipeline restarted 13 times
PASS  kafka topics=241 partitions=717 records=122085 events=121027 schemas=819 position=0/64A21C8 uncommitted=826 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  state tables=238 source_rows=98358 events=121027 rebuilt_rows=98358 missing=0 extra=0 different=0
PASS  events from=0/19999D0 upto=0/64A21C8 reference_transactions=13676 reference_events=121027 sink_transactions=13676 sink_events=121027 missing=0 extra=0 different=0 misordered=0 before_snapshot=0
PASS  journal transactions=15978 committed=13674 rolled_back=2304 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0
PASS  schemas tables=238 versions=819 events=121027 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  snapshot: 238 tables asked for again and read with node 3 killed meanwhile (all read before the kill: no; 2 restarts of the pipeline)
PASS  kafka topics=241 partitions=717 records=421873 events=419863 schemas=819 position=0/7A6DF68 uncommitted=826 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  snapshot tables=238 done=238 reads=198359 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  state tables=238 source_rows=198360 events=419863 rebuilt_rows=198360 missing=0 extra=0 different=0
```

After the fix itself was fixed (`inspect` reads the position again). `make kafka-faults ONLY=snapshot BIG_ROWS=100000`, exit code 0:

```
PASS  load: 1 runs, 0 reconnects of its sessions, 0 transactions with unknown outcome; the pipeline restarted 0 times
PASS  kafka topics=15 partitions=39 records=3499 events=3469 schemas=28 position=0/1BD2CE0 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  state tables=12 source_rows=2633 events=3469 rebuilt_rows=2633 missing=0 extra=0 different=0
PASS  events from=0/19999D0 upto=0/1BD2CE0 reference_transactions=493 reference_events=3469 sink_transactions=493 sink_events=3469 missing=0 extra=0 different=0 misordered=0 before_snapshot=0
PASS  journal transactions=563 committed=493 rolled_back=70 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0
PASS  schemas tables=12 versions=28 events=3469 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  snapshot: 12 tables asked for again while the pipeline committed (the request opened the sink 3 time(s)); the pipeline killed and the broker restarted while they were read at 100 kB/s (1 snapshots of a table given up, 0 restarts of the pipeline after the broker's)
PASS  kafka topics=15 partitions=39 records=206442 events=206362 schemas=28 position=0/2CB7640 uncommitted=1011 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  snapshot tables=12 done=12 reads=102805 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  state tables=12 source_rows=102805 events=206362 rebuilt_rows=102805 missing=0 extra=0 different=0
```

`ONLY=unsettled sh scripts/kafka-cluster.sh`, exit code 0:

```
PASS  start: three brokers, the topics of the sink with three replicas; the pipeline stores the load
PASS  unsettled: a commit the brokers had accepted and not made readable (the sink read 0/1BF8830, the slot was at 0/1EC2F30): the second pipeline waited (3 starts given up) and went on from 0/1EC2F30 when the markers were written
PASS  load: 5 runs; the pipeline restarted 0 times
PASS  kafka topics=47 partitions=135 records=20032 events=19824 schemas=137 position=0/2787880 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  state tables=44 source_rows=15922 events=19824 rebuilt_rows=15922 missing=0 extra=0 different=0
PASS  events from=0/19999D0 upto=0/2787880 reference_transactions=2378 reference_events=19824 sink_transactions=2378 sink_events=19824 missing=0 extra=0 different=0 misordered=0 before_snapshot=0
PASS  journal transactions=2768 committed=2378 rolled_back=390 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0
PASS  schemas tables=44 versions=137 events=19824 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
```

All parts with the same binaries. `make kafka-faults BIG_ROWS=100000`, exit code 0:

```
PASS  crash: the pipeline died at four points and by a signal, and went on each time
PASS  servers: walsender ended, source restarted with 1 transactions open, broker restarted (0 restarts of the pipeline) and killed (0); 2 restarts so far
PASS  down: broker unreachable for 60 s, the pipeline stayed and went on afterwards (3 restarts meanwhile)
PASS  net source: silent both ways, one way each, 300 ms late, 20 kB/s, reset; 9 restarts so far
PASS  net sink: silent both ways, one way each, 300 ms late, 20 kB/s, reset; 12 restarts so far
PASS  two: a second pipeline opened the sink of a pipeline that was frozen; when that one woke up it ended as superseded (exit code 1), and the second went on
PASS  big: 100000 rows in one transaction while the broker was frozen for 40 s; stored 48 s after the transaction, 3 restarts; peak RSS 93 MB while frozen, 94 MB in all
PASS  load: 29 runs, 4 reconnects of its sessions, 0 transactions with unknown outcome; the pipeline restarted 16 times
PASS  kafka topics=239 partitions=711 records=222064 events=221006 schemas=817 position=0/7693A90 uncommitted=404 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  state tables=236 source_rows=198360 events=221006 rebuilt_rows=198360 missing=0 extra=0 different=0
PASS  events from=0/19999D0 upto=0/7693A90 reference_transactions=13673 reference_events=221006 sink_transactions=13673 sink_events=221006 missing=0 extra=0 different=0 misordered=0 before_snapshot=0
PASS  journal transactions=15978 committed=13672 rolled_back=2306 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0
PASS  schemas tables=236 versions=817 events=221006 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  snapshot: 236 tables asked for again while the pipeline committed (the request opened the sink 2 time(s)); the pipeline killed and the broker restarted while they were read at 100 kB/s (1 snapshots of a table given up, 0 restarts of the pipeline after the broker's)
PASS  kafka topics=239 partitions=711 records=622072 events=620068 schemas=817 position=0/8A44D10 uncommitted=560 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  snapshot tables=236 done=236 reads=298513 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  state tables=236 source_rows=298513 events=620068 rebuilt_rows=298513 missing=0 extra=0 different=0
ALL PASS: crash servers down net two big snapshot
```

`make kafka-sink`, exit code 0:

```
PASS  contract: 11 scenarios on the broker: commit, what is not committed, a position that moved, one writer, a transaction open for too long, schema versions, partitions and TRUNCATE, a sink that was not set up, a record that is too large, two tables for one topic, the record of snapshots
PASS  new: rounds=20 refused=0 written=5220 read=5220 missing=0 missing_first_of_topic=0; topics of 64 partitions created inside the transaction that wrote to them, the broker on 0.25 CPU; it turned down 3826 requests for a partition it had not opened yet, and the client assumed nothing
PASS  setup: two compacted topics and the first position record at the slot's position 0/1999998; a second setup changes nothing; a sink that was not set up, a prefix with a dot and a broker that does not answer (5 s) are refused
PASS  events: 46 events of three tables in topics of 3 partitions; no key and partition 0 for identity FULL; 30 keys in the partitions Kafka's Java client chooses; a changed key is one event under the old key; order within each partition; TRUNCATE once in every partition; a changed schema is version 2, once
PASS  crash: the pipeline ended at each of the four points and the next run went on: 28 events are read, none twice; before the commit none of them was read, after it all; the 6 events of the commit that was interrupted are in the log twice for a consumer that does not ask for committed records; the verifier refuses to read while that transaction is open
PASS  crash: kafka topics=5 partitions=9 records=28 events=28 schemas=2 position=0/19E9118 uncommitted=7 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  batch: 40 waiting source transactions of 25 rows were 40 Kafka transactions with CDC_BATCH_ROWS=1 and 1 with the default of 1000; 4000 events are read, none twice; a limit of 0 is refused
PASS  one: a pipeline whose sink another pipeline opened ended as superseded at its next commit, at its next idle advance, and at its restart before opening the sink; it did not start again and did not write the position record; the next pipeline went on and no event is read twice
PASS  multi: 4 rows of 26 typed columns; a transaction over three kinds of identity in order (orders UPDATE, order_items UPDATE, order_items UPDATE, accounts UPDATE, accounts UPDATE, order_items DELETE, accounts DELETE); TRUNCATE of two published tables as two events, each in every partition
PASS  multi: kafka topics=7 partitions=15 records=27 events=21 schemas=4 position=0/19A1838 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  multi: events from=0/199C328 upto=0/19A1838 reference_transactions=5 reference_events=21 sink_transactions=5 sink_events=21 missing=0 extra=0 different=0 misordered=0 before_snapshot=0
PASS  multi: state tables=4 source_rows=2 events=21 rebuilt_rows=2 missing=0 extra=0 different=0; schemas tables=4 versions=4 events=21 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  load (1 partition(s)): load seed=1 run=1 sessions=6 transactions=1800 committed=1544 rolled_back=256 failed=29 unknown=0 reconnects=0 ddl=55 seconds=8.6
PASS  load (1 partition(s)): kafka topics=19 partitions=19 records=186797 events=186797 schemas=71 position=0/44C2F58 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  load (1 partition(s)): state tables=16 source_rows=184303 events=186797 rebuilt_rows=184303 missing=0 extra=0 different=0
PASS  load (1 partition(s)): events from=0/19999D0 upto=0/44C2F58 reference_transactions=1418 reference_events=186797 sink_transactions=1418 sink_events=186797 missing=0 extra=0 different=0 misordered=0 before_snapshot=0
PASS  load (1 partition(s)): journal transactions=1674 committed=1418 rolled_back=256 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0
PASS  load (1 partition(s)): 13 not delivered, 66 changed keys, 45 TRUNCATE, 16 tables; schemas tables=16 versions=71 events=186797 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  load (3 partition(s)): load seed=1 run=1 sessions=6 transactions=1800 committed=1555 rolled_back=245 failed=18 unknown=0 reconnects=0 ddl=55 seconds=8.9
PASS  load (3 partition(s)): kafka topics=19 partitions=51 records=186790 events=186700 schemas=71 position=0/455CF48 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  load (3 partition(s)): state tables=16 source_rows=184189 events=186700 rebuilt_rows=184189 missing=0 extra=0 different=0
PASS  load (3 partition(s)): events from=0/19999D0 upto=0/455CF48 reference_transactions=1429 reference_events=186700 sink_transactions=1429 sink_events=186700 missing=0 extra=0 different=0 misordered=0 before_snapshot=0
PASS  load (3 partition(s)): journal transactions=1674 committed=1429 rolled_back=245 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0
PASS  load (3 partition(s)): 15 not delivered, 70 changed keys, 45 TRUNCATE, 16 tables; schemas tables=16 versions=71 events=186700 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  undamaged: kafka topics=6 partitions=12 records=94 events=92 schemas=3 position=0/199D470 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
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
PASS  snapshot: run 1 before the slot (638 transactions), run 2 during the snapshot (528 of 636 in the stream), run 3 after it (636); 21963 READ events of 20 tables in 3 partitions, up to 33 chunks a table; the first start began again 0 time(s) for tables that DDL kept changing
PASS  snapshot: kafka topics=31 partitions=87 records=68432 events=68260 schemas=71 position=0/2EAAC40 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  snapshot: state tables=28 source_rows=66232 events=68260 rebuilt_rows=66232 missing=0 extra=0 different=0
PASS  snapshot: snapshot tables=20 done=20 reads=21963 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  snapshot: journal transactions=1484 committed=1274 rolled_back=210 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0 before_snapshot=746
PASS  snapshot: journal transactions=740 committed=636 rolled_back=104 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0
PASS  snapshot: events from=0/28A0110 upto=0/2EAAC40 reference_transactions=636 reference_events=19563 sink_transactions=636 sink_events=19563 missing=0 extra=0 different=0 misordered=0 before_snapshot=0
PASS  snapshot: schemas tables=28 versions=71 events=68260 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0 ddl=0
PASS  snapshot: `cdc snapshot public.orders accounts` on a Kafka sink: the running pipeline ended as superseded, the next one ended after the first chunk, the third read both tables again (5 SNAPSHOT_BEGIN, 4 SNAPSHOT_END in all); one row in its partition: INSERT:1 READ:0 UPDATE:9 
PASS  snapshot: kafka topics=31 partitions=87 records=145365 events=145183 schemas=71 position=0/2EC2198 uncommitted=0 duplicated=0 misordered=0 misplaced=0 split=0 truncate_copies=0 snapshot_copies=0 malformed=0 ahead=0 position_back=0 schema_twice=0 changed=0 unknown_topics=0
PASS  snapshot: state tables=28 source_rows=66283 events=145183 rebuilt_rows=66283 missing=0 extra=0 different=0
PASS  snapshot: snapshot tables=20 done=20 reads=98829 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
PASS  snapshot: events from=0/2EBEDF8 upto=0/2EC2198 reference_transactions=4 reference_events=57 sink_transactions=2 sink_events=52 missing=0 extra=0 different=0 misordered=0 before_snapshot=5
PASS  snapshot: a SNAPSHOT_END that is in one partition only is reported: snapshot_copies=1, and by `verifier snapshot` on the copy: snapshot tables=20 done=20 reads=98829 unpaired=1 mismatch=0 stray=1 repeated=0 early=0 gaps=0
ALL PASS: contract new setup events crash batch one multi load damage snapshot
```

## After the merge: `make kafka-contract` (2026-12-27, branch `fix-experiments-build`)

With only the build fixed. Exit code 2, after 18 lines PASS:

```
FAIL  i6: write never had to wait; the limit was not reached
```

After the moment at which `i6` stops the broker was fixed. Exit code 0:

```
PASS  S1 (1 partition(s)): 198 commits were confirmed up to 1/31D000, then the broker was killed; after its restart the checkpoint is 1/31D000 and nothing up to 1/31D000 is missing; the rest arrived on the next run
PASS  S2 pipeline killed (1 partition(s)): of 150000 events written, 147358 were in the topic; none visible as committed; in each partition they are the first events, without holes; first events of the whole batch: true; after the restart every event is committed once
PASS  S2 broker killed (1 partition(s)): 1200000 events, broker killed after 2 s and started 3 s later; pipeline restarts: 3; every event committed once, 0 left over from interrupted batches
PASS  S3/S5 (1 partition(s)): no topic and an empty topic read as uninitialised and the run is refused; after setup and a run the last committed record of the checkpoint topic is the position
PASS  S6 (1 partition(s)): a second pipeline opened the sink; the first ended with 'superseded' and did not open the sink again (restarts it began before it knew: 1); every event committed once
PASS  S6 start position (1 partition(s)): without comparing the position after opening, 3845 events were committed twice; with the comparison the second pipeline noticed, started again, and every event is committed once
PASS  S4 (1 partition(s)): 6062 events are in the topic twice (one copy aborted); every copy equals the first; keeping the first of each key gives all 300000 events in order; a consumer that reads committed messages only sees each once
PASS  discard (1 partition(s)): 1000 events written and discarded stay in the topic as aborted; committed readers never see them; the same events sent again are committed once
PASS  abandoned commit (1 partition(s)): 3 commits were given up while the call went on; pipeline restarts: 3; position moved before opening: 0 time(s); every event committed once
PASS  S1 (3 partition(s)): 222 commits were confirmed up to 1/353000, then the broker was killed; after its restart the checkpoint is 1/353000 and nothing up to 1/353000 is missing; the rest arrived on the next run
PASS  S2 pipeline killed (3 partition(s)): of 150000 events written, 148117 were in the topic; none visible as committed; in each partition they are the first events, without holes; first events of the whole batch: false; after the restart every event is committed once
PASS  S2 broker killed (3 partition(s)): 1200000 events, broker killed after 2 s and started 3 s later; pipeline restarts: 0; every event committed once, 0 left over from interrupted batches
PASS  S3/S5 (3 partition(s)): no topic and an empty topic read as uninitialised and the run is refused; after setup and a run the last committed record of the checkpoint topic is the position
PASS  S6 (3 partition(s)): a second pipeline opened the sink; the first ended with 'superseded' and did not open the sink again (restarts it began before it knew: 1); every event committed once
PASS  S6 start position (3 partition(s)): without comparing the position after opening, 4540 events were committed twice; with the comparison the second pipeline noticed, started again, and every event is committed once
PASS  S4 (3 partition(s)): 6546 events are in the topic twice (one copy aborted); every copy equals the first; keeping the first of each key gives all 300000 events in order; a consumer that reads committed messages only sees each once
PASS  discard (3 partition(s)): 1000 events written and discarded stay in the topic as aborted; committed readers never see them; the same events sent again are committed once
PASS  abandoned commit (3 partition(s)): 3 commits were given up while the call went on; pipeline restarts: 3; position moved before opening: 0 time(s); every event committed once
PASS  I6: one transaction of 3000000 rows (about 1.1 GB of messages), broker paused for 10 s right after the start, client queue limited to 32 MB: peak RSS 102 MB, write waited 4012 times, every event committed once
PASS  errors, broker down: transient; 1 restart(s), then every event committed once
PASS  errors, event topic missing: fatal after 13 s, no restart
PASS  errors, event larger than the client's message.max.bytes: fatal, no restart
PASS  errors, event larger than the topic's max.message.bytes: fatal, no restart
PASS  errors, transaction timed out by the broker: transient; 1 restart(s), then every event committed once
DONE: s1 s2 s3 s4 i6 cost discard errors (partitions: 1 3)
```

## CI

| Commit | Run | Result |
|---|---|---|
| `21c5670` (Step 2) | 51799468691 | eight jobs passed |
| `21c5670` (Step 2) | 51799447855 | `ops` failed (`failed to bind host port 127.0.0.1:55534/tcp: address already in use`), the other seven passed |
| `ff88a78` (Step 3) | 51807779337, 51807784215 | eight jobs passed (both runs) |
| `8cc4540` (Steps 4, 5) | 51839932754, 51839928291 | nine jobs passed (both runs; `kafka-cluster` ran for the first time) |
| `87ca2a7` (the query of verifier) | 51850517194, 51850513275 | nine jobs passed (both runs) |
| `c3ba0f8` (Steps 6–8) | 51927026242, 51927021325 | nine jobs passed (both runs) |
| `4b713d0` (Step 8, the runs for each version) | 51931409685 | nine jobs passed |
| `4b713d0` (Step 8, the runs for each version) | 51931413482 | `kafka-cluster` failed (when the broker killed in `leader` was started again: `failed to bind host port 127.0.0.1:55606/tcp: address already in use`, `FAIL  leader: node 2 did not start again`), the other eight passed. Only the failed job was run again, and passed |
| `2999c76` (the 72-hour run to Phase 10, another try when a broker is started again) | 51958231588, 51958226742 | nine jobs passed (both runs) |
| `91bfa96` (the record of the CI results) | 51961757779 | `kafka-cluster` failed (`FAIL  minisr: the pipeline ended: … replication slot row_lab_slot is at 0/5097628, ahead of the sink checkpoint 0/50974F0 …`), the other eight passed. A new defect: `dev-log-v0.9.md` |
| `91bfa96` (the record of the CI results) | 51961753231 | `kafka-faults` failed (`kafka … duplicated=1 … position_back=1 …`), the other eight passed. The second occurrence of the known defect (a transaction completed without its markers) |
| `8f0ed28` (the fix of the start check) | 51969537323, 51969531846 | `kafka-cluster` failed in both runs (`failed to bind host port 127.0.0.1:55606/tcp: address already in use`, `FAIL  the node pg-row-cdc-kcluster-k2 did not start`, `FAIL  leader: node 2 did not start again`), the other eight passed. The new part `unsettled` was not reached |
| `3ba399f` (CI reserves the ports) | 51973241658, 51973236840 | nine jobs passed (both runs). `PASS  unsettled: …` of `kafka-cluster` in both runs too |
| `40d8215` (the record of the CI results; the code is that of `3ba399f`) | 51977909383 | `kafka-faults` failed (`FAIL  snapshot: the request was refused: … ahead of the position 0/8EFAC88 that can be read from the sink, and a transaction of the sink has not ended …`), `kafka-cluster` failed (`FAIL  unsettled: the position that can be read is , not 0/5B28088`), the other seven passed |
| `40d8215` (the record of the CI results; the code is that of `3ba399f`) | 51977904613 | `kafka-faults` failed (the same refusal in `snapshot`), the other eight passed |
| `e788ede` (start check: the position is read again) | 51983092909 | nine jobs passed |
| `e788ede` (start check: the position is read again) | 51983097921 | `ops` failed (`FAIL  names: the source server could not decode the WAL of its slot, 4 times`: `could not map filenumber "base/16384/16871" to relation OID`; the known behaviour of PostgreSQL 17.12, `dev-log-v0.7.md` Step 3), the other eight passed. Only the failed job was run again, and passed |
| `73ef318` (the last commit of Phase 9) | 51989386008, 51989380158 | nine jobs passed (both runs) |
| `58a8041` (merge of PR #11, `main`) | 51994400889 | nine jobs passed |
| `d374810` (the build of the experiments) | 52000583154 | nine jobs passed |
| `cfa3bab` (merge of PR #12, `main`) | 52051459006 | nine jobs passed |
