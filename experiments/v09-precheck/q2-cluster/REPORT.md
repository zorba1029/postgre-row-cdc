# Precheck Q2: three Kafka 4.4.0 nodes by plain `docker run`

Run on 2026-12-25 (OrbStack, Docker 29.8.2, arm64, image `apache/kafka:4.4.0`). The last full
run of `sh experiments/v09-precheck/q2-cluster/run.sh` ended `RESULT q2 done` (exit 0, about
9.5 min), with containers and network removed afterwards.

Everything below was verified by running unless marked (doc). Election times are from three
full runs; the other RESULT lines are from the last one.

## Two findings that change spec 3.5

- **Row 4 ("two nodes down, `min.insync.replicas` not met") cannot produce NotEnoughReplicas
  with three combined nodes.** Two nodes down also loses the controller quorum, so the in-sync
  set is never shrunk and nothing is rejected: the producer only gets timeouts.
- **A producer can wait with no error and no end** when the surviving node was restarted and
  has not handed out a producer id since.

## 1. Settings

Per node N = 1..3 (`cluster.sh`, function `node_run`):

```
docker network create pg-row-cdc-q2-net
docker run -d --name pg-row-cdc-q2-kN --hostname pg-row-cdc-q2-kN --network pg-row-cdc-q2-net \
  -p 127.0.0.1:5555N:5555N \
  -e CLUSTER_ID=<the same 22-char base64 id on all three> \
  -e KAFKA_HEAP_OPTS="-Xmx512m -Xms512m" \
  -e KAFKA_NODE_ID=N -e KAFKA_PROCESS_ROLES=broker,controller \
  -e KAFKA_LISTENERS=DIRECT://:5555N,INNER://:19092,CONTROLLER://:9093 \
  -e KAFKA_ADVERTISED_LISTENERS=DIRECT://127.0.0.1:5555N,INNER://pg-row-cdc-q2-kN:19092 \
  -e KAFKA_INTER_BROKER_LISTENER_NAME=INNER \
  -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
  -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,DIRECT:PLAINTEXT,INNER:PLAINTEXT \
  -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@pg-row-cdc-q2-k1:9093,2@pg-row-cdc-q2-k2:9093,3@pg-row-cdc-q2-k3:9093 \
  -e KAFKA_DEFAULT_REPLICATION_FACTOR=3 -e KAFKA_MIN_INSYNC_REPLICAS=2 \
  -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=3 \
  -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=3 -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=2 \
  -e KAFKA_AUTO_CREATE_TOPICS_ENABLE=false apache/kafka:4.4.0
```

- **Tools inside a container must use INNER** (`--bootstrap-server pg-row-cdc-q2-kN:19092`).
  Over DIRECT they are sent to 127.0.0.1:5555M for another node, which is the container itself.
  `scripts/broker.sh`'s `kafka()` uses `localhost:$KAFKA_PORT`, which works for one broker only.
- **A proxy listener** (the PROXIED one of `broker.sh`) would be a fourth listener per node; not
  run.
- **Host view and topic defaults:**

```
RESULT layout host_sees="1 127.0.0.1 55551;2 127.0.0.1 55552;3 127.0.0.1 55553"
RESULT layout topic=q2.plain created_without_settings ReplicationFactor=3 min.insync.replicas=2
RESULT layout min_insync_origin="DYNAMIC_DEFAULT_BROKER_CONFIG:min.insync.replicas=2, STATIC_BROKER_CONFIG:min.insync.replicas=2, DEFAULT_CONFIG:min.insync.replicas=1"
RESULT layout eligible.leader.replicas.version=1 metadata.version=4.4-IV2 transaction.version=2
RESULT layout topic=__transaction_state partitions=50 replication=3 min.insync.replicas=2 partitions_fully_in_sync=50
RESULT layout topic=__consumer_offsets partitions=50 replication=3 min.insync.replicas=2 partitions_fully_in_sync=50
```

- **Not verified from the host:** only Metadata and FindCoordinator requests were sent from the
  host (`ask.py`, raw protocol). All producing and consuming was done with the image's tools
  over INNER; no host Kafka client (rdkafka or `cdc`) was run.

## 2. Finding the leader and the transaction coordinator

- **Leader, from the host:** `python3 ask.py 127.0.0.1:5555N leader TOPIC PARTITION` prints
  `<leader> <isr>` in about 50 ms.
- **Leader, in the image:** `kafka-topics.sh --describe --topic T`, fields `Leader:` and `Isr:`,
  1-2 s a call. The two agree:

```
RESULT find topic=q2.l1 partition=0 leader_by_host=1 leader_by_tool=1 isr=1,2,3
RESULT find topic=q2.l2 partition=0 leader_by_host=2 leader_by_tool=2 isr=2,3,1
RESULT find topic=q2.l3 partition=0 leader_by_host=3 leader_by_tool=3 isr=3,1,2
```

- **Coordinator, three ways that agree:**
  - `ask.py … coordinator ID` (FindCoordinator, key type 1) works for an id never used.
  - `kafka-transactions.sh describe --transactional-id ID`, column `CoordinatorId`, works only
    for ids that were used.
  - Computed: partition = abs(Java `String.hashCode()` as signed 32-bit) % 50, then the leader
    of that `__transaction_state` partition (`txn_partition` and `txn_coordinator` in
    `cluster.sh`).

```
RESULT find transactional_id=q2-txn-a partition=14 leader_of_partition=1 find_coordinator=1 kafka_transactions=1
RESULT find transactional_id=q2-txn-b partition=13 leader_of_partition=3 find_coordinator=3 kafka_transactions=3
RESULT find transactional_id=pg-row-cdc.some.id partition=30 leader_of_partition=1 find_coordinator=1 kafka_transactions=1
```

- **A mistake the cross-check caught:** clearing the sign bit (`& 0x7fffffff`) instead of taking
  the absolute value gave partition 18 instead of 30 for `pg-row-cdc.some.id`.
- **Active controller:** `kafka-metadata-quorum.sh describe --status`, line `LeaderId`. The
  controller id in a Metadata response is not it.
- **Fixed leaders:** `--replica-assignment 1:2:3` makes node 1 the leader, and
  `kafka-leader-election.sh --election-type PREFERRED --all-topic-partitions` restores it after
  a restart. Without that the restarted node stays a follower.

## 3. Leader killed (`docker kill`), then `docker start`

| Killed node | New leader after (three runs) |
|---|---|
| Leader that is not the active controller | 9.0 s, 8.1 s, 9.3 s |
| Leader that is also the active controller | 12.6 s, 12.4 s, 11.0 s |

```
RESULT kill case=plain killed=1 active_controller_before=2 new_leader_after_ms=9344 leader=2 isr=2,3 active_controller_after=2
RESULT kill case=plain while_down acks=all isr=2,3 produced="1000 records sent" errors=""
RESULT kill case=plain started_again in_sync_after_ms=2231 answers_after_ms=3340 leader=2 isr=1,2,3
RESULT kill case=plain data leader_after_preferred_election=1 records_read_from_it=2150 expected=2150 log_bytes_per_broker=236725,236725,236725
RESULT kill case=controller killed=2 active_controller_before=2 new_leader_after_ms=10997 leader=3 isr=1,3 active_controller_after=3
RESULT kill case=controller while_down acks=all isr=1,3 produced="1000 records sent" errors=""
RESULT kill case=controller started_again in_sync_after_ms=2174 answers_after_ms=3279 leader=3 isr=1,2,3
RESULT kill case=controller data leader_after_preferred_election=2 records_read_from_it=2000 expected=2000 log_bytes_per_broker=219958,219958,219958
```

- **Cause of the 9 s (doc, not tested):** it matches `broker.session.timeout.ms`, default 9000.
  Lowering it should shorten the election.
- **Writes while one node is down:** acks=all succeeds with two in sync and no errors.
- **Rejoin:** back in sync 2.1-2.3 s after `docker start`, answering after 3.1-3.4 s.
- **Data survives:** made leader again, the node served every record written before the kill
  and during its absence.
- **Where the data is:** `/tmp/kafka-logs`, in the container's writable layer, not in the
  image's declared volume `/var/lib/kafka/data`.

## 4. Two of three down

Nodes 2 and 3 killed, producer through node 1, acks=all, `delivery.timeout.ms=15000`,
`request.timeout.ms=5000`, `max.block.ms=10000`.

- **The broker's answers are `REQUEST_TIMED_OUT`, and node 1 still reports the old in-sync
  set:**

```
RESULT two case=at-once topic=q2.l1 leader_as_node_1_says=1/1,2,3 sent="0 records sent" broker_answers="2x REQUEST_TIMED_OUT" errors="20x org.apache.kafka.common.errors.TimeoutException: Expiring 20 record(s) for q2.l1-0:N ms has passed since batch creation. The request has not been sent, or no server response has been received yet."
RESULT two case=at-once topic=q2.l2 leader_as_node_1_says=2/1,2,3 sent="0 records sent" broker_answers="" errors="20x org.apache.kafka.common.errors.TimeoutException: Expiring 20 record(s) for q2.l2-0:N ms has passed since batch creation. The request has not been sent, or no server response has been received yet."
```

- **A partition whose leader is dead** (`q2.l2` above) gives the same `Expiring …` text with no
  broker answer at all.
- **Killing the two in turn** gives the same errors; the in-sync set stays `1,3` with 3 dead:

```
RESULT two case=in-turn topic=q2.l1 leader_as_node_1_says=1/1,3 sent="0 records sent" broker_answers="2x REQUEST_TIMED_OUT" errors="20x org.apache.kafka.common.errors.TimeoutException: Expiring 20 record(s) for q2.l1-0:N ms has passed since batch creation. The request has not been sent, or no server response has been received yet."
RESULT two case=in-turn topic=q2.l2 leader_as_node_1_says=3/1,3 sent="0 records sent" broker_answers="" errors="20x org.apache.kafka.common.errors.TimeoutException: Expiring 20 record(s) for q2.l2-0:N ms has passed since batch creation. The request has not been sent, or no server response has been received yet."
```

- **A transactional producer** fails earlier:

```
RESULT two case=at-once transactional topic=q2.l1 sent="" broker_answers="" errors="1x org.apache.kafka.common.errors.TimeoutException: Timeout expired after 10000ms while awaiting InitProducerId. InitTransactions timed out - did not complete coordinator discovery or receive the InitProducerId response within max.block.ms."
```

- **The silent wait (case `fresh`):** node 1 was killed and started again, then 2 and 3 were
  killed before any producer had asked node 1 for an id. The idempotent Java producer printed
  nothing and did not end. One earlier run waited over 7 minutes despite
  `delivery.timeout.ms=15000` until it was killed by hand; `run.sh` now ends it after 60 s. With
  `enable.idempotence=false` it gets `REQUEST_TIMED_OUT` as above. That the cause is the missing
  producer-id block (the controller hands them out) is a reading, not something shown; the
  reproduction is what was run.

```
RESULT two case=fresh topic=q2.l1 leader_as_node_1_says=1/1,2,3 sent="" broker_answers="" errors="1x org.apache.kafka.NoException: the producer was still waiting after 60 s and was ended"
RESULT two case=fresh enable.idempotence=false topic=q2.l1 sent="0 records sent" broker_answers="2x REQUEST_TIMED_OUT" errors="20x org.apache.kafka.common.errors.TimeoutException: Expiring 20 record(s) for q2.l1-0:N ms has passed since batch creation. The request has not been sent, or no server response has been received yet."
```

  (`org.apache.kafka.NoException` is the script's own marker, not a Kafka class.)

- **Recovery:** after `docker start` of both, three brokers registered, all test topics fully in
  sync and producing (plain and transactional) without errors after 18.3-20.6 s.

```
RESULT two case=at-once recovered_after_ms=18768 then q2.l1="500 records sent" q2.l2="500 records sent" transactional="100 records sent" errors=""
RESULT two case=in-turn recovered_after_ms=18257 then q2.l1="500 records sent" q2.l2="500 records sent" transactional="100 records sent" errors=""
RESULT two case=fresh recovered_after_ms=19916 then q2.l1="500 records sent" q2.l2="500 records sent" transactional="100 records sent" errors=""
```

- **How to get NOT_ENOUGH_REPLICAS with the quorum alive:** a topic with
  `min.insync.replicas=3` and one node down. The client retries it, so the final error is again
  the `Expiring …` timeout.

```
RESULT two case=min-3-one-down topic=q2.m3 state=1/1,2 sent="0 records sent" broker_answers="18x NOT_ENOUGH_REPLICAS" errors="20x org.apache.kafka.common.errors.TimeoutException: Expiring 20 record(s) for q2.m3-0:N ms has passed since batch creation. The request has not been sent, or no server response has been received yet."
RESULT two case=min-3-one-down back sent="20 records sent"
```

- **Options for row 4 of spec 3.5:** raise `min.insync.replicas` to 3 on the topics and kill one
  node, or run dedicated controllers. Otherwise accept that the two-down case tests "timeouts,
  no controller".

## 5. Start time and memory

- **Start:** each broker logs `Kafka Server started` about 3 s after its container starts. Each
  answers `kafka-topics.sh --list` after 4-7 s, and all three are registered after 9.6-11.0 s
  (7.5 s with the image's 1G heap).

```
RESULT ready node=1 container_started=2026-12-25T13:00:21.081415823Z server_started="2026-12-25 13:00:23,981" answers_after_ms=4243
RESULT ready node=2 container_started=2026-12-25T13:00:21.217661369Z server_started="2026-12-25 13:00:23,947" answers_after_ms=5145
RESULT ready node=3 container_started=2026-12-25T13:00:21.394316659Z server_started="2026-12-25 13:00:23,946" answers_after_ms=6040
RESULT ready image=apache/kafka:4.4.0 heap="-Xmx512m -Xms512m" three_registered_after_ms=9559 topics_created_after_ms=12435
RESULT ready image=apache/kafka:4.4.0 heap="-Xmx1G -Xms1G" three_registered_after_ms=7579
```

- **Waiting in a script:** `cluster_wait` waits until every node answers and
  `kafka-broker-api-versions.sh` lists three brokers; 90 s is ample.
- **Memory (docker stats):** allow roughly 0.7 GB a node.

```
RESULT memory when=idle heap="-Xmx512m -Xms512m" k1=343.6MiB k2=358.1MiB k3=341.9MiB
RESULT memory when=end heap="-Xmx512m -Xms512m" k1=639.9MiB k2=454.7MiB k3=358.1MiB
RESULT memory when=after_600000_records heap="-Xmx1G -Xms1G" k1=566.9MiB k2=552.7MiB k3=550.9MiB
```

## Other surprises

- **`min.insync.replicas` is now a cluster-level setting.** With
  `eligible.leader.replicas.version=1` (the default on a new 4.4 cluster) the static value shows
  up as `DYNAMIC_DEFAULT_BROKER_CONFIG:min.insync.replicas=2`. The env setting was enough here.
- **Killed containers lose their DNS name.** Survivors and tools log
  `java.net.UnknownHostException: pg-row-cdc-q2-k3` with stack traces, not "connection refused",
  so the logs get large quickly.
- **Anonymous volumes.** The image declares three, so removal needs `docker rm -f -v`.
  `scripts/broker.sh` uses `rm -f` without `-v`, which by Docker's documented behaviour leaves
  them behind on every run (doc; existing volumes were not counted or touched).
- **Deprecated tool names in 4.4:** `kafka-broker-api-versions.sh` (use
  `kafka-cluster.sh api-versions`) and `--producer-props` (use `--command-property`).

## Not run

- librdkafka or `cdc` against the cluster, so which rdkafka error codes the sink sees during a
  leader change is still open.
- Killing the coordinator during an open transaction.
- A Toxiproxy listener.
- A lower `broker.session.timeout.ms`.
- A rolling restart.
- Kafka versions other than 4.4.0.

## Files

- `cluster.sh`: the cluster (start, stop, wait, leader, in-sync set, controller, coordinator).
- `ask.py`: Metadata and FindCoordinator from the host, standard library only.
- `run.sh`: the run; `ONLY="ready layout find kill two heap"`, `KEEP=1` leaves the cluster up.

Nothing else in the repository was touched and nothing was committed. An earlier run failed its
own count (`FAIL  plain: 2150 records, not 2000`): the script's expectation ignored the 150
records another part had written to the topic; the expectation now counts what is there first.
