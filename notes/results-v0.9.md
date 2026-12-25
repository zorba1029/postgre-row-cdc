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
