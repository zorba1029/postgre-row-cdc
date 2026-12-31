# 원본의 장애 조치와 엔진의 대기 인스턴스 조사 보고서 (Phase 8, `v0.8-spec.md` 3.7)

[English](failover-report.md) | 한국어

| 항목 | 기준 |
|---|---|
| 독자 | 프로젝트 소유자, 장애 조치 뒤의 재개와 대기 인스턴스를 구현할 개발자 |
| 용도 | 원본이 대기 서버로 넘어간 뒤 파이프라인이 이어 갈 수 있는지, 이어 갈 수 없을 때의 절차, 두 번째 `cdc` 프로세스의 인계에 무엇이 필요한지 판단한다 |
| 수준 | 설계. 실험의 명령과 설정은 `experiments/failover/`에 있다 |
| 상위 문서 | `v0.8-spec.md` 3.7, `pg-row-dev-plan-spec.md` 9장(Phase 8 Step 5), `v0.4-spec.md` 3.3(시작 검사) |
| 환경 | 한 장비의 컨테이너. PostgreSQL 15.20, 16.16, 17.12, 18.7, 19.0(`postgres:N-alpine`), Toxiproxy 2.12.0. 원본과 Sink는 같은 버전. Sink는 PostgreSQL |
| 실행 | `PG_VERSION=17 sh experiments/failover/run.sh [부분]`. 미리 빌드한 `target/failover-bin/{cdc,producer,verifier}`를 그대로 썼고 코드는 고치지 않았다 |
| 상태 | 완료(2026-12-25). 본문의 `RESULT` 줄은 마지막 실행의 출력 그대로다(`target/failover-logs/run-pg<버전>.txt`). 3.1만 그 뒤에 따로 실행했다 |
| 보고서 뒤의 변경 | 3.4의 결함(타임라인을 마지막 체크포인트에서 읽는다)은 이 보고서를 쓴 뒤 같은 Phase에서 고쳤다(3.7, `dev-log-v0.8.md` Step 7). 본문은 고치기 전의 바이너리로 얻은 결과이고, 그대로 두었다. 7장의 2번(`cdc snapshot`의 오류 문구, 밀려난 프로세스의 소유자 확인 순서)은 Phase 9의 Step 1에서 고쳤다(`dev-log-v0.9.md`): 4.1과 6.3의 해당 출력은 고치기 전의 것이다 |

## 1. 결론

**PostgreSQL 17 이상에서는 슬롯 동기화로 승격된 서버에서 이어 갈 수 있다. 다만 지금의 `cdc`는 그 경우에도 이어 가지 않고 거부하며(타임라인이 다르면 거부), 그 거부를 판단하는 값에 결함이 있어서 승격 직후 약 66초 동안은 거부하지 않았다. 이 결함은 보고서 뒤에 고쳤다(3.7).**

- 슬롯을 failover 슬롯으로 만드는 데 `cdc`를 고칠 필요는 없었다. `cdc setup` 전에 SQL로 `failover => true` 슬롯을 만들면 `cdc setup`이 그 슬롯을 그대로 받아들인다. `cdc`가 만든 슬롯은 파이프라인을 멈춘 동안 복제 명령 `ALTER_REPLICATION_SLOT ... (FAILOVER true)`로 바꾼다.
- 승격된 서버의 슬롯 위치는 실행한 모든 경우에 Sink의 위치와 같거나 그보다 앞(작은 LSN)이었다. 슬롯의 위치가 Sink의 위치보다 뒤(큰 LSN)인 경우는 나오지 않았다. 위험은 다른 곳에 있다. Sink의 위치가 승격된 서버가 받은 WAL의 끝보다 뒤인 경우, Sink는 새 원본에 없는 트랜잭션을 갖고 있다.
- `synchronized_standby_slots`를 켜면 대기 서버가 받지 못한 WAL은 파이프라인에도 전달되지 않았고, 타임라인 기록만 손으로 고친 뒤 이어 간 결과가 `verifier state`를 통과했다. 끄면 Sink에만 있는 행 20,000개를 만들 수 있었다.
- **결함**: 시작 검사는 타임라인을 `pg_control_checkpoint()`에서 읽는다. 이 값은 마지막 체크포인트의 타임라인이어서, 승격된 서버는 복구를 끝내는 체크포인트가 끝날 때까지(측정값 66–68초) 옛 타임라인을 말한다. 그 사이에 서버의 WAL이 Sink의 위치를 지나면 `cdc`는 거부하지 않고 시작했고, 커밋된 행 하나를 건너뛰었으며 Sink에는 원본에 없는 행이 남았다.
- 이어 갈 수 없을 때 `cdc snapshot --all`만으로는 되지 않는다. 다른 타임라인의 Sink라는 이유로 거부되고, 타임라인 기록, 새 슬롯, Sink의 위치를 손으로 고친 뒤에야 스냅샷이 실행됐다. 그 뒤 `verifier state`는 통과하지만, `SNAPSHOT_BEGIN`을 "테이블을 처음부터 다시"로 처리하지 않는 소비자에게는 그 사이에 삭제된 행이 남는다. 지금 지원되는 절차는 새 Sink에서 처음 시작하는 것이다.
- PostgreSQL 15, 16에는 슬롯 동기화가 없어 승격된 서버에 논리 슬롯이 없다. 16은 대기 서버에 논리 슬롯을 미리 만들어 둘 수 있고, 그 슬롯으로 승격 뒤 이어 갈 수 있음을 확인했다. 그 슬롯을 전진시키는 수단이 없어 운영 방법으로 권하지는 않는다. 15는 대기 서버에 논리 슬롯을 만들지 못한다.
- 두 번째 `cdc`: 첫 프로세스가 `kill -9`로 죽으면 슬롯은 0.02초(중앙값) 만에 풀리고 두 번째 프로세스는 0.19초 만에 첫 이벤트를 저장했다. 첫 프로세스의 네트워크만 끊기면 슬롯은 서버의 `wal_sender_timeout`(60초: 59초, 10초: 9초)까지 잡혀 있다. 첫 프로세스가 살아 있는 동안 시작한 두 번째 프로세스는 30초 뒤 종료 코드 1로 끝난다. 기다리는 방식이 없다는 것이 대기 인스턴스에 빠진 부분이다.

구현 제안의 요약은 7장에 있다.

## 2. 실험의 구성

| 구성 요소 | 내용 |
|---|---|
| A | 원본의 주 서버. `wal_level=logical`, 대기 서버용 물리 슬롯 `failover_b`, 대기 서버 전용 역할 `failover_rep` |
| B | A의 물리 대기 서버(`pg_basebackup`, 스트리밍 복제, 비동기). `hot_standby_feedback=on`, `primary_slot_name=failover_b`, `primary_conninfo`에 `dbname=row_lab`, 17 이상은 `sync_replication_slots=on` |
| Sink | 별도의 PostgreSQL 서버(`row_sink`) |
| 파이프라인 | `cdc`(환경 변수로 접속 지정), 부하 `producer load --seed 1 --sessions 4 --transactions 150 --big-rows 3000 --ddl-one-in 0`, 대조 `verifier state` |
| 장애 | A를 `docker stop`(정상 종료) 또는 `docker kill`(강제 종료)한 뒤 B에서 `pg_promote()` |
| 대기 서버의 단절 | `failover_rep`의 로그인을 막고 그 접속을 끊는다. B는 그 뒤의 WAL을 받지 못한다 |
| 판정 | 각 부분이 `RESULT` 줄을 내고 `PASS`/`FAIL`로 끝난다 |

부분과 질문의 대응: `slot clean crash async diverge held`(질문 1), `resnap`(질문 2), `resnap spare`(질문 3), `two takeover cut`(질문 4).

실험이 손으로 한 것은 출력에 `manual step`으로 표시했다. `cdc`가 하는 일이 아니고, 운영자가 Sink나 원본에 직접 실행한 SQL이다.

| 버전 | 실행한 부분 | 마지막 줄 |
|---|---|---|
| 17.12 | 전부 | `ALL PASS: PostgreSQL 17.12: slot clean crash async diverge held resnap spare two takeover cut` |
| 18.7 | 질문 1–3 | `ALL PASS: PostgreSQL 18.7: slot clean crash async diverge held resnap spare` |
| 19.0 | 질문 1–3 | `ALL PASS: PostgreSQL 19.0: slot clean crash async diverge held resnap spare` |
| 16.16 | `resnap spare` | `ALL PASS: PostgreSQL 16.16: resnap spare` |
| 15.20 | `resnap spare` | `ALL PASS: PostgreSQL 15.20: resnap spare` |

## 3. 질문 1: 원본이 대기 서버로 넘어간 뒤 이어 갈 수 있는가

### 3.1 슬롯을 failover 슬롯으로 만드는 방법

실행: `sh experiments/failover/run.sh slot`. 이 절의 출력은 이 부분만 다시 실행한 것이다(`target/failover-logs/run-pg17-slot.txt`; 18.7과 19.0도 `ALL PASS`).

```
RESULT pg=17.12 part=slot how=sql_before_setup command="cdc setup" exit=0 said=" WARN cdc: the slot exists; left unchanged slot=row_lab_slot"
RESULT pg=17.12 part=slot how=sql_before_setup primary: confirmed_flush_lsn=0/1945BD0 restart_lsn=0/1945B98 synced=false failover=true temporary=false invalidation_reason=- active=false
RESULT pg=17.12 part=slot how=first_start_of_cdc primary: confirmed_flush_lsn=0/1999C48 restart_lsn=0/1999C48 synced=false failover=false temporary=false invalidation_reason=- active=true
RESULT pg=17.12 part=slot how=alter_while_pipeline_runs exit=143 after_s=8.11 (given up after 8 s) said="" primary: confirmed_flush_lsn=0/1999C80 restart_lsn=0/1999C48 synced=false failover=false temporary=false invalidation_reason=- active=true
RESULT pg=17.12 part=slot how=alter_while_pipeline_stopped said="" primary: confirmed_flush_lsn=0/1999C80 restart_lsn=0/1999C48 synced=false failover=true temporary=false invalidation_reason=- active=false
RESULT pg=17.12 part=slot SQL functions with replication_slot in their name: pg_copy_logical_replication_slot pg_copy_physical_replication_slot pg_create_logical_replication_slot pg_create_physical_replication_slot pg_drop_replication_slot pg_get_replication_slots pg_replication_slot_advance pg_stat_get_replication_slot pg_stat_reset_replication_slot pg_sync_replication_slots
RESULT pg=17.12 part=slot how=plain_setup primary: confirmed_flush_lsn=0/1999C10 restart_lsn=0/1999BD8 synced=false failover=false temporary=false invalidation_reason=- active=false
```

| 슬롯을 만든 방법 | `failover` | 바꾸는 방법 |
|---|---|---|
| `cdc setup` 전에 `pg_create_logical_replication_slot('row_lab_slot', 'pgoutput', false, false, true)` | true | 필요 없다. `cdc setup`은 있는 슬롯을 그대로 둔다 |
| `cdc setup`(SQL 함수로 만든다) | false | 복제 접속에서 `ALTER_REPLICATION_SLOT row_lab_slot (FAILOVER true)` |
| `cdc setup source --no-slot` 뒤 `cdc`의 처음 시작(복제 명령으로 만든다) | false | 같다 |

- `ALTER_REPLICATION_SLOT`은 슬롯을 쓰는 접속이 있으면 기다린다. 파이프라인이 도는 동안 8초를 기다리게 한 뒤 포기했고 슬롯은 바뀌지 않았다. 파이프라인을 멈춘 뒤에는 바로 끝났다.
- 슬롯의 속성을 바꾸는 SQL 함수는 없다. 이름에 `replication_slot`이 들어간 함수의 목록은 17.12, 18.7, 19.0에서 같았고 위의 열 개다. 복제 접속(`replication=database`)이 필요하다.

대기 서버의 사본은 곧바로 쓸 수 있는 것이 아니다.

```
RESULT pg=17.12 part=slot how=sql_before_setup standby, base backup taken after the slot was made: confirmed_flush_lsn=- restart_lsn=0/2000028 synced=true failover=true temporary=true invalidation_reason=- active=true
RESULT pg=17.12 part=slot standby log: [59] LOG:  could not synchronize replication slot "row_lab_slot" [59] DETAIL:  Synchronization could lead to data loss, because the remote slot needs WAL at LSN 0/1945B98 and catalog xmin 741, but the standby has LSN 0/2000028 and catalog xmin 745. 
RESULT pg=17.12 part=slot how=sql_before_setup standby, after the pipeline moved the slot (8.25 s after its start): confirmed_flush_lsn=0/35CE4C8 restart_lsn=0/2000028 synced=true failover=true temporary=false invalidation_reason=- active=false
RESULT pg=17.12 part=slot how=plain_setup_then_alter standby before promotion: confirmed_flush_lsn=- restart_lsn=0/2000028 synced=true failover=true temporary=true invalidation_reason=- active=true
RESULT pg=17.12 part=slot how=plain_setup_then_alter promoted: absent
RESULT pg=17.12 part=slot step=no_slot command="cdc --once" exit=1 said="ERROR cdc: replication slot row_lab_slot does not exist; run `cdc setup`"
```

- 슬롯이 대기 서버의 베이스 백업보다 먼저 만들어졌으면, 주 서버의 슬롯이 대기 서버가 가진 WAL의 시작보다 뒤로 전진할 때까지 사본은 `temporary=true`로 남는다. 파이프라인이 부하를 전달해 슬롯을 전진시키자 8.25초 뒤에 `temporary=false`가 됐다.
- 그 전에 주 서버를 잃으면 승격된 서버에 슬롯이 없다. `cdc`는 슬롯이 없다고 거부한다(4장의 절차로 간다).
- 운영에서 확인할 것은 대기 서버의 `pg_replication_slots`에서 `synced=true AND temporary=false`다. `cdc status`는 주 서버만 보므로 이것을 알려 주지 않는다.

### 3.2 승격된 서버의 슬롯 위치와 Sink의 위치

실행: `sh experiments/failover/run.sh clean crash async held diverge`

| 부분 | `synchronized_standby_slots` | 장애 | 슬롯(승격된 서버) 대 Sink의 위치 | Sink의 위치 대 새 타임라인의 시작 | 이어 간 뒤 `verifier state` |
|---|---|---|---|---|---|
| `clean` | 켬 | 부하가 끝나고 따라잡은 뒤 `docker stop` | 앞 | 앞 | 같다 |
| `crash` | 켬 | 부하 중 `docker kill` | 앞 | 같다 | 같다 |
| `async` 3회 | 끔 | 부하 중 `docker kill` | 같다, 같다, 앞 | 같다, 같다, 같다 | 같다(3회 모두) |
| `held` | 켬 | 대기 서버를 끊고 20,000행을 커밋한 뒤 `docker kill` | 앞 | 앞 | 같다 |
| `diverge` | 끔 | 같다 | 앞 | **뒤** | 다르다(3.4) |

"앞"은 LSN이 작다는 뜻이고 "뒤"는 크다는 뜻이다. 17.12의 값이다. 18.7과 19.0에서도 `diverge`만 "뒤"였고 나머지는 "앞"이거나 "같다"였으며 `verifier state`의 결과가 같았다. 대표로 `clean`의 출력이다.

```
RESULT pg=17.12 part=clean before: primary confirmed_flush_lsn=0/36839D8 restart_lsn=0/36839D8 synced=false failover=true temporary=false invalidation_reason=- active=true
RESULT pg=17.12 part=clean before: standby confirmed_flush_lsn=0/36839D8 restart_lsn=0/2000028 synced=true failover=true temporary=false invalidation_reason=- active=false
RESULT pg=17.12 part=clean promoted: system=7723127059143012385 checkpoint_timeline=1 wal_timeline=2 in_recovery=false
RESULT pg=17.12 part=clean promoted: slot confirmed_flush_lsn=0/36839D8 restart_lsn=0/2000028 synced=true failover=true temporary=false invalidation_reason=- active=false
RESULT pg=17.12 part=clean promoted: timeline_2_begins_at=0/3683A88 sink_position=0/3683A10 slot_is=before_the_sink_position sink_position_is=before_the_switch
```

- 시스템 식별자는 승격 뒤에도 같다. 타임라인은 2가 된다.
- 슬롯의 `confirmed_flush_lsn`은 파이프라인이 서버에 보고한 위치이고, 파이프라인은 Sink가 저장한 위치만 보고한다(I5). 대기 서버의 사본은 그 값을 주기적으로 복사하므로 Sink의 위치와 같거나 그보다 앞이다. 슬롯이 Sink보다 뒤에 있는 경우는 어느 실행에서도 나오지 않았다. Sink를 백업에서 되돌린 경우에나 생길 것으로 보이며 만들어 보지는 않았다.
- 슬롯이 앞에 있는 것은 문제가 아니다. `cdc`는 슬롯이 아니라 Sink의 위치에서 시작하고, 시작 검사는 슬롯의 위치가 Sink의 위치보다 뒤일 때만 거부한다.
- `async`에서 Sink가 새 타임라인의 시작보다 뒤에 있는 경우는 세 버전의 9회 가운데 0회였다(`sink_beyond_the_switch=0`). 한 장비에서는 대기 서버가 거의 뒤처지지 않는 것으로 보인다. 그 경우는 `diverge`에서 대기 서버를 끊어 만들었다.

### 3.3 승격된 서버에 대해 `cdc`가 하는 말

복구를 끝내는 체크포인트가 끝난 뒤(실험은 `CHECKPOINT`를 실행했다)의 출력이다. 다섯 부분에서 같았다.

```
RESULT pg=17.12 part=clean after CHECKPOINT: system=7723127059143012385 checkpoint_timeline=2 wal_timeline=2 in_recovery=false
RESULT pg=17.12 part=clean step=refused command="cdc --once" exit=1 said="ERROR cdc: the source is on timeline 2, the sink was set up on timeline 1: the source was promoted or restored to a point in time, and the sink checkpoint 0/3683A10 does not name a position of the new timeline"
RESULT pg=17.12 part=clean step=refused status: attention no pipeline reads the slot row_lab_slot: the source keeps its WAL until one does
RESULT pg=17.12 part=clean step=refused status: attention the sink belongs to another source or timeline (7723127059143012385/row_lab, timeline 1) than the one that was asked (7723127059143012385/row_lab, timeline 2)
RESULT pg=17.12 part=clean step=refused command="cdc status" exit=1
RESULT pg=17.12 part=clean step=refused command="cdc snapshot --all" exit=1 said="ERROR cdc: the sink belongs to another source (SourceId("7723127059143012385/row_lab"), timeline 1) than the one that is asked for a snapshot (SourceId("7723127059143012385/row_lab"), timeline 2)"
```

| 명령 | 결과 | 종료 코드 |
|---|---|---|
| `cdc`(`--once`) | 타임라인이 다르다는 치명 오류. 재시도하지 않는다 | 1 |
| `cdc status` | `attention` 두 줄(슬롯을 읽는 파이프라인이 없다, Sink가 다른 타임라인의 것이다) | 1 |
| `cdc snapshot --all` | 다른 원본의 Sink라는 오류. Sink는 바뀌지 않는다 | 1 |

체크포인트 전에는 달랐다. 승격 직후의 `cdc status`는 원본의 타임라인을 1로 출력했고 타임라인에 대한 `attention`이 없었다.

```
RESULT pg=17.12 part=clean step=at_once status: source id=7723127059143012385/row_lab timeline=1 wal_end=0/3683AC0 version=17.12
RESULT pg=17.12 part=clean step=at_once status: attention no pipeline reads the slot row_lab_slot: the source keeps its WAL until one does
RESULT pg=17.12 part=clean step=at_once command="cdc status" exit=1
```

### 3.4 타임라인 검사가 막는 것, 그리고 그 검사의 결함

실행: `sh experiments/failover/run.sh diverge`. `synchronized_standby_slots` 없이, 대기 서버를 끊은 상태에서 주 서버에 20,000행을 커밋했다. 파이프라인은 그것을 저장했고 대기 서버는 받지 못했다.

```
RESULT pg=17.12 part=diverge 10 s later at most: sink_rows=20000 sink_position=0/3A0F028 primary_wal_end=0/3A100A8 primary: confirmed_flush_lsn=0/3A0F028 restart_lsn=0/3674F80 synced=false failover=true temporary=false invalidation_reason=- active=true
RESULT pg=17.12 part=diverge promoted: timeline_2_begins_at=0/3675DA8 sink_position=0/3A0F028 slot_is=before_the_sink_position sink_position_is=after_the_switch
RESULT pg=17.12 part=diverge rows 'only on the old primary': sink=20000 promoted_server=0
```

Sink는 새 원본에 없는 트랜잭션을 갖고 있고, Sink의 위치 `0/3A0F028`은 새 타임라인이 갈라진 곳 `0/3675DA8`보다 뒤다. 새 타임라인에서 그 사이의 LSN에는 다른 내용이 기록된다. Sink의 위치에서 스트림을 다시 시작하면 그 구간에서 커밋된 변경은 전달되지 않는다. 타임라인 검사가 막는 것이 이것이다: (1) Sink에만 있는 변경을 원본의 것으로 두는 것, (2) 새 타임라인에서 Sink의 위치보다 앞에 커밋된 변경을 건너뛰는 것.

승격 직후에는 다른 검사가 먼저 걸렸다.

```
RESULT pg=17.12 part=diverge step=at_once command="cdc --once" exit=1 said="ERROR cdc: the sink checkpoint 0/3A0F028 is beyond the end of the source's WAL 0/36B6000: the source was taken back to an earlier state, and changes it makes before reaching 0/3A0F028 again would be skipped"
```

이 검사(Sink의 위치가 원본의 WAL 끝보다 뒤)는 새 원본의 WAL이 Sink의 위치를 지나는 순간 통과한다. 그 뒤를 막는 것은 타임라인 검사뿐인데, 그 검사는 이 시점에 동작하지 않았다.

```
RESULT pg=17.12 part=diverge committed on the promoted server: 1 row 'after the promotion' at 0/36B7898, the sink's position is 0/3A0F028
RESULT pg=17.12 part=diverge committed on the promoted server: 40000 rows of order_items 'later on the new timeline', its WAL ends at 0/3E1B258 now: after_the_sink_position
RESULT pg=17.12 part=diverge promoted, 0.82 s after the promotion: system=7723127693673111585 checkpoint_timeline=1 wal_timeline=2 in_recovery=false
RESULT pg=17.12 part=diverge step=wal_passed command="cdc --once" exit=0 said=" INFO stream{run=1}: cdc_engine::supervisor: consumer ready mode=streaming start=0/3A0F028 until=0/3E1B258"
RESULT pg=17.12 part=diverge rows in the sink: 'after the promotion'=0 of 1, 'later on the new timeline'=40000 of 40000, 'only on the old primary'=20000 of 0
RESULT pg=17.12 part=diverge verifier after going on: state tables=12 source_rows=65436 events=86257 rebuilt_rows=85435 missing=0 extra=19999 different=1
RESULT pg=17.12 part=diverge the promoted server's control file names timeline 2 from 66.28 s after the promotion (checkpoint_timeout=5min, checkpoint_completion_target=0.9)
```

- **결함.** `cdc`는 타임라인을 `SELECT timeline_id FROM pg_control_checkpoint()`로 읽는다(`source_postgres::identity`, `apps/cdc/src/status.rs`, `apps/cdc/src/main.rs`의 `setup_sink`). 이 값은 제어 파일에 기록된 마지막 체크포인트의 타임라인이다. 승격된 서버가 제어 파일에 새 타임라인을 쓰기까지 측정한 시간은 66.28초(17.12), 67.08초(18.7), 69.05초(19.0)였다. 스크립트를 쓰기 전의 탐색 실행에서 대기 서버의 로그에 승격 직후 `checkpoint starting: force`가 있었다. 이 체크포인트가 `checkpoint_timeout × checkpoint_completion_target`(기본 270초)에 걸쳐 나눠 쓰이는 것으로 알고 있으나, 실험이 확인한 것은 측정한 시간뿐이다. `CHECKPOINT`를 실행하면 곧바로 2가 됐다.
- 그 사이에 `cdc`는 종료 코드 0으로 시작해 Sink의 위치부터 스트림을 읽었다. Sink의 위치보다 앞에 커밋된 행(`after the promotion`)은 전달되지 않았고, 옛 주 서버에만 있던 20,000행은 Sink에 남았다. `verifier state`는 `extra=19999 different=1`이다. 20,000행 가운데 하나는 새 원본이 같은 id를 다시 써서 `different`로 나왔다(시퀀스의 값도 대기 서버가 받은 데까지만 있다).
- 같은 값을 쓰는 `cdc status`, `cdc snapshot`, `cdc setup sink`도 그 시간 동안 옛 타임라인을 본다. `cdc status`는 3.3에 보인 대로다. `cdc setup sink`를 그 사이에 실행하는 경우는 실행하지 않았다.
- 실제로 쓰이는 타임라인은 `pg_walfile_name(pg_current_wal_lsn())`의 앞 8자리나 복제 명령 `IDENTIFY_SYSTEM`에서 읽을 수 있다. 실험은 앞의 것을 `wal_timeline`으로 출력했고, 승격 직후부터 2였다.

체크포인트가 끝난 뒤에는 3.3과 같이 거부한다.

이 결함을 고친 뒤의 결과는 3.7에 있다.

### 3.5 `synchronized_standby_slots`가 있을 때

실행: `sh experiments/failover/run.sh held`. `diverge`와 같은 순서에 주 서버의 `synchronized_standby_slots=failover_b`만 다르다.

```
RESULT pg=17.12 part=held 10 s later at most: sink_rows=0 sink_position=0/369CB58 primary_wal_end=0/3A36AD0 primary: confirmed_flush_lsn=0/369CB58 restart_lsn=0/2000048 synced=false failover=true temporary=false invalidation_reason=- active=true
RESULT pg=17.12 part=held promoted: timeline_2_begins_at=0/369D8B0 sink_position=0/369CB58 slot_is=before_the_sink_position sink_position_is=before_the_switch
RESULT pg=17.12 part=held rows 'only on the old primary': sink=0 promoted_server=0
RESULT pg=17.12 part=held after promotion: pipeline caught_up=yes restarts=0; verifier: state tables=20 source_rows=30003 events=31011 rebuilt_rows=30003 missing=0 extra=0 different=0
```

- 주 서버의 커밋은 기다리지 않고 끝났다(비동기 복제). 그러나 논리 walsender는 대기 서버가 받았다고 확인한 곳까지만 보냈다. 10초 동안 Sink에 20,000행 가운데 하나도 오지 않았고 Sink의 위치도 움직이지 않았다.
- 승격 뒤 Sink의 위치는 새 타임라인의 시작보다 앞이다. 20,000행은 Sink에도 새 원본에도 없다(장애 조치 자체가 잃은 것이다).
- 타임라인 기록을 손으로 고친 뒤(`manual step: UPDATE row_checkpoint SET timeline = 2`) 파이프라인은 Sink의 위치에서 이어 갔고, 그 뒤의 부하까지 전달한 다음 `verifier state`가 통과했다. `clean`과 `crash`도 같다.
- 대가: 대기 서버가 끊겨 있는 동안 파이프라인은 아무것도 받지 못한다. 그 동안의 지연과 주 서버의 WAL 보존량은 측정하지 않았다.

이 설정이 없으면(`async`) 결과는 장애의 순간에 대기 서버가 얼마나 뒤처져 있었는지에 달려 있다. 3회 모두 뒤처지지 않아 이어 간 결과가 같았지만, 그것을 보장하는 것은 없다.

### 3.6 결론

- 이어 가도 되는 조건은 하나로 줄어든다: **Sink의 위치 ≤ 새 타임라인이 시작한 위치**. 이 조건이 성립하면 Sink가 가진 것은 모두 새 원본에도 있고, Sink의 위치 뒤의 변경은 슬롯이 보존하고 있다. `synchronized_standby_slots`는 이 조건이 항상 성립하게 만드는 서버 쪽의 수단이다.
- 슬롯에 대한 조건은 지금의 시작 검사와 같다: 슬롯이 있고, 무효화되지 않았고, 그 위치가 Sink의 위치보다 뒤가 아니다.
- 지금의 `cdc`는 조건을 확인하지 않고 타임라인이 다르면 거부한다. 거부는 옳은 기본값이다. 다만 3.4의 결함 때문에 거부가 승격 직후에는 동작하지 않는다.

구현한다면 어느 Phase에서, 무엇을:

| 무엇을 | Phase | 내용 |
|---|---|---|
| 타임라인을 읽는 방법 | **고쳤다(3.7)** | 마지막 체크포인트가 아니라 지금 쓰고 있는 타임라인을 읽는다(`IDENTIFY_SYSTEM`, 또는 `pg_walfile_name(pg_current_wal_lsn())`). `source_postgres::identity`, `cdc status`, `cdc setup sink` 세 곳. 회귀 검사로 `experiments/failover/run.sh diverge`의 `wal_passed` 단계가 거부로 끝나야 한다. 결함의 수정이므로 장애 조치 기능과 따로, 먼저 한다 |
| 승격된 원본에서 이어 가기 | Phase 10(호환성 범위와 운영 문서를 정하는 단계) | 시작 검사에서 타임라인이 다르고 시스템 식별자가 같으면 새 타임라인의 이력(복제 명령 `TIMELINE_HISTORY`)에서 갈라진 위치를 읽는다. Sink의 위치가 그보다 앞이거나 같으면 Sink의 타임라인 기록을 Sink 트랜잭션으로 고치고 이어 간다. 뒤면 지금처럼 거부하고 4장의 절차를 안내한다. 기본은 거부로 두고 설정으로 켠다. Kafka Sink의 위치 레코드에도 같은 기록이 필요하다 |
| 슬롯의 failover 속성 | Phase 10 | 설정(`[source] failover = true`)이 있으면 `cdc setup source`와 처음 시작이 failover 슬롯을 만든다(17 이상). `cdc status`가 `failover`를 출력한다. 대기 서버의 사본 상태(`synced`, `temporary`)는 대기 서버에 접속해야 알 수 있으므로 운영 문서에 확인 방법을 적는다 |
| 검사 | 위와 같은 Phase | 이 실험을 `scripts/failover.sh`로 옮겨 `make failover`로 실행한다. 시뮬레이션에는 "타임라인이 바뀌고 Sink가 갈라진 위치의 앞/뒤에 있는 원본"을 넣는다 |

### 3.7 보고서 뒤: 3.4의 결함을 고친 결과

`source_postgres::TIMELINE`(`pg_walfile_name(pg_current_wal_lsn())`의 앞 8자리)을 `source_postgres::identity`, `cdc status`, `cdc setup sink`가 쓰게 했다. `experiments/failover/run.sh`의 `diverge`는 `wal_passed` 단계에서 `cdc`가 시작하면 실패하도록 바꿨다. 실행: `PG_VERSION=17 sh experiments/failover/run.sh diverge clean`(고친 바이너리).

```
RESULT pg=17.12 part=diverge step=at_once command="cdc --once" exit=1 said="ERROR cdc: the source is on timeline 2, the sink was set up on timeline 1: the source was promoted or restored to a point in time, and the sink checkpoint 0/3A35108 does not name a position of the new timeline"
RESULT pg=17.12 part=diverge step=wal_passed command="cdc --once" exit=1 said="ERROR cdc: the source is on timeline 2, the sink was set up on timeline 1: the source was promoted or restored to a point in time, and the sink checkpoint 0/3A35108 does not name a position of the new timeline"
RESULT pg=17.12 part=diverge step=wal_passed_timeline_set command="cdc --once" exit=0 said=" INFO stream{run=1}: cdc_engine::supervisor: consumer ready mode=streaming start=0/3A35108 until=0/3E3E890"
RESULT pg=17.12 part=diverge the promoted server's control file names timeline 2 from 68.32 s after the promotion (checkpoint_timeout=5min, checkpoint_completion_target=0.9)
ALL PASS: PostgreSQL 17.12: diverge clean
```

- 승격 직후와 새 원본의 WAL이 Sink의 위치를 지난 뒤, 제어 파일이 아직 타임라인 1을 말하는 동안에도 `cdc`는 타임라인이 다르다고 거부했다. 승격 직후에 먼저 걸리는 검사도 "WAL 끝보다 뒤"에서 타임라인으로 바뀌었다(타임라인을 먼저 본다).
- 타임라인 기록을 손으로 고치고 이어 가면(`wal_passed_timeline_set`) 3.4와 같은 결과다: 커밋된 행 하나를 건너뛰고 테이블이 다르다. 이 조건(Sink의 위치가 갈라진 위치보다 뒤)을 확인하는 것은 3.6의 "이어 가기"에 속하며 구현하지 않았다.
- 고친 뒤의 실행은 17.12의 `diverge`와 `clean`뿐이다. 18.7, 19.0의 장애 조치 실험과 나머지 부분은 고친 바이너리로 다시 실행하지 않았다.

## 4. 질문 2: 이어 갈 수 없을 때의 절차

실행: `sh experiments/failover/run.sh resnap`. 슬롯 동기화 없이(`cdc setup` 그대로) 부하를 전달한 뒤 파이프라인을 끝내고, 주 서버에서 Sink가 가진 `orders`의 행 5개를 지우고 1개를 고치고 1개를 넣었다. 대기 서버가 그것을 받은 뒤 주 서버를 죽이고 승격했다.

### 4.1 `cdc snapshot --all`은 충분한가

충분하지 않다. 손으로 세 가지를 고친 뒤에야 스냅샷이 실행됐다.

```
RESULT pg=17.12 part=resnap promoted: logical_slots=0
RESULT pg=17.12 part=resnap step=refused command="cdc --once" exit=1 said="ERROR cdc: replication slot row_lab_slot does not exist; run `cdc setup`"
RESULT pg=17.12 part=resnap step=refused status: attention the sink belongs to another source or timeline (7723128240364630049/row_lab, timeline 1) than the one that was asked (7723128240364630049/row_lab, timeline 2)
RESULT pg=17.12 part=resnap step=refused status: attention the sink has a position and the slot row_lab_slot does not exist: changes after that position cannot be delivered
RESULT pg=17.12 part=resnap step=refused command="cdc snapshot --all" exit=1 said="ERROR cdc: the sink belongs to another source (SourceId("7723128240364630049/row_lab"), timeline 1) than the one that is asked for a snapshot (SourceId("7723128240364630049/row_lab"), timeline 2)"
RESULT pg=17.12 part=resnap manual step: UPDATE row_checkpoint SET timeline = 2 (in the sink, by hand)
RESULT pg=17.12 part=resnap step=timeline_set command="cdc snapshot --all" exit=1 said="ERROR cdc: no pipeline has started on this sink yet: its first start takes the snapshot (CDC_SNAPSHOT), and tables can be asked for again afterwards"
RESULT pg=17.12 part=resnap step=timeline_set command="cdc --once" exit=1 said="ERROR cdc: replication slot row_lab_slot does not exist; run `cdc setup`"
RESULT pg=17.12 part=resnap manual step: pg_create_logical_replication_slot('row_lab_slot', 'pgoutput') on the promoted server: confirmed_flush_lsn=0/36AC1F0 restart_lsn=0/36AC1B8 synced=false failover=false temporary=false invalidation_reason=- active=false
RESULT pg=17.12 part=resnap step=slot_made command="cdc snapshot --all" exit=0 said=" INFO cdc: a snapshot is asked for; the pipeline that runs on this sink ends, and the next one that is started reads the tables before the stream tables=12"
RESULT pg=17.12 part=resnap step=slot_made command="cdc --once" exit=1 said="ERROR cdc: replication slot row_lab_slot is at 0/36AC1F0, ahead of the sink checkpoint 0/369D950: changes between the two were confirmed without being stored and may be missing"
RESULT pg=17.12 part=resnap manual step: UPDATE row_checkpoint SET end_lsn = '0/36AC1F0' (the new slot's position; in the sink, by hand)
RESULT pg=17.12 part=resnap step=position_set command="cdc --once" exit=0 said=" INFO stream{run=1}: cdc_engine::supervisor: consumer ready mode=streaming start=0/36AC1F0 until=0/36EA000"
```

| 단계 | `cdc snapshot --all` | `cdc` |
|---|---|---|
| 승격 직후(슬롯 없음, 타임라인 다름) | 거부: 다른 원본의 Sink | 거부: 슬롯이 없다 |
| 손으로 Sink의 타임라인 기록을 고친 뒤 | 거부: 이 Sink에서 파이프라인이 시작한 적이 없다 | 거부: 슬롯이 없다 |
| 손으로 새 원본에 슬롯을 만든 뒤 | 받아들임 | 거부: 슬롯의 위치가 Sink의 위치보다 뒤다 |
| 손으로 Sink의 위치를 새 슬롯의 위치로 고친 뒤 | | 스냅샷을 읽고 스트림으로 넘어간다 |

- 두 번째 줄의 `cdc snapshot` 오류 문구는 상황과 맞지 않는다. Sink는 사용 중이고 없어진 것은 슬롯이다(`may_ask`가 "위치가 0이거나 슬롯이 없다"를 한 문장으로 거부한다).
- 세 번째 줄의 거부는 요청된 스냅샷이 있어도 같다. 새 슬롯은 만들어진 순간의 위치를 갖고, 그 위치는 Sink의 위치보다 뒤다. 그 사이의 변경은 스냅샷이 덮으므로 잃는 것이 없지만, 시작 검사는 그것을 알지 못한다.
- Sink의 위치가 새 원본의 WAL 끝보다 뒤에 있는 경우(`diverge`)에는 세 번째 검사 대신 3.4의 "WAL 끝보다 뒤" 검사에 걸린다. `diverge`에서는 새 원본의 WAL이 Sink의 위치를 지난 뒤에 스냅샷을 요청했다.

### 4.2 그 사이의 삭제

스냅샷 뒤의 Sink를 두 가지로 읽었다. `verifier state`와, `orders`의 이벤트를 키 순서(`commit_lsn`, `event_index`)로 하나씩 적용하는 소비자 둘(`experiments/failover/tools.py consumer`)이다. `plain`은 `SNAPSHOT_BEGIN`에서 아무것도 하지 않고, `reset`은 그 테이블의 행을 모두 비운다.

```
RESULT pg=17.12 part=resnap after the pipeline ended, on the old primary: deleted orders 1000000000000011,1000000000000003,1000000000000016,1000000000000001,1000000000000008, 1 row updated, 1 inserted
RESULT pg=17.12 part=resnap verifier state: state tables=12 source_rows=25433 events=51726 rebuilt_rows=25433 missing=0 extra=0 different=0
RESULT pg=17.12 part=resnap verifier snapshot: snapshot tables=12 done=12 reads=25433 unpaired=0 mismatch=0 stray=0 repeated=0 early=0 gaps=0
RESULT pg=17.12 part=resnap consumer=plain table=orders source_rows=25142 rows=25147 extra=5 missing=0 different=0 extra_ids=1000000000000001,1000000000000003,1000000000000008,1000000000000011,1000000000000016
RESULT pg=17.12 part=resnap consumer=reset table=orders source_rows=25142 rows=25142 extra=0 missing=0 different=0
```

- Sink에는 지워진 5행의 `DELETE` 이벤트가 없다. 스냅샷은 지금 있는 행만 `READ`로 전달한다.
- `verifier state`는 통과한다. 테이블을 마지막 `SNAPSHOT_BEGIN` 뒤의 `READ`에서 시작하기 때문이다.
- 이벤트를 차례로 적용하는 소비자는 `SNAPSHOT_BEGIN`을 "이 테이블은 여기서 다시 시작한다"로 처리할 때만 원본과 같아진다. 그렇게 하지 않으면 지워진 5행이 남는다. 고친 행과 넣은 행은 `READ`가 덮어써서 어느 쪽이든 맞다.
- `diverge`에서도 같다. 옛 주 서버에만 있던 행은 `plain` 소비자에게 19,999개가 남고 `reset` 소비자에게는 남지 않는다.

```
RESULT pg=17.12 part=diverge verifier after the snapshot of every table: state tables=12 source_rows=65436 events=151717 rebuilt_rows=65436 missing=0 extra=0 different=0
RESULT pg=17.12 part=diverge after the snapshot: consumer=plain table=orders source_rows=25146 rows=45145 extra=19999 missing=0 different=0 extra_ids=2,3,4,5,6,7,8,9
RESULT pg=17.12 part=diverge after the snapshot: consumer=reset table=orders source_rows=25146 rows=25146 extra=0 missing=0 different=0
RESULT pg=17.12 part=diverge keys in the sink: greatest commit_lsn of the old timeline=0/3A0EFF8 commit_lsn of the snapshot=0/3E3008F
```

- 이벤트의 키에는 타임라인이 없다. 새 타임라인의 LSN은 갈라진 위치에서 다시 시작하므로, Sink가 그 위치보다 뒤까지 갖고 있으면 새 이벤트의 `commit_lsn`이 옛 이벤트보다 작을 수 있다. 실험에서는 "WAL 끝보다 뒤" 검사가 그 구간을 막아서 스냅샷의 `commit_lsn`(`0/3E3008F`)이 옛 이벤트의 최댓값(`0/3A0EFF8`)보다 컸다. 그 검사가 없으면 순서가 섞이고, 같은 LSN이 나오면 `ON CONFLICT DO NOTHING`이 새 이벤트를 버린다. 이 경우는 만들지 않았다.

### 4.3 새 Sink

새 원본의 슬롯을 지우고, 빈 데이터베이스에 `cdc setup sink`를 실행한 뒤 `cdc`를 시작했다. 손으로 고친 것은 없다.

```
RESULT pg=17.12 part=resnap new sink: command="cdc setup sink" exit=0 said=" INFO cdc: sink initialised source=7723128240364630049/row_lab position=0/0"
RESULT pg=17.12 part=resnap step=new_sink command="cdc --once" exit=0 said=" INFO stream{run=1}: cdc_engine::supervisor: consumer ready mode=streaming start=0/385F2A0 until=0/385F2D8"
RESULT pg=17.12 part=resnap new sink: verifier state: state tables=20 source_rows=30001 events=30041 rebuilt_rows=30001 missing=0 extra=0 different=0
```

이것이 지금 손대지 않고 되는 유일한 절차다. 옛 Sink의 이벤트와 스키마 버전의 번호는 이어지지 않는다. 소비자는 새 Sink를 처음부터 읽어야 한다.

### 4.4 결론

- `cdc snapshot --all`은 같은 타임라인의 원본에서 테이블을 다시 읽는 명령이다. 원본이 바뀐 Sink를 다시 맞추는 명령은 없다.
- 손으로 고친 세 가지(타임라인, 슬롯, 위치)는 서로 맞아야 하고, 하나라도 틀리면 변경을 잃는다. 운영자에게 SQL로 맡길 일이 아니다.
- 같은 Sink를 이어 쓰려면 소비자가 `SNAPSHOT_BEGIN`의 뜻을 알아야 한다. 지금 문서에는 그 규칙이 없다.

구현한다면 어느 Phase에서, 무엇을:

| 무엇을 | Phase | 내용 |
|---|---|---|
| 문서 | Phase 10(운영 문서) | 장애 조치 뒤의 절차로 "새 Sink에서 처음 시작"을 적는다. 소비자 규칙 "`SNAPSHOT_BEGIN`을 받으면 그 테이블의 행을 버린다"를 이벤트의 계약으로 적는다 |
| 원본이 바뀐 Sink를 다시 맞추는 명령 | Phase 10, 3.6의 "이어 가기"와 함께 | `cdc snapshot --all --new-timeline`(이름은 정하지 않았다): 시스템 식별자가 같은지 확인하고, 슬롯이 없으면 만들고, 한 Sink 트랜잭션으로 타임라인과 위치를 고치고 모든 테이블을 `pending`으로 만든다. Sink의 위치가 새 원본의 WAL 끝보다 뒤면 그 차이를 기록하고 위치를 새 슬롯의 것으로 내린다 |
| 오류 문구 | Phase 8의 후속 수정 | `cdc snapshot`이 슬롯이 없는 사용 중인 Sink에 대해 "시작한 적이 없다"고 말하지 않게 한다 |
| 이벤트의 키와 타임라인 | Phase 10에서 판단 | 같은 Sink를 타임라인을 넘어 이어 쓰기로 하면, 순서의 키에 타임라인(또는 Sink가 올리는 번호)을 넣을지 정해야 한다. 형식의 변경이므로 Debezium 호환 인코더와 함께 본다 |

## 5. 질문 3: PostgreSQL 15, 16

실행: `PG_VERSION=16 sh experiments/failover/run.sh resnap spare`, `PG_VERSION=15` 같다.

### 5.1 승격 뒤에 있는 것

```
RESULT pg=16.16 part=resnap promoted: logical_slots=0
RESULT pg=16.16 part=resnap step=refused command="cdc --once" exit=1 said="ERROR cdc: replication slot row_lab_slot does not exist; run `cdc setup`"
RESULT pg=16.16 part=resnap step=slot_made command="cdc --once" exit=1 said="ERROR cdc: replication slot row_lab_slot is at 0/367F5E8, ahead of the sink checkpoint 0/36711B0: changes between the two were confirmed without being stored and may be missing"
RESULT pg=16.16 part=resnap consumer=plain table=orders source_rows=25138 rows=25143 extra=5 missing=0 different=0 extra_ids=1000000000000001,1000000000000003,1000000000000008,1000000000000011,1000000000000016
RESULT pg=16.16 part=resnap consumer=reset table=orders source_rows=25138 rows=25138 extra=0 missing=0 different=0
RESULT pg=16.16 part=resnap new sink: verifier state: state tables=20 source_rows=29995 events=30035 rebuilt_rows=29995 missing=0 extra=0 different=0
RESULT pg=15.20 part=resnap promoted: logical_slots=0
RESULT pg=15.20 part=resnap new sink: verifier state: state tables=20 source_rows=29999 events=30039 rebuilt_rows=29999 missing=0 extra=0 different=0
```

승격된 서버에 논리 슬롯이 없다. 그 뒤는 4장과 같았다: `cdc`와 `cdc snapshot`의 거부, 손으로 고친 세 가지 뒤의 스냅샷, 소비자 둘의 차이, 새 Sink. 15.20과 16.16에서 `resnap`의 모든 단계가 17.12와 같은 결과였다.

### 5.2 16: 대기 서버에 미리 만든 논리 슬롯

16부터 대기 서버에서 논리 디코딩을 할 수 있다. 두 가지를 봤다. 파이프라인이 대기 서버에서 직접 읽을 수 있는가, 그리고 대기 서버에 파이프라인의 이름으로 슬롯을 미리 만들어 두면 승격 뒤에 쓸 수 있는가.

```
RESULT pg=16.16 part=spare step=on_standby command="cdc --once" exit=1 said="ERROR cdc: db error: ERROR: recovery is in progress"
RESULT pg=16.16 part=spare step=on_standby command="cdc status" exit=2
RESULT pg=16.16 part=spare on the standby: pg_create_logical_replication_slot said="(row_lab_slot,0/3000060)"
RESULT pg=16.16 part=spare after a load through the primary: standby confirmed_flush_lsn=0/3000060 restart_lsn=0/3000000 temporary=false active=false wal_kept_for_it_bytes=6766904 sink_position=0/3674138
RESULT pg=16.16 part=spare promoted: slot confirmed_flush_lsn=0/3000060 restart_lsn=0/3000000 temporary=false active=false
RESULT pg=16.16 part=spare promoted: timeline_2_begins_at=0/3674138 sink_position=0/3674138 slot_is=before_the_sink_position sink_position_is=equal_the_switch
RESULT pg=16.16 part=spare step=refused command="cdc --once" exit=1 said="ERROR cdc: the source is on timeline 2, the sink was set up on timeline 1: the source was promoted or restored to a point in time, and the sink checkpoint 0/3674138 does not name a position of the new timeline"
RESULT pg=16.16 part=spare manual step: UPDATE row_checkpoint SET timeline = 2 (in the sink, by hand)
RESULT pg=16.16 part=spare after promotion: pipeline caught_up=yes restarts=0; verifier: state tables=20 source_rows=29997 events=30984 rebuilt_rows=29997 missing=0 extra=0 different=0
RESULT pg=15.20 part=spare on the standby: pg_create_logical_replication_slot said="ERROR:  logical decoding cannot be used while in recovery"
```

- `cdc`는 대기 서버에서 읽지 못한다. 시작 상태를 읽는 질의(`pg_current_wal_lsn()`)가 복구 중인 서버에서 실패한다. `cdc status`는 종료 코드 2로 끝난다.
- 대기 서버에 만든 슬롯은 승격 뒤에도 있고, 만든 때의 위치에 머물러 있으므로 Sink의 위치보다 앞이다. 타임라인 기록을 손으로 고친 뒤 파이프라인은 그 슬롯으로 Sink의 위치에서 이어 갔고 `verifier state`가 통과했다. 17.12, 18.7, 19.0에서도 같았다.
- 이 실험은 파이프라인이 따라잡은 뒤에 주 서버를 죽였다. 16에는 `synchronized_standby_slots`가 없으므로 3.4의 경우(대기 서버가 받지 못한 것을 Sink가 갖고 있는 장애)를 막을 수단이 없다. 이어 가도 되는 조건(3.6)은 같고, 성립하는지는 장애마다 확인해야 한다.
- 비용: 아무도 전진시키지 않는 슬롯이다. 부하 한 번에 대기 서버가 그 슬롯을 위해 붙잡은 WAL이 약 6.8 MB였고, 전진시키지 않는 한 늘어난다. 주기적으로 전진시키는 것(`pg_replication_slot_advance`를 Sink의 위치까지)은 실행하지 않았다.
- 15는 대기 서버에 논리 슬롯을 만들지 못한다.

결론: 15, 16에서는 승격 뒤에 새 Sink(또는 4.1의 손작업 뒤 재스냅샷)가 남는다. 16의 예비 슬롯은 동작하지만 슬롯을 관리하는 별도의 수단이 있어야 한다.

구현한다면 어느 Phase에서, 무엇을:

| 무엇을 | Phase | 내용 |
|---|---|---|
| 문서 | Phase 10(호환성 범위) | 15, 16에서 원본의 장애 조치 뒤에는 새 Sink(또는 4.4의 명령)가 필요하다고 적는다 |
| 대기 서버의 예비 슬롯 | 구현하지 않기를 제안 | 16에서만 되고, 슬롯을 전진시키는 일을 `cdc`가 대기 서버에 접속해서 해야 한다. 17의 슬롯 동기화가 같은 일을 서버 안에서 한다 |
| 대기 서버에서 읽기 | 이후 | `cdc`가 대기 서버를 원본으로 쓰려면 `pg_current_wal_lsn()`을 쓰는 곳을 복구 중인 서버에서도 동작하게 바꿔야 한다. 장애 조치와는 다른 주제다 |

## 6. 질문 4: 엔진의 대기 인스턴스

실행: `sh experiments/failover/run.sh two takeover cut`(17.12, 서버 하나와 Sink 하나, 대기 서버 없음). 쓰는 쪽은 `producer demo 20`이다.

### 6.1 첫 프로세스가 도는 동안 두 번째를 시작하면

```
RESULT pg=17.12 part=two second pipeline: exit=1 after_s=30.49 said="ERROR cdc: replication slot row_lab_slot is in use by another connection (server process 121) after 30 s: another pipeline is running on this slot"
RESULT pg=17.12 part=two first pipeline: running=yes restarts=0 superseded=0 generation_before=1 generation_after=1
```

두 번째 프로세스가 30.49초 뒤 종료 코드 1로 끝났다. Sink를 열지 않았으므로 세대 번호는 그대로이고 첫 프로세스는 영향을 받지 않았다.

### 6.2 첫 프로세스를 `kill -9`로 죽이고 곧바로 두 번째를 시작하면

```
RESULT pg=17.12 part=takeover run=1 slot_free_s=0.00 second_streams_s=0.07 second_stored_first_event_s=0.16 second_restarts=0
RESULT pg=17.12 part=takeover run=2 slot_free_s=0.02 second_streams_s=0.08 second_stored_first_event_s=0.19 second_restarts=0
RESULT pg=17.12 part=takeover run=3 slot_free_s=0.02 second_streams_s=0.10 second_stored_first_event_s=0.21 second_restarts=0
RESULT pg=17.12 part=takeover run=4 slot_free_s=0.03 second_streams_s=0.09 second_stored_first_event_s=0.20 second_restarts=0
RESULT pg=17.12 part=takeover run=5 slot_free_s=0.04 second_streams_s=0.09 second_stored_first_event_s=0.19 second_restarts=0
RESULT pg=17.12 part=takeover runs=5 median_slot_free_s=0.02 median_second_streams_s=0.09 median_second_stored_first_event_s=0.19
```

| 측정(죽인 때부터, 5회) | 중앙값 | 범위 |
|---|---|---|
| 서버에서 슬롯이 풀림(`active_pid`가 바뀜, 20 ms 간격으로 확인) | 0.02초 | 0.00–0.04초 |
| 두 번째 프로세스가 스트림을 시작 | 0.09초 | 0.07–0.10초 |
| 두 번째 프로세스가 첫 이벤트를 저장 | 0.19초 | 0.16–0.21초 |

프로세스가 죽으면 운영체제가 접속을 닫고 서버가 곧바로 슬롯을 놓는다. 두 번째 프로세스는 재시작 없이 이어받았다. 같은 장비에서의 값이다.

### 6.3 첫 프로세스의 네트워크만 끊기면

첫 프로세스는 Toxiproxy를 거쳐 원본에 접속했고, 양방향의 데이터를 버리게 했다(접속은 열린 채). 두 번째 프로세스는 직접 접속했고, 끝날 때마다 1초 뒤 다시 시작했다.

```
RESULT pg=17.12 part=cut wal_sender_timeout=60s run=1 slot_free_s=60.01 second_stored_first_event_s=61.09 second_ended_before="attempt=1 exit=1 at_s=30.46;"
RESULT pg=17.12 part=cut wal_sender_timeout=60s run=1 first pipeline: lost_the_stream_s=60.01 restarts=4 superseded_s=never ended_by_itself=no last_said=" WARN stream{run=4}: cdc_engine::supervisor: restarting in 7.5s error=reading the start state took longer than 10 s attempt=4"
RESULT pg=17.12 part=cut wal_sender_timeout=60s runs=3 median_slot_free_s=59.07 median_second_stored_first_event_s=59.97
RESULT pg=17.12 part=cut wal_sender_timeout=10s run=1 slot_free_s=9.04 second_stored_first_event_s=9.33 second_ended_before=""
RESULT pg=17.12 part=cut wal_sender_timeout=10s run=1 first pipeline: lost_the_stream_s=9.02 restarts=4 superseded_s=never ended_by_itself=no last_said=" WARN stream{run=4}: cdc_engine::supervisor: restarting in 6.5s error=reading the start state took longer than 10 s attempt=4"
RESULT pg=17.12 part=cut wal_sender_timeout=10s runs=3 median_slot_free_s=9.04 median_second_stored_first_event_s=9.33
```

| `wal_sender_timeout` | 슬롯이 풀림(3회의 중앙값) | 두 번째가 첫 이벤트를 저장 | 그 전에 끝난 두 번째의 시도 |
|---|---|---|---|
| 60초(기본값) | 59.07초 | 59.97초 | 1회(30초 뒤 종료 코드 1) |
| 10초 | 9.04초 | 9.33초 | 없음 |

- 서버는 `wal_sender_timeout` 동안 응답이 없어야 walsender를 끝낸다. 그때까지 슬롯은 죽은 접속의 것이다. 시간이 설정보다 1초 짧은 것은 마지막 응답이 끊기 직전에 있었기 때문이다.
- 60초에서는 두 번째 프로세스의 첫 시도가 30초 뒤에 끝났다. 다시 시작하는 것이 있어야 인계가 된다.
- 첫 프로세스는 스스로 끝나지 않았다. 원본에 닿지 않는 동안 시작 상태를 읽는 데서 10초마다 포기하고 다시 시도한다. Sink의 소유자를 확인하는 것은 원본을 읽은 다음이어서, 밀려났다는 것(`superseded`)을 알지 못한다. 세대 번호 검사가 있으므로 Sink에 쓰지는 못한다. 해롭지는 않지만 프로세스가 남는다.
- Toxiproxy는 서버가 접속을 닫으면 그것을 첫 프로세스에 전달했다(`lost_the_stream_s`가 슬롯이 풀린 때와 같다). 서버의 종료도 전달되지 않는 단절은 실행하지 않았다. 그 경우를 위해 수신 쪽에 침묵 제한(서버의 `wal_sender_timeout`)이 있다(`cdc-engine`의 `receiver_actor.rs`).

### 6.4 대기 인스턴스에 지금 없는 것

| 필요한 것 | 지금 | 빠진 것 |
|---|---|---|
| 둘 중 하나만 쓴다(차단) | 있다. Sink의 세대 번호(`Claim`)와 슬롯의 단일 접속 | 없다 |
| 끝나지 않고 기다리기 | 없다. 슬롯이 사용 중이면 30초 뒤 종료 코드 1 | 대기 방식: 슬롯이 풀릴 때까지 주기적으로 다시 시도하고, 그 동안 Sink를 열지 않는다(지금도 열지 않는다) |
| 첫 프로세스가 죽었음을 아는 방법 | 슬롯의 `active`(서버가 접속의 끝을 알았을 때만 바뀐다) | 프로세스는 살아 있고 일하지 못하는 경우를 가르는 기록. Sink의 소유자 기록에 마지막 확인 시각을 넣으면(임대) 원본과 무관하게 알 수 있다 |
| 네트워크 단절에서의 인계 시간 | `wal_sender_timeout`(기본 60초) | 서버 설정을 줄이는 것 외에는 walsender를 끝내는 방법(`pg_terminate_backend`)뿐이고, `cdc_replicator`에게는 그 권한이 없다. 실행하지 않았다 |
| 밀려난 프로세스의 종료 | 커밋이나 유휴 확인에서 안다 | 원본에 닿지 않는 동안에는 알지 못한다(6.3). 시작 상태를 읽을 때 Sink의 소유자를 먼저 확인하면 된다 |

구현한다면 어느 Phase에서, 무엇을:

| 무엇을 | Phase | 내용 |
|---|---|---|
| 문서 | Phase 10(운영 문서) | 한 프로세스를 서비스 관리자로 다시 시작하게 두는 구성을 기본으로 적는다. 측정값: 프로세스가 죽은 경우 0.2초, 네트워크가 끊긴 경우 `wal_sender_timeout`. 두 번째 장비의 프로세스도 "끝나면 다시 시작"으로 같은 결과를 얻는다(6.3의 구성) |
| 밀려난 프로세스가 원본 없이도 끝난다 | Phase 8의 후속 수정 또는 Phase 9 | `inspect`에서 Sink의 소유자 확인을 원본의 질의보다 먼저 한다. 시뮬레이션에 "원본에 닿지 않는 동안 밀려난 파이프라인"을 넣는다 |
| 대기 방식(`cdc --standby`) | v1.0 이후 | 슬롯이 사용 중이면 끝나지 않고 기다린다. 종료 코드와 로그로 대기 중임을 알린다. v1.0의 범위(`pg-row-dev-plan-spec.md` 9장)에 고가용성이 없고, 다시 시작하는 구성으로 같은 인계 시간이 나오므로 뒤로 둔다 |
| Sink의 임대 | v1.0 이후, 대기 방식과 함께 | 소유자 기록에 마지막 확인 시각. 대기 프로세스가 "슬롯은 잡혀 있고 임대는 끝났다"를 보면 운영자에게 알린다. 슬롯을 강제로 빼앗는 것은 서버의 권한이 필요하므로 자동으로 하지 않는다 |

## 7. 구현 제안의 요약

| 순서 | 무엇을 | Phase | 근거 |
|---:|---|---|---|
| 1 | 타임라인을 지금 쓰는 WAL에서 읽는다 | **고쳤다(3.7)** | 3.4. 승격 뒤 66초 동안 시작 검사가 거부하지 않았다 |
| 2 | `cdc snapshot`의 오류 문구, 밀려난 프로세스의 소유자 확인 순서 | **고쳤다(Phase 9 Step 1)** | 4.1, 6.3 |
| 3 | 운영 문서: 장애 조치 뒤의 절차(새 Sink), `SNAPSHOT_BEGIN`의 소비자 규칙, failover 슬롯을 만드는 방법, 프로세스를 다시 시작하는 구성 | Phase 10 | 3.1, 4.2, 4.3, 6.2 |
| 4 | 승격된 원본에서 이어 가기(조건: Sink의 위치 ≤ 갈라진 위치), failover 슬롯 설정, `make failover` | Phase 10 | 3.5, 3.6 |
| 5 | 원본이 바뀐 Sink를 다시 맞추는 명령, 키의 타임라인 | Phase 10에서 판단 | 4.4 |
| 6 | 대기 방식과 Sink의 임대 | v1.0 이후 | 6.4 |

1은 결함의 수정이고 나머지와 독립이다. 4를 하지 않더라도 3의 문서는 필요하다.

## 8. 실행하지 않은 것

- Kafka Sink. 모든 실험의 Sink는 PostgreSQL이다. 타임라인 기록과 위치를 손으로 고치는 단계는 Kafka Sink에서 위치 레코드를 새로 쓰는 일이 되며, 해 보지 않았다.
- 슬롯이 Sink의 위치보다 뒤에 있는 승격. 어느 실행에서도 나오지 않았고, Sink를 과거로 되돌려 만들어 보지도 않았다.
- 체크포인트가 가장 오래 걸리는 경우(상한 270초로 계산한 값)와, 그 시간 동안의 `cdc setup sink`.
- 새 타임라인의 LSN이 Sink에 있는 옛 이벤트의 LSN과 겹치는 경우의 키 충돌(4.2). "WAL 끝보다 뒤" 검사를 손으로 넘겨야 만들 수 있다.
- `synchronized_standby_slots`의 비용: 대기 서버가 끊긴 동안의 지연과 WAL 보존량, 대기 서버가 여럿인 구성, 동기 복제(`synchronous_standby_names`)와의 조합.
- 옛 주 서버를 `pg_rewind`로 대기 서버로 되돌리는 것, 두 번째 장애 조치(타임라인 3), 계획된 전환(switchover), 시점 복구로 타임라인이 바뀐 원본.
- 2단계 커밋(`--two-phase`)과 DDL이 있는 부하. 부하는 `--ddl-one-in 0`으로 돌렸다.
- 6장의 실험은 17.12에서만, 한 장비에서 했다. 서버가 접속의 종료를 전달하지 못하는 단절, `pg_terminate_backend`로 슬롯을 놓게 하는 것, `tcp_keepalives_*`로 시간을 줄이는 것.
- 16의 예비 슬롯을 `pg_replication_slot_advance`로 전진시키는 운영.
- Patroni 같은 장애 조치 관리 도구와 관리형 서비스.
- 원본과 Sink의 버전이 다른 조합.
