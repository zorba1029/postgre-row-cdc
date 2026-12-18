# pg-row-cdc 개발 기록 — Phase 4 (v0.4 소스와 Sink의 분리, verifier, 부하 생성기)

Phase 4의 Step별 기록이다. Step의 정의는 [v0.4-spec.md](v0.4-spec.md) 9장, Phase의 위치는 [pg-row-dev-plan-spec.md](pg-row-dev-plan-spec.md) 9장에 있다. 각 항목은 구현 내용, 검증 결과, 확인된 사실, 남은 것을 적는다. 최신 Step이 아래에 온다. 브랜치는 `v0.4-separation`이다.

| Step | 내용 | 상태 | 날짜 |
|---:|---|---|---|
| 1 | Phase 4 스펙의 확정 | 완료 | 2026-12-19 |
| 2 | `verifier` 최종 상태 대조 | 예정 | |
| 3 | 접속 분리, Sink 인스턴스, 폴링 모드 삭제 | 예정 | |
| 4 | Sink 계약의 반영: 시작 상태, 세대 번호, advisory lock 제거, 유휴 전진의 측정 | 예정 | |
| 5 | Kafka 계약 실험 | 예정 | |
| 6 | 계정 분리와 권한 축소 | 예정 | |
| 7 | 호출의 시간 제한, 생존 확인 | 예정 | |
| 8 | 부하 생성기 | 예정 | |
| 9 | `verifier` 건별 대조, 부하 기록 대조 | 예정 | |
| 10 | 고장 주입의 재구성, 네트워크 고장 | 예정 | |
| 11 | 측정 재실행 | 예정 | |


## Step 1: Phase 4 스펙 (완료 2026-12-19)

### 스펙을 쓰기 전에 확인한 사실

계획 스펙 10장에 미결정으로 남아 있던 것을 임시 컨테이너(PostgreSQL 17, `postgres:17-alpine`)에서 확인했다.

- `test_decoding`은 이 이미지에 들어 있다. 슬롯을 만들고 SQL 함수(`pg_logical_slot_peek_changes`)로 읽을 수 있다.
- `LOGIN REPLICATION`만 가진 계정으로 되는 것: 위의 SQL 함수 호출, `START_REPLICATION`(pgoutput), `pg_replication_slots`와 `pg_current_wal_lsn()` 조회, `IDENTIFY_SYSTEM`, `pg_control_system()`. 안 되는 것: 테이블 조회(`permission denied for table orders`).
- `test_decoding`의 COMMIT 줄의 위치는 엔진의 `commit_lsn`과 다르다. 같은 트랜잭션(xid 743)에서 `test_decoding`은 `0/198D370`, 엔진은 `0/198D340`이었다. 앞의 것은 커밋 레코드의 끝, 뒤의 것은 시작으로 보인다. 트랜잭션 번호는 양쪽이 같다. 그래서 대조 키를 `(xid, 순번)`으로 잡았다.
- 롤백한 트랜잭션은 `test_decoding`의 출력에도 없다.
- `test_decoding`은 작은따옴표를 두 번 써서 이스케이프하고(`'a''b'`), NULL은 `null`로 적는다. DELETE는 `REPLICA IDENTITY FULL`에서 이전 행 전체를 싣는다.

### 초안에 대한 독립 검토 (2026-12-19)

초안 1판을 두 관점으로 따로 검토했다. 하나는 PostgreSQL의 동작과 빠진 고장 경우, 다른 하나는 계획과 코드와의 일치, 완료 조건의 검사 가능성이다. 검토는 문서와 코드를 읽은 것이며 실행한 것은 없다. 지적별 처리는 스펙 10장에 있다.

초안 1판에서 틀렸던 것:

- 원본의 침묵을 시간으로 재는 제한. 엔진이 1초마다 상태를 보고하므로 유휴 상태의 정상 원본은 아무것도 보내지 않는다. 거짓 재시작이 났을 것이다.
- 슬롯의 배타성만으로 실행을 하나로 제한할 수 있다는 판단. Sink에 쓰는 쪽이 하나임은 보장되지 않는다.
- 폴링 모드를 지우면 기준 경로가 없어진다는 서술. 폴링을 기준으로 쓰는 스크립트는 없다. 실제 문제는 판정 SQL(`sql/state-check.sql`)이 한 DB 안의 조인이라는 것이다.
- 새 시작 검사와 시뮬레이션의 `Append` 방식의 충돌을 보지 못했다. `world.rs`의 `committed()`는 `Transactional`에서만 체크포인트를 쓴다. 고치지 않으면 시드의 절반이 치명 종료된다.
- 반복 문자로 TOAST를 시험하려던 것. 압축돼 외부 저장이 되지 않는다.

확인하지 않은 것(해당 Step에서 확인한다):

- 복제 클라이언트(`pgwire_replication`)가 응답 요청을 켠 상태 보고를 지원하는지. Step 7.
- 강제 종료된 프로세스의 연결을 서버가 정리하는 데 걸리는 시간. 슬롯 사용 중의 재시도 시간 30초는 가정이다. Step 4.
- 원본을 과거로 되돌린 뒤 미래의 위치로 스트리밍을 요청했을 때의 서버 동작. 검토자의 지식에 근거한 서술이며 실행해 보지 않았다. Step 4.

### 결정 (2026-12-19)

스펙 7장의 10건을 모두 제안대로 정했다. 계획과 달라진 것은 여섯 가지다.

- 폴링 모드는 접속을 분리하는 Step 3에서 지운다. `bench.sh`의 폴링 대비 비교가 없어지고, 기존 수치는 `measurement.md`에 남는다.
- Step의 순서: `verifier` 최종 상태 대조가 Step 2, Kafka 계약 실험이 Step 5다.
- 호출의 시간 제한과 생존 확인을 이 Phase에 넣는다(Step 7).
- 시작 검사에 원본 식별자, 타임라인, WAL 끝을 넣는다.
- 실행을 하나로 제한하는 수단은 슬롯과 Sink의 세대 번호다. advisory lock은 없앤다.
- 부하의 표식을 위해 `orders`에 `origin` 열을 추가한다.

계획 스펙에 반영한 것: Phase 4의 Step 목록, Phase 8 Step 5(원본의 장애 조치 뒤 재개와 엔진의 고가용성 조사), 6.1의 `cdc` 권한, 8장의 디스크 부족 시점, 10장의 미결정 사항.

### 남은 것

- `CLAUDE.md`는 Phase 3을 현재 Phase로 적고 있다. 브랜치 `v0.4-separation`에서 코드가 바뀌는 Step 2 이후에 고친다.
- docx(`pg-row-cdc-plan.docx`)는 2026-12-19의 계획 변경과 Phase 3, 4를 반영하지 않는다.
