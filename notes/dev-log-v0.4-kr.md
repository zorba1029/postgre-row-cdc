# pg-row-cdc 개발 기록 — Phase 4 (v0.4 소스와 Sink의 분리, verifier, 부하 생성기)

[English](dev-log-v0.4.md) | 한국어

Phase 4의 Step별 기록이다. Step의 정의는 [v0.4-spec.md](v0.4-spec-kr.md) 9장, Phase의 위치는 [pg-row-dev-plan-spec.md](pg-row-dev-plan-spec-kr.md) 9장에 있다. 각 항목은 구현 내용, 검증 결과, 확인된 사실, 남은 것을 적는다. 최신 Step이 아래에 온다. 브랜치는 `v0.4-separation`이다.

| Step | 내용 | 상태 | 날짜 |
|---:|---|---|---|
| 1 | Phase 4 스펙의 확정 | 완료 | 2026-12-19 |
| 2 | `verifier` 최종 상태 대조 | 완료 | 2026-12-19 |
| 3 | 접속 분리, Sink 인스턴스, 폴링 모드 삭제 | 완료 | 2026-12-19 |
| 4 | Sink 계약의 반영: 시작 상태, 세대 번호, advisory lock 제거, 유휴 전진의 측정 | 완료 | 2026-12-19 |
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

## Step 2: verifier 최종 상태 대조 (완료 2026-12-19)

### 구현

- `apps/verifier`를 추가했다. `verifier state`는 저장된 이벤트로 테이블을 복원해 원본 테이블과 비교한다. 종료 코드는 일치 0, 불일치 1, 비교 불가 2다. 결과는 stdout에 한 줄(`state source_rows=… events=… rebuilt_rows=… missing=… extra=… different=…`)과 종류별 예 다섯 건까지를 낸다.
- 접속은 셋으로 나눠 받는다: `VERIFIER_SOURCE_URL`(원본 테이블), `VERIFIER_SINK_URL`(이벤트), `VERIFIER_WORK_URL`(작업 DB). 지금은 셋 다 `DATABASE_URL`로 넘어가 같은 DB를 가리킨다. Step 3에서 갈라진다.
- 방법: 원본의 행과 이벤트를 COPY로 작업 DB에 옮기고(프로그램의 메모리에 쌓지 않는다), 작업 DB에서 `jsonb_populate_record`로 이벤트의 텍스트 값을 원본의 열 타입으로 되돌려 복원 테이블을 만든 뒤 기본 키로 비교한다. 열 목록과 타입, 기본 키는 원본의 카탈로그에서 읽으므로 `orders`에 열이 추가돼도 고칠 것이 없다.
- 복원은 집합 연산이다. 이벤트 하나는 before 행의 키(이후 없음)와 after 행의 키(이후 있음)를 차례로 건드리고, 키마다 마지막으로 건드린 것이 그 행의 존재와 내용을 정한다. 기본 키를 바꾸는 UPDATE에서도 성립한다. 예전의 `state-check.sql`은 "id별 마지막 이벤트"여서 그 경우에 틀린다.
- 작업 DB의 테이블은 스키마 `verifier_work`에 두고 실행마다 다시 만든다. 불일치는 `verifier_work.differences`에 남는다.
- `verifier`는 `cdc-core`, `cdc-engine`, `source-postgres`, `sink-postgres`, `pgwire-replication`에 의존하지 않는다. `scripts/check-deps.sh`가 검사한다.
- `scripts/verify.sh`와 `scripts/bench.sh`의 판정을 `verifier state`로 바꾸고 `sql/state-check.sql`을 지웠다.
- `scripts/verifier-check.sh`와 `make verifier-check`를 추가했다. 임시 컨테이너(포트 55438)에서 이벤트를 일부러 손상시키고 검출되는지 본다. CI의 `verify` 작업에 넣었다.
- 워크스페이스 버전을 0.4.0으로 올렸다.

### 스펙과 다른 점

- 스펙 3.7은 "양쪽에서 행마다 해시를 구해 기본 키별로 비교"라고 적었다. 구현은 원본의 행 전체를 작업 DB로 복사해 같은 DB 안에서 비교한다. 불일치가 났을 때 양쪽의 값을 그대로 보여 줄 수 있고, 두 서버의 설정 차이가 텍스트 표현에 끼어들지 않는다. 원본 테이블 전체를 한 번 읽는 비용은 해시 방식과 같고, 네트워크로 옮기는 양은 더 많다.

### 검증

| 검사 | 결과 |
|---|---|
| `make check` | 통과. `verifier`의 의존 규칙 포함 |
| `make verifier-check` | 통과. 손상 없음 → 0. 마지막 이벤트의 값 변경 → `different=1`. 마지막 DELETE 삭제 → `extra=1`. INSERT 삭제 → `missing=1`. 마지막 UPDATE 삭제 → `different=1`. 접속 불가 → 코드 2 |
| `make verify` (기본값: 100만 행, 12회) | ALL PASS. 조건 3: 강제 종료 12회, 이벤트 32,760건. 조건 9: 29초, 12 MB |

시험 데이터에는 NULL, 따옴표와 쉼표가 든 값, 외부 저장되는 크기의 무작위 값이 들어 있다.

### 실행하지 않은 것

- `make bench`. 판정 한 줄만 바뀌었다. Step 11에서 다시 실행한다.
- CI. push 뒤에 GitHub에서 확인된다.

### 남은 것

- 기본 키를 바꾸는 UPDATE는 복원 논리가 다루지만 시험 데이터에 없다. `orders.id`가 `GENERATED ALWAYS`여서 지금 스키마로는 만들 수 없다. Step 8의 부하 생성기에서 다룬다.
- `verifier`는 쓰기가 멈췄는지, 엔진이 따라잡았는지를 확인하지 않는다. 호출하는 스크립트가 보장한다. Step 9에서 대조 구간의 끝을 다룰 때 넣는다.

## Step 3: 접속 분리, Sink 인스턴스, 폴링 모드 삭제 (완료 2026-12-19)

### 구현

- 접속 설정을 나눴다. `DATABASE_URL`은 없앴다.

| 변수 | 쓰는 곳 | 기본값(실습 환경) |
|---|---|---|
| `CDC_SOURCE_URL` | `cdc`, `cdc tap` | `127.0.0.1:55432/row_lab` |
| `CDC_SINK_URL` | `cdc`, `cdc inspect`, `cdc setup` | `127.0.0.1:55436/row_sink` |
| `CDC_SOURCE_ADMIN_URL` | `cdc setup`, `producer` | `127.0.0.1:55432/row_lab` |
| `VERIFIER_SOURCE_URL`, `VERIFIER_SINK_URL` | `verifier` | 위의 원본, Sink |
| `VERIFIER_WORK_URL` | `verifier` | `127.0.0.1:55436/row_verify` |

- `cdc setup`은 원본에 테이블, Publication, 슬롯을 만들고 Sink에 `row_events`, `row_checkpoint`를 만든다. 원본에는 엔진의 테이블이 없다.
- 원본과 Sink의 URL이 같은 서버의 같은 데이터베이스를 가리키면 `cdc`와 `cdc setup`이 거부한다. 호스트, 포트, 데이터베이스 이름을 비교하며 사용자는 보지 않는다. 호스트의 별칭(`localhost`와 `127.0.0.1`)은 구별하지 못한다. Step 4에서 서버의 식별자로 보강한다.
- `PgConnector`는 시작 검사용 SQL 연결을 원본과 Sink에 하나씩 둔다. `sink-postgres`에 `connect`를 추가했다.
- `cdc tap`은 원본만 쓴다. 슬롯의 위치에서 시작하고 Sink의 체크포인트를 읽지 않는다. `cdc inspect`는 Sink만 쓴다.
- 폴링 모드를 지웠다: `apps/cdc/src/polling.rs`, `--mode`, v0.1의 `--crash-after-sink`, Makefile의 `MODE`.
- Compose: 서비스 `source`(55432)와 `sink`(55436). `SOURCE_PORT`, `SINK_PORT`로 포트를 바꿀 수 있고, `smoke.sh`와 `live-test.sh`가 같은 변수를 읽는다. Sink 서버에는 `verifier`의 작업 DB `row_verify`를 만든다(`sql/sink-instance.sql`).
- `scripts/pair.sh`: 임시 원본과 Sink 한 쌍을 띄우는 공통 부분. `verify.sh`(55433, 55443), `bench.sh`(55434, 55444), `verifier-check.sh`(55438, 55448)가 쓴다.
- `verify.sh`: Sink를 막는 잠금과 Sink 연결의 종료는 Sink 서버에서 한다. 조건 6에 "Sink 서버만 재시작"을 추가했다(재시작 4회). 원본에 `row_events`, `row_checkpoint`가 없는지 확인한다.
- `bench.sh`: 폴링과의 비교를 뺐다. 지연은 Sink의 커밋 시각을 원본으로 가져가 원본의 커밋 시각과 비교한다. 유휴 구간의 원본 WAL 증가량을 함께 낸다.

### 스펙과 다른 점

- 스펙 3.1은 `cdc tap`이 임시 슬롯을 쓴다고 적었다. 구현은 지금처럼 본 슬롯을 읽는다. 임시 슬롯은 만든 시점 이후의 변경만 보여 주므로 `--once`(이미 있는 것을 모두 보여 주고 끝남)가 뜻을 잃는다. 본 슬롯을 읽으므로 `cdc`가 실행 중일 때는 `tap`을 쓸 수 없다. 이 점은 전과 같다.

### 검증

| 검사 | 결과 |
|---|---|
| `make check` | 통과 |
| `make verifier-check` | 통과 |
| `make verify` (기본값) | ALL PASS. 조건 6: 재시작 4회(walsender, Sink 연결, 원본 재시작, Sink 재시작). 조건 3: 32,775건. 조건 9: 30초, 12 MB. 원본에 엔진의 테이블 없음 |
| `smoke.sh`, `live-test.sh` | 통과. 별도의 Compose 프로젝트(포트 55452, 55456)에서 실행했다 |
| `bench.sh` 축소 실행(`LAT_N=40 IDLE_SECS=15 SMALL_TX=2000 BIG_ROWS=20000`) | 끝까지 실행됨. 지연 p50 5.7 ms / p95 9.4 ms. 유휴 15초의 원본 WAL 증가 56바이트. 수치의 기록은 Step 11에서 한다 |
| 같은 DB를 가리키는 URL | 거부됨 |

### 확인된 사실

- 분리한 뒤 유휴 구간의 원본 WAL 증가가 15초에 56바이트였다. 같은 DB일 때는 유휴 전진이 약 10초마다 Sink 트랜잭션의 WAL을 만들었다(계획 스펙 3.1). 엔진이 없을 때와의 비교는 Step 4에서 한다.

### 실수

- `tap --once`를 접속 변수 없이 한 번 실행해 실습용 원본(55432)에 연결했다. `tap`은 읽기만 하고 위치를 보고하지 않으므로(`reported_flush=0/0`) 슬롯과 데이터는 바뀌지 않았다. 실습 환경은 건드리지 않는다는 규칙에 어긋난 실행이었다.

### 남은 것

- 실습 환경의 Compose 서비스 이름이 `db`에서 `source`로 바뀌었다. 예전 컨테이너(`postgres-row-cdc-db-1`)가 55432를 쓰고 있으면 `make up`이 포트 충돌로 실패한다. 한 번 `docker compose down --remove-orphans`를 실행해야 한다. 예전 컨테이너의 데이터는 없어진다.
- README와 `CLAUDE.md`는 아직 예전 구성(한 DB, 폴링 모드, `DATABASE_URL`)을 적고 있다. Phase의 끝에서 한 번에 고친다.
- advisory lock은 그대로다. Step 4에서 없앤다.

## Step 4: Sink 계약의 반영 (완료 2026-12-19)

### 구현

- `cdc-core`: Sink 계약 S1~S6을 `Sink` 트레이트의 문서 주석으로 적었다. 시작 상태를 넓혔다: `StartState`에 원본의 식별자(`SourceId`)와 타임라인, `SinkState`(초기화되지 않음, 또는 초기화됨{원본, 타임라인, 체크포인트}), `SlotState`에 슬롯을 읽고 있는 서버 프로세스. `SourceId`는 엔진이 같은지만 비교하는 값이다.
- `cdc-engine`의 `start_check`는 시작 위치를 돌려준다. 위치는 항상 Sink가 기록한 체크포인트다. 거부하는 경우는 일곱 가지다: 슬롯 없음, 슬롯 무효화, 초기화되지 않은 Sink, 다른 원본, 다른 타임라인, 체크포인트보다 앞선 슬롯, 원본의 WAL 끝을 넘는 체크포인트.
- 슬롯이 사용 중이면 1초마다 다시 보며 30초까지 기다린 뒤 치명 오류로 끝난다.
- 세대 번호(S6): `row_checkpoint.generation`. `PgSink`는 열 때 번호를 올리고, 커밋의 체크포인트 갱신을 자기 번호일 때만 한다. 갱신된 행이 없으면 Sink 트랜잭션을 되돌리고 치명 오류(`superseded`)로 끝난다.
- Sink의 초기화: `cdc setup`이 `row_checkpoint`에 원본의 식별자(`pg_control_system()`의 system_identifier와 데이터베이스 이름), 타임라인(`pg_control_checkpoint()`), 슬롯의 현재 위치를 쓴다. 이미 있으면 그대로 둔다. 슬롯은 전부터 있었는데 Sink만 새로 초기화하는 경우에는 경고를 남긴다.
- advisory lock을 없앴다(`source-postgres`, `apps/cdc`). 원본에 대한 엔진의 SQL은 조회뿐이다.
- 같은 DB의 검사를 보강했다: 시작 검사에서 Sink 서버의 식별자를 읽어 원본과 같으면 거부한다. URL의 호스트 별칭으로 피할 수 없다.
- 시험용 크레이트: `Append` 방식이 위치를 기록한다. 이벤트를 저장한 뒤 별도의 단계로 기록하며, 그 사이에 프로세스가 죽거나 기록이 실패할 수 있다. 두 방식 모두 세대 번호를 지킨다. 외부에서 닥치는 일 여섯 가지(`Disaster`: 슬롯 무효화, Sink 교체, 다른 원본, 타임라인 변경, 되돌린 원본, 다른 엔진이 슬롯을 차지함)와, 실행 중에 다른 엔진이 Sink를 여는 경우(`rival_at`), 직전 프로세스의 연결이 남아 슬롯이 잠시 사용 중으로 보이는 고장(`slot_busy`)을 추가했다.

### 시뮬레이션이 찾은 엔진의 결함

- 슬롯이 다른 엔진에 잡혀 있고 접속이 간헐적으로 실패하면 엔진이 끝나지 않았다. 30초 대기의 시작 시각을 실행(life)마다 새로 잡았기 때문에, 조회가 일시 오류로 실패해 재시작할 때마다 대기가 처음부터 다시 시작됐다. 200개 시드 중 4개에서 "진행 없음"으로 나타났다. 대기 시작 시각을 재시작에 걸쳐 유지하도록 고쳤다. 검토에서 지적된 "두 프로세스가 번갈아 슬롯을 잡으며 끝없이 재시도"와 같은 계열의 문제다.
- 처음에는 "슬롯이 잠시 사용 중"을 조회 횟수로 모형화했다. 재시작 대기(최대 30초)가 끼면 횟수는 적어도 시간이 30초를 넘어 정상 실행이 거부됐다. 엔진이 아니라 모형의 잘못이어서 가상 시간 기준으로 바꿨다.

### 스펙과 다른 점

- 스펙 3.2의 S5는 시작 상태에 세대 번호를 포함한다고 적었다. 엔진은 세대 번호를 쓰지 않으므로 `SinkState`에 넣지 않았다. 번호는 Sink 구현 안에만 있다.
- 스펙 3.3은 타임라인을 `IDENTIFY_SYSTEM`에서 읽는다고 적었다. 구현은 `pg_control_checkpoint()`에서 읽는다. 시작 검사용 연결이 복제 연결이 아닌 일반 SQL 연결이기 때문이다. 이 값은 마지막 체크포인트 시점의 타임라인이다.

### 검증

| 검사 | 결과 |
|---|---|
| `make check` | 통과. 시작 검사의 단위 테스트는 거부 일곱 가지를 다룬다 |
| `make sim SEEDS=50000` | 위반 0건 |
| 변형 시험(2,000 시드) | 원본 식별자 비교 제거 → 81건 실패. 타임라인 비교 제거 → 71건. WAL 끝 비교 제거 → 55건. 사용 중인 슬롯을 기다리지 않음 → 69건 |
| `verify.sh` (`ROUNDS=6 BIG_ROWS=100000`) | ALL PASS. 새 조건 `match`, `one`, `i7` 포함 |
| `make verifier-check` | 통과 |

새 조건의 내용:

- `match`: 빈 Sink, 다른 원본의 Sink, 다른 타임라인, 되돌린 원본, 원본 자신을 Sink로 준 경우를 각각 거부하고 재시도하지 않는다. 앞의 네 가지는 Sink의 `row_checkpoint`를 고쳐서 만든 상태다. 실제로 원본을 되돌리거나 승격시킨 것은 아니다.
- `one`: 두 번째 `cdc`가 30초 뒤 "in use by another connection"으로 끝난다. `kill -9` 직후의 재시작은 성공한다. 실행 중에 세대 번호를 올리면 다음 커밋에서 `superseded`로 끝나고 재시도하지 않는다.
- `i7`: `autovacuum=off`, `checkpoint_timeout=30s`로 고정한 원본에서, 서버가 가라앉은 뒤 45초 동안의 WAL 증가량이 엔진이 없을 때 0바이트, 있을 때 0바이트였다. 그 구간에 슬롯은 전진했다.

### 확인된 사실

- 변형 "체크포인트 대신 슬롯의 위치에서 시작"은 시뮬레이션이 검출하지 않는다. 슬롯의 위치는 체크포인트 이하이므로 이미 저장한 이벤트를 다시 받을 뿐이고, 불변식(at-least-once)을 어기지 않는다. 검출의 공백이 아니다.
- 슬롯의 전진은 원본의 WAL을 만들지 않는다(`i7`).

### 실행하지 않은 것

- `make verify`의 기본값(100만 행, 12회)은 이 Step에서 돌리지 않았다. 축소 실행만 했다.
- 실제로 원본을 되돌리거나 승격시킨 시험. Step 10에서 다룬다.
- 강제 종료된 프로세스의 연결을 서버가 정리하는 데 걸리는 시간은 재지 않았다. `one`에서 `kill -9` 직후의 시작이 성공한 것만 확인했다. 30초는 여전히 가정이다.

### 남은 것

- 원본을 되돌린 뒤 새로 쓴 WAL이 체크포인트를 넘어서면 WAL 끝 검사로는 알 수 없다. 스펙 6장에 넣을 한계다.
- 초기화된 Sink를 다시 초기화하는 명령이 없다. `row_events`와 `row_checkpoint`를 비우고 `cdc setup`을 다시 실행해야 한다.

---

## Step 5: Kafka 계약 실험 (완료 2026-12-19)

결과와 Phase 6에 넘기는 제약은 `kafka-contract-report.md`에 있다. 여기에는 만든 것, 고친 것, 검증을 적는다.

### 구현

- `experiments/kafka-contract/`: 루트 워크스페이스 밖의 별도 워크스페이스다. `cdc-core`와 `cdc-engine`을 경로로 참조하고 rdkafka 0.40을 쓴다. 루트의 `make check`와 `Cargo.lock`에 영향을 주지 않는다.
- 결정적 생성기 Source, `KafkaSink`, `KafkaConnector`, 토픽을 처음부터 읽는 검사기, 시나리오 스크립트 `run.sh`. 실행은 `make kafka-contract`이고 약 25분 걸린다. 브로커는 포트 55492의 일회용 컨테이너다.

### 실험이 바꾼 계약과 코드

| 대상 | 변경 |
|---|---|
| `cdc-core` `port.rs` | S6의 문구. `Connector::open`의 규칙 두 가지: 전에 연 Sink가 아직 최신일 때만 다시 연다. 키로 중복을 버리지 못하는 Sink는 유일한 쓰는 쪽이 된 뒤 위치를 다시 비교한다 |
| `sink-postgres` | `PgSink::connect`가 전에 받은 세대 번호를 받는다. 세대 번호를 올리는 `UPDATE`가 그 번호와의 비교를 조건으로 가진다. 다르면 치명 오류 `superseded` |
| `apps/cdc` | `PgConnector`가 자신이 연 Sink의 세대 번호를 기억하고 `inspect`와 `open`에서 비교한다 |
| `cdc-testkit` | 위반 `TookSinkBack`. 고장 `superseded_unclear`(밀려난 Sink의 커밋이 일시 오류로 실패한다). `FakeConnector`와 `MemorySink::open`의 비교 |
| `scripts/verify.sh` | 조건 `one`에 추가: 커밋할 것이 없는 동안 밀려난 파이프라인이 다른 이유로 재시작할 때 Sink를 되찾지 않고 끝난다 |
| `v0.4-spec.md` | 3.2의 S6과 `open`의 규칙, 11장(확정 뒤의 수정) |

Step 4의 구현에는 이 틈이 있었다. 밀려난 파이프라인은 커밋할 때만 그 사실을 알았다. 유휴 상태에서 밀려난 뒤 연결이 끊겨 재시작하면 Sink를 다시 열어 세대 번호를 올렸고, 그 결과 새 파이프라인이 밀려났다.

### 검증

| 검사 | 결과 |
|---|---|
| `make check` | 통과 |
| `make sim SEEDS=50000` | 위반 0건 |
| 변형 시험(5,000 시드) | `inspect`와 `open`의 비교를 모두 제거 → 344건 실패. `open`의 비교만 제거 → 4건. `inspect`의 비교만 제거 → 0건 |
| `make kafka-contract` | 모든 시나리오가 파티션 1개와 3개에서 통과 |
| `verify.sh` (`ROUNDS=6 BIG_ROWS=100000`) | ALL PASS. `one`의 새 검사 포함 |

### 확인된 사실

- `inspect`의 비교만 없앤 변형은 검출되지 않는다. 판정은 `open`의 비교가 하고, `inspect`의 비교는 Source를 열기 전에 끝내기 위한 것이다. 검출의 공백이 아니다.
- 브로커가 밀려난 생산자에게 주는 오류는 실행마다 달랐다(`_FENCED`, `InvalidProducerEpoch`, `Unknown broker error`). 마지막 것은 브로커 로그의 `PREPARE_EPOCH_FENCE` 상태에서의 `IllegalStateException`이었다.
- rdkafka 0.40의 `commit_transaction`은 전달되지 않은 메시지가 있으면 약 105 ms가 걸린다.

### 실수

- 새 토픽을 만든 직후에 읽어 `NotLeaderForPartition`으로 `setup`이 실패했다(파티션 3개에서 한 번). `setup`이 일시 오류에 한해 다시 시도하게 했다.
- 한 번의 전체 실행에서 비용 측정의 세 번째 경우가 실패했다. 오류 출력을 버리는 구간이어서 원인을 확인하지 못했다. 그 직후 컨테이너 런타임이 응답하지 않았고, 런타임을 다시 시작한 뒤의 전체 실행에서는 통과했다. 재현되면 `run.sh`의 그 구간에서 오류 출력을 남기도록 고친다.
- 처리량을 접속과 초기화 시간까지 포함해 계산했다. 첫 이벤트부터 마지막 커밋까지로 고쳤다.

### 남은 것

- 포기한 호출이 나중에 끝나는 경우가 시뮬레이션에 없다. Step 7에서 넣는다.
- 보고서 6장의 제약(트랜잭션 제한 시간, 묶음 상한, 위치를 읽는 방법)은 Phase 6의 입력이다.

---

## Step 6: 계정 분리와 권한 축소, `setup`의 분리 (완료 2026-12-19)

### 구현

- `cdc setup source`: 관리자 접속(`CDC_SOURCE_ADMIN_URL`)으로 테이블, Publication, 슬롯, 계정 둘을 만든다.
  - `cdc_replicator`: `LOGIN REPLICATION`. 테이블 권한이 없다. 파이프라인과 `cdc tap`이 쓴다.
  - `cdc_verifier`: `LOGIN REPLICATION`과 `public.orders`의 `SELECT`.
  - 비밀번호는 `CDC_REPLICATOR_PASSWORD`, `CDC_VERIFIER_PASSWORD`에서 읽고, 없으면 실습용 값을 쓴다. 이미 있는 계정은 바꾸지 않는다.
- `cdc setup sink`: 복제 계정으로 원본의 식별자, 타임라인, 슬롯 위치를 읽어 Sink를 초기화한다. 관리자 접속을 쓰지 않는다.
- `cdc setup`은 둘을 차례로 한다.
- 기본 접속과 스크립트(`pair.sh`, `smoke.sh`, `live-test.sh`)를 바꿨다. `cdc`는 `cdc_replicator`로, `verifier`는 `cdc_verifier`로 원본에 접속한다. 관리자 접속은 `setup source`, `producer`, 스크립트의 `psql`만 쓴다.
- `verify.sh`에 검사 `role`을 넣었다.

### 스펙을 쓰기 전의 가정을 확인한 결과 (PostgreSQL 17, 일회용 컨테이너)

`LOGIN REPLICATION`만 가진 계정으로:

| 동작 | 결과 |
|---|---|
| `pg_control_system()`, `pg_control_checkpoint()`, `pg_replication_slots`, `pg_current_wal_lsn()` | 된다. 시작 검사에 필요한 조회가 모두 된다 |
| `public.orders`의 조회, 삽입 | 거부(`permission denied for table orders`) |
| `public` 스키마에 테이블 생성 | 거부 |
| 임시 테이블 생성 | 된다 |
| 슬롯의 생성, 전진, 삭제 | 된다 |

마지막 두 행은 스펙 6장에 한계로 넣었다.

### 검증

| 검사 | 결과 |
|---|---|
| `make check` | 통과 |
| `verify.sh` (`ROUNDS=6 BIG_ROWS=100000`, `i7` 제외) | ALL PASS. 모든 조건에서 파이프라인이 `cdc_replicator`로 접속했다(조건 2) |
| `role` | 실행 중인 복제 연결의 계정이 `cdc_replicator`다. 그 계정의 테이블 조회, 삽입, 수정, 삭제, 테이블 생성을 서버가 거부한다. `cdc_verifier`는 조회만 된다. 두 계정이 소유한 객체가 없고(조건 1), 속성은 `REPLICATION`뿐이다 |
| `make verifier-check` | ALL PASS |
| `make smoke`, `make live` | 통과(실습 DB) |

### 실수

- `smoke`와 `live`를 다른 포트의 일회용 컨테이너에서 돌리려고 `SOURCE_PORT`, `SINK_PORT`를 준 채 `make smoke`를 실행했다. `make smoke`는 `make up`을 먼저 실행하므로, 실습 컨테이너가 바뀐 포트 설정으로 다시 만들어졌다. 실습 컨테이너에는 볼륨이 없어 그 안의 데이터(주문, 슬롯, 이벤트)가 없어졌다. 포트를 되돌려 다시 만들고 `smoke`와 `live`를 실습 DB에서 실행해 초기화된 상태로 두었다.
- 고칠 점: `SOURCE_PORT`와 `SINK_PORT`가 같은 Compose 프로젝트의 컨테이너를 다시 만들게 한다. 다른 포트로 실습 환경을 하나 더 띄우려면 프로젝트 이름도 달라야 한다. Step 10에서 스크립트를 다시 구성할 때 다룬다.

### 실행하지 않은 것

- `i7`(3분)은 이 Step에서 다시 돌리지 않았다. 계정만 바뀌었고 Step 5의 실행에서 통과했다.
- `make bench`. Step 11에서 실행한다.

### 남은 것

- Sink의 계정은 관리자 그대로다.
- 스펙 3.7의 "`cdc setup`은 남아 있는 `verifier` 슬롯을 알린다"는 `verifier`가 슬롯을 쓰기 시작하는 Step 9에서 넣는다.

---

## Step 7: 호출의 시간 제한, 생존 확인 (완료 2026-12-19)

### 구현

| 대상 | 내용 |
|---|---|
| `cdc-engine` Sink Actor | Sink의 `write`, `commit`, `discard`, `close`를 호출마다 30초로 제한한다. 넘으면 일시 오류다 |
| `cdc-engine` Supervisor | 시작 상태 조회와 `open`을 10초로 제한한다. 재시작할 때 체크포인트와 WAL 끝의 차이(`behind_bytes`)를 경고로 남긴다 |
| `cdc-engine` Receiver Actor | `Source::silence_limit` 동안 `next`가 아무것도 주지 않으면 일시 오류로 끝낸다. 채널이 차서 원본을 읽지 않은 시간은 세지 않는다 |
| `cdc-core` | `Source::silence_limit`. `Connector::open`의 규칙: 응답을 잃은 열기를 자신의 것으로 알아봐야 한다 |
| `source-postgres` | `wal_sender_timeout`을 읽어 그 값을 한계로 알린다. 유휴 상태에서 클라이언트가 먼저 보고하지 않게 해, 서버가 응답을 요구하는 keepalive를 보내게 한다 |
| `sink-postgres`, `apps/cdc` | `row_checkpoint.owner`. 프로세스마다 정한 이름으로 Sink를 연다. 허용하는 이전 보유자는 첫 시도 전에는 누구나, 첫 시도 뒤에는 자신과 그때의 보유자, 성공을 안 뒤에는 자신뿐이다 |
| `cdc-testkit` | 고장 다섯 가지: 돌아오지 않는 `write`, 돌아오지 않는 `commit`(저장 전, 저장 뒤, 버린 뒤에 저장), 침묵하는 원본, 돌아오지 않는 접속, 응답을 잃은 열기. Sink의 지연을 1–25초로 늘렸다(원본의 침묵 한계 10초보다 길다) |

### 생존 확인의 방법을 정한 근거

- pgwire-replication 0.5의 소스를 확인했다. 클라이언트가 응답을 요구하는 상태 보고를 보내는 기능이 없고, TCP keepalive 설정도 없다. 서버가 응답을 요구한 keepalive에는 라이브러리가 바로 답한다.
- 유휴 상태에서 라이브러리는 `idle_wakeup_interval`(기본 10초)마다 스스로 보고한다. 그러면 서버는 소식을 계속 듣고 있으므로 묻지 않는다. 이 간격을 24시간으로 늘려 서버가 묻게 했다. 위치가 올라갔을 때의 보고(1초 안)는 그대로다.
- 채널이 찬 동안에도 서버와의 연결이 유지되는 것은 조건 5(Sink를 15초 막음, `wal_sender_timeout=5s`)가 계속 통과하는 것으로 확인했다.

### Step 5의 결함

Sink를 여는 호출이 서버에서 성공하고 응답만 잃으면, Step 5의 구현은 기억하는 세대 번호가 옛 값이어서 다음 시도에서 `superseded`로 끝났다. 시간 제한을 넣으면서 이 경우를 모형에 넣었고(`open_unconfirmed`), 이름 비교로 바꿨다. 변형 "첫 시도 전의 보유자만 허용"은 3,000 시드 중 1,558건이 실패한다.

### 검증

| 검사 | 결과 |
|---|---|
| `make check` | 통과. 엔진 시험 둘 추가: 느린 Sink를 죽은 원본으로 보지 않는다, 침묵하는 원본과 응답 없는 Sink와 접속을 포기한다 |
| `make sim SEEDS=50000` | 위반 0건. 새 고장 포함 |
| 변형 시험(3,000 시드) | Sink 호출 제한 제거 → 292건 실패. 침묵 한계 제거 → 122건. 접속 제한 제거 → 1,315건 |
| 변형 "채널이 찬 시간도 침묵으로 센다" | 시뮬레이션은 검출하지 않는다(불필요한 재시작은 불변식을 어기지 않는다). 엔진 시험 `a_slow_sink_is_not_taken_for_a_dead_source`가 검출한다 |
| `verify.sh` `hang` | 원본 컨테이너를 얼리면(`docker pause`) 10초 뒤 알아내고, Sink를 얼리면 30초 뒤 알아낸다. 얼린 동안 재시작을 반복하고 프로세스는 끝나지 않는다. 풀면 따라잡고 최종 상태가 일치한다 |
| `verify.sh` `quiet` | 유휴 원본(`wal_sender_timeout=10s`)에서 600초 동안 재시작이 없고 같은 연결이 유지된다. 그동안 서버의 `reply_time`이 전진했다 |
| `verify.sh` 전체 (`ROUNDS=6 BIG_ROWS=100000`) | ALL PASS: 4 6 5 stop 3 9 match one 8 7 hang quiet i7 |

### 실수

- 변형 시험 스크립트가 원본 파일을 `mv`로 되돌려 수정 시각이 과거로 돌아갔고, cargo가 변경을 알지 못해 변형된 바이너리로 "기준" 실행을 했다(2,192건 실패로 보였다). 되돌린 뒤 수정 시각을 갱신하게 고치고 기준과 변형을 다시 실행했다.

### Kafka 실험에 미친 영향 (Phase 종료 때 확인함)

엔진의 30초 제한 때문에 Kafka 실험의 "토픽 없음" 경우가 달라졌다. 전에는 클라이언트가 약 32초 뒤 치명 오류를 냈는데, 이제는 엔진이 30초에 `commit`을 포기해 일시 오류로 재시작을 반복한다(재시작 7회까지 관찰). Sink가 스스로 실패를 판정하는 시간이 엔진의 호출 제한보다 짧아야 한다는 뜻이다. 실험의 클라이언트 설정 `topic.metadata.propagation.max.ms`를 10초로 줄였으나, 다시 실행하는 도중 컨테이너 런타임이 응답하지 않게 되어 결과를 확인하지 못했다. 보고서의 오류 분류 결과는 Step 5의 엔진으로 얻은 것이다. Phase 종료 검증(2026-12-19)에서 `ONLY=errors`를 다시 실행했다: "토픽 없음"은 13초 뒤 치명 오류로 끝나고 재시작이 없으며, 나머지 네 경우도 통과했다.

컨테이너 런타임(OrbStack)은 이 날 두 번 멈췄고, 두 번 모두 그 로그에 장비의 `sleep`이 기록된 직후였다. 긴 실행은 `caffeinate -i`로 감싸 실행한다.

### 실행하지 않은 것

- Kafka 실험의 오류 분류 시나리오(위).
- 프록시로 한 방향만 끊는 경우. Step 10에서 한다.
- `wal_sender_timeout=0`인 서버에서의 동작은 경고가 나오는 것만 코드로 정했고 실행하지 않았다.

### 남은 것

- 생존 확인은 받는 방향만 본다. 스펙 6장에 한계로 넣었다.
- 시간 제한 값(30초, 10초)은 상수다. Phase 8에서 설정으로 옮긴다.

---

## Step 8: 부하 생성기 (완료 2026-12-19)

### 구현

| 대상 | 내용 |
|---|---|
| `apps/producer/src/plan.rs` | 시드에서 세션별 트랜잭션 열을 만든다. DB를 보지 않는다. 행은 세션이 스스로 정한 키로 가리키고, 행이 없는 문장은 아무것도 바꾸지 않으므로 어떤 문장도 앞 문장의 결과에 의존하지 않는다 |
| `apps/producer/src/load.rs` | 세션마다 접속 하나로 계획을 실행한다. 보내기 전에 SQL을 `session-N.sql`에 쓰고, 끝난 뒤 결과를 기록 파일(JSON 줄)에 쓴다. 결과는 `committed`, `rolled_back`, `unknown`(커밋 도중 연결이 끊김)이다. 문장마다 번호, 종류, 부분 롤백 여부, 바뀐 행 수를 남긴다 |
| `producer load` | `--seed --run --sessions --transactions --big-rows --two-phase --journal --sql-log --plan-only`. `demo`와 `create`는 그대로다 |
| `sql/source.sql` | `orders.origin` 열. `id`는 `GENERATED BY DEFAULT` |
| `scripts/verify.sh` `load` | 같은 시드를 새 원본 둘에서 실행해 SQL이 같은지 본다(조건 9). 두 번째 실행은 파이프라인과 함께 하고 최종 상태 대조, 표식 수, 서버가 실제로 지난 경로를 확인한다 |

부하의 구성: INSERT(여러 행), 공유 행의 `ON CONFLICT`, UPDATE, 긴 값을 건드리지 않는 UPDATE와 바꾸는 UPDATE, DELETE, 지운 뒤 같은 키로 INSERT, 기본 키 변경, 같은 행을 여러 번 UPDATE, COPY, SAVEPOINT와 부분 롤백(중첩 포함), 서브트랜잭션 70개, 열어 둔 채 기다리는 트랜잭션, 수만 행 INSERT, 발행 대상 밖의 테이블만 바꾸는 트랜잭션, 롤백(12%), 2단계 커밋과 2단계 롤백.

### 스펙과 다른 점

- 표식에 실행 번호(`--run`)를 더했다. 스펙 11장에 적었다.
- 공유 행은 4개다. 처음 12개로 두었을 때 교착이 시드 8개 중 4개에서 한 건도 없었다(합계 4건). 행이 없으면 UPDATE가 잠금을 잡지 않기 때문이다. 공유 행 두 개를 세션이 정한 순서로 50 ms 간격을 두고 바꾸는 단계를 더하고 행을 4개로 줄여, 시드마다 8–37건이 됐다(`deadlock_timeout=100ms`).

### 검증

| 검사 | 결과 |
|---|---|
| `make check` | 통과. 계획의 단위 시험 5개: 같은 설정이면 같은 SQL, 표식이 첫 문장, 문장 번호와 `origin`의 일치, 모든 형태가 나온다, 긴 값이 무작위다 |
| `verify.sh` `load` (시드 1, 세션 6, 세션당 300) | 두 실행의 SQL이 같다. 커밋 1,500, 롤백 300(그중 서버가 끝낸 것 22), 결과 미상 0. 이벤트 518,027건, 최종 상태 일치, 재시작 0회. 서버가 디스크로 넘긴 트랜잭션 532개, 표에 남은 긴 값 588개. 커밋으로 기록된 트랜잭션 수와 Sink의 표식 수가 같고 중복이 없다 |
| `verify.sh` `4 3` | 통과 (`source.sql` 변경 뒤) |
| `make verifier-check` | ALL PASS |

### 실행하지 않은 것

- `verify.sh` 전체와 `make smoke`, `make live`. 이 Step은 엔진을 바꾸지 않았고 `producer demo`, `create`의 코드는 그대로다. 실습 DB에는 `origin` 열이 아직 없으며 다음 `cdc setup`에서 생긴다.
- 고장 아래의 부하. Step 10에서 한다.

### 남은 것

- 기록 파일과 Sink의 문장 단위 대조(부분 롤백한 문장의 표식이 없는지)는 Step 9의 `verifier`가 한다. 이 Step의 표식 검사는 트랜잭션 단위다.
- 세션 사이의 실행 순서는 재현되지 않는다. 교착으로 끝나는 트랜잭션은 실행마다 다를 수 있다.

---

## Step 9: `verifier`의 건별 대조와 부하 기록 대조 (완료 2026-12-19)

### 구현

| 대상 | 내용 |
|---|---|
| `apps/verifier/src/decoding.rs` | `test_decoding` 출력의 해석기. 엔진의 코드를 쓰지 않는다. 따옴표, `null`과 문자열 `'null'`, 대괄호가 든 타입 이름, 따옴표로 감싼 열 이름, 변경 없는 TOAST 표지(이전 행에서 채운다)를 다룬다 |
| `apps/verifier/src/events.rs` | `reference start`가 쓰기가 없을 때 슬롯 `verifier_reference`를 만든다. `events`는 슬롯을 소비하지 않고 읽어 작업 DB에 저장한 뒤 슬롯을 전진시키고, Sink의 이벤트와 `(xid, 트랜잭션 안의 순번)`으로 맞춘다. 결과: `missing`, `extra`, `different`, `misordered` |
| `apps/verifier/src/journal.rs` | `journal FILE...`. 결과: `missing`, `duplicated`, `rolled_back_present`, `undone_present`, `statement_rows`, `unrecorded` |
| `apps/cdc` | `setup source`가 남아 있는 `verifier` 슬롯과 그것이 붙잡은 WAL의 크기를 경고한다 |
| `scripts/verify.sh` `load` | 최종 상태 대조에 더해 건별 대조와 부하 기록 대조를 한다 |
| `scripts/verifier-check.sh` | 두 대조의 손상 검출 13가지와 슬롯 정리 |

### 실행해서 알게 된 것

- `test_decoding`은 UPDATE와 DELETE의 이전 행에서 NULL인 열을 출력하지 않는다. 처음 실행에서 `note`가 NULL인 모든 UPDATE가 "다름"으로 나왔다. before는 양쪽에서 NULL 열을 뺀 뒤 비교하게 했다. 값이 있는 열이 NULL로 바뀐 것은 그대로 검출된다. 스펙 6장에 한계로 넣었다.
- `cdc --once`의 체크포인트는 WAL의 끝에 못 미칠 수 있다(마지막 커밋 뒤의 레코드). 파이프라인이 멈춘 상태의 대조를 위해 `--wait 0`(Sink의 위치까지 비교)을 두었다.

### 검증

| 검사 | 결과 |
|---|---|
| `make check` | 통과. `verifier` 단위 시험 14개 |
| `verify.sh` `load` | 트랜잭션 1,428개, 이벤트 518,119건: 건별 대조 불일치 0, 순서 불일치 0. 부하 기록 1,717건(커밋 1,428, 롤백 289): 여섯 종류 모두 0. 대조 뒤 기준 슬롯이 없다 |
| `make verifier-check` 건별 | 이벤트 삭제 → `missing=1`. after의 값 변경, before의 값 변경 → `different=1`. 두 이벤트의 순번 교환 → `different=2`. 없는 이벤트 추가, 없는 트랜잭션 추가 → `extra=1`. 트랜잭션의 위치 이동 → `misordered>0` |
| `make verifier-check` 부하 기록 | 커밋된 트랜잭션 전체 삭제 → `missing=1`. 같은 표식 추가 → `duplicated=1`. 롤백된 표식 추가 → `rolled_back_present=1`. 부분 롤백한 문장의 표식 추가 → `undone_present=1`. 문장의 행 하나 삭제 → `statement_rows=1`. 기록에 없는 표식 추가 → `unrecorded=1` |
| `make verifier-check` 슬롯 | 대조가 끝나면 슬롯이 없다. 슬롯 없이 `events`를 실행하면 판정 없이 코드 2. `cdc setup source`가 남은 슬롯을 알린다 |
| `verify.sh` `4 3` | 통과 |

### 실행하지 않은 것

- `verifier`가 기준을 저장한 뒤 슬롯을 전진시키기 전에 죽는 경우. 다음 실행이 슬롯을 저장된 위치로 먼저 옮기도록 코드를 두었으나 그 경로를 실행하지 않았다.
- `verify.sh` 전체. 엔진의 코드는 바뀌지 않았다.

### 남은 것

- 기준과 엔진은 서버의 논리 디코딩과 "변경 없는 TOAST를 이전 행에서 채운다"는 규칙을 공유한다. 그 부분의 오류는 건별 대조가 보지 못하고, 최종 상태 대조와 부하 기록 대조가 본다.
- `verifier`는 Sink의 완료 위치를 `row_checkpoint`에서 읽는다. Sink를 읽는 SQL은 `events.rs`의 `sink` 모듈과 `journal.rs`의 한 문장에 모여 있다. Phase 6에서 Kafka용으로 바꿀 자리다.

---

## Step 10: 실제 시스템의 고장 주입 (완료 2026-12-19)

### 구현

| 대상 | 내용 |
|---|---|
| `scripts/faults.sh`, `make faults` | 부하 생성기가 계속 쓰는 동안 고장을 차례로 주고, 끝에 세 가지 대조를 한다. 엔진은 Toxiproxy를 거쳐 원본과 Sink에 접속하고, 부하 생성기와 `verifier`는 직접 접속한다. 약 12분 |
| `scripts/pair.sh` | 프록시의 시작과 정리, 고장을 넣고 빼는 함수(`proxy_start`, `toxic`, `heal`) |
| `apps/producer` | 커밋의 응답을 잃은 경우의 판정을 오류의 종류(SQLSTATE 08, 57, 코드 없음)로도 한다. 준비만 된 채 남은 2단계 트랜잭션은 다시 접속해 롤백한다. `--pause-ms` |
| `apps/cdc` 커넥터 | Sink에 접속하지 못하면 원본의 슬롯이 확인한 위치와 WAL 끝의 차이를 경고로 남긴다 |
| `cdc-engine` Receiver Actor | 원본이 스트림을 끝내면 일시 오류다. `Source::close`는 15초로 제한한다 |
| `Makefile`, `compose.yaml`, `smoke.sh`, `live-test.sh` | 다른 포트의 실습 환경은 별도의 Compose 프로젝트가 된다 |
| CI | `faults` 작업 |

고장의 순서: 엔진 종료 네 지점(`--crash-at`)과 `kill -9` 직후의 재시작, walsender 종료, 원본 재시작(테이블에 쓴 트랜잭션이 열려 있는 상태), Sink 재시작, Sink 60초 단절, 그리고 원본 쪽과 Sink 쪽 각각에 양방향 무응답, 엔진이 보내는 방향만 무응답, 서버가 보내는 방향만 무응답, 300 ms 지연, 20 kB/s 대역 제한, 연결 초기화. 고장마다 엔진이 알아챈 것(재시작 횟수 증가)과 고장을 푼 뒤 Sink가 그때의 WAL 끝에 이르는 것을 확인한다.

"거부" 행(슬롯 무효화, 앞선 슬롯, 맞지 않는 Sink, 되돌린 원본, 두 번째 엔진)은 `verify.sh`의 `7`, `8`, `match`, `one`이 이미 확인한다. 이 스크립트에 넣지 않았다.

### 실행해서 알게 된 것

- Sink에 닿지 않는 동안에는 Step 7의 경고("the source keeps the WAL")가 나오지 않았다. 그 경고는 Sink의 체크포인트를 읽은 뒤에 나오기 때문이다. 처음 실행에서는 그 전에 나온 줄을 세어 통과했고, 단절 구간의 줄만 세도록 고치자 실패했다. 커넥터가 원본의 슬롯에서 읽어 남기게 했다.
- 원본을 재시작하는 순간에 부하의 세션이 연 트랜잭션이 우연히 0개인 실행이 있었다. 테이블에 쓴 트랜잭션 하나를 일부러 열어 두고, 그 행이 Sink에 없는 것을 확인하게 했다.

### 검증

| 검사 | 결과 |
|---|---|
| `make faults` 3회 연속 (최종 코드) | 모두 통과. 실행마다 부하 21–23회, 트랜잭션 약 10,100–11,100개, 이벤트 약 150,000–160,000건, 엔진 재시작 15회. 최종 상태, 건별, 부하 기록 대조 모두 불일치 0. 결과 미상 트랜잭션 0 |
| `make check`, `make sim` | 통과 (엔진 수정 뒤) |
| `verify.sh` `4 6 5 stop 3` | 통과 (엔진 수정 뒤) |
| 다른 포트로 `make up` | 기본 실습 환경의 컨테이너가 그대로다(ID와 시작 시각 비교) |

### 원인을 찾지 못한 실패 한 건

엔진을 고치기 전의 전체 실행 한 번에서 walsender 종료 뒤 20초 동안 엔진의 로그가 멈췄다(재시작도 저장도 없음). 프로세스는 살아 있었다. 그때는 로그가 `info` 수준이었고 실패 시 로그를 지웠으므로 어디에서 멈췄는지 알 수 없다. 같은 구간을 5회 다시 실행해 재현하지 못했고, 정상인 경우에는 서버의 종료 오류(57P01)를 받은 즉시 재시작한다. 코드 검토에서 로그 없이 멈출 수 있는 경로 하나(`Source::close`에 시간 제한이 없음)를 찾아 고쳤으나, 그것이 이 실패의 원인이라는 증거는 없다. 이후 스크립트는 엔진의 디버그 로그를 켜고 실패하면 `target/faults-logs`에 남긴다.

### 실수

- 반복 실행을 실행마다 `caffeinate`로 감쌌고, 실행 사이의 틈에 장비가 유휴 절전에 들어가 컨테이너 런타임이 2시간 반 동안 멈췄다. 긴 실행은 전체를 `caffeinate -i` 하나로 감싼다.
- Step 6에서 실습 DB를 다시 만든 원인(다른 포트를 지정해도 같은 Compose 프로젝트)을 이 Step에서 고쳤다.

### 실행하지 않은 것

- `verify.sh` 전체는 이 Step에서는 엔진 수정 뒤에 다시 실행하지 않았다. Phase 종료 검증에서 실행했다(아래).
- 부하 생성기의 "결과 미상" 경로(커밋 도중 연결 끊김)는 3회 실행에서 한 번도 생기지 않았다. 코드는 있으나 실제로 지난 적이 없다.
- CI의 `faults` 작업은 GitHub에서 실행해 보지 않았다.

---

## Step 11: 측정 재실행 (완료 2026-12-19)

### 구현

| 대상 | 내용 |
|---|---|
| `scripts/bench.sh` | `RTT_MS`: 엔진만 Toxiproxy를 거치게 하고 프록시마다 양방향에 왕복의 절반씩 지연을 준다. `RTT_MS=1`은 지연 0으로 프록시만 거친다. 시작과 지연 표본의 대기를 고정 시간에서 조건 확인으로 바꿨다(지연이 있으면 시작이 2초를 넘는다) |
| `notes/measurement.md` | v0.4의 절을 앞에 추가했다. v0.2의 측정은 그대로 뒤에 둔다 |

### 결과

| 항목 | 직접 (2회) | 프록시, 지연 0 | 왕복 +2 ms | 왕복 +20 ms |
|---|---:|---:|---:|---:|
| 지연 p50 / p95 (ms) | 6.7 / 11.2, 5.1 / 8.6 | 6.1 / 9.5 | 27.5 / 33.3 | 150.0 / 197.1 |
| 단일 행 트랜잭션 20,000건 (행/초) | 60,606, 58,824 | 60,606 | 13,889 | 3,484 |
| 20만 행 트랜잭션 (행/초) | 80,000, 79,365 | 78,125 | 32,733 | 13,396 |
| 최대 RSS (MB) | 9 | 9 | 9 | 9 |

- 분리 구성의 값은 v0.2와 같은 수준이다.
- 왕복 지연이 있으면 이벤트 하나의 지연이 왕복 약 7회분 늘어난다. Sink 트랜잭션 하나에 드는 왕복 횟수 때문이다. 줄이는 작업(문장의 파이프라인 전송, INSERT 묶음 크기)은 Phase 8의 항목으로 둔다.
- 메모리는 지연과 무관하다.

### 실행하지 않은 것

- 직접 접속만 두 번, 나머지는 한 번씩 측정했다.
- 손실과 흔들림이 있는 네트워크, 큰 행에서는 측정하지 않았다.

---

## Phase 4 종료 (2026-12-19)

### 최종 검증

Step 11까지의 코드에서 한 번에 실행했다.

| 검사 | 결과 |
|---|---|
| `make check` | 통과 |
| `make sim SEEDS=50000` | 위반 0건 |
| `make verifier-check` | 통과 (손상 20가지를 대조별로 검출, 슬롯 정리, 설정 경고) |
| `make verify BIG_ROWS=100000 ROUNDS=6` | 전체 통과: `4 6 5 stop 3 9 match one 8 7 hang quiet load i7`. `quiet`는 600초. `load`: 이벤트 503,660건, 세 대조 불일치 0 |
| `make faults` | Step 10에서 3회 연속 통과 (엔진 수정 뒤, 같은 코드) |
| Kafka 실험 `ONLY=errors` | 다섯 경우 통과 |

### 완료 조건 (`v0.4-spec.md` 5장)

| 번호 | 조건 | 확인한 곳 |
|---:|---|---|
| 1, 2 | 원본에 엔진의 객체가 없고, 쓰기 권한 없이 동작한다 | `verify`의 `separation`, `role` |
| 3 | 유휴 상태에서 원본의 WAL을 만들지 않는다 | `verify`의 `i7` |
| 4 | 짝이 맞지 않는 상태를 거부한다 | `verify`의 `match`, `8`, `7`. 시뮬레이션 |
| 5 | 응답 없는 상대에서 멈추지 않는다 | `verify`의 `hang`, `quiet`. `faults`의 `net`. 시뮬레이션 |
| 6 | 실행이 하나로 제한된다 | `verify`의 `one` |
| 7 | `verifier`의 각 대조가 오류를 검출한다 | `verifier-check` |
| 8 | 부하와 고장 아래에서 대조가 통과한다 | `faults` |
| 9 | 부하가 재현된다 | `verify`의 `load` |
| 10 | Phase 3의 검증이 유지된다 | `make check`, `make sim` |
| 11, 12 | Kafka 계약 실험과 보고서 | `make kafka-contract`, `kafka-contract-report.md` |
| 13 | 측정을 다시 했다 | `measurement.md` |

### 남은 것

- Step 10의 실패 한 건(walsender 종료 뒤 20초 무반응)은 원인을 찾지 못했다. 이후 전체 3회와 이 검증에서 다시 나타나지 않았다. 다시 나타나면 `target/faults-logs`의 디버그 로그로 확인한다.
- Kafka 실험은 `errors`만 다시 실행했다. 나머지 질문은 Step 5 뒤의 실행(사용자 실행, 전체 통과) 이후 다시 실행하지 않았다.
- `verifier`가 기준 변경을 저장한 뒤 슬롯을 전진시키기 전에 죽는 경로는 실행해 보지 않았다.
- 부하 생성기의 "결과 미상" 경로는 실제 실행에서 지난 적이 없다.
- CI의 `faults` 작업과 그 밖의 변경된 작업은 GitHub에서 실행해 보지 않았다(Step 2 이후의 커밋을 올리지 않았다).
- 왕복 지연에 따른 처리량 저하(왕복 20 ms에서 초당 3,484행)는 측정만 했다. Phase 8의 항목이다.
- README와 `CLAUDE.md`를 이 Phase의 상태로 고쳤다. `pg-row-cdc-plan.docx`는 고치지 않았다.
