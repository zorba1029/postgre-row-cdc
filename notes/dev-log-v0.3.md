# pg-row-cdc 개발 기록 — Phase 3 (v0.3 구조 재편과 시뮬레이션)

Phase 3의 Step별 기록이다. Step의 정의는 [v0.3-spec.md](v0.3-spec.md) 8장, Phase의 위치는 [pg-row-dev-plan-spec.md](pg-row-dev-plan-spec.md) 9장에 있다. 각 항목은 구현 내용, 검증 결과, 확인된 사실, 남은 것을 적는다. 최신 Step이 아래에 온다. 브랜치는 `v0.3-restructure`다.

| Step | 내용 | 상태 | 날짜 |
|---:|---|---|---|
| 1 | Phase 3 스펙의 확정 | 완료 | 2026-12-19 |
| 2 | 워크스페이스로 재편 | 완료 | 2026-12-19 |
| 3 | 인터페이스 도입 | 완료 | 2026-12-19 |
| 4 | `cdc-testkit` | 완료 | 2026-12-19 |
| 5 | 시뮬레이션 실행기, `make sim`, CI | 예정 | |
| 6 | 고장 지점을 `Probe`로, `event` 로그를 `debug`로 | 예정 | |
| 7 | 디코더의 속성 테스트 | 예정 | |

## Step 1: Phase 3 스펙 (2026-12-19)

### 구현 내용

- `notes/v0.3-spec.md` (신규): 크레이트 구성과 의존 방향, 소스와 Sink와 연결자 인터페이스의 초안, 가상 시간에 의한 결정적 실행 규칙, 시험용 크레이트의 고장 모형과 불변식 검사, 완료 조건 8개, Step 7개.
- 다중 테이블과 타입을 다룬 이전 초안을 `notes/v0.6-spec-draft.md`로 옮겼다. 계획 스펙에서 Phase 6으로 밀렸기 때문이다.
- 개발 기록을 Phase별 파일로 나눴다. 기존 `dev-log.md`는 `dev-log-v0.2.md`가 됐다.

### 확인된 사실

- Tokio는 `test-util` 기능과 단일 스레드 런타임에서 시간을 멈춘 채 시작할 수 있고, 할 일이 없으면 다음 타이머까지 시각을 자동으로 넘긴다. `select!`는 기본적으로 분기를 무작위 순서로 확인하며 `biased;`로 고정할 수 있다. 순서의 시드를 정하는 런타임 옵션은 불안정 기능이다. (2026-12-19, Tokio 문서)
- 현재 코드에서 시각을 읽는 곳은 `Instant::now`(Receiver의 유휴 간격, Sink의 묶음 시간, Supervisor의 실행 시간)와 `SystemTime`(로그와 백오프의 시드)이다. `select!`는 네 곳이며 모두 `biased`가 아니다.

### 남은 것

- 없음. 스펙 6장의 결정 세 가지(논리의 형태, 시계, 실행 파일 이름)는 2026-12-19에 제안대로 확정됐다.

## Step 2: 워크스페이스로 재편 (2026-12-19)

### 구현 내용

- 루트 `Cargo.toml`을 워크스페이스로 바꾸고 의존 버전을 한 곳에 뒀다. 버전은 0.3.0이다.
- 파일 이동. 논리는 바꾸지 않았다.

| 이전 | 이후 |
|---|---|
| `src/pgoutput.rs`의 타입, `src/lib.rs`의 `lsn`, `CrashAt`, `SLOT` | `crates/cdc-core` |
| `src/pgoutput.rs`의 `Decoder`, `src/streaming.rs`의 연결 설정 | `crates/source-postgres` |
| `src/event.rs`, `src/sink.rs` | `crates/sink-postgres` |
| `src/receiver.rs`, `src/supervisor.rs` | `crates/cdc-engine` |
| `src/logging.rs` | `crates/cdc-telemetry` |
| `src/consumer.rs`, `src/polling.rs`, `src/streaming.rs`의 `tap` | `apps/cdc` |
| `src/producer.rs` | `apps/producer` |
| `sql/schema.sql` | `sql/source.sql`, `sql/sink.sql` |

- 실행 파일 `consumer`의 이름을 `cdc`로 바꿨다. 명령과 옵션은 같다. 스크립트와 README를 따라 고쳤다.
- `scripts/check-deps.sh`(신규)를 `make check`에 넣었다. `cdc-core`에 외부 의존이 없는지 검사한다.
- CI가 `v0.*` 브랜치의 push에서 실행되도록 했다.

### 검증 결과

- `make check` 통과: 단위 테스트 20개, 의존 규칙 검사.
- `sh scripts/verify.sh`(100만 행, 12회) 전부 통과: 4, 6(재시작 4회), 5, 정상 종료, 3(32,758건), 9(27초, 최대 RSS 11MB), 8, 7.

### 스펙과 다르게 한 것

- `tap`을 `source-postgres`가 아니라 `apps/cdc`에 뒀다. 디코더(`source-postgres`)와 JSON 변환(`sink-postgres`)을 함께 쓰기 때문이다. 스펙 3.1을 고쳤다.
- `CrashAt`의 문자열 해석 오류를 `anyhow::Error`에서 `String`으로 바꿨다. `cdc-core`가 표준 라이브러리에만 의존해야 하기 때문이다.

### 달라진 것

- 로그의 모듈 이름이 `pg_row_cdc::...`에서 크레이트 이름(`cdc`, `cdc_engine`, `source_postgres`, `sink_postgres`)으로 바뀌었다. `RUST_LOG=pg_row_cdc=debug`는 더 이상 동작하지 않는다. README의 표를 고쳤다.

## Step 3: 인터페이스 도입 (2026-12-19)

### 구현 내용

- `crates/cdc-core/src/port.rs`(신규): `Source`, `Sink`, `Connector` 인터페이스와 `Durable`, `RowEvent`, `SourceEvent`, `SlotState`, `StartState`.
- `crates/cdc-core/src/error.rs`(신규): `Error`. 일시 오류와 치명 오류를 구분하며, 표시되는 문구와 원인 사슬은 감싼 오류의 것이다.
- `crates/source-postgres`: `PgSource`가 `Source`를 구현한다. 복제 연결, 디코딩, 위치 보고, 종료 시 최종 보고 대기가 여기로 왔다. SQLSTATE에 의한 오류 분류, 시작 검사용 조회(`slot_state`, `wal_end`), 권고 잠금을 가진 접속(`connect`)도 여기에 있다.
- `crates/sink-postgres`: `PgSink`가 `Sink`를 구현한다. 다중 행 INSERT, 체크포인트, `event`와 `stored` 로그, 체크포인트 조회(`checkpoint`).
- `crates/cdc-engine`: `receiver_actor.rs`(`ReceiverActor`), `sink_actor.rs`(`SinkActor`), `supervisor.rs`. 모두 인터페이스에 대한 제네릭이다. 의존은 `cdc-core`, `anyhow`, `tokio`, `tracing`뿐이다.
- `apps/cdc/src/connector.rs`(신규): `PgConnector`가 `PgSource`와 `PgSink`를 조합한다. 정지 신호(Ctrl+C, SIGTERM)의 처리와 런타임 생성도 `apps/cdc`로 옮겼다.
- `scripts/check-deps.sh`: `cdc-engine`이 DB 드라이버나 소스와 Sink의 구현에 의존하면 실패한다.
- Actor인 구조체와 파일의 이름에 Actor를 붙였다(2026-12-19 사용자 의견).

### 책임이 옮겨진 것

| 내용 | 이전 | 이후 |
|---|---|---|
| 이벤트의 키 `(commit_lsn, index)` 부여, 커밋 시점(경계, 1,000행, 50ms, 빈 메일박스) | Sink | `SinkActor` |
| 한 INSERT의 행 수(500), 소스 트랜잭션별 저장 수 | Sink | `PgSink` |
| 트랜잭션 안인지의 판단 | 디코더에 질의 | `ReceiverActor`가 Begin과 Commit으로 추적 |
| 재시작 여부 | Supervisor가 드라이버의 오류 타입을 검사 | 구현이 분류하고 Supervisor는 분류만 본다 |
| 시작 검사용 SQL 접속 | 동기 클라이언트 | 비동기 클라이언트. Supervisor가 비동기 함수가 됐다 |
| 백오프의 분산 | 매번 현재 시각 | 시드에서 만든 수열. 실행 파일은 시작 시각을 시드로 쓴다 |

### 검증 결과

- `make check` 통과: 단위 테스트 25개, 의존 규칙 검사(완료 조건 2).
- `sh scripts/verify.sh`(100만 행, 12회) 전부 통과(완료 조건 1): 4, 6(재시작 3회), 5, 정상 종료, 3(32,763건), 9(28초, 최대 RSS 11MB), 8, 7.
- 처리량(완료 조건 3). 릴리스 빌드, 임시 컨테이너, 각 3회. 직전 커밋 `c75f0f6`을 따로 빌드해 같은 조건에서 측정했다.

| 항목 | 직전 커밋 | Step 3 |
|---|---|---|
| 단일 행 트랜잭션 20,000개 (초) | 0.29, 0.31, 0.30 | 0.30, 0.31, 0.32 |
| 200,000행 트랜잭션 1개 (초) | 2.19, 2.11, 2.20 | 2.20, 2.19, 2.08 |

  두 버전의 차이는 반복 측정의 편차 안에 있다. 지연은 p50 5.9ms, p95 8.5ms였다(1회).

### 확인된 사실

- `measurement.md`의 스트리밍 수치(0.28초, 2.02초)는 로그를 `tracing`으로 바꾸기 전의 값이다. 로그 변경 이후의 직전 커밋은 0.29~0.31초, 2.11~2.20초다. 기준 수치는 이 값으로 봐야 한다.
- 조건 6의 재시작 횟수가 4회에서 3회로 바뀌었다. 검사는 복구 여부만 보므로 통과다. 원인은 확인하지 않았다. 백오프 분산의 값이 달라진 것과 시작 검사용 접속이 비동기로 바뀐 것이 후보다.

### 스펙과 다르게 한 것

- `report`가 위치만이 아니라 `Durable`(위치와 `with_events`)을 받는다. `Sink`에 `close`를 추가했다. 스펙 3.2를 구현에 맞췄다.
- 지원하지 않는 테이블의 검사가 수신 시점에서 저장 시점으로 옮겨졌다. 검사 함수가 `sink-postgres`에 있고 엔진이 이를 부를 수 없기 때문이다. 결과(치명 오류로 중단)는 같고 오류의 앞머리가 `receiver stopped`에서 `sink stopped`로 바뀐다.
- 고장 지점의 프로세스 종료는 아직 `PgSource`와 `PgSink` 안에 있다. Step 6에서 `Probe`로 옮긴다.
- `select!`는 아직 `biased`가 아니다. Step 5에서 적용한다.

### 남은 것

- `cdc-core`의 `SLOT`과 엔진의 로그 문구(`public.orders`)는 설정으로 옮겨야 한다. Phase 4에서 한다.
- `transient_state`가 `source-postgres`와 `sink-postgres`에 따로 있다. 두 크레이트가 서로 의존하지 않게 하기 위해서다.

## Step 4: cdc-testkit (2026-12-19)

### 구현 내용

`crates/cdc-testkit`(신규). 의존은 `cdc-core`와 `tokio`이며, 시험에서만 `cdc-engine`을 쓴다.

| 파일 | 내용 |
|---|---|
| `script.rs` | 시드에서 만드는 대본: 커밋 순서의 트랜잭션(0행에서 2,500행), 사이의 발행되지 않는 WAL 구간. 테이블 세 개(식별자 FULL 하나, DEFAULT 둘)를 섞는다 |
| `world.rs` | 실행 사이에 남는 상태: 슬롯의 확인된 위치, Sink의 저장 내용과 체크포인트, 사건 기록. 고장의 빈도(`Faults`) |
| `source.rs` | `FakeSource`. 트랜잭션을 통째로 커밋 순서대로 보내고, 다시 열면 확인된 위치 이후에 끝나는 트랜잭션부터 처음부터 보낸다. 유휴 구간과 끝에서 KeepAlive를 보낸다 |
| `sink.rs` | `MemorySink`. 트랜잭션 방식(커밋 전 실패 시 전부 소실, 같은 키 무시, 위치 저장)과 추가 방식(실패 시 임의의 앞부분이 남음, 위치 저장 없음) |
| `connector.rs` | `FakeConnector` |
| `check.rs` | 검사기. I1~I6과 진행 조건의 위반을 종류별로 돌려준다 |
| `rng.rs` | SplitMix64. 외부 난수 크레이트를 쓰지 않는다 |

주입하는 고장: 소스 연결 끊김, 위치 보고의 지연과 소실, `write` 실패, `commit`이 저장 전에 실패, `commit`이 저장 후에 실패(확인만 소실), 접속 실패, 호출마다의 양보와 지연(가상 시간).

### 검증 결과

- 완료 조건 4. 올바른 실행 결과에 오류를 하나씩 넣었을 때 검사기가 그 종류를 정확히 돌려준다(단위 테스트 9개): 이벤트 누락, 내용이 다른 중복, 순서 바뀜, 없는 이벤트 추가와 내용 변경, 앞선 위치 보고, 무제한 버퍼, 서버에 전달되지 않은 위치. 내용이 같은 중복은 위반이 아니다.
- 실제 엔진을 가짜 소스와 Sink에 연결한 시험(`tests/pipeline.rs`, 가상 시간):
  - 고장 없이 `--once`와 같은 실행: 두 방식, 시드 10개씩. 위반 없음, 중복 없음.
  - 고장을 넣은 실행: 두 방식, 시드 25개씩(50회). 위반 없음. 13초 걸린다(디버그 빌드).
- 엔진에 일부러 오류를 넣은 확인: `SinkActor`가 저장 전에 위치를 알리도록 바꾸자 첫 시드에서 실행이 실패했다. 재시작할 때 엔진의 시작 검사가 "슬롯이 체크포인트보다 앞섬"으로 중단했다. 검사기의 I5 위반으로 잡힌 것은 아니다. 확인 뒤 되돌렸다.
- `make check` 통과.

### 확인된 사실

- **같은 시드의 두 실행이 다르다.** `tests/pipeline.rs`의 `a_seed_repeats_exactly`가 실패했다. 엔진의 `select!`가 준비된 분기 중 하나를 무작위로 고르기 때문으로 본다(Tokio 문서의 설명과 일치하나 원인을 따로 분리해 확인하지는 않았다). 이 시험은 Step 5에서 `biased`를 적용한 뒤 켜도록 `ignore`로 표시했다.
- 호출당 고장 빈도가 높으면 큰 트랜잭션이 끝내 통과하지 못한다. 처음 값(소스 끊김 1/400)에서는 2,500행 트랜잭션이 가상 시간 1시간 안에 전달되지 않았다. 트랜잭션은 한 연결에서 통째로 와야 하기 때문이다. 빈도를 1/20,000으로 낮췄다. 엔진의 결함이 아니라 고장 모형의 설정 문제이지만, 실제 환경에서도 연결이 자주 끊기면 큰 트랜잭션이 진행하지 못한다는 뜻이다.
- 가짜 소스가 호출마다 트랜잭션 전체를 복사해 50회 실행에 114초가 걸렸다. 복사를 없애 13초가 됐다.

### 스펙과 다르게 한 것

- 대본에 테이블을 여러 개 넣었다. 스펙에는 없던 것으로, 엔진이 테이블에 의존하지 않는지 보기 위해 넣었다(2026-12-19 사용자 질문). 제품 코드(`PgSink`)는 여전히 `public.orders`만 받는다.
- 치명 오류(슬롯 무효화)의 주입과 프로세스 중단, 임의 시점의 정지 요청은 넣지 않았다. Step 5의 실행기에서 다룬다.

### 남은 것

- 검사기의 I6 상한은 시험에서 1,026(메일박스 1,024와 각 Actor가 든 1건)으로 줬다.
- 일반화의 순서(다중 테이블, 타입, 부하 생성기를 Kafka보다 앞에 둘지)는 논의 중이며 계획 스펙은 고치지 않았다.
