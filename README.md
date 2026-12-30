# pg-row-cdc

PostgreSQL의 변경 데이터 캡처(CDC) 엔진을 Rust로 만든다. 목표는 Debezium의 PostgreSQL 커넥터가 하는 일을
JVM과 Kafka Connect 없이 실행 파일 하나로, 상용 수준의 신뢰성으로 하는 것이다.
계획한 열 단계를 마쳤고 지금 버전은 1.0.0이다. 부하와 고장은 모두 생성한 것이며 **실제 서비스에서 운영한 적은 없다.** 무엇이 되고 무엇이 남았는지는 아래 표에 있다.

자신의 PostgreSQL에 연결하는 방법은 [notes/quickstart.md](notes/quickstart.md), 운영은 [notes/operations.md](notes/operations.md), 보안은 [SECURITY.md](SECURITY.md)에 있다.

`cdc`는 WAL에서 커밋된 행 변경을 논리 복제(`pgoutput`)로 읽어 Kafka나 다른 PostgreSQL 서버에 이벤트로 전달한다.
애플리케이션은 일반 SQL만 실행하면 되고, 이벤트 발행 코드나 트리거가 필요 없으며, 원본 DB에는 아무것도 쓰지 않는다.

~~~mermaid
flowchart LR
  A[애플리케이션의 SQL] --> T[(원본 PostgreSQL: 발행된 테이블)]
  T --> W[WAL / pgoutput]
  W -->|복제 스트림| C[cdc]
  C --> K[(Kafka: 테이블별 토픽 + 스키마 + 위치)]
  C --> S[(PostgreSQL: row_events + row_schemas + row_checkpoint + row_snapshots)]
  K -->|저장이 확인된 위치만| ACK[슬롯 전진]
  S -->|저장이 확인된 위치만| ACK
~~~

## 이 프로젝트가 중점을 두는 것

기능의 수보다 **전달 보장을 먼저 정의하고 그것을 검사하는 수단을 함께 만든다.**

- **정의된 보장.** 완전성, 무결성, 행 단위 순서, 중복의 식별 가능성, 위치의 안전성, 유한한 메모리, 원본 비간섭의 일곱 가지 불변식(I1–I7)과 Sink가 지켜야 하는 계약(S1–S6)을 문서로 정하고, 각 단계의 완료 조건이 그 번호를 가리킨다([notes/pg-row-dev-plan-spec.md](notes/pg-row-dev-plan-spec.md) 5장).
- **결정적 시뮬레이션.** 엔진은 소스, Sink, 시계의 인터페이스에만 의존한다. 같은 엔진 코드를 메모리 안의 소스와 Sink에 연결하고 시드마다 연결 끊김, 저장 실패, 프로세스 중단을 넣는다. CI는 실행마다 다른 20,000개 시드를 돌린다.
- **엔진과 코드를 공유하지 않는 검증기.** `verifier`는 전달된 이벤트를 다시 읽어 원본과 대조한다: 최종 상태, 건별 비교(별도의 `test_decoding` 슬롯 기준), 부하 기록, 스키마 기록, 스냅샷, Kafka에서만 생길 수 있는 문제.
- **실제 서버에서의 고장 주입.** 부하가 계속 쓰는 동안 파이프라인 강제 종료, 원본과 브로커의 재시작, 네트워크 단절과 지연(Toxiproxy)을 일으킨 뒤 검증기로 대조한다. PostgreSQL Sink 경로의 검사는 PostgreSQL 15–19 각각에서 실행했다.
- **기록.** 단계마다 스펙, 한 일과 하지 않은 일과 실수를 적은 개발 기록, 검사가 출력한 결과 줄을 `notes/`에 남긴다. 실패한 실행도 남긴다.

## Debezium PostgreSQL 커넥터와 견준 현재 상태

Debezium은 도달하려는 수준의 기준이다. Kafka에는 Debezium과 같은 모양의 레코드를 쓰는 형식을 고를 수 있다([notes/operations.md](notes/operations.md) 10장).

| 항목 | 현재 | 남은 것 |
|---|---|---|
| 변경 수집 | 논리 복제(`pgoutput`), Publication의 모든 테이블, 복제 식별자 네 가지, TRUNCATE, TOAST의 바뀌지 않은 값 표시 | 진행 중인 트랜잭션의 스트리밍(측정한 뒤 구현하지 않기로 했다: [notes/dev-log-v0.9.md](notes/dev-log-v0.9.md) Step 8), 2단계 커밋의 준비 단계 |
| 스키마 변경 | 테이블별 스키마 버전을 기록하고 이벤트가 자기 버전을 가리킨다 | 스키마 레지스트리 연동, Avro 등 다른 형식 |
| 타입 | 정수, 실수, 불리언은 JSON 값. 그 밖은 PostgreSQL의 텍스트 표현. Debezium 형식에서는 Debezium의 표현 | 기본 형식의 타입별 논리 표현 |
| 초기 스냅샷 | 두 Sink에서 처음 시작할 때, 읽기 연결 여럿, 중단 뒤 테이블 단위로 재개, 테이블을 지정한 재스냅샷(`cdc snapshot`) | 증분 스냅샷 (v1.0 이후) |
| Kafka 전달 | 엔진의 커밋 하나가 Kafka 트랜잭션 하나. 테이블별 토픽, 키는 행의 식별자. `read_committed` 소비자에게 중복이 없다. 브로커 세 대(복제 3)에서 리더와 조정자의 강제 종료, 차례로 하는 재시작을 넣어 검증했다. 삭제 표식(tombstone), Debezium 3.8 호환 형식(`sink.kafka.format = "debezium"`, 설정 한 벌 기준) | Debezium의 다른 설정에 해당하는 표현 |
| 전달 보장 | 최소 한 번. 모든 이벤트에 키 `(commit_lsn, event_index)` | exactly-once (v1.0 이후) |
| 장애 복구 | 저장이 확인된 위치에서 재시작, 일시 오류의 재시도, 시작할 때 원본과 Sink의 짝 검사, Sink마다 파이프라인 하나. 디스크가 찬 서버는 공간이 생기면 이어 간다 | 원본의 장애 조치 뒤 재개, 엔진의 고가용성. 조사했고 구현하지 않았다([notes/failover-report.md](notes/failover-report.md)) |
| 운영 | 설정 파일(TOML)과 환경 변수, 슬롯과 Publication의 이름, 지표(Prometheus 형식)와 `/health`, JSON 로그, `cdc status`, 쓰기를 멈추지 않는 대조(`verifier state --online`), PostgreSQL과 Kafka 접속의 TLS, 파일의 비밀번호 ([notes/operations.md](notes/operations.md)) | 실행 중 설정 변경, 관리 주소의 인증, 클라이언트 인증서, 건수와 체크섬만의 가벼운 대조 |
| 성능 | 구간별 시간의 측정([notes/measurement.md](notes/measurement.md): 느린 쪽은 Sink다), 합계 72시간의 장시간 실행(부하, 고장, 대조의 되풀이. 145주기, 누락과 중복 0), Debezium 3.8과의 비교 측정([notes/debezium-comparison.md](notes/debezium-comparison.md): 지연 p50 7 ms 대 65–480 ms, 1,000만 행 스냅샷 25초 대 38–83초, 메모리 16–93 MB 대 1.2–2.7 GB. 단일 행 트랜잭션의 처리량은 조정한 Debezium이 1.8배다) | 한 프로세스를 며칠 동안 두는 실행(지금까지 최대 2시간 17분), 단일 행 트랜잭션의 처리량 |
| 소스 | PostgreSQL 15–19 | MySQL (v1.0 이후) |
| 변환과 생태계 | 없음 | Kafka Connect의 변환(SMT)에 해당하는 기능과 다른 도구와의 연동은 미정이다. 진행 결과를 보고 정한다 |

## 단계

| Phase | 내용 | 상태 |
|---:|---|---|
| 1–2 | SQL 폴링, 논리 스트리밍 | 완료 |
| 3 | 워크스페이스 구조, `Source`/`Sink` 인터페이스, 결정적 시뮬레이션 | 완료 |
| 4 | 소스와 Sink의 분리, Sink 계약, `verifier`, 부하 생성기, 고장 주입 | 완료 |
| 5 | 여러 테이블, 복제 식별자, 타입, 스키마 변경, PostgreSQL 15–19 | 완료 |
| 6 | Kafka Sink | 완료 |
| 7 | 초기 스냅샷 | 완료 |
| 8 | 운영 기능: 설정, 지표, 상태 조회, 운영 중 대조, TLS | 완료 ([notes/v0.8-spec.md](notes/v0.8-spec.md), [notes/dev-log-v0.8.md](notes/dev-log-v0.8.md), [notes/operations.md](notes/operations.md)) |
| 9 | 성능과 장시간 검증, Debezium과의 비교 측정 | 완료. 장시간 실행은 6시간까지 했고, 72시간 실행은 Phase 10의 마지막으로 옮겼다 ([notes/v0.9-spec.md](notes/v0.9-spec.md), [notes/dev-log-v0.9.md](notes/dev-log-v0.9.md), [notes/debezium-comparison.md](notes/debezium-comparison.md)) |
| 10 | v1.0: Debezium 호환 인코더, 보안 점검, 운영 문서, 72시간 실행 | 완료 ([notes/v1.0-spec.md](notes/v1.0-spec.md), [notes/dev-log-v1.0.md](notes/dev-log-v1.0.md)) |

v1.0 이후로 둔 것: MySQL 소스, exactly-once 전달, 증분 스냅샷, 파일과 S3 Sink, 웹 관리 콘솔.

## 실습: 터미널 두 개에서 실시간으로 보기

실습 환경은 주문 테이블(`orders`)에 쓰는 가상의 주문 앱과 그 변경을 받는 `cdc`다. Rust stable과 Docker Compose v2가 필요하다. 같은 프로젝트 폴더에서 실행한다.
실습 환경은 서버 둘이다: 원본 127.0.0.1:55432(`row_lab`), Sink 127.0.0.1:55436(`row_sink`).
접속 대상은 환경 변수(`CDC_SOURCE_URL`, `CDC_SINK_URL`, `CDC_SOURCE_ADMIN_URL`)로 바꾼다. 주지 않으면 실습 환경을 쓴다.

`CDC_BATCH_ROWS`(기본 1000)는 묶음 상한이다: 지난 커밋 뒤에 받은 행이 이 수에 이르면 받고 있는 소스 트랜잭션의 끝에서 Sink에 커밋한다.

`CDC_SINK_URL=kafka://<호스트:포트>/<접두어>`를 주면 Kafka에 쓴다(v0.6). Kafka 4.4.0 브로커 1대에서 검증했다. `cdc setup sink`가 `<접두어>.checkpoint`, `<접두어>.schemas`, `<접두어>.snapshots`(테이블별 스냅샷의 진행 상태) 토픽을 만들고, 이벤트는 테이블마다 `<접두어>.<스키마>.<테이블>` 토픽에 행의 식별자를 키로 하여 쓴다. 토픽을 읽는 쪽은 `isolation.level=read_committed`를 써야 한다. `verifier kafka`는 `VERIFIER_KAFKA_URL`의 Sink를 끝까지 읽어 Kafka에서만 생길 수 있는 문제(파티션 안의 중복과 순서, 키와 파티션, TRUNCATE와 스냅샷 표식의 사본, 위치보다 뒤의 이벤트)를 검사하고, `VERIFIER_SINK_URL`의 데이터베이스에 사본을 만들어 나머지 네 검사가 그것을 읽게 한다. 그 데이터베이스에는 다른 것이 없어야 한다. 설계는 [notes/v0.6-spec.md](notes/v0.6-spec.md)에 있다.

### 터미널 1 · 준비와 변경 감시

~~~sh
docker compose up -d --wait
cargo build --locked --workspace --bins
./target/debug/cdc setup
./target/debug/cdc
~~~

consumer ready가 보이면 두 번째 터미널에서 주문을 발생시킨다.

### 터미널 2 · 주문 시뮬레이션

~~~sh
./target/debug/producer demo 1000
~~~

1000은 각 SQL 사이의 대기 시간(ms)이다. 데모는 주문 생성, 결제 상태 변경,
해당 데모 주문 삭제를 반복한다. Ctrl+C로 각 프로세스를 독립적으로 중지한다.
도중에 중단하면 마지막 주문은 남을 수 있다. 단일 주문만 저장하려면 아래 명령을 쓴다.

~~~sh
./target/debug/producer create customer-A 1200
~~~

두 프로세스의 로그는 stderr에 한 줄씩 나오며, 줄 앞의 시각(로컬 시간, 밀리초)과 주문 ID로 비교한다.
Consumer를 `RUST_LOG=info,sink_postgres=debug`로 실행하면 행마다 before와 after를 JSON으로 기록한다(기본 수준에서는 `stored` 줄만 나온다). 재처리 때도 event 줄은 나오며
inserted=0이면 결과 테이블에 추가된 행이 없다. 실습 로그에 주문 정보가 포함된다.

~~~text
2026-12-18 23:14:34.975  INFO producer: order op=INSERT id=5 status=created
2026-12-18 23:14:34.978 DEBUG stream{run=1}: sink_postgres::sink: event op=INSERT table=public.orders commit=0/1ACB110 index=0 key=null before=null after={"id":5,"status":"created",...}
2026-12-18 23:14:34.980  INFO stream{run=1}: sink_postgres::sink: stored commit=0/1ACB110 xid=2105 events=1 inserted=1
2026-12-18 23:14:35.992  INFO producer: order op=UPDATE id=5 status=paid
2026-12-18 23:14:35.995 DEBUG stream{run=1}: sink_postgres::sink: event op=UPDATE table=public.orders ... before={"id":5,"status":"created",...} after={"id":5,"status":"paid",...}
2026-12-18 23:14:37.007  INFO producer: order op=DELETE id=5
2026-12-18 23:14:37.010 DEBUG stream{run=1}: sink_postgres::sink: event op=DELETE table=public.orders ... before={"id":5,"status":"paid",...} after=null
~~~

`orders`는 식별자가 `FULL`이어서 이전 행 전체가 `before`에 온다. 기본 키나 고유 인덱스를 식별자로 쓰는 테이블은 `key`에 키만 오고 `before`는 없다. 수와 불리언은 JSON의 수와 불리언으로, 그 밖의 타입은 PostgreSQL의 텍스트 표현 그대로 실린다. 테이블을 처음 만나거나 스키마가 바뀌면 `schema version table=... version=N` 줄이 나온다.

줄의 구성은 `시각 레벨 [스팬:] 모듈: 메시지 필드=값 ...`이다. `stream{run=N}`은 Receiver와 Sink의
N번째 실행을 뜻하며 재연결할 때마다 1씩 늘어난다. 표시할 레벨은 `RUST_LOG`로 고른다(기본 `info`).

| 설정 | 보이는 것 |
|---|---|
| `RUST_LOG=warn` | 재시작, 종료 지연, 고장 주입, 오류만 |
| `RUST_LOG=info` (기본) | 시작과 종료, 저장된 트랜잭션(`stored`, 소스 트랜잭션당 한 줄) |
| `RUST_LOG=info,sink_postgres=debug` | 추가로 행 이벤트(`event`, 행마다 한 줄. before와 after 포함), INSERT 묶음, 커밋과 체크포인트 |
| `RUST_LOG=cdc=debug,cdc_engine=debug,source_postgres=debug,sink_postgres=debug` | 추가로 시작 검사, 연결, INSERT 묶음, sink 트랜잭션 커밋과 체크포인트, 유휴 전진, 최종 위치 보고 |
| 위 설정에서 `debug`를 `trace`로 | 추가로 받은 복제 메시지 전체와 서버에 보고할 위치 |
| `RUST_LOG=debug` | 추가로 의존 크레이트의 로그(실행한 SQL과 인자 포함) |

`RUST_LOG=info,sink_postgres=debug`처럼 크레이트나 모듈별로 줄 수 있다. 로그의 모듈 이름은 크레이트 이름으로 시작한다(`cdc`, `cdc_engine`, `source_postgres`, `sink_postgres`). 로그는 stderr로만 나가므로
`2>cdc.log`로 저장한다. stdout에는 명령의 결과(`producer create`의 주문 ID, `cdc inspect`의 목록)만 나온다.
터미널에서는 레벨에 색이 붙고, 파일로 보내면 색 코드 없이 기록된다.

한 배치만 실행하려면 ./target/debug/cdc --once 를 사용한다.
결과 조회는 ./target/debug/cdc inspect 로 할 수 있다.
실습이 끝나면 docker compose stop 으로 DB를 정지한다.

## 테이블의 종류와 위치

테이블은 세 종류이고 두 서버에 나뉘어 있다. 원본에는 이 프로젝트가 만든 테이블이 없고, Sink에는 사용자 테이블이 없다.

| 종류 | 원본(Source) 서버 | Sink 서버 |
|---|---|---|
| A. 사용자 테이블 (가상 업무 시나리오) | `orders`, `order_items`, `accounts`, `type_lab` | 없음 |
| B. PostgreSQL이 원래 가진 것 (WAL과 복제용) | `pg_publication`, `pg_publication_rel`, `pg_replication_slots`, `pg_stat_replication` 등 | 있지만 `cdc`가 쓰지 않는다 |
| C. 이 프로젝트가 CDC용으로 만든 테이블 | 없음 | `row_events`, `row_schemas`, `row_checkpoint`, `row_snapshots` |

~~~
원본 서버                                         Sink 서버
─────────────────────────────                   ────────────────────────────
A. orders 등에 INSERT/UPDATE/DELETE
        │ (PostgreSQL이 기록)
        ▼
   WAL 파일 ──(B. 슬롯·publication이 범위 결정)--> cdc --> C. row_events
                                                          C. row_schemas
                                                          C. row_checkpoint
                                                          C. row_snapshots
~~~

### A. 사용자 테이블 (원본)

업무 애플리케이션의 테이블을 흉내 낸 것이며 `sql/source.sql`이 만든다. `cdc`는 이 테이블에 쓰지 않는다. 이 테이블의 변경이 기록된 WAL을 읽고, 초기 스냅샷 때에만 테이블을 `SELECT`로 읽는다. Publication `row_lab_pub`에 든 테이블만 수집한다.

| 테이블 | 가상 시나리오 | 이 테이블로 확인하는 것 |
|---|---|---|
| `orders` | 주문의 생성, 상태 변경, 삭제 | 식별자 설정 `FULL` |
| `order_items` | 주문의 품목 | 두 컬럼 기본 키, 긴 값(TOAST) |
| `accounts` | 계좌 잔액 | 기본 키 없이 유일 인덱스로 식별(`USING INDEX`) |
| `type_lab` | 업무 의미 없음 | 타입별 값의 변환 |

부하 생성기(`producer load`)가 만드는 `load_r<실행>_s<세션>`, `load_r<실행>_s<세션>_log`도 원본의 사용자 테이블이며 Publication에 추가된다. `load_other`는 Publication 밖에 두어, 수집되지 않는지 확인하는 데 쓴다.

### B. PostgreSQL이 원래 가진 것

모든 PostgreSQL 서버에 처음부터 있으며 이 프로젝트는 읽기만 한다. 이름이 `pg_` 또는 `information_schema.`로 시작한다.

| 이름 | 실체 | 내용 |
|---|---|---|
| `pg_publication`, `pg_publication_rel` | 카탈로그 테이블 | Publication과 거기에 든 테이블 |
| `pg_publication_tables` | 뷰 | 위 둘을 합쳐 보여 준다 |
| `pg_replication_slots` | 뷰 | 슬롯의 목록과 위치 |
| `pg_stat_replication` | 뷰 | 접속해 있는 복제 연결의 상태 |
| `pg_class`, `pg_attribute`, `pg_type`, `pg_index` | 카탈로그 테이블 | 테이블, 컬럼, 타입, 인덱스의 정의 |

다음은 테이블이 아니다.

- WAL은 서버 데이터 디렉터리의 `pg_wal/` 아래 파일이다. SQL로 조회하지 않고 복제 연결로 받는다.
- 슬롯은 서버가 `pg_replslot/`에 저장하는 상태이고, `pg_replication_slots`는 그것을 보여 주는 뷰다.
- `pg_lsn`은 WAL 위치를 나타내는 타입이고, `pg_current_wal_lsn()` 등은 함수다.

`cdc setup source`가 원본에 만드는 것은 테이블이 아닌 객체다: Publication `row_lab_pub`, 슬롯 `row_lab_slot`, 계정 `cdc_replicator`와 `cdc_verifier`. 이들은 위 카탈로그에 기록된다.

### C. 이 프로젝트가 만든 테이블 (Sink)

`cdc setup sink`가 `sql/sink.sql`로 만든다. `cdc`가 실행 중에 쓰는 테이블은 이 넷뿐이다.

| 테이블 | 내용 | 행의 단위 |
|---|---|---|
| `row_events` | 변경 이벤트(JSON). 키는 `(commit_lsn, event_index)` | 변경 한 건 |
| `row_schemas` | 원본 테이블의 스키마 버전 | 테이블의 버전 하나 |
| `row_checkpoint` | 어느 원본의 어디까지 저장했는지, 어느 실행이 Sink를 쓰는지 | 슬롯 하나 |
| `row_snapshots` | 테이블마다 스냅샷의 진행 상태(`pending`, `copying`, `done`), 스냅샷의 위치, 끝난 청크 | 테이블 하나 |

### 그 밖: 검증 도구의 작업 테이블

`verifier`는 스키마 `verifier_work`와 `verifier_ref`에 작업 테이블을 만들고 실행할 때마다 다시 만든다. 원본이나 Sink의 데이터베이스가 아닌 별도의 데이터베이스 `row_verify`에 두며(`sql/sink-instance.sql`), 실습 환경에서는 이 데이터베이스가 Sink와 같은 서버에 있다. `verifier reference start`는 원본에 `test_decoding` 슬롯을 하나 더 만들고 비교가 끝나면 지운다. 검증 스크립트가 임시 컨테이너에 만드는 테이블(`other`, `keep`, `evolve` 등)도 여기에 속한다. 이들은 `cdc`의 동작에 필요하지 않다.

## 저장소 구조

Cargo 워크스페이스다. 실행 파일은 `cdc`(v0.2까지의 이름은 `consumer`), `producer`, `verifier`다.

| 경로 | 내용 |
|---|---|
| `crates/cdc-core` | 공용 타입(`Change`, `Relation` 등)과 인터페이스(`Source`, `Sink`, `Connector`, `Snapshot`, 측정값을 받는 `Meter`), 스냅샷의 진행 상태(`Progress`), 슬롯과 Publication의 이름. 표준 라이브러리에만 의존한다 |
| `crates/cdc-engine` | Receiver Actor, Sink Actor, Supervisor, 스냅샷 단계. DB 드라이버에 의존하지 않는다 |
| `crates/source-postgres` | 복제 스트림(`PgSource`), pgoutput 디코더, 슬롯 상태 조회, 초기 스냅샷(`PgSnapshot`: 슬롯 생성, 내보낸 스냅샷으로 테이블 읽기) |
| `crates/sink-postgres` | 결과 저장(`PgSink`): 이벤트, 스키마 버전, 체크포인트, 스냅샷의 진행 상태 |
| `crates/cdc-debezium` | 이벤트를 Debezium 호환 레코드로 바꾼다(`sink.kafka.format = "debezium"`). `DebeziumEncoder` |
| `crates/cdc-json` | 이벤트와 스키마 버전을 JSON으로 바꾼다(형식 2). 레코드를 저장하는 Sink에 주는 `JsonEncoder` |
| `crates/sink-kafka` | Kafka Sink(`KafkaSink`): 커밋 하나가 Kafka 트랜잭션 하나, 테이블마다 토픽, 위치 토픽과 스키마 토픽과 스냅샷 토픽 |
| `crates/cdc-telemetry` | 로그 초기화(텍스트, JSON), 지표의 집계와 Prometheus 텍스트 |
| `crates/pg-connect` | PostgreSQL 접속의 TLS: URL의 `sslmode`와 `sslrootcert`. 파이프라인, `verifier`, `producer`가 함께 쓴다 |
| `crates/cdc-testkit` | 시험용: 가짜 소스, 메모리 Sink, 메모리 스냅샷 원천, 고장 주입, 불변식 검사기. DB 없이 엔진을 실행한다 |
| `apps/cdc` | CLI, 설정 파일, 소스와 Sink의 조합(`PgConnector`, `KafkaConnector`), `setup`, `tap`, `status`, 실행 중의 `/metrics`, `/status`, `/health` |
| `apps/producer` | 주문 생성기. `load`는 시드로 정해지는 부하를 만들고 트랜잭션마다 결과를 기록한다 |
| `apps/verifier` | Sink를 원본과 대조한다: 최종 상태(쓰기가 멈춘 뒤, 또는 `--online`으로 쓰는 중에), 건별(`test_decoding` 기준 슬롯), 부하 기록, 스키마 기록, 스냅샷. Kafka Sink는 직접 읽어 사본을 만든 뒤 대조한다. 엔진의 코드를 쓰지 않는다 |
| `experiments/kafka-contract` | Sink 계약을 Kafka에서 확인한 실험. 워크스페이스 밖이다 |
| `experiments/*-precheck`, `experiments/failover` | 각 단계의 설계 전에 PostgreSQL과 Kafka에 물은 것, 장애 조치의 조사 |
| `sql/` | `source.sql`(실습 테이블 넷과 Publication), `sink.sql`(이벤트, 스키마 버전, 체크포인트, 스냅샷의 진행 상태), `sink-instance.sql` |

현재 단계의 스펙은 [notes/v1.0-spec.md](notes/v1.0-spec.md), 단계별 기록은 [notes/dev-log-v1.0.md](notes/dev-log-v1.0.md), 검증과 측정이 출력한 결과 줄은 [notes/results-v1.0.md](notes/results-v1.0.md)에 있다. 실험실 밖에서 실행하는 방법은 [notes/operations.md](notes/operations.md)에 있다. 이전 단계의 문서도 `notes/`에 있다.

## 자동 검증

DB와 빌드는 위와 같이 준비하고 기존 Consumer와 Producer를 종료한 뒤 실행한다.

~~~sh
cargo test --locked --workspace
sh scripts/live-test.sh
sh scripts/smoke.sh
~~~

DB 없이 실행하는 고장 시뮬레이션은 `make sim SEEDS=5000`이다. 실제 엔진을 메모리 안의 소스와 Sink에 연결하고, 시드마다 연결 끊김, 저장 실패, 프로세스 중단, 정지 요청을 넣은 뒤 누락과 중복, 순서를 검사한다. 실패한 시드는 `SIM_SEED=<시드> cargo test -p cdc-testkit --test simulation seeds -- --nocapture`로 재현한다.

같은 검증을 `make check`(fmt, clippy, 단위 테스트, 크레이트 의존 규칙 검사. DB 불필요), `make smoke`, `make live`로 실행할 수 있다.
`--crash-at before-sink|mid-sink|after-sink|after-feedback|after-slot[:N]`은 해당 지점에서 종료 코드 86으로 끝낸다.
`cdc tap [--once]`은 복제 스트림(`START_REPLICATION`)을 받아 출력만 하고 저장하지 않으며 슬롯을 전진시키지 않는다.
`cdc`는 `START_REPLICATION`으로 받아 저장하며, 연결이 끊기거나 상대가 응답하지 않으면 백오프 후 Sink의 체크포인트부터 다시 시작하고 Ctrl+C로 정상 종료한다.

| 명령 | 내용 |
|---|---|
| `make verify` | 임시 컨테이너(포트 55433, 55443)에서 재연결, 역압력, 강제 종료, 슬롯 무효화, 100만 행 트랜잭션, 맞지 않는 Sink의 거부, 실행 하나 제한, 응답 없는 서버, 유휴 10분, 여러 테이블과 식별자와 TRUNCATE, 스키마 변경, 시드 부하를 검사한다. 약 17분 걸린다. `ONLY="4 6 load"`로 일부만, `BIG_ROWS=100000 ROUNDS=6 QUIET_SECS=120`으로 줄여 실행한다 |
| `make verifier-check` | 이벤트, 스키마 기록, 스냅샷과 그 진행 상태를 일부러 손상시켜 `verifier`의 검사가 각각 검출하는지 본다. 운영 중 대조(`state --online`)는 진행 중인 트랜잭션을 둔 채로 손상시킨다 |
| `make ops` | 운영 기능(포트 55531–55536): 설정의 우선순위와 거부, 다른 이름의 슬롯과 Publication으로 처음 시작부터 대조까지(두 Sink), `/metrics`의 합과 지연, `cdc status`의 출력과 종료 코드, 조용한 파이프라인의 유휴 확인, 부하와 강제 종료 중의 운영 중 대조(두 Sink), TLS만 받는 PostgreSQL과 TLS와 SCRAM만 받는 Kafka. 약 10분. `ONLY="names status"`로 일부만 |
| `make security` | 보안 점검([notes/security-review.md](notes/security-review.md))이 근거로 삼는 검사(포트 55681–55683, 55685–55687): 모든 명령의 출력에 비밀번호가 없음, SQL이 든 이름, 역할의 한계, 관리 주소. 약 2분 |
| `make quickstart` | [notes/quickstart.md](notes/quickstart.md)의 코드 블록을 그대로 실행한다(포트 55675–55679). 약 1분 |
| `make takeover` | 이전 버전이 채운 두 Sink를 이 버전이 이어받고 되돌려 준다(포트 55691, 55692, 55694–55696). 이전 버전의 실행 파일이 필요하다(`OLD=`). 약 3분. CI에 없다 |
| `make deny` | 의존성의 알려진 취약점, 사용 허락, 출처. `cargo-deny`가 필요하다 |
| `make snapshot` | 초기 스냅샷(포트 55451, 55452): 슬롯 없이 처음 시작해 기존 행을 읽고 이어서 변경을 받는다. 식별자 네 가지와 타입 전부, `CDC_SNAPSHOT=never`, 스냅샷과 읽기 사이의 DDL, 읽기 연결 사이에서 기다리는 DDL(`wait`), 스냅샷 전과 도중과 뒤의 부하, 원본에 쓰는 것, 처음 시작의 일곱 지점에서 강제 종료한 뒤의 재개(`crash`), `cdc snapshot`으로 테이블을 다시 읽기(`again`: 행을 바꾸는 DDL 뒤, 나중에 발행한 테이블, 도중의 종료, `--all`, 삭제된 테이블, 거부되는 요청). 약 7분 |
| `make snapshot-faults` | 스냅샷 도중의 고장(포트 55511–55515, Toxiproxy): 읽기 연결 종료, 원본 재시작, Sink 단절, 두 번째 파이프라인, 지연과 연결 초기화, 열린 트랜잭션이 있을 때의 시작. 끝난 테이블은 다시 읽지 않고 읽던 테이블은 새 스냅샷으로 다시 읽는다. 약 7분. CI에 없다 |
| `make snapshot-bench` | 스냅샷의 측정(포트 55453, 55454): 읽기 연결 1, 2, 4, 8개의 시간(Sink가 있을 때와 없을 때), 청크 크기, 서버의 `COPY` 단독, 붙잡힌 WAL, Sink를 멈춘 동안의 메모리. 약 7분. CI에 없다 |
| `make faults` | 부하(DDL 포함)가 계속 쓰는 동안 엔진 종료, 서버 재시작, 네트워크 고장(Toxiproxy)을 차례로 주고 네 검사를 한다. 약 12분 |
| `make bench` | 릴리스 빌드로 지연, 유휴 비용, 적재 처리량을 측정한다. `RTT_MS=20`은 엔진과 각 서버 사이에 왕복 지연을 준다. 결과는 [notes/measurement.md](notes/measurement.md) |
| `make round-trips` | 왕복 지연을 준 실행과 주지 않은 실행의 지연을 비교해 Sink 트랜잭션이 왕복 2회인지 본다 |
| `make versions` | PostgreSQL 15–19 각각에서 `verifier-check`, 줄인 `verify`, `faults`, `snapshot`, `ops`를 실행한다. 버전 하나에 약 36분. `PG_VERSION=16 make verify`처럼 한 버전만 줄 수도 있다 |
| `make kafka-sink` | Kafka Sink를 임시 소스와 브로커(포트 55439, 55449, 55497–55499)에서 확인한다: 브로커에서의 Sink 계약, 느린 브로커에서 트랜잭션 도중에 만든 토픽(`new`), 초기화와 시작 검사, 키와 파티션과 TRUNCATE와 스키마 버전, 네 중단 지점, 묶음 상한, 다른 파이프라인의 인수, 그리고 `verifier`가 Kafka를 읽어 하는 검사(`multi`, 파티션 1개와 3개에서의 `load`, 손상 검출 `damage`), 초기 스냅샷(`snapshot`: 부하 중에 슬롯 없이 처음 시작, `cdc snapshot`과 도중의 종료, 한 파티션에만 있는 표식). 약 20분 |
| `make kafka-faults` | Kafka 경로의 고장 주입(포트 55461–55467): 부하가 계속되는 동안 파이프라인 강제 종료, 원본과 브로커의 재시작, 네트워크 단절과 지연, 다른 파이프라인의 인수를 일으키고, 브로커를 멈춘 채 100만 행 트랜잭션을 넣는다. 끝에 `verifier`가 Kafka를 읽어 검사한다. 그 뒤 모든 테이블을 다시 요청하고(`snapshot`), 읽는 도중에 파이프라인을 강제 종료하고 브로커를 재시작한다. 약 30분 |
| `make kafka-bench` | Kafka 경로의 지연, 유휴 비용, 적재 처리량을 릴리스 빌드로 측정한다(포트 55468, 55469, 55481–55483). `BATCHES="1 1000"`은 묶음 상한별로 잰다. 결과는 [notes/measurement.md](notes/measurement.md) |
| `make kafka-contract` | (Phase 4의 실험) Sink 계약을 임시 Kafka 브로커에서 확인한다. 약 25분. 결과는 [notes/kafka-contract-report.md](notes/kafka-contract-report.md) |

CI(`.github/workflows/ci.yml`)는 push와 PR마다 열 가지 작업을 실행한다: `check`, `deny`, `sim`(실행마다 다른 20,000 시드), `verify`(`verifier-check`와 줄인 `verify`), `faults`, `snapshot`, `ops`(`security`와 `quickstart` 포함), `kafka-sink`, `kafka-faults`(큰 트랜잭션은 10만 행, 두 형식 각각), `kafka-cluster`.

위 명령은 모두 전용 임시 컨테이너를 쓰며 실습 환경을 건드리지 않는다. 긴 실행 중에 장비가 절전에 들어가면 컨테이너 런타임이 멈출 수 있으므로 macOS에서는 `caffeinate -i make faults`처럼 실행한다. 실행 중에 컨테이너 런타임을 다시 시작하면 검사가 실패한다.

live-test.sh는 두 프로세스를 동시에 띄우고 동일 주문의 INSERT, UPDATE, DELETE 순서를 확인한다.
smoke.sh는 직접 SQL 변경, 롤백, 결과 저장 직후 강제 종료 및 중복 방지를 검증한다.
이 두 스크립트는 실습 환경에 데이터를 추가한다.

## 처리 규칙과 한계

- `cdc`는 원본에 아무것도 쓰지 않는다. 복제 권한과 Publication 테이블의 `SELECT` 권한(초기 스냅샷용)만 있는 계정(`cdc_replicator`)으로 접속하며, 테이블에 쓸 권한이 없다.
  `cdc setup source`(관리자 계정)가 테이블, Publication, 슬롯, 계정을 만들고 `cdc setup sink`가 Sink를 그 원본용으로 초기화한다.
- 결과와 체크포인트는 Sink의 한 트랜잭션으로 저장하고, 저장된 위치만 원본에 보고한다.
  재시작 위치는 Sink의 체크포인트가 결정한다. 같은 커밋 LSN과 순번은 중복 삽입하지 않는다(최소 한 번 전달).
- 시작할 때 짝이 맞는지 검사한다. 슬롯이 없거나 무효화됐거나 체크포인트보다 앞서 있으면, 또는 Sink가 다른 원본의 것이거나 초기화되지 않았으면 재시도하지 않고 끝난다.
- Sink 하나에 쓰는 `cdc`는 하나다. 나중에 Sink를 연 쪽이 남고, 밀려난 쪽은 `superseded`로 끝난다.
- 밖으로 나가는 호출에는 시간 제한이 있다(Sink 호출 30초, 시작 상태 조회와 열기 10초). 원본이 `wal_sender_timeout` 동안 아무것도 보내지 않으면 연결이 죽은 것으로 보고 다시 시작한다.
- 대상은 Publication `row_lab_pub`에 든 테이블 전부이고 슬롯은 하나다. 식별자 설정 네 가지(`DEFAULT`, `USING INDEX`, `FULL`, `NOTHING`)를 다룬다. `FULL`은 이전 행 전체를 WAL에 남기므로 WAL 사용량이 늘 수 있다. 식별자가 `FULL`이 아닌 테이블의 UPDATE에서 바뀌지 않은 큰 값(TOAST)은 전달되지 않으며, 이벤트의 `unchanged`에 그 컬럼의 이름이 실린다.
- TRUNCATE는 테이블마다 이벤트 하나로 전달한다.
- 스키마가 바뀌면 그 테이블의 다음 변경과 함께 새 스키마 버전을 `row_schemas`에 기록하고, 이벤트는 `(relation_oid, schema_version)`으로 자기의 스키마를 가리킨다. DDL 자체는 전달하지 않는다. 기존 행을 바꾸는 DDL(기본값이 있는 컬럼 추가, 컬럼 이름 변경) 뒤에는 이벤트만으로 원본의 상태를 다시 만들 수 없다([notes/v0.5-spec.md](notes/v0.5-spec.md) 3.7).
- 값: 정수와 실수는 JSON 수, 불리언은 JSON 불리언, SQL NULL은 JSON null, 그 밖의 타입(`numeric`, 시각, `jsonb`, 배열 등)은 PostgreSQL의 텍스트 표현이다. `NaN`, 무한대, `-0`은 텍스트로 싣는다.
- 초기 스냅샷(Phase 7, `notes/v0.7-spec.md`)은 두 Sink에서, 슬롯 없이 처음 시작할 때(`cdc setup source --no-slot`), 읽기 연결 여럿(`CDC_SNAPSHOT_WORKERS`, 기본 4)으로 읽는다. 측정한 구성에서는 Sink 쓰기가 병목이어서 연결 수가 전체 시간을 바꾸지 않는다. 스냅샷이 중단되면 끝난 테이블은 건너뛰고, 읽던 테이블은 새 스냅샷으로 처음부터 다시 읽는다(Sink가 끊긴 경우도 같다). 이미 쓰고 있는 Sink에서는 `cdc snapshot <스키마.테이블>…`(전체는 `--all`)로 테이블을 다시 읽게 한다: 실행 중인 파이프라인은 다음 커밋에서 `superseded`로 끝나고(원본의 WAL이 움직이지 않으면 끝나지 않으므로 직접 멈춘다), 다음에 시작한 파이프라인이 그 테이블들만 읽은 뒤 스트림을 잇는다. 기본값이 있는 컬럼 추가나 컬럼 이름 변경처럼 이벤트 없이 행이 바뀐 뒤, 또는 Publication에 나중에 넣은 테이블의 기존 행이 필요할 때 쓴다. 소비자는 `SNAPSHOT_BEGIN`에서 그 테이블에 대해 가진 것을 버려야 한다. `cdc setup`으로 슬롯을 먼저 만들면 전과 같이 슬롯 생성 후 커밋되는 변경부터 읽는다. 진행 중인 트랜잭션의 스트리밍과 2단계 커밋의 준비 단계는 쓰지 않는다(트랜잭션은 커밋된 뒤에 통째로 온다).
  지원하지 않는 메시지는 오류로 중단하며 해당 트랜잭션을 확인하지 않는다.
- Sink 트랜잭션 하나는 서버와의 왕복 2회다(묶음이 2,000행을 넘으면 2,000행마다 1회 추가. `CDC_SINK_INSERT_ROWS`).
- 저장 형식이 Phase 4의 것(형식 1)인 Sink는 그대로 쓸 수 없다. `cdc setup sink`가 알려 주며, Sink를 비우고 슬롯을 다시 만들어야 한다.
- `cdc`가 오래 멈춰 있으면 슬롯이 WAL을 붙잡는다. 실습 환경의 접속은 TLS를 사용하지 않는다.
- Kafka Sink: 엔진의 커밋 하나가 Kafka 트랜잭션 하나이며 이벤트, 새 스키마 버전, 위치 레코드를 함께 쓴다. 테이블마다 토픽 하나, 키는 행의 식별자다. 식별자가 `FULL`이나 `NOTHING`인 테이블은 키가 없어 파티션 0만 쓴다. TRUNCATE는 모든 파티션에 하나씩 쓴다. 스냅샷의 `READ`는 행의 식별자를 키로 하고, 표식 `SNAPSHOT_BEGIN`과 `SNAPSHOT_END`는 TRUNCATE처럼 모든 파티션에 쓴다. 중단된 스냅샷이 쓴 `READ`는 토픽에 남으므로 유효한 것은 마지막 `SNAPSHOT_BEGIN` 뒤의 것이다. 진행 상태는 `<접두어>.snapshots` 토픽에 이벤트와 같은 Kafka 트랜잭션으로 쓴다. 소비자는 `isolation.level=read_committed`로 읽어야 하며, 그렇게 읽으면 중복이 없다. 원본 트랜잭션 하나는 Kafka 트랜잭션의 제한 시간(기본 15분) 안에 끝나야 한다. 삭제 표식(tombstone)은 기본 형식에서는 설정으로 켠다(`sink.kafka.tombstones`). 남은 것은 [notes/v0.6-spec.md](notes/v0.6-spec.md) 6장에 있다.
- Kafka Sink의 알려진 결함: 커밋 도중에 강제 종료된 브로커가 다시 뜨면서 트랜잭션을 그 표식 없이 완료로 기록한 경우가 CI에서 한 번 있었다(Kafka 4.4.0, 브로커 한 대). 그 트랜잭션의 이벤트가 토픽에 두 번 쓰였다(잃은 것은 없다). `verifier kafka`가 `duplicated`로 보고한다. 고치지 않았다(`notes/dev-log-v0.7.md`, `notes/v0.6-spec.md` 6장).
- 운영 기능(Phase 8, `notes/v0.8-spec.md`): 설정은 시작할 때만 읽는다. Sink 하나는 슬롯 하나의 것이며 다른 슬롯 이름으로는 거부된다. 관리 주소(`/metrics` 등)에는 인증이 없으며, 로컬이 아닌 주소는 `admin.allow_remote = 1`이 있어야 연다. 운영 중 대조는 테이블 전체를 복사하고, 그동안 그 테이블의 `TRUNCATE`와 `ALTER TABLE`이 기다린다. TLS는 `disable`(기본), `require`, `verify-full`만 받는다. 원본이 대기 서버로 넘어가면 시작 검사가 거부하며, 이어 가는 방법은 조사만 했다(`notes/failover-report.md`).
- 상용 수준과의 차이는 [notes/v0.8-spec.md](notes/v0.8-spec.md), [notes/v0.7-spec.md](notes/v0.7-spec.md), [notes/v0.6-spec.md](notes/v0.6-spec.md), [notes/v0.5-spec.md](notes/v0.5-spec.md), [notes/v0.4-spec.md](notes/v0.4-spec.md)의 6장에 단계별로 적혀 있다.

## 사용 허락

아직 라이선스를 정하지 않았다. 저장소는 공개되어 있으나, 이 코드를 사용, 수정, 배포할 허락은 주지 않은 상태다. 더 완성된 뒤에 정한다.
