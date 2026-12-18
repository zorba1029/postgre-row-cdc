# postgre-row-cdc

주문 앱은 일반 SQL만 실행한다. Rust Consumer가 PostgreSQL 17의 WAL에서
커밋된 행 변경을 읽는다. 앱의 이벤트 발행 코드나 DB 트리거는 필요 없다.

~~~mermaid
flowchart LR
  A[주문 앱] --> T[(orders)]
  B[직접 SQL] --> T
  T --> W[WAL / pgoutput]
  W -->|Peek| C[Rust Consumer]
  C --> S[(row_events + row_checkpoint)]
  S -->|커밋 성공 후| ACK[슬롯 전진]
~~~

## 터미널 두 개에서 실시간으로 보기

Rust stable과 Docker Compose v2가 필요하다. 같은 프로젝트 폴더에서 실행한다.
기본 접속 대상은 127.0.0.1:55432의 전용 실습 DB다. 실습 시 DATABASE_URL은 해제한다.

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
2026-12-18 23:14:34.978 DEBUG stream{run=1}: sink_postgres::sink: event op=INSERT commit=0/1ACB110 index=0 before=null after={"id":"5","status":"created",...}
2026-12-18 23:14:34.980  INFO stream{run=1}: sink_postgres::sink: stored commit=0/1ACB110 xid=2105 events=1 inserted=1
2026-12-18 23:14:35.992  INFO producer: order op=UPDATE id=5 status=paid
2026-12-18 23:14:35.995 DEBUG stream{run=1}: sink_postgres::sink: event op=UPDATE ... before={"status":"created",...} after={"status":"paid",...}
2026-12-18 23:14:37.007  INFO producer: order op=DELETE id=5
2026-12-18 23:14:37.010 DEBUG stream{run=1}: sink_postgres::sink: event op=DELETE ... before={"id":"5","status":"paid",...} after=null
~~~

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

## 저장소 구조

Cargo 워크스페이스다. 실행 파일은 `cdc`(v0.2까지의 이름은 `consumer`)와 `producer`다.

| 경로 | 내용 |
|---|---|
| `crates/cdc-core` | 공용 타입(`Change`, `Relation` 등)과 인터페이스(`Source`, `Sink`, `Connector`). 표준 라이브러리에만 의존한다 |
| `crates/cdc-engine` | Receiver Actor, Sink Actor, Supervisor. DB 드라이버에 의존하지 않는다 |
| `crates/source-postgres` | 복제 스트림(`PgSource`), pgoutput 디코더, 슬롯 상태 조회 |
| `crates/sink-postgres` | 결과 저장(`PgSink`), JSON 이벤트 |
| `crates/cdc-telemetry` | 로그 초기화 |
| `crates/cdc-testkit` | 시험용: 가짜 소스, 메모리 Sink, 고장 주입, 불변식 검사기. DB 없이 엔진을 실행한다 |
| `apps/cdc` | CLI, 소스와 Sink의 조합(`PgConnector`), 폴링 모드, `tap` |
| `apps/producer` | 주문 생성기 |
| `apps/verifier` | 저장된 이벤트로 테이블을 복원해 원본과 비교한다. 엔진의 코드를 쓰지 않는다 |
| `sql/` | `source.sql`(원본 테이블과 Publication), `sink.sql`(결과 테이블과 체크포인트) |

구조 재편은 진행 중이며 계획은 [notes/v0.3-spec.md](notes/v0.3-spec.md)에 있다.

## 자동 검증

DB와 빌드는 위와 같이 준비하고 기존 Consumer와 Producer를 종료한 뒤 실행한다.

~~~sh
cargo test --locked --workspace
sh scripts/live-test.sh
sh scripts/smoke.sh
~~~

DB 없이 실행하는 고장 시뮬레이션은 `make sim SEEDS=5000`이다. 실제 엔진을 메모리 안의 소스와 Sink에 연결하고, 시드마다 연결 끊김, 저장 실패, 프로세스 중단, 정지 요청을 넣은 뒤 누락과 중복, 순서를 검사한다. 실패한 시드는 `SIM_SEED=<시드> cargo test -p cdc-testkit --test simulation seeds -- --nocapture`로 재현한다.

같은 검증을 `make check`(fmt, clippy, 단위 테스트, 크레이트 의존 규칙 검사. DB 불필요), `make smoke`, `make live`로 실행할 수 있다.
`--crash-at before-sink|mid-sink|after-sink|after-feedback`은 해당 지점에서 종료 코드 86으로 끝낸다.
`cdc tap [--once]`은 복제 스트림(`START_REPLICATION`)을 받아 출력만 하고 저장하지 않으며 슬롯을 전진시키지 않는다.
기본 모드는 스트리밍이다(`START_REPLICATION`으로 받아 저장하며, 연결이 끊기면 백오프 후 다시 시작하고 Ctrl+C로 정상 종료한다). `--mode polling`은 v0.1 방식이다. `make smoke MODE=polling`처럼 스크립트에도 모드를 줄 수 있다.
`make verify`는 전용 임시 컨테이너(포트 55433)에서 고장 주입, 재연결, 역압력, 슬롯 무효화, 100만 행 트랜잭션을 검사한다. 실습 DB는 쓰지 않으며 몇 분 걸린다(`BIG_ROWS=100000 make verify`로 줄일 수 있다).
`make bench`는 릴리스 빌드로 폴링과 스트리밍의 지연, 유휴 비용, 적재 처리량을 측정한다(임시 컨테이너, 포트 55434). 결과는 [notes/measurement.md](notes/measurement.md)에 있다.

live-test.sh는 두 프로세스를 동시에 띄우고 동일 주문의 INSERT, UPDATE, DELETE 순서를 확인한다.
smoke.sh는 직접 SQL 변경, 롤백, 결과 저장 직후 강제 종료 및 중복 방지를 검증한다.
테스트는 실습 DB에 데이터를 추가한다.

## 처리 규칙과 한계

- apps/producer는 주문 행만 삽입한다. crates/source-postgres의 pgoutput.rs는 B/R/I/U/D/C를 해석한다.
  R 메시지에서 열 이름을 얻고 COMMIT까지 행의 before와 after를 모은다.
- cdc는 원본 트랜잭션마다 결과와 체크포인트를 함께 저장한 뒤 슬롯을 전진시킨다.
  재시작 위치는 슬롯이 결정한다. 같은 커밋 LSN과 순번은 중복 삽입하지 않는다.
  지원하지 않는 메시지는 오류로 중단하며 해당 트랜잭션을 ACK하지 않는다.
- public.orders 한 테이블, 슬롯 한 개, 단일 Consumer를 가정한다. 같은 DB의 결과 테이블은 발행 대상에서 제외한다.
  setup은 전용 실습 DB에서만 실행한다. REPLICA IDENTITY FULL은 이전 행을 기록하므로 WAL 사용량이 늘 수 있다.
- 초기 스냅샷, TRUNCATE, DDL 복제는 지원하지 않는다. 슬롯 생성 후 커밋되는 변경부터 읽는다.
  PostgreSQL 텍스트 값은 JSON 문자열로, SQL NULL은 JSON null로 보존한다.
- SQL Peek 방식으로 500ms 간격으로 유휴 재조회한다. 큰 트랜잭션은 메모리에 올라간다.
  장기간 슬롯이 전진하지 않으면 WAL이 쌓일 수 있다. 접속은 로컬 실습용이며 TLS를 사용하지 않는다.
