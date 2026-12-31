# 실습 환경

[English](lab.md) | 한국어

| 항목 | 기준 |
|---|---|
| 독자 | 이 저장소에서 `cdc`의 동작을 직접 보려는 개발자 |
| 용도 | 컨테이너로 된 원본과 Sink에서 변경이 전달되는 것을 보고, 로그와 테이블을 읽는 방법 |
| 다루지 않는 것 | 자신의 PostgreSQL에 연결하는 방법은 `quickstart.md`, 운영은 `operations.md`에 있다 |

## 1. 터미널 두 개에서 실시간으로 보기

실습 환경은 주문 테이블(`orders`)에 쓰는 가상의 주문 앱과 그 변경을 받는 `cdc`다. Rust 1.88 이상, C 컴파일러, make, perl, Docker Compose v2가 필요하다. 명령은 저장소의 최상위 폴더에서 실행한다.
서버는 둘이다: 원본 127.0.0.1:55432(`row_lab`), Sink 127.0.0.1:55436(`row_sink`).
접속 대상은 환경 변수(`CDC_SOURCE_URL`, `CDC_SINK_URL`, `CDC_SOURCE_ADMIN_URL`)로 바꾼다. 주지 않으면 실습 환경을 쓴다.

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

### 그 밖의 명령

| 명령 | 내용 |
|---|---|
| `./target/debug/cdc --once` | 지금까지의 변경만 저장하고 끝난다 |
| `./target/debug/cdc inspect` | 저장된 이벤트를 출력한다 |
| `./target/debug/cdc tap` | 복제 스트림을 받아 출력만 한다. 저장하지 않고 슬롯을 전진시키지 않는다 |
| `docker compose stop` | 실습 환경의 서버를 정지한다. 데이터는 남는다 |

## 2. 테이블의 종류와 위치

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

업무 애플리케이션의 테이블을 흉내 낸 것이며 `sql/source.sql`이 만든다. `cdc`는 이 테이블에 쓰지 않는다. 이 테이블의 변경이 기록된 WAL을 읽고, 초기 스냅샷 때에만 테이블을 `SELECT`로 읽는다. 실습 환경의 Publication은 `row_lab_pub`이고 거기에 든 테이블만 수집한다.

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
