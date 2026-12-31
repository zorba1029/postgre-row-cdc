# PostgreSQL Row CDC 연구 노트

[English](pg-row-cdc-research.md) | 한국어

**Heung-Mook Choi · 2026년 12월 16–17일 · Rust / PostgreSQL 17**

> “Producer는 단지 비즈니스 로직만 처리해야 하는 거였어요.”

이 질문에서 새 프로젝트를 시작했습니다. 주문 앱은 주문 테이블만 변경합니다. CDC 엔진은 PostgreSQL이 제공하는 논리 복제를 통해 변경을 수집합니다. 운영자가 직접 실행한 SQL도 같은 경로를 거칩니다. 우리가 직접 설계할 핵심은 변경의 **순서, 저장, 복구, 병렬 처리**입니다.

| 구분 | 기준 |
|---|---|
| 저장소 | [zorba1029/postgre-row-cdc](https://github.com/zorba1029/postgre-row-cdc) · 비공개 저장소에서 시작 |
| 로컬 디렉터리 / Cargo 패키지 | `postgres-row-cdc/` / `pg-row-cdc` |
| 구현 기준 | [397a73f](https://github.com/zorba1029/postgre-row-cdc/tree/397a73fb0732a07e1af37f0e7ffccb3876f56c40) · 최초 구현 `9dbdefa`와 원격 README 이력을 병합 |
| 구현 완료 | 단일 orders 테이블, SQL Peek, 별도 Producer와 Consumer, 결과와 체크포인트의 원자적 저장, 재처리 검증 |
| 다음 개발 목표 | 논리 스트리밍, 안전한 피드백, 재연결, 단계별 부하 측정 |
| 장기 제안 | Debezium 수준의 신뢰성, 다중 DBMS, Actor 기반 파이프라인, 관리 콘솔, 오픈소스 공개 |
| 제외한 방향 | 물리 WAL 파서와 pg_wal 파일 직접 접근 |

이 문서는 대화에서 나온 기술 질문과 답변을 주제별로 다시 엮었습니다. 실행 로그는 실제 검증과 가상 예시를 구분했습니다. 아래 코드 중 **설계안**은 현재 버전에 없는 API와 명령을 포함합니다. Mermaid를 지원하는 Markdown 뷰어에서는 순서도가 그림으로 표시됩니다. 맥북에서 파일 하나만 열어도 되도록 본문에 도식을 모두 넣었습니다.

## 목차

[부록 · 현재 구현의 주요 함수와 검증 스크립트](#impl)

1. [왜 새 프로젝트를 시작했는가](#s1)
2. [하나의 Cargo 프로젝트와 두 개의 실행 파일](#s2)
3. [실제 로그와 저장 경계](#s3)
4. [WAL을 누가 읽는가 — SQL에서 스트리밍까지](#s4)
5. [Debezium은 네 가지 중 어떤 방식을 쓰는가](#s5)
6. [Debezium 수준을 목표로 삼는다는 것](#s6)
7. [프로덕션과 오픈소스 공개 조건](#s7)
8. [MySQL도 같은 프로젝트로 지원할 수 있을까](#s8)
9. [비동기 I/O와 멀티스레드 CPU 작업](#s9)
10. [Actor, CSP, SEDA와 채널 파이프라인](#s10)
11. [Mailbox, Actor 구현, Channel 계약](#s11)
12. [순서 복원과 안전한 커밋](#s12)
13. [역압력, 메모리와 M4 Max 실험](#s13)
14. [제어 경로, 감독 트리와 안전한 종료](#s14)
15. [웹 관리 콘솔과 실시간 모니터링](#s15)
16. [설정, 운영 명령과 웹 보안](#s16)
17. [코드 구조와 로드맵의 변화](#s17)
18. [다음 개발에서 검증할 결정](#s18)

<a id="s1"></a>

## 1. 왜 새 프로젝트를 시작했는가

### 기존 프로젝트에서 생긴 의문

첫 번째 `postgres-cdc`에서는 주문 INSERT와 논리 메시지 발행을 같은 트랜잭션으로 묶었습니다. 메시지 발행 함수 첫 인자가 true여서 롤백한 주문의 이벤트는 전달되지 않습니다. 주문과 도메인 이벤트를 함께 확정하려는 목적에는 유효한 설계입니다.

```sql
BEGIN;
INSERT INTO source_orders (id, customer_id, status, total_cents)
VALUES ($1, $2, 'created', $3);
-- 별도로 바인딩한 JSON 문자열
SELECT pg_logical_emit_message(true, 'order-events', $1::text);
COMMIT;
```

```mermaid
flowchart TD
    A[기존 Producer] --> B[주문 INSERT]
    B --> C[JSON 생성과 논리 메시지 발행]
    C --> D[COMMIT]
    D --> E[(PostgreSQL WAL)]
    E --> F[Consumer가 M 메시지 해석]
    F --> G[(Sink)]
    style C fill:#ffe1d7,color:#111
```

문제는 다른 앱이나 DBA가 직접 INSERT한 경우였습니다. PostgreSQL은 그 행의 변경도 보낼 수 있지만 이전 Consumer는 B, M, C만 처리하고 R, I, U, D는 무시했습니다. 따라서 별도의 메시지를 발행하지 않은 행은 Sink에 나타나지 않았습니다.

### 새 프로젝트가 답해야 할 질문

> DBeaver에서 주문 상태를 바꾸면 Producer가 실행 중이지 않아도 잡을 수 있을까요?

**네.** 발행 대상인 `public.orders`를 일반 SQL로 수정하고 커밋하면 됩니다. 아래 UPDATE의 ID는 실제 주문 ID로 바꿉니다.

```sql
UPDATE public.orders SET status = 'completed' WHERE id = 5;
```

```mermaid
flowchart TD
    A[Rust 주문 앱] --> DB[(PostgreSQL)]
    B[Java 서비스] --> DB
    C[Python 배치] --> DB
    D[DBA 또는 DBeaver] --> DB
    DB --> W[WAL]
    subgraph CDC[독립적인 CDC 경로]
      W --> L[Logical Decoding]
      L --> P[pgoutput]
      P --> R[Rust Consumer]
      R --> E[행 해석과 이벤트 구성]
      E --> S[(결과 저장)]
    end
```

| 비교 | 기존 도메인 이벤트 | 새 행 기반 CDC |
|---|---|---|
| 발생 조건 | 명시적으로 발행한 업무 이벤트 | 발행 대상의 커밋된 행 변경 |
| Producer | 주문 처리와 JSON 발행 | 일반 주문 SQL |
| 의미 | order.created 등 업무 의도를 명시 | INSERT, UPDATE, DELETE와 행 값 |
| 외부 SQL | 별도 메시지가 있어야 결과에 반영 | 발행 조건을 만족하면 자동 수집 |
| 프로토콜 | B, M, C | B, R, I, U, D, C |
| 스키마 의존성 | 이벤트 계약 | 원본 컬럼과 타입, Replica Identity |
| 재사용 원칙 | 저장 후 ACK, 재처리 시 중복 방지 | 같은 원칙을 행 이벤트에 적용 |

행의 status가 paid가 됐다는 사실만으로 누가 어떤 이유로 결제를 승인했는지까지 확정할 수는 없습니다. 그 정보가 필요하면 업무 데이터 계약을 별도로 설계합니다.

<a id="s2"></a>

## 2. 하나의 Cargo 프로젝트와 두 개의 실행 파일

> “Producer와 Consumer를 별도 실행 파일로 하여 실시간으로 동작하는 걸 확인하고 싶어요.”

```text
postgres-row-cdc/
├── Cargo.toml           두 개의 [[bin]] 대상
├── Cargo.lock
├── compose.yaml         PostgreSQL 17, wal_level=logical
├── schema.sql           원본, 결과, 체크포인트, Publication
├── README.md
├── live-test.sh         두 프로세스의 동시 실행
├── smoke.sh             직접 SQL, 롤백, 장애 복구
└── src/
    ├── producer.rs      주문 생성과 데모 시나리오
    ├── consumer.rs      setup, consume, persist, inspect
    ├── pgoutput.rs      프로토콜 v1 디코더
    └── lib.rs           연결과 로그 시각
```

```mermaid
flowchart LR
    A[터미널 2 · producer] -->|일반 SQL| DB[(orders)]
    DB --> W[WAL]
    W --> P[pgoutput]
    P -->|SQL Peek 결과| C[터미널 1 · consumer]
    C --> S[(row_events와 row_checkpoint)]
    C --> L[before / after 로그]
    S -->|커밋 확인| X[슬롯 전진]
```

[Producer 코드](https://github.com/zorba1029/postgre-row-cdc/blob/397a73f/src/producer.rs)에서 가장 중요한 부분입니다. CDC 모듈 호출이나 트리거가 필요 없습니다.

```rust
use postgres::Client;

pub fn create_order(db: &mut Client, customer: &str, cents: i64) -> Result<i64, postgres::Error> {
    let row = db.query_one(
        "INSERT INTO public.orders(customer,total_cents) VALUES ($1,$2) RETURNING id",
        &[&customer, &cents],
    )?;
    Ok(row.get(0))
}
```

데모는 자신이 만든 주문을 INSERT한 뒤 paid로 UPDATE하고 DELETE하는 과정을 반복합니다. 각 SQL이 독립적으로 커밋됩니다. 실서비스에서는 기존 비즈니스 앱이 Producer 역할을 하므로 이 데모 실행 파일은 필요 없습니다.

### 맥북에서 재현하는 순서

기존 작업 폴더가 있으면 clone은 건너뜁니다. 원격 이름은 **postgre-row-cdc**, 로컬 이름은 **postgres-row-cdc**입니다. Docker Desktop, Compose v2, Rust stable을 준비합니다. 실습 포트는 55432입니다.

```bash
cd /Users/zorba-m4max/fun/rust-projects/postgres-cdc/
git clone https://github.com/zorba1029/postgre-row-cdc.git postgres-row-cdc
cd postgres-row-cdc
rustc --version
cargo --version
docker --version
docker compose version
git --version
```

```bash
# 터미널 1 · 프로젝트 루트
unset DATABASE_URL
docker compose up -d --wait
cargo build --locked --bins
./target/debug/consumer setup
./target/debug/consumer
```

```bash
# 터미널 2 · consumer ready 확인 후 실행
cd ~/fun/rust-projects/postgres-cdc/postgres-row-cdc
unset DATABASE_URL
./target/debug/producer demo 1000
# Ctrl+C로 중지한 후 한 건만 만들려면
./target/debug/producer create customer-A 1200
```

```bash
# 터미널 3 · DB 확인
cd ~/fun/rust-projects/postgres-cdc/postgres-row-cdc
docker compose exec db psql -U postgres -d row_lab
```

```sql
SELECT * FROM public.orders;
UPDATE public.orders SET status='paid' WHERE customer='customer-A';
SELECT commit_lsn, event_index, xid, event
FROM public.row_events ORDER BY commit_lsn, event_index;
SELECT * FROM public.row_checkpoint;
```

실행 중에는 같은 슬롯의 Consumer를 하나만 둡니다. 세션 단위 advisory lock으로 이 프로그램의 중복 실행을 막습니다. Ctrl+C로 두 프로세스를 정지하고 필요에 따라 다음을 실행합니다.

```bash
./target/debug/consumer --once
./target/debug/consumer inspect
cargo test --locked
sh live-test.sh
sh smoke.sh
docker compose stop
```

테스트는 전용 DB에 주문을 추가합니다. 현재 프로그램은 로컬 실습용이며 TLS를 적용하지 않았습니다. 운영 DB에서 실습용 setup을 실행하지 않습니다.

<a id="s3"></a>

## 3. 실제 로그와 저장 경계

### 두 프로세스에서 관찰한 주문 5번

아래는 클라우드 PostgreSQL 17에서 실행한 로그의 시간과 핵심 필드입니다. 고객과 금액 등 중복 필드는 줄였습니다.

```text
1797433234996 producer INSERT id=5 status=created
1797433235505 consumer INSERT commit=0/19D46C8 before=null after=created
1797433236003 producer UPDATE id=5 status=paid
1797433236032 consumer UPDATE commit=0/19D49B8 before=created after=paid
1797433237005 producer DELETE id=5
1797433237056 consumer DELETE commit=0/19D4CE0 before=paid after=null
```

| 관찰 | 결과 | 두 로그의 시각 차이 |
|---|---|---:|
| INSERT | 새 행의 상태 created | 509ms |
| UPDATE | created → paid | 29ms |
| DELETE | 삭제 직전 paid, 이후 null | 51ms |

Producer의 출력과 Consumer의 저장 후 출력 차이입니다. 3건의 단기 관찰이라 p99나 운영 성능으로 일반화할 수 없습니다. DB 응답과 스케줄링 시간이 더해지므로 폴링 간격 500ms는 지연 상한이 아닙니다.

### 실제 검증 범위

| 시나리오 | 확인한 결과 |
|---|---|
| 독립 프로세스 | 동일 ID에서 INSERT → UPDATE → DELETE |
| 직접 SQL | 별도 psql INSERT가 Sink에 기록됨 |
| 같은 트랜잭션의 UPDATE와 DELETE | 같은 commit_lsn과 연속 event_index, UPDATE 후 상태와 DELETE 전 상태 일치 |
| 롤백한 DELETE | 추가 이벤트 없음 |
| 저장 직후 강제 종료 | 종료 코드 86, 재시작 후 같은 커밋의 inserted=0 |
| 체크포인트 | 테스트 종료 시 confirmed_flush_lsn ≥ 저장한 end_lsn |
| 디코더 단위 테스트 | 손상 입력 거부, 변경 없는 TOAST와 NULL 처리 |

```text
commit=0/198A288 events=1 inserted=1
[exit 86]
commit=0/198A288 events=1 inserted=0
commit=0/198A350 events=1 inserted=1
commit=0/198A468 events=2 inserted=2
INSERT,INSERT,UPDATE,DELETE
PASS
```

### SQL 구조와 장애 복구

```sql
CREATE TABLE IF NOT EXISTS public.orders(
 id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
 customer text NOT NULL,
 total_cents bigint NOT NULL CHECK(total_cents >= 0),
 status text NOT NULL DEFAULT 'created',
 note text
);
ALTER TABLE public.orders REPLICA IDENTITY FULL;
CREATE TABLE IF NOT EXISTS public.row_events(
 commit_lsn pg_lsn NOT NULL,
 event_index integer NOT NULL,
 xid bigint NOT NULL,
 event jsonb NOT NULL,
 PRIMARY KEY(commit_lsn,event_index)
);
CREATE TABLE IF NOT EXISTS public.row_checkpoint(
 slot_name text PRIMARY KEY,
 end_lsn pg_lsn NOT NULL
);
DO $$
BEGIN
 IF NOT EXISTS (SELECT FROM pg_publication WHERE pubname='row_lab_pub') THEN
  CREATE PUBLICATION row_lab_pub FOR TABLE public.orders
   WITH (publish='insert,update,delete');
 END IF;
END $$;
```

setup은 위 SQL 적용 후 pgoutput 슬롯 `row_lab_slot`을 준비합니다. 발행 대상은 orders 한 개입니다. 결과와 체크포인트를 같은 DB에 쓰지만 이 두 테이블은 해당 Publication에 포함되지 않아 자신의 결과를 다시 수집하지 않습니다.

```mermaid
sequenceDiagram
    participant W as PostgreSQL 슬롯
    participant C as Consumer
    participant S as 결과 DB
    C->>W: Peek
    W-->>C: BEGIN / RELATION / 행 변경 / COMMIT
    C->>S: BEGIN, 이벤트 INSERT, 체크포인트 UPSERT
    C->>S: COMMIT
    S-->>C: 저장 성공
    alt 정상
      C->>W: advance_slot(end_lsn)
    else ACK 직전 종료
      Note over C: exit 86 후 재시작
      C->>W: Peek
      W-->>C: 같은 트랜잭션
      C->>S: 기존 키 건너뛰기, 체크포인트 유지, COMMIT
      C->>W: advance_slot(end_lsn)
    end
```

이전 `postgres-cdc` 프로젝트는 consumer_name도 키에 넣었습니다. 새 프로젝트는 단일 소스라는 전제에서 `(commit_lsn, event_index)`를 사용합니다. XID는 재사용되므로 영구 식별자로 단독 사용하지 않습니다. 체크포인트에는 커밋 레코드의 끝인 end_lsn을 저장합니다. 기존 직렬 코드는 GREATEST로 과거 위치로 돌아가지 않게 합니다. **나중에 저장을 병렬화하면 완료된 최댓값만 취하는 이 로직을 그대로 사용할 수 없습니다.**

| 중단 시점 | 결과 저장 | 재시작 |
|---|---|---|
| Peek 직후 | 없음 | 같은 위치에서 조회 |
| 결과 트랜잭션 도중 | 미완료 작업 롤백 | 다시 저장 |
| 저장 커밋 직후 | 완료 | 같은 키의 중복 삽입 생략 |
| 슬롯 전진 이후 | 완료 | 일반적으로 다음 변경부터, 서버 복구 시 중복도 허용 |

전달은 최소 한 번(at least once)입니다. 같은 소스 이력과 동일한 이벤트 순번을 전제로 결과 행은 한 번만 남습니다. 외부 결제, 알림 등까지 자동으로 멱등해지지는 않습니다. 초기 스냅샷을 지원하지 않으므로 슬롯 생성 전의 기존 행은 자동 복사되지 않습니다.

<a id="s4"></a>

## 4. WAL을 누가 읽는가 — SQL에서 스트리밍까지

### 4.1 WAL을 읽는 주체는 누구인가요?

“WAL 로그 파일을 직접 읽어서 처리할 줄 알았는데, 이 작업 자체도 DB 쿼리를 통해서 한다는 것이네요. 맞나요?”

네. 현재 consumer.rs는 SQL 함수로 변경 내용을 요청합니다. WAL을 읽고 물리 레코드를 논리적 변경으로 해석하는 주체는 PostgreSQL 서버입니다. Rust는 서버가 돌려준 바이너리 메시지에서 주문의 변경 전후 값을 꺼냅니다.

```rust
let rows = db.query(
    "SELECT data FROM pg_logical_slot_peek_binary_changes(
        'row_lab_slot', NULL, 1000, 'proto_version','1',
        'publication_names','row_lab_pub')",
    &[],
)?;
```

```mermaid
flowchart TD
    n0["Rust Consumer  ·  db.query()"]
    n1["PostgreSQL  ·  SQL 실행기 → 논리 복제 슬롯 열기"]
    n2["WAL Reader  ·  pg_wal의 레코드 읽기"]
    n3["논리 디코딩  ·  트랜잭션과 행 변경 복원"]
    n4["pgoutput  ·  논리 메시지 인코딩"]
    n5["Rust  ·  data 수신 → pgoutput.rs → JSON"]
    style n5 fill:#ccf0e8,color:#123
    n0 --> n1
    n1 --> n2
    n2 --> n3
    n3 --> n4
    n4 --> n5
```

*그림 1    위에서 아래로 SQL 요청부터 바이너리 결과를 받기까지의 순서입니다.*

#### orders 테이블을 계속 조회하는 건가요?

테이블 전체를 읽어 이전 결과와 비교하지 않습니다. SELECT의 대상은 복제 슬롯에 연결된 논리 디코딩 함수입니다. 주문 앱이 SQL만 실행해도 다른 프로그램이나 DBeaver가 커밋한 변경까지 같은 경로로 수집할 수 있습니다.

### 4.2 파일을 직접 추적한다면

처음 떠올린 구조는 Rust가 로그 디렉터리를 열고 파일 끝을 따라가는 방식입니다. 텍스트 로그의 tail -f와 비슷해 보이지만, WAL은 페이지와 레코드로 구성된 바이너리 로그입니다.

```text
$PGDATA/
└── pg_wal/
    ├── 000000010000000000000001
    ├── 000000010000000000000002
    ├── 000000010000000000000003
    ├── 000000010000000000000004
    └── archive_status/
```

```mermaid
flowchart TD
    n0["Application → PostgreSQL"]
    n1["WAL 세그먼트 파일"]
    n2["Rust  ·  파일 읽기 → 페이지와 레코드 파싱"]
    n3["트랜잭션 재구성 → 행 변경 복원"]
    n4["이벤트 생성 → Sink"]
    n0 --> n1
    n1 --> n2
    n2 --> n3
    n3 --> n4
```

*그림 2    직접 파일 접근을 가정했을 때 Rust가 맡게 되는 작업입니다.*

#### 파일 한 개가 트랜잭션 하나일까요?

기본 세그먼트 크기는 16MB입니다. 한 파일에 여러 트랜잭션의 레코드가 섞이고, 한 레코드가 다음 페이지나 세그먼트로 이어지기도 합니다. 파일 경계만 보고 주문 한 건의 처리 완료를 결정할 수 없습니다.

WAL 위치를 나타내는 LSN과 트랜잭션 ID인 XID의 용도도 다릅니다. LSN은 어디까지 읽었는지, XID는 어느 트랜잭션에 속하는지를 알려 줍니다.

### 4.3 WAL을 수집하는 네 가지 방식

먼저 데이터가 어디서 오는지, 그다음 Rust에 도착했을 때 어떤 형태인지 구분하면 네 가지 방식을 쉽게 비교할 수 있습니다.

```mermaid
flowchart TD
    n0["WAL"]
    n1["서버에서 논리 디코딩"]
    style n1 fill:#ccf0e8,color:#123
    n2["물리 WAL 유지"]
    n3["① SQL 폴링"]
    n4["② 논리 스트리밍"]
    style n4 fill:#ccf0e8,color:#123
    n5["③ 물리 스트리밍"]
    n6["④ 파일 직접 읽기"]
    n0 --> n1
    n0 --> n2
    n1 --> n3
    n1 --> n4
    n2 --> n5
    n2 --> n6
```

*그림 3    ①과 ②는 같은 pgoutput 디코더를 활용할 수 있습니다.*

| 항목 | ① SQL 폴링 | ② 논리 스트림 | ③ 물리 스트림 | ④ 직접 읽기 |
| --- | --- | --- | --- | --- |
| 접근 경로 | SQL 함수 | 복제 프로토콜 | 복제 프로토콜 | 파일 I/O |
| 수신 데이터 | 논리 변경 | 논리 변경 | 물리 WAL | 물리 WAL |
| 변경 조회 SQL | 주기적 요청 | 연결 후 불필요 | 연결 후 불필요 | 불필요 |
| 전달 지연 | 조회 간격 영향 | 지속 전송 | 지속 전송 | 추적 방식에 따름 |
| 행 복원 주체 | 서버 | 서버 | 수신 측 별도 구현 | 파일 판독기 별도 구현 |
| 원격 서버 | 가능 | 가능 | 가능 | 파일 접근 필요 |
| 상대 난이도 | 2 / 5 | 3 / 5 | 4 / 5 | 5 / 5 |

#### 이 프로젝트의 선택

현재 ①은 처리 위치와 재전달을 실험하기 좋습니다. 다음 단계로는 ②를 선택합니다. PostgreSQL이 물리 WAL을 해석하는 장점을 유지하면서, 변경이 없는 시간에 반복하는 조회를 줄일 수 있습니다.

난이도는 행 기반 CDC를 완성하는 데 필요한 구현량의 상대 평가입니다. 전송 지연과 CPU 사용량은 실제 부하에서 측정해야 합니다.

### 4.4 현재 코드의 SQL 폴링과 처리 확인

현재 Consumer는 슬롯에서 변경을 미리 읽는 Peek과 처리 완료 위치를 전진시키는 Advance를 분리합니다. 두 작업 사이에 결과를 안전하게 저장할 시간이 생깁니다.

```mermaid
sequenceDiagram
    participant P0 as Rust Consumer
    participant P1 as PostgreSQL
    P0->>P1: SELECT … peek_binary_changes()
    P1->>P0: 바이너리 메시지 B / R / I / C
    Note over P0,P1: 이벤트와 체크포인트를 같은 트랜잭션으로 저장
    P0->>P1: pg_replication_slot_advance(end_lsn)
    P1->>P0: 전진한 슬롯 위치
    P0->>P1: 다음 Peek 요청
    P1->>P0: 빈 결과
    Note over P0,P1: rows.is_empty() 이면 500ms 대기
    P0->>P1: 다음 Peek 요청
```

*그림 4    데이터가 있으면 다음 배치를 즉시 조회합니다. --once는 한 배치 후 끝납니다.*

#### 쿼리의 인자는 무엇을 의미할까요?

| 인자 | 역할 |
| --- | --- |
| row_lab_slot | 처리 위치와 필요한 WAL을 관리하는 논리 슬롯 |
| NULL / 1000 | 상한 LSN 미지정. 변경 개수는 요청치이며 트랜잭션 경계에서 초과할 수 있습니다. |
| proto_version = 1 | pgoutput 메시지 형식 버전 |
| publication_names = row_lab_pub | 발행 대상인 public.orders의 행 변경만 선택 |

Peek은 확인 위치를 소비하지 않습니다. get_binary_changes는 읽으면서 소비하므로 저장 전에 중단되면 복구가 어려워집니다. 유휴 상태에서도 폴링 요청은 계속됩니다.

### 4.5 논리 스트리밍 복제의 연결과 전송

논리 스트리밍은 처음에 복제 연결을 맺고, 서버가 보내는 변경을 그 연결에서 계속 수신합니다. Debezium의 PostgreSQL 커넥터도 pgoutput과 논리 복제 프로토콜을 사용할 수 있습니다.

```sql
START_REPLICATION SLOT row_lab_slot LOGICAL 0/0
    (proto_version '1', publication_names 'row_lab_pub')
```

복제 모드에서 보내는 명령 예시입니다. 일반 SQL 세션에서 실행하는 SELECT와 구분해야 합니다. 요청 위치와 슬롯의 confirmed_flush_lsn 중 더 뒤의 위치에서 시작하므로 0/0을 지정해도 이미 확인한 이력을 되돌릴 수 없습니다.

```mermaid
sequenceDiagram
    participant P0 as Rust Consumer
    participant P1 as PostgreSQL
    participant P2 as WAL
    P0->>P1: 복제 연결 · replication=database
    P0->>P1: START_REPLICATION
    P1->>P0: CopyBothResponse
    P2->>P1: INSERT 커밋
    P1->>P0: XLogData · B / R / I / C
    P2->>P1: UPDATE 커밋
    P1->>P0: XLogData · B / U / C
    P2->>P1: DELETE 커밋
    P1->>P0: XLogData · B / D / C
    Note over P0,P2: 저장에 성공한 연속 구간의 끝을 확인
    P0->>P1: Standby Status Update
```

*그림 5    각 행은 메시지 묶음을 축약한 표현입니다. R은 메타데이터가 필요할 때 옵니다.*

상태 응답의 write, flush, apply는 각각 기록, 영속화, 적용 위치입니다. 이 설계에서는 결과와 체크포인트가 함께 커밋된 구간까지만 flush를 전진시킵니다. 서버가 알려 준 최신 WAL 끝을 그대로 회신하면 아직 저장하지 못한 변경을 건너뛸 수 있습니다.

지속 연결을 사용하면 변경 조회용 SELECT와 고정 Sleep을 없앨 수 있습니다. 지연에는 원본 커밋 시간, 네트워크, Consumer 처리량과 결과 저장 시간도 영향을 줍니다.

### 4.6 물리 스트리밍과 WAL 레코드

물리 스트리밍도 PostgreSQL이 WAL을 읽어 TCP로 보냅니다. 수신하는 내용은 저장 엔진이 복구에 쓰는 물리 WAL 바이트입니다. Rust가 주문 변경을 얻으려면 이 바이트를 더 해석해야 합니다.

```sql
START_REPLICATION PHYSICAL 0/1000000
```

위 위치는 예시입니다. 실제로는 해당 타임라인에서 보존 중인 유효한 WAL 위치를 사용해야 합니다.

```mermaid
flowchart TD
    n0["WAL → PostgreSQL WAL Sender"]
    n1["Rust WAL Receiver  ·  원시 바이트 수신"]
    n2["WAL Record Parser  ·  레코드 조립"]
    n3["Heap Record Decoder  ·  튜플 변경 해석"]
    n4["Transaction Manager  ·  커밋과 중단 구분"]
    n5["Row Reconstruction  ·  행 복원"]
    n0 --> n1
    n1 --> n2
    n2 --> n3
    n3 --> n4
    n4 --> n5
```

*그림 6    원격 수신이 가능해도 물리 레코드를 행으로 복원하는 작업은 남습니다.*

#### XLogRecord 헤더에서 읽는 정보

| 필드 | 의미 |
| --- | --- |
| xl_tot_len / xl_xid | 전체 레코드 길이와 관련 트랜잭션 ID |
| xl_prev | 이전 WAL 레코드의 시작 위치 |
| xl_info / xl_rmid | 연산 관련 비트와 리소스 관리자 식별자 |
| xl_crc | 레코드 무결성 검사용 CRC32C |

RM_XACT_ID는 트랜잭션, RM_HEAP_ID와 RM_HEAP2_ID는 힙 작업을 구분합니다. RM_BTREE_ID, RM_XLOG_ID, RM_SMGR_ID 등 인덱스와 시스템 작업도 같은 스트림에 섞입니다. 모든 레코드가 주문 이벤트를 의미하지는 않습니다.

### 4.7 WAL 파일의 구조와 복원 비용

기본 설정에서 16MB 세그먼트는 8KB WAL 페이지 2,048개로 구성됩니다. 다음 Rust 예시는 첫 페이지 크기만큼 바이트를 읽습니다. 실제 프로젝트에서는 이 코드를 사용하지 않습니다.

```rust
use std::{fs::File, io::{self, Read}};

fn main() -> io::Result<()> {
    let path = "/var/lib/postgresql/data/pg_wal/000000010000000000000001";
    let mut file = File::open(path)?;
    let mut buffer = [0u8; 8192];
    file.read_exact(&mut buffer)?;
    println!("{:02X?}", &buffer[..32]);
    Ok(())
}
```

```mermaid
flowchart TD
    n0["페이지 0  ·  긴 헤더  "]
    n1["레코드 A"]
    n2["레코드 B 앞부분"]
    n3["페이지 1  ·  짧은 헤더"]
    n4["레코드 B 뒷부분"]
    n5["레코드 C"]
    n6["… 페이지 2047"]
    n0 --> n1
    n1 --> n2
    n2 -->|이어 읽기| n4
    n3 --> n4
    n4 --> n5
    n5 --> n6
```

*그림 7    B의 두 조각 사이에서 다음 페이지의 헤더를 구분해야 합니다.*

| 과제 | 처리할 내용 |
| --- | --- |
| 세그먼트와 타임라인 | 전환, 재활용, 복구 후 이력 분기, 재시작 위치 |
| 페이지와 레코드 | 헤더와 정렬, 분할 레코드 조립, CRC32C 검사 |
| 행과 저장 구조 | Heap 튜플, TOAST, 전체 페이지 이미지와 스키마 |
| 트랜잭션과 체크포인트 | 커밋, 중단, 하위 트랜잭션, 처리 완료 위치 |

변경 전후 값을 복원하려면 당시의 데이터 페이지와 시스템 카탈로그가 필요할 수 있습니다. WAL만으로 모든 행을 재구성할 수 있다고 가정하면 안 됩니다.

### 4.8 pgoutput.rs가 행을 조립하는 과정

현재 pgoutput.rs의 입력은 PostgreSQL이 논리 디코딩을 마친 메시지입니다. 물리 WAL의 페이지 헤더나 CRC를 분석하는 작업은 PostgreSQL이 이미 수행했습니다.

```mermaid
flowchart LR
    n0["물리 WAL"] --> n1["서버의 논리 디코딩"] --> n2["pgoutput"] --> n3["pgoutput.rs"] --> n4["JSON"]
```

*그림 8    pgoutput.rs 단계부터 Rust가 논리 메시지를 해석합니다.*

#### 주문 5번이 결제되면 어떤 데이터가 올까요?

| 태그 | 디코더가 하는 일 |
| --- | --- |
| B  ·  BEGIN | XID를 기록하고 이벤트 버퍼를 엽니다. |
| R  ·  RELATION | 테이블 식별자와 컬럼 이름을 연결합니다. 현재 코드는 public.orders와 FULL 설정을 검사합니다. |
| I  ·  INSERT | 새 행을 after에 넣고 before는 null로 둡니다. |
| U  ·  UPDATE | 기존 튜플과 새 튜플을 before와 after로 나눕니다. |
| D  ·  DELETE | 삭제 직전 행을 before에 넣고 after는 null로 둡니다. |
| C  ·  COMMIT | 이벤트 묶음과 commit_lsn, end_lsn을 반환합니다. |

```json
{
  "op": "UPDATE", "table": "public.orders",
  "before": {"id": "5", "status": "created"},
  "after":  {"id": "5", "status": "paid"}
}
```

설명을 위해 일부 컬럼을 생략했습니다. 지금 구현은 PostgreSQL 텍스트 값을 문자열로 유지하고 SQL NULL은 JSON null로 바꿉니다. 변경되지 않은 TOAST 값은 기존 튜플에서 찾습니다. 알 수 없는 메시지나 복원할 수 없는 값이 나오면 그 커밋을 확인하지 않고 오류로 중단합니다.

첫 프로젝트의 명시적 논리 메시지(M)와 달리, 여기서는 일반 SQL의 행 변경을 수집합니다. 주문 앱은 pg_logical_emit_message를 호출할 필요가 없습니다.

### 4.9 설계 선택과 단계별 개발 범위

처음 논의한 두 방향은 실용적인 CDC 엔진을 만드는 일과 PostgreSQL 저장 엔진을 직접 연구하는 일이었습니다. 이번 프로젝트는 첫 번째 목표를 따릅니다.

| A  ·  실용적인 CDC 엔진 | B  ·  물리 WAL 해석 연구 |
| --- | --- |
| 기존 애플리케이션 수정 최소화 | 저장 엔진과 물리 포맷 분석 |
| 서버의 논리 디코딩과 복제 프로토콜 활용 | WAL 레코드와 Heap 튜플 직접 해석 |
| 지연, 부하, 복구 안전성 검증 | 페이지와 카탈로그 상태 재구성 |
| PostgreSQL에서 Kafka 등으로 확장 | 파일과 프로토콜 버전별 호환성 연구 |

#### 처음 제안한 네 단계에서 무엇을 채택했나요?

```mermaid
flowchart TD
    n0["1단계  ·  SQL 폴링과 멱등 저장  /  구현 완료"]
    n1["2단계  ·  논리 스트리밍과 재연결  /  다음 목표"]
    style n1 fill:#ccf0e8,color:#123
    n2["3단계  ·  물리 WAL 수신과 세그먼트 보관"]
    n3["4단계  ·  직접 파일 읽기와 행 복원"]
    n0 --> n1
    n1 -.->|연구 대안| n2
    n2 -.-> n3
```

*그림 9    점선은 비교를 위해 남겨 둔 연구 경로입니다. 3·4단계는 개발 범위에서 제외합니다.*

서버가 WAL을 해석하면 Rust에서는 메시지 순서, 저장, 장애 복구를 집중적으로 검증할 수 있습니다. 다만 공식 기능을 사용해도 ACK를 너무 일찍 보내거나 슬롯의 WAL 보존 한도를 넘으면 누락이 생길 수 있습니다.

연결이 끊기면 대기 시간을 늘려 가며 재접속합니다. 슬롯과 저장된 체크포인트를 비교한 뒤 스트림을 다시 열고, 중복 수신한 결과는 기존 키로 걸러냅니다.

### 4.10 목표 아키텍처와 역할 분담

주문 앱은 일반 SQL을 쓰고 CDC 엔진은 독립적으로 실행합니다. 원본 서버는 변경을 논리 메시지로 변환하고, Rust는 이를 저장한 뒤 처리한 위치를 서버에 돌려줍니다.

```mermaid
flowchart TD
    n0["업무 앱 → PostgreSQL → WAL"]
    n1["논리 디코딩 → pgoutput → WAL Sender"]
    n2["Rust Replication Client  ·  TCP 수신"]
    n3["프로토콜 해석 → Relation 캐시"]
    n4["트랜잭션 조립 → 이벤트 변환"]
    n5["Sink Manager"]
    n6["PostgreSQL 결과 + 체크포인트"]
    style n6 fill:#ccf0e8,color:#123
    n7["Kafka 등  ·  향후 확장"]
    n8["Checkpoint Manager  ·  저장 완료 확인"]
    style n8 fill:#ccf0e8,color:#123
    n0 --> n1
    n1 --> n2
    n2 --> n3
    n3 --> n4
    n4 --> n5
    n5 --> n6
    n6 --> n8
    n5 -.-> n7
    n8 -->|Feedback| n1
```

*그림 10    현재 결과 저장소는 PostgreSQL입니다. Kafka 경로는 설계 후보입니다.*

| PostgreSQL 서버 | Rust CDC 엔진 |
| --- | --- |
| WAL 읽기와 물리 레코드 무결성 확인 | 복제 연결과 TCP 메시지 수신 |
| 논리 디코딩, 원본 트랜잭션 처리 | pgoutput 파싱, 행 이벤트의 트랜잭션별 버퍼링 |
| 슬롯 상태와 필요한 WAL 보존 | 저장 위치 기록, 중복 방지, 피드백과 재연결 |

서버는 슬롯의 확인 위치를 보관합니다. 그 위치까지 결과가 실제로 안전하게 저장됐는지 판단하고 알려 주는 책임은 Consumer에 있습니다.

### 4.11 두 연결과 Consumer 변경 계획

기존 Consumer는 일반 SQL 연결 하나로 Peek, 결과 저장, 슬롯 전진을 순서대로 처리합니다. 제안한 스트리밍 구조에서는 복제 전용 연결과 일반 SQL 연결을 분리합니다.

```mermaid
flowchart TD
    n0["Rust Consumer"]
    n1["연결 1  ·  Replication"]
    style n1 fill:#ccf0e8,color:#123
    n2["연결 2  ·  SQL"]
    n3["START_REPLICATION"]
    n4["결과 INSERT"]
    n5["XLogData / Keepalive"]
    n6["체크포인트 갱신"]
    n7["Standby Status Update"]
    n8["COMMIT 성공"]
    n0 --> n1
    n1 --> n3
    n3 --> n5
    n5 --> n7
    n0 --> n2
    n2 --> n4
    n4 --> n6
    n6 --> n8
    n8 -->|저장 확인| n7
```

*그림 11    복제 스트림을 유지하면서 별도 연결로 결과를 저장합니다.*

#### 현재 루프의 핵심 · 발췌

```rust
if rows.is_empty() {
    thread::sleep(Duration::from_millis(500));
}
```

#### 스트리밍 루프 · Rust 형태의 의사 코드

```rust
let stream = replication_client
    .start_replication(slot, start_lsn, publication).await?;
loop {
    select! {
        msg = stream.next() => decode_or_handle_keepalive(msg)?,
        end = sink_committed.next() => advance_durable_frontier(end)?,
        _ = feedback_timer.tick() => send_status(durable_lsn).await?,
    }
}
```

XLogData의 외부 헤더를 벗겨야 기존 디코더에 넣을 수 있습니다. Primary Keepalive가 즉시 응답을 요구하면 타이머를 기다리지 않고 마지막 안전 위치로 답합니다. 실제 Rust 클라이언트는 양방향 복제 스트림과 피드백을 지원해야 합니다.

### 4.12 커밋, 피드백과 장애 복구

스트림에 도착한 가장 최근 위치와 결과 저장을 마친 위치는 다를 수 있습니다. 재시작해도 잃어버리지 않을 지점까지만 처리 완료를 알려야 합니다.

```mermaid
sequenceDiagram
    participant P0 as Producer
    participant P1 as PostgreSQL
    participant P2 as Consumer
    participant P3 as Sink
    P2->>P1: 복제 연결 시작
    P0->>P1: INSERT · COMMIT
    P1->>P2: B / R / I / C
    P2->>P3: 이벤트 + 위치 저장
    P3->>P2: COMMIT 성공
    P2->>P1: 상태 피드백
    Note over P0,P3: 유휴 상태에서도 복제 연결 유지
    P1->>P2: Keepalive
    P2->>P1: 마지막 안전 위치 응답
```

*그림 12    XLogData는 변경을 전달하고 Standby Status Update는 진행 위치를 알립니다.*

#### 저장 직후 연결이 끊기는 경우

```mermaid
flowchart TD
    n0["결과와 체크포인트 COMMIT"]
    n1["서버가 확인 위치를 반영했나요?"]
    n2["예  ·  다음 변경부터 처리"]
    style n2 fill:#ccf0e8,color:#123
    n3["아니요  ·  이전 위치부터 재전달 가능"]
    n4["동일 키 삽입 생략 → 피드백 재전송"]
    n0 --> n1
    n1 --> n2
    n1 --> n3
    n3 --> n4
```

예를 들어 서버는 0/1000, 결과 DB는 0/2000까지 확인했다면 중복 수신을 허용합니다. 동일한 (commit_lsn, event_index) 키를 다시 삽입하지 않습니다. 반대로 슬롯이 저장 위치보다 앞서면 처리를 멈추고 누락 범위를 확인해야 합니다.

### 4.13 모듈별 전환 계획과 비교 실험

v0.2.0은 논의한 다음 버전의 이름입니다. 실행 파일은 producer와 consumer 두 개로 유지하고, Consumer의 수집 방식만 선택할 수 있도록 설계합니다.

| 모듈 또는 기능 | 전환 계획 |
| --- | --- |
| producer.rs | 일반 주문 SQL만 유지합니다. |
| consumer.rs | 폴링과 스트리밍 입력을 나누고 저장 로직을 공유합니다. |
| pgoutput.rs | 기존 디코더를 재사용합니다. 연결 동안 Relation 캐시를 유지하고 재연결 시 재구성합니다. |
| schema.sql / compose.yaml | 발행과 슬롯은 유지하되 복제 권한과 접속 설정을 점검합니다. |
| 결과와 체크포인트 | 같은 트랜잭션으로 저장하고 중복 키와 단조 증가 규칙을 유지합니다. |
| pg_replication_slot_advance | 기존 폴링에서만 사용합니다. 스트리밍은 상태 피드백으로 확인합니다. |

```bash
# 제안한 CLI 예시 · 현재 버전에 --mode 옵션은 없습니다
./producer demo 1000
./consumer --mode polling
./consumer --mode streaming
```

#### 같은 조건에서 무엇을 측정할까요?

동일한 주문 수, 행 크기와 트랜잭션 크기로 각각 실행합니다. 하나의 슬롯을 두 Consumer가 동시에 사용하면 안 됩니다. 병렬 비교라면 슬롯과 결과 저장 범위를 각각 분리하고, 순차 비교라면 각 실험의 시작 위치를 기록합니다.

| 관찰 대상 | 측정 방법 |
| --- | --- |
| 이벤트 지연 / 처리량 | 커밋부터 결과 저장까지 p50·p95·p99와 초당 처리 행 수 |
| 서버 CPU / Consumer CPU / 네트워크 | 유휴·저부하·고부하별 CPU와 송수신 바이트 |
| 복제 지연 / 장애 복구 | 확인 위치와 현재 WAL 차이, 재시작 후 따라잡는 시간, 누락·중복 건수 |

### 4.14 실습 명령과 참고 자료

#### 현재 프로젝트에서 동작 확인하기

Docker Compose와 Rust가 설치된 환경에서 프로젝트 루트로 이동합니다. 아래 명령은 로컬 실습 DB 기준입니다. 다른 DB를 가리키는 DATABASE_URL은 두 터미널에서 해제하세요.

```bash
# 터미널 1
unset DATABASE_URL
docker compose up -d --wait
cargo build --locked --bins
./target/debug/consumer setup
./target/debug/consumer

# 터미널 2
unset DATABASE_URL
./target/debug/producer demo 1000
```

같은 주문 ID의 INSERT, UPDATE, DELETE를 비교합니다. 양쪽 프로세스를 종료한 뒤 sh live-test.sh와 sh smoke.sh로 동시 실행과 장애 재처리를 검증할 수 있습니다. 종료할 때는 docker compose stop을 사용합니다.

#### 장애와 보존량을 점검하는 SQL

```sql
SELECT slot_name, active, restart_lsn, confirmed_flush_lsn,
       pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn) AS gap_bytes
FROM pg_replication_slots WHERE slot_name = 'row_lab_slot';
```

restart_lsn은 디코딩에 여전히 필요한 가장 오래된 위치입니다. gap_bytes는 WAL 위치 차이이며 정확한 디스크 사용량과 다릅니다. 슬롯이 무효화되면 단순 재연결로 복원할 수 없으므로 원본과 대조하고 재동기화해야 합니다.

#### 코드와 PostgreSQL 17 공식 문서

[프로젝트 소스  ·  consumer.rs, pgoutput.rs, producer.rs](https://github.com/zorba1029/postgre-row-cdc/tree/397a73f/src)

[논리 복제 슬롯 함수와 관리 명령](https://www.postgresql.org/docs/17/functions-admin.html)

[복제 프로토콜  ·  START_REPLICATION, XLogData, 피드백](https://www.postgresql.org/docs/17/protocol-replication.html)

[논리 복제 메시지 형식  ·  Relation, Insert, Update, Delete](https://www.postgresql.org/docs/17/protocol-logicalrep-message-formats.html)

[논리 디코딩과 복제 슬롯의 재시작 동작](https://www.postgresql.org/docs/17/logicaldecoding-explanation.html)

[WAL 내부 구조와 세그먼트](https://www.postgresql.org/docs/17/wal-internals.html)

### 전송 단위와 논리 메시지의 차이

```text
PostgreSQL                                   Rust
pg_wal → WAL Reader → 논리 디코딩 → pgoutput
                            ├─ SQL 결과의 data ──────┐
                            └─ CopyBoth / XLogData ─┤
                                                    ▼
                                       pgoutput.rs → 행 이벤트
```

```text
시간 ↓      지속 연결에서 보이는 개념적 메시지 순서
             B → R → I → C       주문 생성
             B → U → C           결제 완료
             B → D → C           주문 삭제
```

복제 연결의 XLogData에는 WAL 시작 위치와 서버의 WAL 끝, 서버 시각 및 플러그인 페이로드가 있습니다. 같은 메시지에 포함된 서버의 WAL 끝을 처리 완료 위치로 복사하면 안 됩니다. 받은 위치와 저장한 트랜잭션의 끝은 다릅니다. 프로토콜 v1에서 커밋 단위로 묶은 처리와, 대형 미커밋 트랜잭션을 나누어 보내는 상위 프로토콜 기능도 구분합니다.

```text
세그먼트 기본 16MB
├─ Page 0 (기본 8KB) ─ Long header, Record A, Record B 앞부분
├─ Page 1            ─ Short header, Record B 나머지, Record C …
└─ Page 2047
```

슬롯이 WAL을 보존해도 서버 설정과 장애 상황에 따라 보관 한도를 넘을 수 있습니다. 보존 위치가 사라지면 임의로 현재 위치에 새 슬롯을 만들고 성공으로 보고하지 않습니다. 누락 구간을 알리고 원본과 대조해 스냅샷 또는 다른 복구 경로를 선택합니다.


<a id="s5"></a>

## 5. Debezium은 네 가지 중 어떤 방식을 쓰는가

**PostgreSQL Connector의 지속적인 변경 수집은 ② Logical Streaming Replication입니다.** SQL을 전혀 쓰지 않는다는 뜻은 아닙니다. 초기 스냅샷, 테이블 목록과 컬럼 정보, Publication과 슬롯 확인에는 SQL이 유용합니다. 이후 변경은 복제 연결에서 읽습니다.

| 수집 방식 | Debezium PostgreSQL | 현 프로젝트 | 차기 목표 |
|---|---|---|---|
| ① SQL Polling | 지속 수집에 사용하지 않음 | 구현 | 비교용 보존 |
| ② Logical Streaming Replication | 사용 | 미구현 | 채택 |
| ③ Physical Streaming Replication | 해당 없음 | 미구현 | 제외 |
| ④ WAL 직접 읽기 | 해당 없음 | 미구현 | 제외 |

### Kafka Connect 배포에서 한 이벤트가 가는 길

```mermaid
flowchart TD
    A[Business Application] --> DB[(PostgreSQL)]
    subgraph PG[PostgreSQL Server]
        DB --> W[WAL] --> L[Logical Decoding] --> P[pgoutput] --> WS[WAL Sender]
    end
    WS -->|Logical Replication Protocol| J
    subgraph DBZ[Debezium PostgreSQL Connector]
        J[PostgreSQL JDBC Replication API] --> R[Replication Stream]
        R --> D[PgOutput Message Decoder]
        D --> E[Change Event Processing] --> SR[SourceRecord]
    end
    SR --> KC[Kafka Connect] --> K[(Kafka Topics)]
    KC --> OS[Offset Storage]
    OS -.->|커밋된 위치 반영| FB[Connector LSN Feedback]
    FB --> WS
```

Kafka Connect의 소스 오프셋 저장과 PostgreSQL 슬롯 피드백은 서로 다른 상태입니다. 오프셋 저장소가 WAL Sender에 직접 연결되는 것은 아닙니다. 커넥터가 안전한 위치를 판단해 피드백합니다. Debezium Server나 임베디드 실행에서는 출력 대상과 오프셋 저장 방식이 달라질 수 있습니다.

### JDBC Replication API의 동작 원리

다음은 pgJDBC를 통해 어떻게 동작하는지 보여 주는 **Java 의사 코드**입니다. Debezium 내부 코드를 복사한 예제가 아닙니다. 실제로는 복제 속성을 갖춘 연결, 예외와 재시작 위치, 주기적인 피드백이 필요합니다.

```java
PGConnection pgConnection = connection.unwrap(PGConnection.class);
PGReplicationStream stream =
    pgConnection.getReplicationAPI()
        .replicationStream().logical()
        .withSlotName("debezium_slot")
        .withSlotOption("proto_version", 1)
        .withSlotOption("publication_names", "dbz_publication")
        .start();

while (true) {
    ByteBuffer message = stream.read();
    // pgoutput 디코딩 → 변경 이벤트 생성 → 전달
    // 저장이 확인된 연속 구간이 전진한 경우에만 아래 위치를 갱신
    if (commitConfirmed) {
        stream.setAppliedLSN(processedLsn);
        stream.setFlushedLSN(processedLsn);
        stream.forceUpdateStatus();
    }
}
```

```text
Debezium PostgreSQL Connector
├── 일반 SQL 연결
│   ├── Initial Snapshot
│   ├── 테이블 목록과 컬럼 메타데이터
│   ├── Publication 관리
│   └── Replication Slot 상태 및 관리 작업
└── 복제 연결
    ├── START_REPLICATION
    ├── XLogData / pgoutput
    ├── Keepalive
    └── Standby Status Update
```

| Java 쪽 역할 | Rust 쪽 대응 설계 |
|---|---|
| PostgreSQL JDBC Driver | PostgreSQL 복제 클라이언트 |
| PGReplicationStream | ReplicationStream |
| PgOutputMessageDecoder | pgoutput.rs |
| ChangeEventSource | Event Processor |
| SourceRecord | ChangeEvent |
| Kafka Connect의 출력 경로 | Sink Manager |
| Offset Storage | Checkpoint Manager |
| LSN Feedback | Standby Status Update |

### 범위를 고정해야 비교할 수 있는 기능

| 기능 | Debezium PostgreSQL | 현 프로젝트 | 장기 목표 |
|---|---|---|---|
| 개발 언어 | Java | Rust | Rust |
| Logical Decoding / pgoutput | 지원 | 지원 | 유지 |
| 슬롯 / Publication | 지원 | 지원 | 유지 |
| 변경 수신 | 스트리밍 | SQL 폴링 | 스트리밍 + 폴링 비교 |
| INSERT / UPDATE / DELETE | 지원 | 지원 | 유지 |
| TRUNCATE | 설정에 따라 처리 | 미지원 | 명시적인 정책 |
| 다중 테이블 / 스키마 | 지원 | 단일 public.orders | 지원 |
| 트랜잭션 | 경계와 메타데이터 지원 | 기본 조립 | 대형 트랜잭션과 순서 검증 |
| 체크포인트 | 오프셋 저장소 | PostgreSQL 테이블 | 소스별 저장소 |
| ACK | 복제 피드백 | SQL Advance | 스트리밍 피드백 |
| 초기 / 증분 스냅샷 | 지원 | 미지원 | 모두 검증 |
| 스키마 변경 | 범위 내 메타데이터 갱신 | 제한적 | 스키마 버전과 변경 정책 |
| TOAST | 미전달 값 처리 지원 | 이전 값 재사용 | 복원 불가 값 명시 |
| PostgreSQL 데이터 타입 | 다양한 변환 | 문자열과 null | 손실 없는 타입 매핑 |
| 테이블 / 컬럼 필터 | 지원 | 고정 발행 범위 | 설정 가능 |
| Heartbeat / 자동 재연결 | 지원 | 미지원 | 복구 정책과 함께 도입 |
| 장애 복구 | 오프셋 기반 | 기본 Replay 검증 | 고장 주입과 장기 실험 |
| Backpressure | 큐 및 실행 환경에 의존 | 배치 조회 | 개수와 바이트 제한 |
| Kafka 연동 | Kafka Connect 등 | 미지원 | 선택형 Sink |
| 모니터링 | 커넥터 지표 | 로그와 inspect | Prometheus, 콘솔 |
| WAL 파일 직접 접근 | 불필요 | 불필요 | 제외 |

스키마 갱신은 임의의 DDL 원문 복제와 다릅니다. TOAST나 복제 식별자 설정에 따라 과거 값이 오지 않을 수 있으므로 미전달과 SQL NULL을 구분해야 합니다. 비교할 때 Debezium과 PostgreSQL 버전, 배포 방식, 설정을 고정합니다.

### 참고할 소스와 문서

- [Debezium PostgreSQL Connector 소스](https://github.com/debezium/debezium/tree/main/debezium-connector-postgres/src/main/java/io/debezium/connector/postgresql)
- [PostgresStreamingChangeEventSource.java](https://github.com/debezium/debezium/blob/main/debezium-connector-postgres/src/main/java/io/debezium/connector/postgresql/PostgresStreamingChangeEventSource.java)
- [PostgresReplicationConnection.java](https://github.com/debezium/debezium/blob/main/debezium-connector-postgres/src/main/java/io/debezium/connector/postgresql/connection/PostgresReplicationConnection.java)
- [Debezium PostgreSQL 공식 문서](https://debezium.io/documentation/reference/stable/connectors/postgresql.html)
- [pgJDBC 복제 API](https://jdbc.postgresql.org/documentation/server-prepare/#replication)
- [PostgreSQL 17 복제 프로토콜](https://www.postgresql.org/docs/17/protocol-replication.html)

<a id="s6"></a>

## 6. Debezium 수준을 목표로 삼는다는 것

> “Debezium 수준으로 목표를 잡으면 좋겠어요!”

기능 수뿐 아니라 장애 후 재시작했을 때 누락이 없는지, 어떤 순서를 보장하는지, 지연 원인을 운영자가 찾을 수 있는지가 기준입니다. Rust 네이티브 프로그램으로 실행하고 JVM과 Kafka Connect 설치를 필수 조건에서 뺍니다. Kafka는 원하는 경우 연결하는 출력 대상입니다. 자원 사용량과 성능의 우위는 아직 측정하지 않았습니다.

```mermaid
flowchart TD
    A[Business Applications] --> DB[(PostgreSQL)]
    DB --> W[WAL] --> L[Logical Decoding] --> PO[pgoutput] --> WS[WAL Sender]
    subgraph CORE[Rust CDC Engine]
      RC[Replication Client] --> PD[Protocol Decoder] --> SC[Schema Cache]
      SC --> TM[Transaction Manager] --> EP[Event Processor]
      SS[Snapshot Engine] --> EP
      EP --> FT[Filter / Transformer] --> Q[Bounded Queue]
      Q --> SM[Sink Manager] --> CM[Checkpoint Manager]
      CM --> RM[Recovery Manager] --> RC
      HB[Heartbeat Manager] --> RC
    end
    WS -->|Replication Stream| RC
    DB -->|Consistent Snapshot| SS
    CM -->|안전 위치| RC
    RC -->|LSN Feedback| WS
    SM --> K[(Kafka)]
    SM --> P[(PostgreSQL)]
    SM --> F[JSON / Parquet]
    SM --> S[(S3)]
    EP -.-> M[Prometheus Metrics] --> UI[Dashboard]
    CM -.-> API[REST API] --> UI
```

### 이벤트 계약

Debezium의 Envelope를 참고한 **목표 JSON**입니다. 현재 문자열로 출력하는 숫자를 미래에는 타입 정보에 따라 변환합니다. 완전한 호환성을 주장하려면 스키마, 삭제 tombstone, 키, 논리 타입, 출처와 시간 필드까지 대조해야 합니다.

```json
{
  "before": {"id":1001,"customer":"customer-001","status":"created","total_cents":1200},
  "after":  {"id":1001,"customer":"customer-001","status":"paid","total_cents":1200},
  "source": {
    "connector":"postgresql","name":"rust-cdc","db":"row_lab",
    "schema":"public","table":"orders","lsn":27384216,
    "txId":751,"snapshot":"false"
  },
  "op":"u",
  "ts_ms":1797433236003
}
```

| op | 의미 | 주의점 |
|---|---|---|
| c | Create / INSERT | after 중심 |
| u | UPDATE | 기존 값의 가용성 확인 |
| d | DELETE | 삭제 전 값 또는 키 |
| r | Snapshot Read | 로그 발생과 구분 |
| t | TRUNCATE | 행 단위 의미와 다름 |
| m | Logical Message | 선택 기능, 일반 주문 앱에 요구하지 않음 |

### 다섯 가지 신뢰성 기준

1. **No Data Loss** — 저장을 확인하지 않은 구간을 건너뛰어 ACK하지 않습니다.
2. **Transaction Consistency** — 경계와 순서, 어떤 범위에서 원자성을 제공하는지 명시합니다.
3. **Durable Checkpoint** — 프로세스가 사라져도 재시작 가능한 처리 위치를 보존합니다.
4. **Safe Replay** — 재전달을 허용하고 결과 저장소의 중복 효과를 제어합니다.
5. **Bounded Memory** — 큰 트랜잭션과 장시간 Sink 지연에도 메모리 예산을 지킵니다.

### 초기 성능 가설과 검증 방법

| 측정 지표 | 초기 제안값 | 측정 조건 |
|---|---:|---|
| 처리량 | 10,000 events/s 이상 | 정상 상태와 적체 해소 구간을 분리 |
| End-to-End 지연 | p95 100ms 이하 | 소스 커밋부터 Sink 영속화까지 |
| 유휴 CPU | 1% 이하 | 코어 기준과 전체 CPU 기준 표시 |
| 일반 부하 메모리 | 256MB 이하 | RSS, 큐, DB 드라이버 버퍼 포함 |
| 장시간 실행 | 72시간 이상 | 지속 부하와 네트워크 단절 반복 |
| 장애 복구 후 누락 | 0건 | 원본과 이벤트 키 전수 대조 |
| 멱등 Sink의 중복 결과 | 0건 | 재전달 횟수와 구분 |

목표치는 벤치마크 결과가 아닙니다. 같은 하드웨어와 행 크기, 커밋 단위, 데이터 타입, 복제 식별자, TLS, Sink 영속화 조건을 맞춰 SQL 폴링, 스트리밍, Debezium을 비교합니다. PostgreSQL CPU와 Consumer CPU, 네트워크 송수신량, 복제 지연 바이트와 재연결 후 회복 시간도 함께 기록합니다.

<a id="s7"></a>

## 7. 프로덕션과 오픈소스 공개 조건

> “프로덕션 수준으로 하여 오픈소스로 공개해도 좋을 것 같아요.”

**비전** — A lightweight, reliable, production-grade CDC engine written in Rust. 첫 대상은 PostgreSQL입니다. 설치와 운영을 단순하게 하고 운영자가 현재 상태와 복구 방법을 스스로 확인할 수 있도록 합니다.

```bash
# 배포 이후의 사용 예시, 현재 사용 가능한 명령이 아님
brew install <project-name>
cdc init
cdc start --config cdc.toml
cdc status
```

| 관점 | Debezium | 우리 프로젝트의 목표 |
|---|---|---|
| 실행 | JVM, Kafka Connect / Server / Embedded | 독립 실행 네이티브 바이너리 |
| DB 범위 | 다수의 커넥터 | PostgreSQL 우선, 이후 MySQL |
| Kafka | 배포 방식에 따라 선택 | 선택형 Sink |
| 설정 | 커넥터 설정과 호스트 런타임 | TOML, CLI, 향후 웹 |
| 운영 | 배포별로 다양한 구성 | 작은 설치 단위, 직접 확인 가능한 지표 |

비교 연구 후보는 [pg_replicate](https://github.com/supabase/pg_replicate), [PeerDB](https://github.com/PeerDB-io/peerdb), [Sequin](https://github.com/sequinstream/sequin)입니다. 유지보수 상태와 범위는 도입 전 점검합니다.

### 운영 요구사항

| 영역 | 개발 및 검증 항목 |
|---|---|
| 데이터 신뢰성 | 최소 한 번 전달, 멱등 저장, 순서, 원자적 위치 기록, 스냅샷 일관성, 로그 보존 |
| 안정성 | 자동 재연결, 지수 백오프와 지터, 정상 종료, 역압력, 제한된 메모리, 대형 트랜잭션 |
| 오류 격리 | 반복 실패 이벤트의 소스 위치와 원인 보존, 재처리 가능한 격리 큐, 무단 건너뛰기 금지 |
| 보안 | TLS 인증서와 호스트 검증, SCRAM-SHA-256, 최소 권한 복제 사용자, 비밀정보 분리 |
| 공급망과 개인정보 | 의존성 취약점·라이선스 검사, 민감 컬럼 마스킹, 로그의 원본 행 출력 제한 |
| 관측성 | Prometheus, 구조화 로그, Health Check, 처리량, 복제 지연, REST 관리 API, Grafana |

### 이름, 라이선스, 릴리스

| 초기 PostgreSQL 중심 후보 | 의미 |
|---|---|
| WalStream / WalRiver | WAL 스트림과 연속성 |
| PgPulse / PgRelay | 실시간 변화와 전달 |
| WalBridge / WalForge | 연결과 변환 |
| RustCDC | 구현 언어와 역할 |

MySQL을 고려하며 추가한 후보는 **FluxCDC, RiverCDC, RustCDC, ChangeStream, DeltaFlow, RelayCDC, StreamForge**입니다. GitHub, crates.io, 도메인과 상표 중복을 조사하기 전에는 이름을 확정하지 않습니다.

| 라이선스 후보 | 논의한 특징 |
|---|---|
| MIT | 단순한 허용형 라이선스 |
| Apache-2.0 | 명시적 특허 허여 조항과 고지 조건 |
| MIT OR Apache-2.0 | 사용자가 둘 중 선택하는 Rust 생태계의 흔한 방식, 우선 검토 |
| GPLv3 | 배포 시 강한 카피레프트 |
| AGPLv3 | 수정본의 네트워크 서비스 제공에 관한 추가 의무 |

공개와 라이선스는 아직 결정 전입니다. 실제 공개 전에 기여자 권리, 의존성 고지, 비밀정보와 Git 이력, 보안 신고 경로를 점검합니다.

```mermaid
flowchart LR
    A[v0.1 프로토타입] --> B[v0.2 스트리밍]
    B --> C[다중 테이블과 복구 검증]
    C --> D[공개 준비 점검]
    D --> E[Public Alpha 후보]
    E --> F[커뮤니티 검증] --> G[v1.0 후보]
```

초안에서는 v0.4까지 비공개, v0.5 Public Alpha, v0.6~0.9 커뮤니티 검증을 제안했습니다. 공개 시점은 버전 번호보다 테스트 결과와 운영 문서, 보안 준비 상태로 결정합니다.

### 플랫폼과 문서

| 환경 | 역할 |
|---|---|
| macOS Apple Silicon / Intel | M4 Max에서 주요 개발, Intel 호환 검증 목표 |
| Linux x86_64 / ARM64 | CI 및 장시간 장애·부하 시험 |
| Docker 다중 아키텍처 | 재현 가능한 배포와 테스트 |
| Windows x86_64 | 이후 검토 |

```text
project-root/
├── Cargo.toml, Cargo.lock, Makefile
├── README.md, LICENSE, CHANGELOG.md, ROADMAP.md
├── CONTRIBUTING.md, SECURITY.md, CODE_OF_CONDUCT.md
├── crates/          CLI, core, postgres, protocol, decoder, snapshot,
│                    checkpoint, metrics, sinks
├── examples/producer/
├── docs/
│   ├── en/          architecture, replication-protocol, data-consistency,
│   │                configuration, operations, benchmarks, troubleshooting
│   ├── ko/          같은 주제의 한국어 문서
│   └── adr/         대안과 채택 이유를 남기는 설계 결정 기록
├── tests/           integration, recovery, compatibility, performance
├── benches/
├── docker/
└── .github/workflows/
```

공식 README, 코드 주석, 커밋 메시지는 영어를 지향하고 기술 문서는 영어와 한국어를 병행합니다. Word는 교육·설계 자료로 활용하고 코드와 함께 바뀌는 결정과 검증 근거는 Markdown에 기록합니다.

> Correctness first. Reliability second. Performance third. Simplicity always.

설계 선택을 단순하게 유지하고 핵심 기능마다 자동화된 검증을 둡니다. 새 기능의 성능 이점은 측정값이 있을 때만 주장합니다.


<a id="s8"></a>

## 8. MySQL도 같은 프로젝트로 지원할 수 있을까

> “욕심을 내자면 MySQL도 차후에 지원하면 좋겠어요. 아니면 별도 프로젝트로 하거나.”

설계는 여러 DBMS를 수용하고, 구현과 검증은 PostgreSQL부터 진행합니다. 공통 엔진은 이벤트, 순서와 저장 계약을 공유합니다. 소스에 따라 의미가 다른 오프셋과 복구 방식은 각 커넥터가 소유합니다.

```mermaid
flowchart TD
    PG[(PostgreSQL)] --> P[PostgreSQL Connector]
    MY[(MySQL)] --> M[MySQL Connector]
    MA[(MariaDB)] -.-> A[MariaDB 검토 후보]
    P --> E[Standard Change Event]
    M --> E
    A -.-> E
    subgraph CORE[CDC Core]
      E --> T[Transaction Manager] --> F[Filter / Transformer] --> Q[Bounded Queue]
      C[Checkpoint Manager] --> R[Recovery Manager]
    end
    Q --> S[Sink Manager]
    S --> K[(Kafka)]
    S --> DB[(PostgreSQL / MySQL)]
    S --> O[(S3 / Iceberg)]
    S --> OUT[Stdout / File]
    S -->|필수 대상 저장 확인| C
    R --> P
    R --> M
```

### PostgreSQL과 MySQL의 대응 관계

| 항목 | PostgreSQL | MySQL |
|---|---|---|
| 변경 로그 | WAL | Binary Log |
| 수집 | Logical Replication | Binlog Replication |
| 권장 형식 | pgoutput | ROW |
| 시작 | START_REPLICATION | COM_BINLOG_DUMP 또는 COM_BINLOG_DUMP_GTID |
| 처리 위치 | LSN | GTID Set 또는 파일과 위치 |
| 트랜잭션 시작 단서 | BEGIN | GTID, BEGIN 등 |
| 종료 단서 | COMMIT | XID_EVENT, COMMIT 등 |
| 메타데이터 | RELATION | TABLE_MAP_EVENT와 별도 스키마 정보 |
| INSERT | I | WRITE_ROWS_EVENT |
| UPDATE | U | UPDATE_ROWS_EVENT |
| DELETE | D | DELETE_ROWS_EVENT |
| 전후 행의 범위 | REPLICA IDENTITY | binlog_row_image |
| 로그 보존 | 슬롯과 WAL 보존 정책 | Binlog 만료·삭제 정책 |
| 초기 수집 | 일관된 스냅샷 | 일관된 스냅샷 |
| 원본 파일 직접 접근 | 불필요 | 불필요 |

PostgreSQL의 확인 위치와 MySQL의 GTID 집합은 비교 방법이 다릅니다. MySQL에서 이벤트를 받았다는 사실만으로 서버에 로그 보존 의무가 생기지 않습니다. 필요한 binlog가 이미 삭제된 경우를 감지해야 합니다. GTID는 집합의 포함 관계로 판단하고 파일 위치는 같은 계보와 파일 순서를 전제로 다룹니다. 두 시스템의 오프셋을 숫자 하나로 정렬하지 않습니다.

```text
PostgreSQL 전용                   MySQL 전용
Logical Replication Client        Binlog Client / Server ID
pgoutput Decoder                  Binlog Event Decoder
Relation Cache                    Table Map Cache
LSN / Feedback                    GTID Set / File Position
Snapshot Reader                   Snapshot Reader
             ↘                    ↙
             표준 이벤트와 트랜잭션 경계
                         ↓
    필터 → 변환 → 큐 → Sink → 체크포인트 저장
    공통 지원: Retry / Error / Metrics / Logging / Config
```

### 한 저장소와 별도 저장소의 선택

| 평가 기준 | 하나의 Cargo Workspace | 독립 프로젝트 |
|---|---|---|
| 공통 코드 | 같은 workspace에서 공유 | 별도 라이브러리와 호환성 관리 |
| 유지보수 / 버전 | 통합 검증과 릴리스 | 독립 주기로 운영 |
| 배포 | 통합 또는 선택 빌드 | 별도 배포 |
| 초기 복잡도 | 모듈 경계 설계 필요 | 개별 시작은 단순 |
| 독립성 | 의존 방향을 관리 | 독립성 높음 |
| 커뮤니티 | 이슈와 문서 통합 | DB별 전문화와 분산 |
| 장기 확장 | 공통 계약을 재사용 | 공통 계약의 버전 정책 필요 |

한 GitHub 저장소와 독립적인 커넥터 crate를 우선 검토합니다. 별도 프로젝트로 분리할 근거는 서로 다른 릴리스 수명이나 상충하는 의존성입니다. 아직 MySQL 구현은 없습니다.

### 공통 인터페이스의 첫 스케치

```rust
#[async_trait]
pub trait SourceConnector: Send + Sync {
    async fn connect(&mut self) -> Result<()>;
    async fn start(&mut self, offset: SourceOffset) -> Result<()>;
    async fn next_event(&mut self) -> Result<ChangeEvent>;
    async fn acknowledge(&mut self, offset: &SourceOffset) -> Result<()>;
    async fn disconnect(&mut self) -> Result<()>;
}

pub struct PostgresConnector { /* connection, slot, LSN */ }
pub struct MySqlConnector { /* binlog connection, server ID, GTID set */ }

pub enum SourceOffset {
    PostgreSQL { lsn: u64 },
    MySQL { binlog_file: String, position: u64, gtid_set: Option<String> },
}

pub struct Checkpoint {
    pub connector_id: String,
    pub source_offset: SourceOffset,
    pub updated_at: DateTime<Utc>,
}

pub struct ChangeEvent {
    pub source: SourceMetadata,
    pub operation: Operation,
    pub before: Option<RowData>,
    pub after: Option<RowData>,
    pub transaction_id: Option<String>,
    pub offset: SourceOffset,
    pub timestamp: DateTime<Utc>,
}

pub enum Operation { Insert, Update, Delete, Read, Truncate, SchemaChange }
```

설계 보완점은 네 가지입니다. 첫째, next_event는 실제로 BEGIN, 스키마, 행, COMMIT, 제어 신호를 구분해 전달해야 합니다. 둘째, acknowledge의 의미는 소스별로 다릅니다. 셋째, 재시작 시 connector_id 외에 원본 서버·계보와 스트림 설정을 확인합니다. 넷째, 같은 트랜잭션 안의 개별 행은 별도 순번으로 구별합니다. 스키마 변경과 논리 메시지는 소스가 제공하는 범위에서만 지원합니다.

```mermaid
flowchart LR
    P[PostgreSQL pgoutput] --> PE[PostgresConnector]
    M[MySQL Binlog] --> ME[MySqlConnector]
    PE --> C[ChangeEvent]
    ME --> C
    C --> S[Sink Connector]
```

### 목표 설정과 선택 빌드

아래 두 source 블록은 대안입니다. 하나의 TOML에 같은 테이블을 두 번 쓰지 않습니다. 비밀번호는 이 파일에 평문으로 남기지 않습니다.

```toml
[source]
type = "postgres"
host = "localhost"
port = 5432
database = "orders"
publication = "cdc_publication"
slot = "cdc_slot"
```

```toml
[source]
type = "mysql"
host = "localhost"
port = 3306
database = "orders"
server_id = 9001
gtid_enabled = true
```

```toml
[sink]
type = "kafka"
brokers = ["localhost:9092"]
topic = "cdc.orders"
```

```bash
# 제안한 기능 플래그. 현재 Cargo.toml에는 아직 없습니다.
cargo build --release --no-default-features --features postgres
cargo build --release --no-default-features --features mysql
cargo build --release --all-features
cdc start --config cdc.toml
```

<a id="s9"></a>

## 9. 비동기 I/O와 멀티스레드 CPU 작업

> “가능하면 많은 부분을 멀티스레드로 구현하고 CPU bound가 아닌 부분은 async로 하고 싶어요.”

Tokio의 멀티스레드 런타임은 여러 코어에서 비동기 작업을 실행합니다. 네트워크 응답을 기다리는 동안 다른 작업에 실행 기회를 줍니다. 실행 중 오래 양보하지 않는 연산을 같은 실행 스레드에 두면 복제 연결과 피드백도 밀릴 수 있습니다.

| 작업 | 실행 방식 제안 |
|---|---|
| PostgreSQL Replication, MySQL Binlog, TCP / TLS 연결 | Tokio 비동기 I/O |
| SQL, Kafka 전송, S3 업로드, 체크포인트 DB | 비동기 클라이언트와 제한된 동시 요청 |
| Heartbeat, Keepalive, Feedback, Retry | 비동기 타이머와 별도 제어 경로 |
| REST API, SSE, WebSocket, Prometheus | 비동기 서버 |
| 블로킹 파일·드라이버 호출 | 전용 풀 또는 제한된 spawn_blocking |
| 독립적인 튜플 해석, 데이터 타입 변환 | Rayon CPU 풀, 배치 처리 |
| JSON / Avro / Protobuf 직렬화, 압축 | 크기 기준으로 배치 병렬화 |
| 변환, 필터링, 컬럼 마스킹, 독립 암호화 단위 | 의존성을 제거한 CPU 병렬 처리 |
| Snapshot Chunk | 일관된 스냅샷을 공유하는 범위에서 병렬화 |
| Relation 적용과 트랜잭션 경계 | 한 스트림 안에서 순서 보장 |
| 정상 종료 | CancellationToken, 채널 닫기와 작업 완료 대기 |

```rust
// 개념 예시. 각 분기의 긴 작업은 별도 태스크나 제한된 큐로 분리합니다.
tokio::select! {
    msg = replication_stream.next() => handle_message(msg).await?,
    _ = heartbeat_timer.tick() => send_feedback().await?,
    _ = shutdown.cancelled() => graceful_shutdown().await?,
}
```

```rust
use rayon::prelude::*;
let events: Vec<ChangeEvent> = rows.par_iter()
    .map(|row| decode_and_transform(row))
    .collect::<Result<Vec<_>, _>>()?;
```

작은 메시지마다 작업을 생성하면 스케줄링 비용이 실제 계산보다 커질 수 있습니다. 채널 단위로 시간과 처리량을 측정한 뒤 직렬 처리, 배치 병렬 처리, 워커 수 증가를 비교합니다.

### 두 종류의 병렬성

```text
시간            t1    t2    t3    t4    t5    t6
Receiver        E1    E2    E3    E4    E5    E6
Decoder               E1    E2    E3    E4    E5
Transform                   E1    E2    E3    E4
Sink                              E1    E2    E3
Commit                                  E1    E2
```

서로 다른 단계를 겹쳐 실행하는 것이 Pipeline Parallelism입니다. 동일 단계에 독립 작업을 나눠 주는 것이 Data Parallelism입니다.

```mermaid
flowchart TD
    I[[Input Channel]] --> W1[Worker 1 · E1]
    I --> W2[Worker 2 · E2]
    I --> W3[Worker 3 · E3]
    W1 --> O[[Output Channel]]
    W2 --> O
    W3 --> O
```

| 단계 | 가정한 시간 | 워커 |
|---|---:|---:|
| Receiver | 1ms | 1 |
| Decoder | 4ms | 4 |
| Transformer | 2ms | 2 |
| Sink | 5ms | 5 |
| Commit | 1ms | 1 |

순차 실행은 13ms/건으로 약 77건/초입니다. 단계별 1개 워커로 겹쳐 실행하면 가장 느린 Sink의 5ms가 기준이 되어 약 200건/초입니다. 위 표처럼 독립적으로 분산하면 각 단계의 이론상 최대 처리율이 1,000건/초입니다. 이는 큐와 조정 비용, 순서 제약과 저장소 한계를 제외한 계산입니다. 첫 이벤트 지연이 1ms가 된다는 뜻은 아닙니다.

### 실행 도구 후보

| Crate | 역할 |
|---|---|
| tokio / tokio-util | 다중 스레드 런타임, mpsc, Semaphore, 취소 |
| rayon / bytes | CPU 워커와 공유 바이너리 버퍼 |
| serde / serde_json | 공통 모델, JSON |
| tracing / metrics | 구조화 로그, 지표 |
| thiserror / anyhow | 모듈별 오류와 앱 경계의 오류 문맥 |
| rustls | TLS |
| clap / toml | CLI와 설정 |
| criterion / proptest / loom | 벤치마크, 속성 기반 테스트, 동시성 검증 |

공유 스키마는 읽기 전용 Arc로 전달합니다. 스트리밍 클라이언트 선정 시 양방향 CopyBoth, Keepalive, TLS, 취소와 재연결 기능 및 유지보수 상태를 확인합니다. 기존 동기 postgres 클라이언트를 그대로 async 함수 안에 넣는 것만으로는 비동기화되지 않습니다.

<a id="s10"></a>

## 10. Actor, CSP, SEDA와 채널 파이프라인

> “여러 채널(버퍼)을 사용해 파이프라인으로 병렬성을 이루는 게 좋을 듯해요. 마치 Actor 모델처럼.”
>
> “좋은 Actor 프레임워크가 있으면 좋겠지만, Actor 모델 자체와 파이프라인 병렬 구조의 설계가 의미 있다고 봅니다.”

Actor는 **누가 상태를 소유하는가**, 파이프라인은 **데이터가 어디로 이동하는가**, 병렬 처리는 **어떤 계산을 동시에 실행해도 되는가**에 답합니다. 프레임워크를 선택하기 전에 세 질문에 답해야 합니다.

```text
┌───────────────────────────────────────┐
│ Actor                                 │
│  Mailbox  [Msg1][Msg2][Msg3][Msg4]    │
│              ↓                        │
│  Message Handler ↔ Private State      │
│              ↓                        │
│  Outgoing Messages                    │
└───────────────────────────────────────┘
Actor = Private State + Mailbox + Handler + Lifecycle
```

상태의 소유자는 하나입니다. 다른 Actor는 직접 변경하는 대신 메시지로 요청합니다. 각 Actor는 자신의 순서를 관리하고 다른 Actor와 독립적으로 진행할 수 있습니다. Actor 하나당 OS 스레드 하나를 할당할 필요는 없습니다.

```mermaid
flowchart LR
    A[Actor A] --> Q1[[Mailbox]] --> B[Actor B]
    B --> Q2[[Mailbox]] --> C[Actor C]
    C --> Q3[[Mailbox]] --> D[Actor D]
```

### CDC에 적용한 전체 흐름

```mermaid
flowchart TD
    PG[(PostgreSQL)] --> R[Async Replication Receiver]
    MY[(MySQL 향후)] -.-> R
    R --> Q1[[1 · Raw Messages]] --> P[Protocol Parser / Dispatcher]
    P --> SC[Relation 캐시]
    SC -->|버전 고정| Q2[[2 · Decode Jobs]]
    P -->|작업 순번과 경계| Q2
    subgraph CPU[Parallel Decode]
      D1[Decoder 1]
      D2[Decoder 2]
      DN[Decoder N]
    end
    Q2 --> D1
    Q2 --> D2
    Q2 --> DN
    D1 --> Q3[[3 · Decoded Events]]
    D2 --> Q3
    DN --> Q3
    Q3 --> O[Ordering Actor] --> T[Transaction Actor]
    T --> Q4[[4 · Transactions]]
    Q4 --> F1[Transform 1]
    Q4 --> FN[Transform N]
    F1 --> Q5[[5 · Transformed Transactions]]
    FN --> Q5
    Q5 --> SO[Sink Ordering Actor] --> SD[Sink Dispatcher]
    SD --> S1[Sink 1]
    SD --> SN[Sink N]
    S1 --> Q6[[6 · Completion]]
    SN --> Q6
    Q6 --> CC[Commit Coordinator] --> CP[(Durable Checkpoint)]
    CP --> FB[Feedback 요청] --> R
    R -->|LSN Feedback| PG
    style O fill:#ffddcc,color:#111
    style CC fill:#ffddcc,color:#111
    style CP fill:#d1fae5,color:#111
```

초기 그림에서 Decoder 결과를 곧바로 Transaction Actor로 전달한 경우도 있었습니다. 실제로는 B/R/행/C의 순서를 복원해야 합니다. R을 순차 적용한 뒤 변경 시점의 스키마를 작업에 고정하고, BEGIN과 COMMIT이 앞선 행을 추월하지 않게 합니다. 변환 후에도 두 번째 순서 확인이 필요합니다. 가장 단순한 초기 버전은 Sink를 하나로 둡니다.

| Actor | 소유 상태 | 책임 |
|---|---|---|
| Replication | 연결, 수신 위치 | 복제 I/O, 피드백 송신 |
| Protocol / Schema | Relation ID → 현재 스키마 | 프레임 구분, 스키마 버전 고정 |
| Decoder | 작업 컨텍스트 | 튜플 해석과 타입 변환 |
| Ordering | 다음 순번과 대기 맵 | 완료 순서 복원 |
| Transaction | XID, 미완료 행, 트랜잭션 순번 | 커밋 단위 조립 |
| Transform | 규칙 스냅샷 | 필터와 변환 |
| Sink | 연결과 배치 | 저장 후 완료 통지 |
| Commit | 완료 집합, 안전 지점 | 누락 없는 처리 위치 결정 |
| Checkpoint | 영속 위치 | 저장과 조회 |
| Supervisor | 실행 세대와 태스크 상태 | 시작, 오류 격리, 재시작, 종료 |

공유 상태를 `Arc<Mutex<SchemaCache>>`, `Arc<Mutex<TransactionManager>>`, `Arc<Mutex<Checkpoint>>`, `Arc<Mutex<Connection>>`로 모두 감싸면 락 대기와 수명 관리가 복잡해집니다. 연결은 한 Actor만 소유하고, 변경하지 않는 스키마는 `Arc<TableSchema>`로 공유하면 락 범위를 줄일 수 있습니다.

### 무엇을 차용하고 무엇을 직접 만들까요?

| 개념 | 채택할 부분 |
|---|---|
| Actor Model | 소유권, 상태 격리, 메시지, 생명주기 |
| CSP | 채널을 통한 전달과 동기화 |
| SEDA | 단계별 큐, 처리율 관찰, 부하 제어 |
| Pipeline | 여러 단계의 중첩 실행 |
| Reactive Streams | 소비 속도에 맞춘 유입 제어 |
| Erlang/OTP | 감독 트리와 장애 복구 정책 |

```text
                     CDC Engine
          ┌──────────────┼──────────────┐
    Actor Model       Pipeline        Runtime
    Ownership         Channels        Tokio + Rayon
    Isolation         Ordering        Async I/O
    Lifecycle         Flow Control    CPU Parallelism

    SEDA의 한 단계
    [Event Queue] → [Event Handler] → [다음 단계]
           ↑            ↕
       Controller    Thread Pool
```

SEDA는 Matt Welsh, David Culler, Eric Brewer가 2001년에 발표한 [SEDA: An Architecture for Well-Conditioned, Scalable Internet Services](https://www.sosp.org/2001/papers/welsh.pdf)에서 제안했습니다. 각 단계의 대기와 처리량을 측정하고 병목에 자원을 배분하는 관점이 유용합니다. 처음에는 수동 조정으로 재현 가능한 기준선을 잡습니다.

| 수단 | 의미 | 실행 방식 |
|---|---|---|
| Concurrency | 여러 작업의 진행을 관리 | 태스크와 Actor |
| Parallelism | 여러 코어에서 동시 계산 | CPU Worker Pool |
| Asynchrony | I/O 대기 중 실행 자원 양보 | Tokio |
| Pipeline | 다른 단계에서 다른 이벤트 처리 | Bounded Channel |
| Isolation | 상태 소유와 장애 범위 분리 | Ownership, Supervisor |
| Flow Control | 과도한 유입 제어 | 큐와 메모리 예산 |


<a id="s11"></a>

## 11. Mailbox, Actor 구현, Channel 계약

### 프레임워크 선택

| 후보 | 특징 |
|---|---|
| Actix | 메시지 기반 Actor 프레임워크 |
| Ractor | Erlang 스타일 Actor와 Supervision |
| Kameo | 비동기 Actor 및 메시지 처리 |
| Tokio + Channel | 큐 용량, ACK와 종료 정책을 직접 조정 |

우선 Tokio와 채널로 시작합니다. Lifecycle, 타입 메시지, 순서, 체크포인트와 복구를 직접 설계하고 스케줄러, 큐, CPU 풀, 취소, 버퍼와 로그는 검증된 라이브러리를 활용합니다. 감독과 라우팅이 커지면 실제 코드 복잡도를 근거로 프레임워크를 재평가합니다.

### 최소 실행 단위와 디코더 예시

아래 Rust 스케치는 인터페이스를 설명합니다. 가상의 타입과 크레이트가 포함되어 있어 현재 프로젝트에서 바로 컴파일되는 코드는 아닙니다.

```rust
pub trait Actor {
    type Message: Send;
    type Error;
    async fn handle(&mut self, msg: Self::Message) -> Result<(), Self::Error>;
}

pub async fn run_actor<A: Actor>(
    mut actor: A, mut inbox: mpsc::Receiver<A::Message>,
) -> Result<(), A::Error> {
    while let Some(message) = inbox.recv().await {
        actor.handle(message).await?;
    }
    Ok(())
}
```

Tokio의 다중 스레드 spawn을 위해 Actor, 반환 오류, handle이 만드는 Future의 Send 조건과 필요한 'static 수명을 명시합니다. 실행기는 종료와 오류를 Supervisor로 보고합니다.

```rust
use bytes::Bytes;
use std::sync::Arc;

pub struct RawMessage {
    pub sequence: u64, pub lsn: u64, pub payload: Bytes,
}
pub struct DecodeJob {
    pub sequence: u64, pub schema: Arc<TableSchema>, pub payload: Bytes,
}
pub struct DecodedEvent {
    pub sequence: u64, pub event: ChangeEvent,
}

pub struct DecoderActor {
    id: usize,
    inbox: async_channel::Receiver<DecodeJob>,
    outbox: tokio::sync::mpsc::Sender<DecodedEvent>,
}
impl DecoderActor {
    pub async fn run(self) -> Result<()> {
        while let Ok(job) = self.inbox.recv().await {
            let event = decode(job)?; // 짧은 계산 예시
            self.outbox.send(event).await?;
        }
        Ok(())
    }
}

let (decode_tx, decode_rx) = async_channel::bounded::<DecodeJob>(8192);
let (event_tx, event_rx) = tokio::sync::mpsc::channel::<DecodedEvent>(8192);
for id in 0..4 {
    let actor = DecoderActor {
        id, inbox: decode_rx.clone(), outbox: event_tx.clone(),
    };
    supervisor.track(tokio::spawn(actor.run()));
}
drop(event_tx);
drop(decode_rx);
```

오래 걸리는 decode는 CPU 풀에 넘깁니다. 원래 송수신 핸들을 계속 쥐고 있으면 마지막 워커가 종료되어도 채널 닫힘을 감지하지 못할 수 있습니다. Supervisor는 JoinHandle을 추적하고 작업자가 수신한 뒤 처리하지 못한 메시지를 복구합니다.

### 채널마다 정의할 계약

| 항목 | 확인 질문 |
|---|---|
| Message Type | 행인가, 트랜잭션인가, 완료 통지인가? |
| Ownership | 버퍼와 스키마의 마지막 소유자는 누구인가? |
| Capacity | 이벤트 수와 총 바이트 한도가 각각 얼마인가? |
| Ordering | 연결, 트랜잭션, 키 중 어떤 순서를 보장하는가? |
| Backpressure | 공간이 없을 때 수신 및 피드백은 어떻게 동작하는가? |
| Delivery | 수신 후 오류가 나면 어디서 다시 읽는가? |
| Shutdown | 신규 입력 중단과 남은 메시지 처리를 누가 책임지는가? |
| Metrics | 대기, 처리량, 오류, 점유율을 어디서 측정하는가? |

| 채널 | 메시지 | 초기 용량 예시 |
|---|---|---:|
| Raw | RawMessage | 4,096 |
| Decode Job | DecodeJob | 8,192 |
| Decoded Event | DecodedEvent | 8,192 |
| Transaction | Transaction | 256 |
| Transform | TransformedTransaction | 256 |
| Completion | CommitResult | 1,024 |
| Control | ControlMessage | 64 |
| Feedback | SafeOffset | 최신값 1개 |

| Channel | 용도 |
|---|---|
| Tokio mpsc | 다수 송신자 → 단일 수신자 |
| Tokio oneshot | 한 요청의 단일 응답 |
| Tokio watch | 최신 설정이나 안전 위치 전달 |
| Tokio broadcast | 모든 구독자에 상태 통지. 느린 수신자의 누락을 처리해야 함 |
| async-channel | 여러 워커가 경쟁 수신하는 비동기 MPMC |
| crossbeam-channel | 동기 CPU 워커 사이의 전달 |
| flume | 동기와 비동기 혼합 |

Tokio mpsc 수신자는 하나입니다. 여러 Decoder가 공유하려면 MPMC를 쓰거나 단일 Dispatcher가 각 워커의 Mailbox로 보냅니다. 중간 값을 잃어도 되는 지표와 모든 순번을 보존해야 하는 완료 메시지에 같은 채널 정책을 적용하지 않습니다.

<a id="s12"></a>

## 12. 순서 복원과 안전한 커밋

### 계산 순서와 결과 적용 순서를 구분하는 이유

```text
원본 순서     T1 INSERT id=100 → T2 UPDATE id=100 → T3 DELETE id=100
Worker 1     T1 ────────────────────────────── 완료
Worker 2     T2 ────────── 완료
Worker 3     T3 ────────────────── 완료
완료 순서     T2 → T3 → T1
```

완료되는 대로 결과 테이블에 적용하면 UPDATE가 대상을 찾지 못하거나 삭제한 주문이 마지막 INSERT로 다시 생깁니다. ACK만 순차적으로 보내는 것으로는 이 문제를 해결할 수 없습니다.

```mermaid
flowchart LR
    W1[Worker 1] --> T3[T3] --> B[Reorder Buffer]
    W2[Worker 2] --> T1[T1] --> B
    W3[Worker 3] --> T5[T5] --> B
    W4[Worker 4] --> T2[T2] --> B
    W5[Worker 5] --> T4[T4] --> B
    B --> O[T1 → T2 → T3 → T4 → T5]
```

입력에서 순번을 붙입니다. T3가 먼저 오면 보류합니다. T1이 오면 T1만 내보냅니다. T5를 보류한 뒤 T2가 오면 T2와 T3를 내보내고 T4가 오면 T4와 T5를 함께 내보냅니다.

```rust
use std::collections::BTreeMap;

pub struct OrderingCoordinator {
    next_sequence: u64,
    pending: BTreeMap<u64, Transaction>,
}

impl OrderingCoordinator {
    pub fn submit(&mut self, seq: u64, tx: Transaction) -> Vec<Transaction> {
        self.pending.insert(seq, tx);
        let mut ready = Vec::new();
        while let Some(tx) = self.pending.remove(&self.next_sequence) {
            ready.push(tx);
            self.next_sequence += 1;
        }
        ready
    }
}
```

최소 예시는 중복 순번을 덮어쓸 수 있습니다. 실제 구현은 중복·과거 순번, 실행 세대 불일치, 누락, 제한 시간, 대기 한도와 실패 복구를 처리합니다. 필터가 모든 행을 제거해도 해당 순번의 처리 결과를 통지해야 뒤의 처리가 영원히 대기하지 않습니다.

### PostgreSQL에는 어디까지 처리했다고 알려야 할까요?

| 트랜잭션 | End LSN | 저장 상태 |
|---|---|---|
| T1 | 0/1000 | 완료 |
| T2 | 0/2000 | 완료 |
| T3 | 0/3000 | 실패 |
| T4 | 0/4000 | 완료 |
| T5 | 0/5000 | 완료 |

**정답은 0/2000입니다.** 연속으로 완료한 구간은 T2까지입니다. 독립적인 결과에 한해 후속 작업을 미리 저장했다고 가정한 예시입니다.

```text
T1         T2         T3         T4         T5
완료       완료       실패       완료       완료
           ↑                                ↑
      ACK 가능 0/2000                  최대 완료 0/5000
```

```mermaid
flowchart TD
    A[Sink 완료 통보] --> B[Commit Coordinator]
    B --> C[실행 세대와 순번 검사] --> D{앞 구간 모두 저장 완료?}
    D -->|아니요| E[대기 또는 실패 복구]
    E --> A
    D -->|예| F[연속 완료 위치 계산]
    F --> G[(체크포인트 영속화)]
    G -->|성공| H[Standby Status Update] --> I[PostgreSQL]
    G -->|실패| J[직전 안전 위치 유지]
```

T3까지 복구하고 나머지 성공 기록이 유효하면 T5까지 한 번에 전진할 수 있습니다. 프로세스 재시작으로 완료 맵이 사라진 경우 영속 체크포인트에서 재처리하며 중복을 걸러냅니다. 동일 키 작업은 순차 적용하고 다중 키 트랜잭션은 원자성 및 충돌을 함께 확인합니다. 여러 필수 Sink가 있으면 모든 필수 대상이 저장한 구간만 확인합니다.

<a id="s13"></a>

## 13. 역압력, 메모리와 M4 Max 실험

```text
Source 100,000/s  →  [메모리 큐]  →  Sink 30,000/s
                          ↓
                   매초 70,000건 증가
                          ↓
                 제한이 없으면 메모리 고갈
```

```mermaid
flowchart LR
    A[Source] --> B[[Bounded Queue]] --> C[Worker Pool]
    C --> D[[Bounded Queue]] --> E[Sink]
    D -.->|공간 대기| C
    B -.->|공간 대기| A
```

```text
정상        Receiver → [ 20% ] → Decoder → [ 30% ] → Sink
처리 지연   Receiver → [ 40% ] → Decoder → [ 90% ] → Sink
장기 정체   Receiver → [100% ] → Decoder → [100% ] → Sink
```

```rust
let (tx, rx) = tokio::sync::mpsc::channel::<ChangeEvent>(10_000);
tx.send(event).await?;
```

채널이 가득 차면 송신 태스크가 공간을 기다립니다. 이때 CPU를 반복 검사에 소비하지 않습니다. 그러나 복제 연결을 소유한 루프가 send에서 무기한 기다리면 같은 연결의 Keepalive 응답도 늦어집니다. 제어용 큐, 제한된 수신 버퍼, 전송 준비와 타이머의 동시 대기, 지연 한도 초과 시 안전한 재접속을 함께 설계합니다.

**개수만으로는 부족합니다.** 큐별 메모리, 전체 보유 바이트, 처리 중 트랜잭션, 재정렬 대기, 드라이버와 직렬화 버퍼에 한도를 둡니다. 큰 트랜잭션은 디스크에 임시 저장하는 방안과 파일 권한, 용량 상한, 재시작 정리 정책이 필요합니다. 필수 이벤트는 가득 찼다는 이유로 버리지 않습니다. PostgreSQL의 WAL 누적과 MySQL 로그 만료도 감시합니다.

### 복사 비용과 메모리 보유량

```text
매번 복사     TCP Buffer → Vec<u8> → Decoder Buffer → Event Buffer

부분 공유                   Bytes
                    ┌─────────┼─────────┐
                  Slice 1   Slice 2   Slice 3
                    ↓         ↓         ↓
                  Actor 1   Actor 2   Actor 3
```

```rust
let payload = bytes::Bytes::from(buffer);
ensure!(payload.len() >= 16);
let header = payload.slice(0..16);
let body = payload.slice(16..);
```

16은 슬라이스 동작을 보여 주는 예시입니다. pgoutput 공통 헤더 길이가 아닙니다. 작은 조각 하나 때문에 큰 원본 버퍼가 남아 있을 때는 필요한 부분만 복사하는 편이 나을 수 있습니다. 디코딩과 직렬화 전체가 무복사라는 의미도 아닙니다.

### M4 Max에서 조절할 파라미터

M4 Max는 구성에 따라 CPU가 14개 또는 16개 코어입니다. `sysctl -n hw.physicalcpu`로 확인합니다. 16코어 예시에서 Tokio 스레드 4개, CPU 풀 8개를 시작점으로 두고 Decoder 6, Transform 2, 비동기 Sink 작업 4, Snapshot 작업 4를 시험합니다. 태스크 수와 OS 스레드 수를 더해 코어 사용량을 추정할 수 없습니다.

```toml
# 벤치마크 후보. 현재 실행 파일에서 읽지 않습니다.
[runtime]
async_threads = 4
cpu_threads = 8
blocking_threads = 4

[pipeline]
queue_capacity = 10000
max_queue_bytes = 67108864
max_inflight_transactions = 128

[decoder]
workers = 6
batch_size = 500

[transform]
workers = 2

[sink]
workers = 4
batch_size = 1000
flush_interval_ms = 100

[ordering]
enabled = true
max_pending_transactions = 256

[backpressure]
enabled = true
spill_to_disk = true
spill_directory = "./data/spill"
```

기본 용량과 단계별 용량 예시는 서로 다른 실험안입니다. 전체 in-flight 한도가 128이면 해당 범위의 재정렬 작업도 그 영향을 받습니다. 한 번에 변수 하나를 바꿔 처리량과 p99, RSS, WAL 증가량을 비교합니다.

<a id="s14"></a>

## 14. 제어 경로, 감독 트리와 안전한 종료

### Data Plane과 Control Plane 분리

```mermaid
flowchart TD
    subgraph DATA[Data Plane]
      R[Receiver] --> Q1[[Buffer]] --> D[Decoder] --> Q2[[Buffer]]
      Q2 --> T[Transformer] --> Q3[[Buffer]] --> W[Sink]
    end
    subgraph CTRL[Control Plane]
      S[Supervisor]
      H[Heartbeat]
      F[Feedback]
      M[Metrics]
      RCV[Recovery]
      C[Checkpoint]
    end
    W --> C --> F --> R
    H --> R
    RCV --> S
    S -.-> R
    S -.-> D
    S -.-> T
    S -.-> W
    R -.-> M
    D -.-> M
    T -.-> M
    W -.-> M
```

대량 데이터 뒤에 제어 명령과 응답이 갇히지 않도록 경로를 나눕니다. 복제 연결의 소유자는 Receiver 한 곳입니다. Feedback Actor는 보낼 안전 위치를 계산하거나 전달하고 연결에 쓰는 작업은 소유자가 수행합니다.

```rust
pub enum DataMessage {
    Begin(TransactionInfo), Relation(TableSchema),
    Insert(RowData), Update(RowData), Delete(RowData), Commit(CommitInfo),
}
pub enum ControlMessage {
    Start, Pause, Resume, Flush, Shutdown, Reconnect, ReloadConfig, RequestStatus,
}
pub enum CheckpointMessage {
    Update(SourceOffset),
    GetCurrent { reply: oneshot::Sender<SourceOffset> },
    Flush,
}
let (tx, rx) = oneshot::channel();
checkpoint_tx.send(CheckpointMessage::GetCurrent { reply: tx }).await?;
let current_offset = rx.await?;
```

### Supervisor와 장애 복구

```mermaid
flowchart TD
    ROOT[Root Supervisor] --> SRC[Source Supervisor]
    ROOT --> ENG[Pipeline Supervisor]
    ROOT --> SNK[Sink Supervisor]
    ROOT --> OPS[Operations Supervisor]
    SRC --> R[Replication Actor]
    SRC --> H[Heartbeat Actor]
    ENG --> D1[Decoder 1]
    ENG --> DN[Decoder N]
    ENG --> T[Transaction Actor]
    SNK --> S1[Sink 1]
    SNK --> SN[Sink N]
    SNK --> C[Commit Actor]
    OPS --> M[Metrics Actor]
    OPS --> A[REST API Actor]
```

| 장애 | 정책 |
|---|---|
| Receiver | 재연결 후 슬롯과 안전 위치 확인, 재처리 |
| Decoder | 손상과 일시 오류 구분, 미완료 순번이 있으면 관련 구간 재시작 |
| Transformer | 재시도 또는 명시한 격리 정책 적용 |
| Sink | 지수 백오프와 재시도, 커밋 결과 불명 시 멱등 키 확인 |
| Transaction Manager | 미완료 상태 폐기 후 재처리 |
| Commit Coordinator | 영속 위치 복원, 실패한 세대의 늦은 응답 무시 |
| Metrics / REST API | 독립적으로 재시작, 데이터 경로 유지 |

Actor 하나가 실패해도 작업이 사라졌다면 해당 Actor만 재시작해서는 안 됩니다. 누락된 순번의 ACK를 막고 관련 파이프라인을 안전한 위치에서 재생합니다.

### Ctrl+C 처리 순서

```mermaid
sequenceDiagram
    participant S as Supervisor
    participant R as Receiver
    participant D as Decoder
    participant T as Transformer
    participant W as Sink
    participant C as Commit Actor
    S->>R: 신규 입력 중단
    R->>D: 입력 채널 닫기
    D->>D: 남은 작업 처리
    D->>T: 출력 닫기
    T->>W: 잔여 이벤트 Flush
    W->>C: 저장 완료 통보
    C->>C: 안전 위치 저장
    C->>R: 최종 Safe LSN
    R->>R: 마지막 피드백과 연결 종료
    R-->>S: 종료 완료
```

이 순서는 목표 동작입니다. 처리 중인 트랜잭션이 미완료거나 제한 시간을 넘긴 경우 그 구간을 ACK하지 않고 다음 실행에서 다시 읽습니다. 입력 중단 후에도 최종 피드백을 보낼 때까지 제어 경로는 살아 있어야 합니다.


<a id="s15"></a>

## 15. 웹 관리 콘솔과 실시간 모니터링

> “이후에는 모니터링 및 설정을 하는 전용 웹페이지도 있으면 좋겠네요.”

운영자가 첫 화면에서 확인할 질문은 세 가지입니다. **어디까지 저장됐는가? 어느 단계에서 밀리는가? 지금 안전하게 멈출 수 있는가?** 웹 콘솔 장애가 데이터 처리를 멈추지 않도록 제어 경로에 배치합니다. 이 장의 화면과 숫자는 모두 설계 예시입니다.

```mermaid
flowchart TD
    subgraph UI[Web Management Console]
        DASH[Dashboard]
        PIPE[Pipeline Monitor]
        CONF[Configuration]
        LOG[Log Viewer]
        CTRL[Operation Control]
    end
    subgraph MGMT[Management Layer]
        API[REST API]
        WS[인증된 SSE / WebSocket]
        AUTH[인증과 권한]
        MET[Metrics Collector]
    end
    subgraph Engine[CDC Engine]
        SUP[Supervisor Actor]
        R[Receiver]
        D[Decoder]
        T[Transaction]
        S[Sink]
        C[Commit]
    end
    CONF --> API
    CTRL --> API
    API --> AUTH --> SUP
    AUTH -.-> WS
    MET --> WS
    WS --> DASH
    WS --> PIPE
    WS --> LOG
    SUP --> R
    SUP --> D
    SUP --> T
    SUP --> S
    SUP --> C
    R -.-> MET
    D -.-> MET
    T -.-> MET
    S -.-> MET
    C -.-> MET
```

### 대시보드 시안

```text
CDC Engine                                          ● Running   Admin ⚙
────────────────────────────────────────────────────────────────────────
Dashboard       Throughput        Replication Lag       Active Pipelines
Pipelines       85,420 eps        12 ms                 4
Sources
Sinks           CPU Usage         Memory Usage          Errors
Actors          23.4%             128 MB                0
Checkpoints
Configuration   Events / Second
Logs            ▁▂▂▃▅▆▆▅▄▂▁▂▃▅▆▇▆▆▅▇▇▇▆▅▂▂▂▃▄▅▆▆
Alerts
Settings        Pipeline      Source         Sink          Status
                orders        PostgreSQL     Kafka         Running
                customers     MySQL          S3            Running
                inventory     PostgreSQL     PG            Running
                …             …              …             …
```

### 파이프라인 한눈에 보기

```mermaid
flowchart LR
    PG[(PostgreSQL)] --> R["Receiver · 1 Actor · 85K/s"]
    R --> Q1["Buffer 12%"] --> D["Decoder · 8 Workers · 84K/s"]
    D --> Q2["Buffer 87%"] --> T["Transform · 4 Workers · 65K/s"]
    T --> Q3["Buffer 35%"] --> S["Sink · 4 Workers · 65K/s"]
    S --> K[(Kafka)]
    style R fill:#bbf7d0,color:#111
    style Q1 fill:#bbf7d0,color:#111
    style D fill:#bbf7d0,color:#111
    style Q2 fill:#fecaca,color:#111
    style T fill:#fef08a,color:#111
    style Q3 fill:#fef08a,color:#111
    style S fill:#bbf7d0,color:#111
```

녹색은 정상, 노랑은 주의, 주황은 병목 가능성, 빨강은 장애 또는 심각한 적체, 회색은 비활성입니다. 접근성을 위해 색과 함께 상태 문구와 숫자를 표시합니다. 위 예시에서는 Decoder 출력이 초당 84,000건, Transform 처리가 65,000건입니다. 필터와 계측 단위가 같다면 그 사이 큐는 초당 19,000건씩 늘 수 있습니다. 순간 점유율만 보고 병목 원인을 확정하지 않습니다.

```text
Actor Details                 Decoder-03
Status                        Running
Processed                     128,453,221
Throughput                    12,400 events/sec
Avg / P95 / P99 Latency       0.21 / 0.38 / 0.72 ms
Inbox Size                    412 / 8192
Errors / Restarts             0 / 0
Uptime                        12h 34m
```

### 단계별 운영 지표 예시

| Stage | Workers | Queue Usage | Events/s | p99 |
|---|---:|---:|---:|---:|
| Receiver | 1 | 12 / 4096 | 85,210 | 0.03ms |
| Decoder | 8 | 3412 / 8192 | 84,980 | 0.42ms |
| Transaction | 1 | 18 / 256 | 84,950 | 0.08ms |
| Transformer | 4 | 890 / 8192 | 84,900 | 0.25ms |
| Sink | 4 | 87 / 256 | 84,850 | 2.15ms |
| Commit | 1 | 2 / 1024 | 84,850 | 0.02ms |

```text
Channel Utilization                       별도의 가상 시점
Raw Message    ███░░░░░░░░░░░░░░░░░   15%    614/4096
Decode Job     █████████████████░░░   85%   6963/8192
Decoded Event  ██████░░░░░░░░░░░░░░   30%   2458/8192
Transaction    ████░░░░░░░░░░░░░░░░   20%     51/256
Transform      ████████████░░░░░░░░   60%    154/256
Sink           ██████████████████░░   90%    230/256
Commit         ██░░░░░░░░░░░░░░░░░░   10%    102/1024
```

채널별로 용량과 깊이, 보유 메모리, 유입·유출률, 평균 대기 시간, 역압력 지속 시간과 최대 점유량을 수집합니다. 행, 배치, 트랜잭션 단위를 표시하고 큐 대기 시간과 실제 실행 시간을 분리합니다. 고유 주문 번호나 LSN을 Prometheus 레이블로 사용하면 시계열 수가 폭증하므로 값이나 샘플 로그로 다룹니다.

### 복제 진행 위치 보기

```text
PostgreSQL 17 / orders     publication=cdc_publication
slot=cdc_slot              plugin=pgoutput        active=Yes
Current WAL LSN            0/5000000
Received LSN               0/4F80000
Processed LSN              0/4F00000
Committed LSN              0/4E80000
Confirmed Flush LSN        0/4E80000
Current − Committed        1.5 MiB
Retained WAL               16 MiB (별도 관찰 예시)
Last Feedback              2 sec ago

WAL ────────────────────────────────────────────────────────▶
       ↑               ↑              ↑                ↑
   Committed       Processed       Received          Current
   0/4E80000       0/4F00000       0/4F80000         0/5000000
```

| 차이 | 살펴볼 지점 |
|---|---|
| Current − Received | 서버 출력, 네트워크, 수신 중단, 발행 대상 외의 WAL |
| Received − Processed | 디코더, 변환, 순서 대기 |
| Processed − Committed | Sink 지연이나 앞선 실패 트랜잭션 |
| Committed − Confirmed | 피드백 주기와 네트워크 장애 |
| Current − restart_lsn | 보존해야 할 위치 차이. 실제 디스크 파일 합계와 다를 수 있음 |

LSN 바이트 차이를 밀리초로 표시하지 않습니다. 시간 지연은 커밋 시각과 저장 시각 또는 별도 heartbeat로 측정합니다. MySQL은 Binary Log File, Binlog Position, Executed / Processed GTID Set, Replication Delay와 Binlog Retention을 보여 줍니다.

### Live Event Viewer

| Time | Table | Operation | XID | LSN |
|---|---|---|---:|---|
| 10:32:01.102 | orders | INSERT | 751 | 0/1200 |
| 10:32:01.205 | orders | UPDATE | 752 | 0/1350 |
| 10:32:01.308 | customers | INSERT | 753 | 0/1520 |
| 10:32:01.410 | orders | DELETE | 754 | 0/1740 |

| Column | Before | After |
|---|---|---|
| id | 1001 | 1001 |
| customer | customer-001 | customer-001 |
| status | created | **paid** |
| total_cents | 1200 | 1200 |

테이블·연산별 필터, 일시 정지, JSON 원문 보기, 달라진 필드 강조를 제공합니다. 화면의 일시 정지와 실제 CDC 중지는 구별합니다. 운영 기본값은 원본 이벤트 보기 비활성화입니다. 사용 시 마스킹, 샘플링, 짧은 보존, 별도 열람 권한을 적용합니다. 느린 브라우저의 지표 스트림은 축약할 수 있어도 데이터 경로의 원본 이벤트는 유실하면 안 됩니다.

<a id="s16"></a>

## 16. 설정, 운영 명령과 웹 보안

### 설정 폼 예시

```text
Pipeline Configuration
────────────────────────────────────────────────────
Pipeline Name     [ orders-pipeline              ]
Source Type       [ PostgreSQL                 ▼ ]
Host              [ localhost                    ]
Port              [ 5432                         ]
Database          [ orders                       ]
Publication       [ cdc_publication              ]
Slot Name         [ cdc_slot                     ]
Decoder Workers   [ 8     ]   Sink Workers [ 4    ]
Queue Capacity    [ 8192  ]   Batch Size   [ 1000 ]
[Test Connection]    [Validate]    [Save]    [Apply]
```

| 변경 | 적용 방식 |
|---|---|
| 로그 레벨, 지표 수집 주기, 알림 임계값 | 즉시 적용 후보 |
| 배치 크기 | 다음 배치부터 |
| Worker 수 | 처리 중 작업과 파티션 소유권을 넘긴 후 증감 |
| 채널 용량 | Drain 후 재구성 |
| Source DB | 재시작과 소스·위치 검증 |
| Replication Slot | 별도 복구 위치 검증 |
| Sink 변경 | 중지, 이력 확인, 정합성 검증 후 전환 |

Test Connection은 자격과 네트워크를 검사합니다. Validate는 설정 조합을 검증합니다. Save는 버전을 보관하고 Apply가 실제 실행 상태를 변경합니다. 설정을 이전 버전으로 되돌릴 때 데이터 체크포인트까지 되감지 않습니다.

| 운영 명령 | 의미 |
|---|---|
| Start / Resume | 시작 또는 중지 지점에서 재개 |
| Pause | 신규 처리를 멈추고 안전한 위치를 확정 |
| Drain | 쌓인 작업을 처리하고 결과를 저장 |
| Stop / Restart | 안전한 종료 또는 복구 절차를 포함한 재시작 |
| Test Connection / Validate Config | 연결과 설정 유효성 확인 |
| Snapshot / Resnapshot | 초기 수집 또는 일관성 경계를 다시 잡아 재수집 |
| Replay | 남아 있는 이력에서 재처리. 확인 위치 이전 데이터의 가용성을 먼저 검사 |

```mermaid
sequenceDiagram
    participant U as Web Console
    participant A as REST API
    participant S as Supervisor Actor
    participant P as Pipeline Actors
    participant C as Checkpoint Actor
    U->>A: Pause 요청
    A->>S: 권한 확인 후 ControlMessage Pause
    A-->>U: 작업 ID
    S->>P: 신규 입력 중단
    P->>P: 남은 버퍼 처리
    P->>C: 안전 위치 저장
    C-->>S: 체크포인트 저장 확인
    S-->>A: Paused
    A-->>U: 작업 상태 갱신
```

저장 실패 시 성공 상태를 표시하지 않습니다. 장기 작업은 작업 ID로 진행률, 실패 원인과 재시도 가능 여부를 보여 줍니다. 정지 중에는 원본 로그 누적을 계속 감시합니다.

### 웹 기술과 단일 바이너리

| 역할 | 후보 |
|---|---|
| 서버 / API | Rust, Tokio, Axum, Serde |
| 실시간 상태 | 단방향 SSE 우선, 양방향이 필요하면 WebSocket |
| 프런트엔드 | React, TypeScript, Vite |
| 파이프라인과 지표 | React Flow, Apache ECharts, Prometheus |
| 스타일과 아이콘 | Tailwind CSS, Lucide |
| 정적 파일 포함 | rust-embed, Cargo Feature로 선택 |

```mermaid
flowchart LR
    A[React + TypeScript] --> B[Vite Build] --> C[HTML / CSS / JS]
    C --> D[rust-embed] --> F[Cargo Build]
    E[Rust CDC Engine] --> F --> G[Single Native Binary]
```

빌드 과정에서 웹 파일을 포함하면 운영자는 별도의 Node.js나 웹 서버를 설치할 필요가 없습니다. 엔진 프로젝트의 실습용 producer는 계속 별도 실행 파일입니다. 웹 콘솔을 내장하는 대상은 운영용 Consumer입니다.

```text
$ cdc start --config cdc.toml
CDC Engine started successfully
Source       PostgreSQL
Sink         Kafka
Workers      8
Web Console  http://localhost:8080
Metrics      http://localhost:9090/metrics
Status       RUNNING
```

위 주소와 명령은 목표 화면 예시입니다. 현 버전에는 관리 서버가 없습니다.

### 권한과 감사

| Role | Monitoring | Configuration | Operation | 사용자 관리 |
|---|---|---|---|---|
| Viewer | 허용 | 제한 | 제한 | 제한 |
| Operator | 허용 | 제한 | 허용 | 제한 |
| Admin | 허용 | 허용 | 허용 | 허용 |

기본 바인딩은 localhost입니다. 외부 접속에는 TLS, 인증, 역할 검사와 요청 출처 검증이 필요합니다. REST와 실시간 연결 양쪽에서 권한을 확인합니다. 비밀번호·토큰은 다시 표시하지 않고 원본 행 열람은 별도 권한으로 둡니다. CSRF와 XSS를 방어하고 누가 무엇을 바꿨는지 비밀정보를 제외한 감사 로그에 기록합니다.

<a id="s17"></a>

## 17. 코드 구조와 로드맵의 변화

### 세 가지 관점의 통합

```text
CDC Runtime      Supervisor · Config · Health · Metrics · Recovery
─────────────────────────────────────────────────────────────────
Control Plane    Heartbeat · Feedback · Checkpoint · Shutdown
─────────────────────────────────────────────────────────────────
Data Plane       Source
                    ↓  Bounded Channel
                 Parallel Decode
                    ↓  Bounded Channel
                 Ordering & Transaction
                    ↓  Bounded Channel
                 Parallel Transformation
                    ↓  Bounded Channel
                 Sink Ordering & Workers
                    ↓
                 Commit Coordinator
─────────────────────────────────────────────────────────────────
Storage          Durable Checkpoint
```

첫 구현은 하나의 Cargo 패키지에 두 바이너리입니다. 다음은 논의 중 나온 여러 구조를 합친 **목표 디렉터리**입니다. 파일 개수가 목표가 되지 않도록 책임과 의존성이 실제로 분리되는 시점에 crate로 나눕니다.

```text
project-root/
├── Cargo.toml, Cargo.lock, Makefile, compose.yaml
├── config/cdc.toml
├── crates/
│   ├── cdc-cli/            consumer, 설정 검증, 운영 명령
│   ├── cdc-core/           event.rs, transaction.rs, offset.rs, schema.rs
│   ├── cdc-config/         TOML, 환경변수, 버전 관리
│   ├── cdc-runtime/        actor.rs, supervisor.rs, channel.rs,
│   │                       cancellation.rs, shutdown.rs
│   ├── cdc-engine/         connector 연결, 파이프라인 조립
│   ├── cdc-pipeline/       receiver.rs, dispatcher.rs, decoder.rs,
│   │                       ordering.rs, transformer.rs, transaction.rs,
│   │                       filter.rs, sink.rs, commit.rs
│   ├── source-postgres/
│   │   ├── replication/    client.rs, protocol.rs, stream.rs,
│   │   │                   feedback.rs, keepalive.rs
│   │   ├── decoder/        pgoutput.rs, relation.rs, tuple.rs, types.rs
│   │   └── snapshot/       initial.rs, incremental.rs
│   ├── source-mysql/       binlog, table map, GTID, snapshot
│   ├── cdc-checkpoint/     store.rs, recovery.rs
│   ├── sink-postgres/
│   ├── sink-mysql/
│   ├── sink-kafka/
│   ├── sink-file/          file, stdout, JSON, Parquet
│   ├── sink-s3/
│   ├── cdc-metrics/
│   ├── cdc-management/
│   └── cdc-web/
├── examples/
│   ├── postgres-producer/
│   └── mysql-producer/
├── web-console/
│   ├── package.json, vite.config.ts
│   └── src/
│       ├── pages/          Dashboard, Pipelines, Actors, Sources, Sinks,
│       │                   Events, Checkpoints, Configuration, Logs, Alerts
│       ├── components/
│       ├── hooks/
│       └── api/
├── docs/                   en, ko, adr
├── tests/                  integration, recovery, compatibility, performance
├── benches/
├── docker/
└── .github/workflows/
```

초기에는 src/bin/producer.rs, src/bin/consumer.rs 및 src/replication, decoder, snapshot, engine, sink, checkpoint, metrics, config로 나누는 안도 논의했습니다. 현 코드의 src/producer.rs와 src/consumer.rs는 Cargo.toml의 명시적 bin 경로로 이미 독립 실행됩니다.

### 논의 시점에 따른 우선순위 비교

| 버전 후보 | 최초 PostgreSQL 중심 안 | MySQL 확장 논의 이후 |
|---|---|---|
| v0.1 | SQL 폴링, 행 CDC, 멱등 저장 | 구현 기준선 |
| v0.2 | 논리 스트리밍 | 복제 연결, XLogData, Keepalive, 피드백, 재연결 |
| v0.3 | 다중 테이블과 스키마 | 공통 Core와 Connector 인터페이스 |
| v0.4 | 타입, TOAST, 스키마 변경 | 다중 테이블과 메타데이터 |
| v0.5 | Initial Snapshot | 스냅샷과 복구 |
| v0.6 | Kafka와 Sink 플러그인 | Kafka 및 Sink 확장 |
| v0.7 | Incremental Snapshot | 운영 안정성과 모니터링 |
| v0.8 | 역압력, 대형 트랜잭션, 복구 | PostgreSQL 기능 통합 검증 |
| v0.9 | 모니터링과 성능 | 성능과 장애 복구 검증 |
| v1.0 | 운영 준비 검증 | PostgreSQL 정식 릴리스 후보 |
| v1.1 | 미정 | MySQL Binlog Connector |
| v1.2 | 미정 | MySQL Snapshot과 GTID 복구 |
| v1.3 | 미정 | 두 DBMS 통합 안정성 검증 |

표는 논의 이력입니다. 일정, 태그 발행 및 기능 완료를 보장하지 않습니다. 증분 스냅샷과 타입 보존은 조정안에서 배정이 필요한 항목입니다. 역압력과 복구는 초기에 정책부터 정의하고 이후 버전에서 부하와 고장 시나리오를 확장합니다. 웹 콘솔의 화면은 나중에 만들어도 측정 지표와 상태 조회·제어 인터페이스는 먼저 설계합니다.

<a id="s18"></a>

## 18. 다음 개발에서 검증할 결정

### 열 가지 아키텍처 원칙

| 번호 | 원칙 | 확인 방법 |
|---:|---|---|
| 1 | Actor별 독립 상태 소유 | 변경 가능한 상태를 여러 Actor가 직접 수정하지 않는가 |
| 2 | 타입이 있는 메시지 통신 | 요청, 응답, 오류와 종료 의미가 명확한가 |
| 3 | 단계별 버퍼 파이프라인 | 각 단계의 입력·출력률과 대기 시간을 볼 수 있는가 |
| 4 | CPU 작업의 데이터 병렬성 | 배치 크기별 직렬 대비 개선을 측정했는가 |
| 5 | I/O 비동기 실행 | DB 지연 중에도 복제 제어 경로가 동작하는가 |
| 6 | 제한된 메모리와 역압력 | 큐, 재정렬 버퍼, 대형 트랜잭션에 상한이 있는가 |
| 7 | 데이터와 제어 경로 분리 | Sink가 멎어도 상태 확인과 안전 종료가 가능한가 |
| 8 | 순서와 안전한 LSN | 동일 키 순서가 유지되고 실패 구간을 넘어 ACK하지 않는가 |
| 9 | Supervisor 기반 복구 | 재시작 전에 미완료 순번과 실행 세대를 식별하는가 |
| 10 | 안전한 종료와 관측성 | 종료 제한 시간을 넘겨도 재처리로 복구 가능한가 |

### v0.2 설계 검토와 시험 항목

1. 폴링 실행을 기준선으로 보존합니다. 복제 전용 연결과 결과 SQL 연결을 분리합니다.
2. pgoutput 디코더는 스트림 수명과 스키마 유효 범위에 맞게 유지합니다. 메타데이터 변경 중 병렬 작업이 과거 버전의 행을 새 스키마로 읽지 않도록 합니다.
3. 연결 직후부터 유휴, 연속 부하, Sink 지연, 네트워크 단절과 재접속까지 Keepalive와 상태 응답을 기록합니다. 응답 요청이 왔다는 이유로 저장하지 않은 위치를 올리지 않습니다.
4. 저장 전·저장 중·저장 직후·ACK 이후에 종료해 결과 키, 순번, 체크포인트와 슬롯 위치를 비교합니다. 삭제가 끝난 주문이 병렬 처리로 되살아나지 않아야 합니다.
5. 초기 스냅샷을 추가할 때는 동일한 일관성 경계에서 기존 행 읽기와 이후 WAL 적용을 연결합니다. 스냅샷 중 발생하는 수정·삭제도 시험합니다.
6. 슬롯 무효화, 로그 만료, 권한 부족과 스키마 불일치는 무한 재시도 대신 운영자에게 이유와 가능한 복구 경로를 제시합니다.
7. 성능 보고서에 빌드, CPU, 데이터 크기와 분포, Sink 내구성, 계측 구간, 실패 건수를 함께 기록합니다. 목표치와 실제 결과를 같은 열에 섞지 않습니다.

### 아직 결정하지 않은 사항

정식 이름과 라이선스, 공개 시점, Rust 복제 클라이언트, 최초 지원 타입 목록, 소스별 스키마 변경 정책, 병렬 Sink가 보장하는 순서 범위, 여러 Sink의 필수·선택 구분, 디스크 임시 파일 복구 정책, 운영 화면의 권한과 보존 기간은 차후 결정 기록으로 남깁니다.

> Correctness first. Async for I/O. Parallelism for CPU. Ordered commits. Bounded memory.

첫 질문으로 돌아오면, Producer에는 주문 처리만 남습니다. PostgreSQL이 WAL을 해석하고, Rust 엔진이 그 결과를 순서대로 안전하게 저장합니다. 성능 최적화의 기준은 그 책임을 지키면서도 대기와 계산을 얼마나 겹칠 수 있는가입니다.


<a id="impl"></a>

## 부록 · 현재 구현의 주요 함수와 검증 스크립트

아래는 커밋 397a73f에서 가져온 코드입니다. 본문의 설계 예시와 비교할 수 있도록 원래 파일 이름을 표시했습니다.

### src/consumer.rs

```rust
mod pgoutput;
use anyhow::{ensure, Result};
use pg_row_cdc::{connect, now_ms};
use postgres::Client;
use std::{env, thread, time::Duration};

fn setup(db: &mut Client) -> Result<()> {
    db.batch_execute(include_str!("../schema.sql"))?;
    if db
        .query_opt(
            "SELECT 1 FROM pg_replication_slots WHERE slot_name='row_lab_slot'",
            &[],
        )?
        .is_none()
    {
        db.query_one(
            "SELECT slot_name FROM pg_create_logical_replication_slot('row_lab_slot','pgoutput')",
            &[],
        )?;
    }
    Ok(())
}

fn lsn(n: u64) -> String {
    format!("{:X}/{:X}", n >> 32, n as u32)
}

fn persist(db: &mut Client, c: pgoutput::Commit, crash: bool) -> Result<()> {
    let pos = lsn(c.lsn);
    let end = lsn(c.end);
    let mut tx = db.transaction()?;
    let mut inserted = 0;
    for (idx, event) in c.events.iter().enumerate() {
        inserted += tx.execute(
            "INSERT INTO public.row_events(commit_lsn,event_index,xid,event)
 VALUES ($1::text::pg_lsn,$2,$3,$4) ON CONFLICT (commit_lsn,event_index) DO NOTHING",
            &[&pos, &i32::try_from(idx)?, &i64::from(c.xid), event],
        )?;
    }
    tx.execute(
        "INSERT INTO public.row_checkpoint VALUES ('row_lab_slot',$1::text::pg_lsn)
 ON CONFLICT(slot_name) DO UPDATE SET end_lsn=greatest(row_checkpoint.end_lsn,excluded.end_lsn)",
        &[&end],
    )?;
    tx.commit()?;
    for (i, event) in c.events.iter().enumerate() {
        println!(
            "{} consumer {} commit={pos} #{i} before={} after={}",
            now_ms(),
            event["op"].as_str().unwrap_or("?"),
            event["before"],
            event["after"]
        );
    }
    println!("commit={pos} events={} inserted={inserted}", c.events.len());
    if crash && !c.events.is_empty() {
        std::process::exit(86)
    }
    // Never acknowledge an uncommitted sink transaction.
    db.query_one(
        "SELECT end_lsn FROM pg_replication_slot_advance('row_lab_slot',$1::text::pg_lsn)",
        &[&end],
    )?;
    Ok(())
}
fn consume(db: &mut Client, once: bool, crash: bool) -> Result<()> {
    ensure!(
        db.query_one("SELECT pg_try_advisory_lock(7042219)", &[])?
            .get::<_, bool>(0),
        "consumer already running"
    );
    println!("consumer ready: public.orders (poll 500 ms)");
    loop {
        let rows = db.query(
            "SELECT data FROM pg_logical_slot_peek_binary_changes(
 'row_lab_slot', NULL, 1000, 'proto_version','1','publication_names','row_lab_pub')",
            &[],
        )?;
        let mut decoder = pgoutput::Decoder::default();
        for row in &rows {
            if let Some(c) = decoder.decode(row.try_get(0)?)? {
                persist(db, c, crash)?;
            }
        }
        if once {
            return Ok(());
        }
        if rows.is_empty() {
            thread::sleep(Duration::from_millis(500));
        }
    }
}

fn main() -> Result<()> {
    let args = env::args().skip(1).collect::<Vec<_>>();
    let mut db = connect()?;
    match args.as_slice(){
        [cmd] if cmd=="setup"=> setup(&mut db)?,
        [cmd] if cmd=="inspect"=>{
            for row in db.query("SELECT commit_lsn::text,event_index,event::text FROM public.row_events ORDER BY commit_lsn,event_index",&[])?{
                println!("{} #{} {}",row.get::<_,String>(0),row.get::<_,i32>(1),row.get::<_,String>(2));
            }
        }
        _=>{
            ensure!(args.iter().all(|s|matches!(s.as_str(),"--once"|"--crash-after-sink")),"consumer [setup | inspect | --once [--crash-after-sink]]");
            consume(&mut db,args.iter().any(|s|s=="--once"),args.iter().any(|s|s=="--crash-after-sink"))?;
        }
    }
    Ok(())
}
```

### src/pgoutput.rs

```rust
//! Strict pgoutput v1 subset for the full-identity orders publication.
use anyhow::{bail, ensure, Context, Result};
use serde_json::{json, Value};
use std::collections::HashMap;

struct Reader<'a>(&'a [u8]);
impl<'a> Reader<'a> {
    fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        let (a, b) = self.0.split_at_checked(n).context("truncated pgoutput")?;
        self.0 = b;
        Ok(a)
    }
    fn byte(&mut self) -> Result<u8> {
        Ok(self.take(1)?[0])
    }
    fn int<const N: usize>(&mut self) -> Result<[u8; N]> {
        Ok(self.take(N)?.try_into()?)
    }
    fn u32(&mut self) -> Result<u32> {
        Ok(u32::from_be_bytes(self.int()?))
    }
    fn count(&mut self) -> Result<usize> {
        Ok(u16::from_be_bytes(self.int()?) as usize)
    }
    fn string(&mut self) -> Result<String> {
        let len = self
            .0
            .iter()
            .position(|&b| b == 0)
            .context("missing terminator")?;
        let s = std::str::from_utf8(self.take(len)?)?.to_owned();
        self.byte()?;
        Ok(s)
    }
    fn tuple(&mut self, cols: &[String], old: Option<&Value>) -> Result<Value> {
        ensure!(self.count()? == cols.len(), "column count mismatch");
        let mut v = json!({});
        for c in cols {
            v[c] = match self.byte()? {
                b'n' => Value::Null,
                b't' => {
                    let len = self.u32()?;
                    Value::String(std::str::from_utf8(self.take(len as usize)?)?.to_owned())
                }
                b'u' => old
                    .and_then(|r| r.get(c))
                    .context("missing unchanged TOAST value")?
                    .clone(),
                tag => bail!("unsupported tuple tag {tag}"),
            };
        }
        Ok(v)
    }
}
#[derive(Default)]
pub struct Decoder {
    relations: HashMap<u32, Vec<String>>,
    active: Option<(u32, Vec<Value>)>,
}
pub struct Commit {
    pub xid: u32,
    pub events: Vec<Value>,
    pub lsn: u64,
    pub end: u64,
}
impl Decoder {
    pub fn decode(&mut self, data: &[u8]) -> Result<Option<Commit>> {
        let mut r = Reader(data);
        let mut commit = None;
        match r.byte()? {
            b'B' => {
                ensure!(self.active.is_none(), "nested BEGIN");
                r.take(16)?;
                self.active = Some((r.u32()?, vec![]));
            }
            b'R' => {
                let id = r.u32()?;
                ensure!(
                    r.string()? == "public" && r.string()? == "orders" && r.byte()? == b'f',
                    "expected public.orders with FULL identity"
                );
                let mut names = vec![];
                for _ in 0..r.count()? {
                    r.byte()?;
                    names.push(r.string()?);
                    r.take(8)?;
                }
                self.relations.insert(id, names);
            }
            op @ (b'I' | b'U' | b'D') => {
                let cols = self.relations.get(&r.u32()?).context("unknown relation")?;
                let before = if op != b'I' {
                    ensure!(r.byte()? == b'O', "expected old tuple");
                    r.tuple(cols, None)?
                } else {
                    Value::Null
                };
                let after = if op != b'D' {
                    ensure!(r.byte()? == b'N', "expected new tuple");
                    r.tuple(cols, Some(&before))?
                } else {
                    Value::Null
                };
                let name = match op {
                    b'I' => "INSERT",
                    b'U' => "UPDATE",
                    _ => "DELETE",
                };
                self.active
                    .as_mut()
                    .context("row outside transaction")?
                    .1
                    .push(json!({"op":name,"table":"public.orders","before":before,"after":after}));
            }
            b'C' => {
                let (xid, events) = self.active.take().context("COMMIT without BEGIN")?;
                ensure!(r.byte()? == 0, "unknown flags");
                let lsn = u64::from_be_bytes(r.int()?);
                let end = u64::from_be_bytes(r.int()?);
                r.take(8)?;
                commit = Some(Commit {
                    xid,
                    events,
                    lsn,
                    end,
                });
            }
            tag => bail!("unsupported pgoutput tag {tag}"),
        }
        ensure!(r.0.is_empty(), "extra bytes");
        Ok(commit)
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn malformed_input() {
        for input in [&b""[..], b"R", b"B", b"C", b"I", b"Z"] {
            assert!(Decoder::default().decode(input).is_err());
        }
    }
    #[test]
    fn toast_and_null() {
        let old = json!({"a":"값","b":"x"});
        assert_eq!(
            Reader(b"\0\x02un")
                .tuple(&["a".into(), "b".into()], Some(&old))
                .unwrap(),
            json!({"a":"값","b":null})
        );
    }
}
```

### live-test.sh

```bash
#!/bin/sh
# Run against the dedicated Compose DB with no other writers.
set -eu
unset DATABASE_URL
bin=./target/debug
logs=$(mktemp -d)
cleanup() {
  if [ -n "${producer:-}" ]; then kill "$producer" 2>/dev/null || :; fi
  if [ -n "${consumer:-}" ]; then kill "$consumer" 2>/dev/null || :; fi
  cat "$logs"/producer "$logs"/consumer 2>/dev/null | sort -n
  rm -f "$logs"/producer "$logs"/consumer
  rmdir "$logs"
}
trap cleanup EXIT
"$bin/consumer" setup
"$bin/consumer" --once
"$bin/consumer" >"$logs/consumer" &
consumer=$!
"$bin/producer" demo 1000 >"$logs/producer" &
producer=$!
for i in 1 2 3 4 5 6; do
  sleep 1
  kill -0 "$consumer" "$producer"
  if grep -q 'consumer DELETE' "$logs/consumer"; then
    id=$(sed -n '1s/.*id=\([0-9]*\) .*/\1/p' "$logs/producer")
    test -n "$id"
    ops=$(grep -F "\"id\":\"$id\"" "$logs/consumer" | awk '{print $3}' | paste -sd, -)
    test "$ops" = INSERT,UPDATE,DELETE
    echo "PASS order=$id $ops"
    exit 0
  fi
done
exit 1
```

### smoke.sh

```bash
#!/bin/sh
set -eu
unset DATABASE_URL
app=./target/debug/consumer
sql() { docker compose exec -T db psql -XAtq -v ON_ERROR_STOP=1 -U postgres -d row_lab -c "$1"; }
$app setup
$app --once
id=$(./target/debug/producer create "서울" 1200)
other=$(sql "INSERT INTO orders(customer,total_cents) VALUES ('direct',300) RETURNING id")
sql "BEGIN; UPDATE orders SET status='paid' WHERE id=$id; DELETE FROM orders WHERE id=$id; COMMIT;
BEGIN; DELETE FROM orders WHERE id=$other; ROLLBACK;"
rc=0
$app --once --crash-after-sink || rc=$?
test "$rc" = 86
$app --once
$app --once
ops=$(sql "SELECT string_agg(event->>'op',',' ORDER BY commit_lsn,event_index)
FROM row_events WHERE coalesce(event#>>'{after,id}',event#>>'{before,id}') IN ('$id','$other')")
echo "$ops"
test "$ops" = INSERT,INSERT,UPDATE,DELETE
test "$(sql "SELECT count(*) FROM row_events u JOIN row_events d USING(commit_lsn)
WHERE u.event#>>'{before,id}'='$id' AND u.event#>>'{before,status}'='created'
AND u.event#>>'{after,status}'='paid' AND d.event#>>'{before,status}'='paid'
AND d.event_index=u.event_index+1 AND d.event->>'op'='DELETE'")" = 1
test "$(sql "SELECT confirmed_flush_lsn >= end_lsn FROM pg_replication_slots JOIN row_checkpoint USING(slot_name)")" = t
echo PASS
```
