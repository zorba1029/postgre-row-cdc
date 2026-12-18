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
cargo build --locked --bins
./target/debug/consumer setup
./target/debug/consumer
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

두 로그의 첫 숫자는 Unix 밀리초다. 같은 주문 ID로 비교한다.
Consumer는 커밋 후 before와 after를 JSON으로 출력한다. 재처리 때도 이벤트는 출력되며
inserted=0이면 결과 테이블에 추가된 행이 없다. 실습 로그에 주문 정보가 포함된다.

~~~text
producer INSERT id=5 status=created
consumer INSERT ... before=null after={"id":"5","status":"created",...}
producer UPDATE id=5 status=paid
consumer UPDATE ... before={"status":"created",...} after={"status":"paid",...}
producer DELETE id=5
consumer DELETE ... before={"id":"5","status":"paid",...} after=null
~~~

한 배치만 실행하려면 ./target/debug/consumer --once 를 사용한다.
결과 조회는 ./target/debug/consumer inspect 로 할 수 있다.
실습이 끝나면 docker compose stop 으로 DB를 정지한다.

## 자동 검증

DB와 빌드는 위와 같이 준비하고 기존 Consumer와 Producer를 종료한 뒤 실행한다.

~~~sh
cargo test --locked
sh scripts/live-test.sh
sh scripts/smoke.sh
~~~

같은 검증을 `make check`(fmt, clippy, 단위 테스트. DB 불필요), `make smoke`, `make live`로 실행할 수 있다.
`--crash-at before-sink|mid-sink|after-sink|after-feedback`은 해당 지점에서 종료 코드 86으로 끝낸다.
`consumer tap [--once]`은 복제 스트림(`START_REPLICATION`)을 받아 출력만 하고 저장하지 않으며 슬롯을 전진시키지 않는다.
기본 모드는 스트리밍이다(`START_REPLICATION`으로 받아 저장하며, 연결이 끊기면 백오프 후 다시 시작하고 Ctrl+C로 정상 종료한다). `--mode polling`은 v0.1 방식이다. `make smoke MODE=polling`처럼 스크립트에도 모드를 줄 수 있다.
`make verify`는 전용 임시 컨테이너(포트 55433)에서 고장 주입, 재연결, 역압력, 슬롯 무효화, 100만 행 트랜잭션을 검사한다. 실습 DB는 쓰지 않으며 몇 분 걸린다(`BIG_ROWS=100000 make verify`로 줄일 수 있다).
`make bench`는 릴리스 빌드로 폴링과 스트리밍의 지연, 유휴 비용, 적재 처리량을 측정한다(임시 컨테이너, 포트 55434). 결과는 [notes/measurement.md](notes/measurement.md)에 있다.

live-test.sh는 두 프로세스를 동시에 띄우고 동일 주문의 INSERT, UPDATE, DELETE 순서를 확인한다.
smoke.sh는 직접 SQL 변경, 롤백, 결과 저장 직후 강제 종료 및 중복 방지를 검증한다.
테스트는 실습 DB에 데이터를 추가한다.

## 처리 규칙과 한계

- src/producer.rs는 주문 행만 삽입한다. src/pgoutput.rs는 B/R/I/U/D/C를 해석한다.
  R 메시지에서 열 이름을 얻고 COMMIT까지 행의 before와 after를 모은다.
- src/consumer.rs는 원본 트랜잭션마다 결과와 체크포인트를 함께 저장한 뒤 슬롯을 전진시킨다.
  재시작 위치는 슬롯이 결정한다. 같은 커밋 LSN과 순번은 중복 삽입하지 않는다.
  지원하지 않는 메시지는 오류로 중단하며 해당 트랜잭션을 ACK하지 않는다.
- public.orders 한 테이블, 슬롯 한 개, 단일 Consumer를 가정한다. 같은 DB의 결과 테이블은 발행 대상에서 제외한다.
  setup은 전용 실습 DB에서만 실행한다. REPLICA IDENTITY FULL은 이전 행을 기록하므로 WAL 사용량이 늘 수 있다.
- 초기 스냅샷, TRUNCATE, DDL 복제는 지원하지 않는다. 슬롯 생성 후 커밋되는 변경부터 읽는다.
  PostgreSQL 텍스트 값은 JSON 문자열로, SQL NULL은 JSON null로 보존한다.
- SQL Peek 방식으로 500ms 간격으로 유휴 재조회한다. 큰 트랜잭션은 메모리에 올라간다.
  장기간 슬롯이 전진하지 않으면 WAL이 쌓일 수 있다. 접속은 로컬 실습용이며 TLS를 사용하지 않는다.
