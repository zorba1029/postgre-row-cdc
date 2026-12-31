# pg-row-cdc v0.6 개발 기록 (Phase 6: Kafka Sink)

[English](dev-log-v0.6.md) | 한국어

스펙은 `notes/v0.6-spec.md`, 결과 줄의 원문은 `notes/results-v0.6.md`에 있다. Step마다 한 것, 스펙과 다르게 한 것, 확인한 것, 실행하지 않은 것, 실수를 적는다.

## Step 1: 스펙과 선행 확인 (완료 2026-12-20)

스펙의 초안을 썼고 선행 확인 8건을 실행했다. 결정 14건은 2026-12-20에 제안대로 확정됐다.

### 한 것

- `notes/v0.6-spec.md` 초안: 커밋 하나가 Kafka 트랜잭션 하나, 테이블별 토픽과 식별자 키, 형식 2에 `source`를 더한 값, 스키마 토픽, 위치 레코드의 보유자 기록, Kafka에서 작업용 DB로 옮겨 검사하는 `verifier`.
- `experiments/kafka-precheck`(워크스페이스 밖)와 `make kafka-precheck`: 스펙 8장의 질문을 버리는 브로커에서 실행한다.
- 선행 확인의 결과를 스펙에 반영했다(8장의 표, 3.4, 3.5, 3.9, 결정 1과 6).

### 확인한 것

- Kafka 4.4.0과 rdkafka 0.40.0에서 P2–P7. 수치는 스펙 8장.
- 설계를 바꾼 결과 셋:
  - 위치는 `read_committed`의 끝에서 뒤로 읽는다. 전체의 끝에서 시작하면 열린 트랜잭션이 있을 때 21.6초가 걸렸다.
  - 커밋 전에 `flush`를 쓰지 않는다. 작은 트랜잭션 하나에 105.7 ms다(커밋 자체는 5.8 ms).
  - 트랜잭션 제한 시간의 기본값을 브로커의 최대(15분)로 한다. 열린 트랜잭션이 가리는 것은 그 트랜잭션 자신뿐이고, 다시 시작한 파이프라인이 0.6초에 정리한다.

### 실행하지 않은 것

- CI의 러너에서 rdkafka가 빌드되는지(P1의 일부). Step 3에서 확인한다.
- P8은 스크립트를 읽은 것이다.
- P4는 Sink만의 값이다(내용이 같은 300바이트 레코드). 원본을 포함한 값은 Step 6에서 잰다.
- 브로커 여러 대.

### 실수

- 위치 레코드 2만 건을 트랜잭션 하나씩으로 쓰게 했다가 18분을 기다렸다. 트랜잭션 하나에 0.1초가 드는 것은 Phase 4의 보고서(5장)에 이미 있던 내용인데 `flush`도 같다는 것을 재 보지 않고 썼다. 몇 건으로 먼저 시간을 쟀어야 한다.
- 스펙 초안의 3.11에 "메모리 Sink에 키로 중복을 버리지 못하는 Sink의 방식이 이미 있다"고 썼다가 코드에서 확인하지 못해 고쳤다(커밋 전).

## Step 2: 인코더 인터페이스와 JSON 인코더 (완료 2026-12-20)

이벤트를 JSON으로 바꾸는 코드와 스키마 버전의 번호 매기기를 `sink-postgres`에서 꺼내 두 Sink가 함께 쓸 수 있게 했다. 개발용 Sink가 저장하는 바이트는 달라지지 않았다(조건 1).

### 한 것

- `cdc-core`: `Encoder`(이벤트와 스키마 버전 번호를 받아 키와 값의 바이트를 낸다)와 `Encoded`. `Versions`, `NewVersion`, `same_schema`를 `sink-postgres`에서 옮겼다(코드는 그대로다).
- `crates/cdc-json`(새로): `sink-postgres/src/event.rs`의 변환을 옮겼다. `JsonEncoder`와 선택지 둘(`source`를 넣는가, `int8`을 텍스트로 쓰는가)을 더했다.
- `sink-postgres`, `apps/cdc`(`tap`), `experiments/kafka-contract`가 옮긴 자리의 코드를 쓴다.
- `scripts/check-deps.sh`: `verifier`가 의존하면 안 되는 것에 `cdc-json`을 넣었다.
- 스펙을 확정으로 표시했다. 계획 문서 10장의 미결정 세 건과 클라이언트 선정을 "결정됨"으로, 의존 규칙 2를 고쳤다.

### 스펙과 다르게 한 것

- **키의 컬럼 순서**: 스펙 3.2는 "스키마의 순서"라고 했으나 이름의 순서다. 형식 2의 JSON이 원래 객체의 멤버를 이름 순서로 쓰고 있었다(JSON 라이브러리의 기본 동작). 키의 바이트가 라이브러리의 설정에 달려 있으면 안 되므로 인코더가 직접 정렬한다. 워크스페이스의 다른 의존성이 그 라이브러리의 순서 보존 기능을 켜도 키는 같다. 스펙을 고쳤다.
- **개발용 Sink는 `Encoder`를 쓰지 않는다**: `jsonb` 열에는 바이트가 아니라 JSON 값을 넘긴다. 같은 변환 함수를 직접 부르고, `source` 없는 `Encoder`의 값이 그것과 같은 바이트임을 테스트로 고정했다. 스펙 3.7에 적었다.
- 스키마 버전을 레코드로 만드는 부분(스키마 토픽의 값)은 `Encoder`에 넣지 않았다. Step 3에서 쓰는 쪽을 만들 때 넣는다.

### 확인한 것

- 옮기기 전의 코드로 여덟 모양의 이벤트(식별자 `FULL`과 `DEFAULT`의 INSERT·UPDATE·DELETE, 키가 바뀌는 UPDATE, TRUNCATE)와 스키마 버전의 컬럼 목록을 바이트로 받아 두고, 옮긴 뒤의 테스트가 그 바이트와 비교한다(`the_stored_bytes_stay_the_same`).
- 새 단위 테스트: `source`의 내용과 키의 바이트, 키 컬럼의 순서, `int8`의 텍스트 표기(다른 정수 타입은 수로 남는다), 커밋 시각의 표기 다섯 값(1970년, 윤일, 1970년 이전 포함).
- `make check` 통과. `make sim` 5,000 시드 통과(조건 2).
- `make verifier-check`, 단축 `make verify`, `make faults` 통과. 결과 줄은 `notes/results-v0.6.md`.
- `experiments/kafka-contract`가 빌드된다.

### 실행하지 않은 것

- 전체 설정의 `make verify`(100만 행, 유휴 600초). 단축 설정으로 했다.
- `make kafka-contract`. 빌드만 확인했다. 바뀐 것은 변환 함수를 가져오는 자리뿐이다.
- `make smoke`, `make live`, 다른 PostgreSQL 버전.
- `int8_as_text`는 단위 테스트뿐이다. 이 선택지를 켜는 설정은 Step 3에서 생긴다.

### 실수

- 새 테스트의 기대값에서 위치의 표기를 잘못 계산했다(`0x1_0ACB_110`을 `1/ACB110`으로 읽었다. 실제는 `0/10ACB110`). 테스트가 실패해 알았다.
- `make check`의 끝에 `tail`을 붙이고 그 종료 코드를 `make check`의 것으로 읽어 "rc=0"이라고 한 번 잘못 봤다. 출력에 오류가 있어 바로 알았고, 종료 코드를 따로 받아 다시 실행했다.

## Step 3: Kafka Sink (완료 2026-12-20)

`crates/sink-kafka`를 만들고 `cdc`가 `CDC_SINK_URL`의 형태로 Sink를 고르게 했다. 파이프라인의 커밋 하나가 Kafka 트랜잭션 하나이고, 그 안에 이벤트와 새 스키마 버전과 위치 레코드가 함께 들어간다(조건 3, 11). `verifier`는 아직 Kafka를 읽지 않으므로 이 Step의 확인은 `make kafka-sink`가 한다.

### 한 것

- `crates/sink-kafka`(새로): `KafkaSink`(열기, 쓰기, 커밋, 되돌리기), 위치 레코드, 위치 토픽과 스키마 토픽의 읽기, 테이블 토픽 만들기, 파티션 계산, 오류 분류, `initialise`(초기화). 의존은 `cdc-core`와 `rdkafka`이고 인코더는 넘겨받는다.
- `cdc-core`의 `Encoder`: 스키마 버전을 레코드로 만드는 것(`schema`)과 다시 읽는 것(`schema_from`)을 더했다. `cdc-json`이 구현한다.
- `apps/cdc`: `KafkaConnector`(시작 상태, 양쪽 열기), `cdc setup sink`의 Kafka 경로, `cdc inspect [--last N]`, 환경 변수 여섯.
- `scripts/broker.sh`(임시 브로커), `scripts/kafka-sink.sh`와 `make kafka-sink`, 브로커가 필요한 계약 테스트 `crates/sink-kafka/tests/broker.rs`(주소를 주지 않으면 건너뛰고 `SKIPPED`를 출력한다. 스크립트는 건너뛴 것이 없는지 센다).
- `scripts/check-deps.sh`: 소스와 Sink가 엔진이나 다른 소스·Sink에 의존하지 않는다는 규칙을 검사에 넣었다. `sink-kafka`는 `cdc-json`에도 의존하지 않는다.

### 스펙에 더하거나 다르게 한 것

모두 스펙에 "Step 3에서 정한 것"으로 적었다.

- **파티션 계산**은 Kafka의 Java 클라이언트와 같은 규칙이다(`murmur2`). 스펙은 "Sink가 직접 계산한다"까지만 정했다. 같은 키를 쓰는 다른 생산자와 파티션이 맞도록 이 규칙을 골랐다.
- **위치 토픽과 스키마 토픽은 압축 토픽**이다. 스펙은 보존을 운영의 일로 두었으나, 브로커의 기본 보존 기간(7일)이면 위치 레코드와 스키마 버전이 지워진다. 그러면 Sink가 초기화되지 않은 것으로 보이므로 이 둘은 `setup`이 설정까지 정한다. 테이블 토픽의 보존은 여전히 정하지 않는다.
- **토픽 이름의 규칙과 접두어의 문자**를 정했다(3.1). 이름이 겹치는 두 테이블은 "시작하지 않는다"가 아니라 두 번째 테이블의 첫 이벤트에서 끝난다.
- **스키마 버전의 인코딩도 `Encoder`가 한다.** Step 2에서 미룬 것이다.
- **위치의 재비교와 보유자의 판정**을 Sink의 열기 안에 두었다(3.6). `Claim`(누구에게서 가져와도 되는가)이 `sink-postgres`와 `sink-kafka`에 같은 모양으로 두 번 있다. Step 4에서 `cdc-core`로 옮길 후보다.
- **커밋은 전달 확인을 세어서 기다린다.** 클라이언트의 `flush`는 쓰지 않는다. 전달에 실패한 레코드가 있으면 커밋하지 않고 그 레코드의 오류를 돌려준다.
- **위치를 읽는 방법**: 커밋된 끝에서 4건 앞부터 읽고, 없으면 8배씩 더 앞에서 읽는다. 읽을 때마다 소비자를 새로 만든다.
- 묶음 상한의 설정은 Step 4로 남겼다.

### 확인한 것

- 단위 테스트: `murmur2`가 Java 클라이언트의 테스트 값 여섯 개와 같다. 토픽 이름, 접두어, 위치 레코드의 형식, 설정 읽기.
- `make kafka-sink`(고친 뒤 두 번 연속 통과. 결과 줄은 `notes/results-v0.6.md`):
  - `contract`: 브로커에서 Sink를 파이프라인이 부르는 대로 부른 열 시나리오. 커밋된 것이 함께 읽힌다, 커밋되지 않은 것은 읽히지 않는다, 열기 전에 위치가 움직였으면 일시 오류, 쓰는 쪽은 하나, 제한 시간을 넘긴 트랜잭션은 일시 오류, 스키마 번호가 여는 사이에 이어진다, 파티션과 TRUNCATE, 초기화되지 않은 Sink, 너무 큰 레코드는 치명 오류, 한 토픽이 되는 두 테이블.
  - `setup`: 두 토픽이 압축 토픽이고 첫 위치가 슬롯의 위치다. 두 번째 `setup`은 아무것도 바꾸지 않는다. 초기화되지 않은 Sink, 점이 든 접두어, 응답하지 않는 브로커(5초 안에 포기)는 거부된다.
  - `events`: 세 테이블의 46건. 식별자 FULL은 키가 없고 파티션 0. 키 30개의 파티션이 브로커 배포판의 Java 생산자가 고른 파티션과 같다. 키가 바뀌는 UPDATE는 이전 키 아래의 한 건. 파티션 안의 순서. TRUNCATE는 세 파티션에 한 건씩. DDL 뒤의 이벤트는 버전 2를 가리키고 스키마 레코드는 한 번만 쓰인다.
  - `crash`: 네 중단 지점마다 종료 코드 86, 다음 실행이 이어 간다. 커밋 전의 두 지점에서는 그 이벤트가 읽히지 않고 커밋 뒤의 두 지점에서는 모두 읽힌다. 끝에 28건이고 같은 `(lsn, index)`가 한 파티션에서 두 번 읽히지 않는다. `mid-sink`에서 보낸 6건은 로그에 남아 있어 `read_uncommitted`로는 두 번 읽힌다(조건 11이 `read_committed`를 요구하는 이유).
  - `one`: 다른 파이프라인이 Sink를 연 뒤(같은 `transactional.id`의 생산자와 위치 레코드의 이름) 기존 파이프라인은 다음 커밋에서, 유휴 중에는 다음 유휴 전진에서, 다른 이유로 재시작하면 Sink의 상태를 읽을 때 `superseded`로 끝난다. 다시 시작하지 않고 위치 레코드를 쓰지 않는다. 세 번째 경우에 자기 생산자를 열지 않는다(로그에 Sink 호출의 실패가 없다).
- `make check` 통과(의존 규칙 포함). `make sim` 5,000 시드 통과.
- PostgreSQL Sink의 회귀: `make verifier-check`, 단축 `make verify`, `make faults` 통과.

### 실행하지 않은 것

- `verifier`에 의한 대조. Kafka에 쓴 이벤트가 소스의 변경과 건별로 같은지는 Step 5에서 확인한다. 이 Step의 `events`는 건수, 키, 파티션, 순서, 가리키는 버전만 본다.
- 부하와 고장 주입(브로커 재시작, 네트워크 고장, 긴 실행). Step 6이다.
- 파티션이 여러 개인 브로커 여러 대, 복제 수 2 이상. 브로커는 한 대다.
- 지연과 처리량의 측정(Step 7). 한 번의 `cdc --once`가 약 2–3초 걸리는 것을 보았을 뿐이다(생산자의 초기화와 위치 읽기).
- 전체 설정의 `make verify`, `make smoke`, `make live`, 다른 PostgreSQL 버전, `make kafka-contract`(빌드만 확인).
- CI에서의 `rdkafka` 빌드는 이 커밋의 CI 실행이 처음이다.

### 알게 된 것 (뒤의 Step에서 다룬다)

- 위치 레코드를 읽는 소비자가 `group.id`를 가지므로 브로커가 `__consumer_offsets`를 만든다. 오프셋을 커밋하지는 않는다.
- 새 브로커에서 첫 `init_transactions`가 "Coordinator load in progress"로 한 번 다시 시도한다(경고 로그).
- 레코드 하나의 상한은 브로커의 기본값으로 약 1 MB다. 넘으면 치명 오류로 끝난다. 큰 행의 처리는 정하지 않았다.
- Sink의 커밋은 위치 레코드를 읽지 않고 쓴다. 같은 `transactional.id`의 생산자를 열지 않은 채 위치 레코드만 바꾼 쓰기는 다음 커밋이 덮어쓴다. 파이프라인의 열기는 항상 생산자를 먼저 열어 이전 생산자를 막으므로 실제 인수에서는 생기지 않는다. 운영 도구가 위치 레코드를 직접 고치는 경우에는 파이프라인을 먼저 멈춰야 한다.

### 실수

- `make kafka-sink`의 `one`을 처음에 실제 인수와 다르게 만들었다: 생산자를 열지 않고 위치 레코드의 이름만 바꾼 뒤 재시작을 시켰다. 소스가 15초 주기로 쓰는 레코드 때문에 유휴 전진이 일어나 기존 파이프라인이 자기 이름으로 레코드를 다시 썼고, 검사가 두 번 연속 같은 자리에서 실패했다(결과 기록에 있다). 실제 인수와 같게 고치고, 소스의 WAL이 멈춘 뒤에 시작하게 했다.
- 같은 검사에서 위치 레코드를 복사해 쓰는 동안 파이프라인이 유휴 전진으로 위치를 옮겨, 복사한 레코드가 위치를 뒤로 돌렸다. 다음 실행이 "슬롯이 Sink의 체크포인트보다 앞선다"로 거부해 알았다. 복사하는 동안 파이프라인을 멈춰 둔다.
- 스크립트의 `sed`에서 대괄호 안의 `\t`가 macOS에서 탭이 아니어서 이벤트의 키를 하나도 뽑지 못했다. `awk`로 바꿨다.
- 계약 테스트에서 위치를 문자열로 비교했고(자릿수가 다르면 순서가 틀린다), 쓰이지 않는 대입이 lint에 걸렸다. 고쳤다.
- 손으로 한 시험의 SQL에 없는 컬럼 이름을 썼다.

## Step 4: Sink 인터페이스 점검과 묶음 상한의 설정화 (완료 2026-12-20)

구현이 둘이 된 뒤에 Sink 인터페이스를 다시 읽었다. 메서드는 그대로 두고, 두 구현에 겹쳐 있던 규칙을 한 곳으로 옮겼다. 묶음 상한은 엔진에 주는 값이 되었다. 시뮬레이션은 Kafka와 같은 방식의 Sink를 다루게 되었다(조건 2).

### 한 것

- `cdc_engine::Settings { batch_rows }`: 엔진의 상수 1,000을 `supervisor::run`에 주는 값으로 바꿨다. `cdc`는 `CDC_BATCH_ROWS`로 받는다(기본 1000, 0은 거부). 상한의 뜻과 엔진의 나머지 동작은 그대로다.
- `cdc_core::Claim`: "Sink를 누구에게서 가져와도 되는가"의 규칙과 `superseded` 오류의 문장. `sink-postgres`와 `sink-kafka`에 따로 있던 타입, `PgConnector`·`KafkaConnector`·`FakeConnector`에 따로 있던 같은 절차를 대신한다.
- `cdc-testkit`: 메모리 Sink의 세 번째 방식 `TransactionalLog`(이벤트와 위치를 함께 저장하고, 다시 온 이벤트를 또 저장한다)와 위반 `Twice`. 시뮬레이션은 시드마다 세 방식 가운데 하나, 묶음 상한 다섯 값 가운데 하나를 쓴다.
- `apps/cdc`: 두 Connector가 소스에 대해 하는 같은 일을 함수 셋으로 모았다.
- `scripts/kafka-sink.sh`: `batch` 항목. `make kafka-sink`는 여섯 항목이다.
- `cdc_core::Sink`와 `Connector`의 설명을 구현 둘에 맞게 고쳤다(S4, `open`).

### 점검의 결론

스펙 3.12에 적었다. 요약하면 다음과 같다.

- 메서드를 더하거나 바꿀 필요가 없었다.
- 두 Sink에 각각 남은 것은 "열 때의 위치보다 앞선 트랜잭션은 쓰지 않는다"다. 엔진으로 옮기면 엔진의 동작이 달라지므로 이 Phase에서는 옮기지 않았다.

### 확인한 것

- **규칙을 어긴 Sink가 잡히는가**(스펙 3.11의 질문): 그대로는 잡히지 않았다. 검사기가 내용이 같은 중복을 허용하기 때문이다. `TransactionalLog` 방식과 `Twice`를 넣은 뒤, 규칙 둘(연 뒤의 위치 비교, 앞선 트랜잭션 건너뛰기)을 모두 뺀 Sink는 300 시드 가운데 7개에서 잡힌다. 테스트 `a_sink_that_does_not_compare_its_position_is_caught`가 이것을 고정한다(3개 이상이면 통과). 처음에는 4개였고, 이 테스트에서만 "포기한 커밋"의 빈도를 높여 7개가 되었다.
- 규칙을 지키는 Sink는 `make sim` 5,000 시드를 통과한다. 세 방식과 다섯 상한이 모두 나오는지는 `scenarios_cover_every_sink_and_every_disruption`이 본다.
- 규칙 둘 가운데 하나만 남긴 Sink도 5,000 시드를 통과했다. 이 확인은 코드를 잠시 고쳐서 한 것이고 저장소에 남기지 않았다.
- 묶음 상한: 테스트 `the_batch_limit_closes_a_commit_at_a_transaction_boundary`가 세 방식과 상한 1, 30, 1,000에서 본다. 커밋은 소스 트랜잭션을 나누지 않고, 마지막 트랜잭션을 빼면 상한보다 적은 행을 담는다. 상한 1이면 소스 트랜잭션마다 커밋 하나다.
- `make kafka-sink`의 `batch`: 기다리던 소스 트랜잭션 40개(각 25행)가 `CDC_BATCH_ROWS=1`에서 Kafka 트랜잭션 40개, 기본값에서 1개였다. 이벤트 4,000건이 읽히고 중복이 없다.
- `make check`, `make kafka-sink`(여섯 항목), `make verifier-check`, 단축 `make verify`, `make faults` 통과. 결과 줄은 `notes/results-v0.6.md`.
- `experiments/kafka-contract`가 빌드된다.

### 실행하지 않은 것

- Kafka에 맞는 묶음 상한의 값. Step 7의 측정으로 정한다. 지금은 두 Sink 모두 1,000이다.
- 전체 설정의 `make verify`, `make smoke`, `make live`, 다른 PostgreSQL 버전, `make kafka-contract`.
- 묶음의 나이 제한(50 ms)과 메일박스 크기(1,024)는 상수로 남았다.

### 실수

- 묶음 상한의 테스트를 처음에 "상한이 없으면 커밋이 더 커진다"로 썼다. 느린 Sink에서는 묶음이 50 ms의 나이 제한으로 먼저 닫히므로 상한 1,000과 무제한의 결과가 같았고 테스트가 실패했다. 상한이 실제로 보장하는 성질을 검사하도록 바꿨다.
- 규칙을 어긴 Sink의 테스트에서 기준을 "300 시드 가운데 5개 이상"으로 잡았는데 처음 결과가 4개여서 실패했다. 빈도를 높이고 기준을 3개로 낮췄다.

## Step 5: `verifier`가 Kafka에서 읽는다 (완료 2026-12-20)

`verifier`가 Kafka Sink를 직접 읽게 되었다. 완료 조건 4, 5, 6, 9, 10, 13을 `make kafka-sink`의 새 항목 셋(`multi`, `load`, `damage`)이 확인한다. 조건 6의 "고장 주입 뒤에도"는 Step 6의 몫이다.

### 한 것

- `verifier kafka`(`apps/verifier/src/kafka.rs`): `VERIFIER_KAFKA_URL`의 Sink를 `read_committed`로 끝까지 읽어 Kafka에서만 생길 수 있는 문제를 검사하고, `VERIFIER_SINK_URL`의 데이터베이스에 `row_events`, `row_schemas`, `row_checkpoint` 모양의 사본을 만든다. 결과는 `kafka …` 한 줄이다. 기존의 네 검사는 고치지 않았고 그 사본을 읽는다.
- 검사 항목(결과 줄의 필드): `duplicated`, `misordered`, `misplaced`, `split`, `truncate_copies`, `malformed`, `ahead`, `position_back`, `schema_twice`, `changed`, `unknown_topics`. 뜻은 스펙 3.9와 파일 머리의 설명에 있다.
- 파이프라인의 코드를 쓰지 않는다. 토픽 이름의 규칙, 키의 파티션(Kafka Java 클라이언트의 murmur2), 레코드의 모양을 스펙에서 다시 구현했다. rdkafka만 새 의존성이다.
- `apps/verifier/examples/kafka_put.rs`: 파이프라인을 거치지 않고 레코드를 쓰는 도구. 손상 검출의 검사에만 쓴다(커밋, 중단한 트랜잭션, 열어 둔 트랜잭션).
- `scripts/kafka-sink.sh`: `multi`(조건 10), `load`(조건 4, 5, 6, 9. 파티션 1개와 3개), `damage`(조건 13). `crash` 항목은 `verifier`가 열린 트랜잭션을 거부하는지도 본다. `make kafka-sink`는 아홉 항목, 약 10분이다.

### 스펙에 더하거나 다르게 한 것

스펙 3.9의 "Step 5에서 정한 것"에 적었다. 다른 점은 둘이다.

- 사본의 위치: 작업용 DB가 아니라 `VERIFIER_SINK_URL`의 데이터베이스다. 네 검사가 그 연결에서 `public.row_events` 등의 이름으로 읽으므로, 이렇게 해야 검사의 SQL과 연결을 그대로 둘 수 있다. 실제 PostgreSQL Sink를 덮어쓰지 않도록 표식 표(`verifier_kafka_copy`)가 없는 `row_events`가 있으면 쓰지 않고 끝난다.
- 손상 검출의 위치: `verifier-check`가 아니라 `make kafka-sink`의 `damage`다.

### 확인한 것

- `multi`: 26개 타입 열의 값, 식별자 세 종류에 걸친 트랜잭션의 순서와 키, TRUNCATE(이벤트 3건이 파티션 3개에 각각 하나씩, 레코드 27개와 이벤트 21건)가 PostgreSQL Sink의 `multi`와 같은 결과다. `state`, `events`, `schemas` 차이 0.
- `load`: 시드 1의 부하(DDL 55개, 준비된 트랜잭션 포함)를 파티션 1개와 3개에서 실행했다. 이벤트 186,851건과 186,807건, 스키마 버전 71개. Kafka 검사의 모든 항목이 0이고 `state`, `events`, `journal`, `schemas`의 차이가 0이다. 파티션 3개의 실행에서 세 파티션이 모두 쓰였는지 스크립트가 확인한다.
- `damage`: 손상 10가지를 하나씩 더해 가며 각각 해당 항목으로 보고되는지 본다. 파티션 안의 중복, 다른 파티션의 레코드, 뒤바뀐 순서, 이벤트의 것이 아닌 키, 한 파티션에만 있는 TRUNCATE, 커밋되지 않은 다른 내용의 사본, 열린 트랜잭션(종료 코드 2), 두 번 기록된 스키마 버전, 위치보다 뒤의 이벤트, 뒤로 간 위치.
- `crash`: 중단 지점 `mid-sink` 직후 `verifier kafka`가 종료 코드 2("a transaction is open")로 끝난다. 다음 실행 뒤에는 읽히고, 커밋되지 않은 레코드 7개를 센다(`uncommitted=7`).
- P8: `verifier`가 rdkafka에 의존한 뒤 `scripts/check-deps.sh`가 통과한다.
- `make check`, `make sim`(5,000 시드), `make verifier-check`, 단축 `make verify`, `make faults` 통과. 결과 줄은 `notes/results-v0.6.md`.

### 실행하지 않은 것

- Kafka 경로의 고장 주입 뒤의 검사(Step 6). `changed`(S4)는 손상 검출의 한 경우와 `crash`의 재전송(내용이 같음)으로만 실행되었다.
- 전체 설정의 `make verify`, `make smoke`, `make live`, 다른 PostgreSQL 버전, 브로커 여러 대, `make kafka-contract`.
- CI는 Kafka 경로를 실행하지 않는다(Step 8). `verifier`의 rdkafka 빌드는 CI의 `check`가 한다.

### 알게 된 것 (한계)

- `verifier kafka`는 토픽 하나의 레코드를 모두 메모리에 올린다. 부하의 18만 건에서는 문제가 없었으나 100만 행 트랜잭션(Step 6)에서는 메모리 사용량을 확인해야 한다.
- 토픽마다 소비자를 새로 만들어 읽으므로 작은 Sink에서도 약 6초가 걸린다.
- `misplaced`는 토픽의 지금 파티션 수로 계산한다. 쓴 뒤에 파티션을 늘린 토픽은 손상으로 보고된다.
- 압축(compaction)이 지운 위치 레코드는 `position_back`의 비교에 들어가지 않는다.

### 실수

- `multi`를 옮기면서 표 `other`를 만드는 줄을 빠뜨려 첫 실행이 SQL 오류로 끝났다.
- `multi`의 기대 개수를 계산 없이 적었다(22건/28개. 실제는 21건/27개).
- `damage`에서 다른 파티션에 넣은 레코드가 그 파티션의 순서도 어긴다는 것을 기대값에 넣지 않았다. 보고가 옳았고 기대값을 고쳤다.
- `crash`의 `uncommitted` 기대값을 처음에 7로 옳게 적었다가, 확인하지 않고 6으로 바꿨다. 그 상태로 전체 실행을 시작해 `make kafka-sink`가 실패했다. 중단된 커밋은 두 테이블의 레코드 7개(6개와 1개)다. 고친 뒤 전체 실행이 통과했다.

## Step 6: Kafka 경로의 고장 주입 (완료 2026-12-21)

`make kafka-faults`가 생겼다. 부하가 계속되는 동안 고장을 일으키고, 끝에 `verifier`가 Kafka를 읽어 3.9의 검사와 네 비교를 한다. 완료 조건 7, 8, 12와 조건 6의 "고장 주입 뒤에도", 부하 아래에서의 조건 11을 확인한다. 파이프라인과 Sink의 코드는 고치지 않았다.

### 한 것

- `scripts/kafka-faults.sh`와 `make kafka-faults`(포트 55461–55467, 약 20분). 항목은 `crash`, `servers`, `down`, `net`, `two`, `big`이다. 구성과 각 고장의 내용은 스펙 3.10의 "Step 6에서 정한 것"에 있다.
- `verifier kafka`가 토픽의 레코드를 모으지 않고 읽는 대로 검사하고 사본에 보낸다(Step 5에서 적은 메모리 한계를 없앴다). 검사의 내용은 같다.
- `verifier kafka position`: 위치 토픽의 끝만 읽어 `position lsn=… generation=… owner=…` 한 줄을 낸다. 스크립트가 파이프라인이 따라잡았는지 볼 때 쓴다.

### 확인한 것

두 번의 전체 실행이 모두 통과했다. 아래 수치는 첫 번째 것이다.

- **조건 12**: 부하 28회(트랜잭션 15,430개) 동안 파이프라인이 16번 다시 시작했다. 끝에 이벤트 1,116,459건, 토픽 230개(파티션 686개)에서 Kafka 검사의 모든 항목이 0이고 `state`, `events`, `journal`, `schemas`의 차이가 0이다.
- **조건 7(I5)**: 네 지점과 신호로 강제 종료한 뒤 누락이 없다(`events`의 `missing=0`, `journal`의 `missing=0`).
- **조건 6(I4)**: 고장 뒤에도 `read_committed`에서 중복이 없다(`duplicated=0`). 커밋되지 않은 레코드는 22개(두 번째 실행 394개)가 로그에 남았고 내용이 처음과 같다(`changed=0`).
- **조건 8(I6)**: 브로커를 40초 멈춘 채 들어온 100만 행 트랜잭션에서 최대 RSS 87 MB(정지 동안 86 MB). 파이프라인은 두 번 다시 시작했고, 트랜잭션 뒤 71초에 저장이 끝났다. 상한은 200 MB로 두었다.
- **조건 11**: 멈춰 있던 첫 파이프라인이 깨어난 뒤 `superseded`로 끝났고(종료 코드 1) 두 번째가 이어 갔다. 이벤트가 두 번 커밋되지 않았다.
- 브로커의 정상 재시작과 강제 종료에서는 파이프라인이 다시 시작하지 않았다(0회). 클라이언트가 다시 연결해 이어 갔다. 60초 차단에서는 3–4번 다시 시작했다.
- 원본이 다시 시작할 때 열려 있던 트랜잭션의 이벤트는 Kafka에 없다.
- `make check`, `make sim`, `make kafka-sink`(아홉 항목), `make verifier-check` 통과.

### 실행하지 않은 것

- 단축 `make verify`와 `make faults`는 이 Step에서 로컬로 실행하지 않았다. 파이프라인과 PostgreSQL Sink의 코드가 Step 5의 커밋과 같기 때문이다. CI가 실행한다.
- 브로커 여러 대, 디스크가 가득 찬 브로커, 트랜잭션 시간 제한(기본 15분)을 넘기는 정지. 브로커의 강제 종료는 컨테이너 안의 프로세스만 죽이므로 운영체제의 캐시에 있던 것은 남는다. 전원이 끊기는 경우와 같지 않다.
- 다른 PostgreSQL 버전, `make kafka-contract`.
- CI는 `make kafka-faults`를 실행하지 않는다(Step 8).

### 알게 된 것

- 슬롯을 쥔 파이프라인이 있으면 두 번째 `cdc`는 시작 검사에서 끝나므로 Kafka Sink에 닿지 않는다. 한 명 보장(S6)이 실제로 쓰이는 경우는 첫 파이프라인이 슬롯 연결을 잃은 뒤다.
- 최대 RSS 87 MB는 개발용 Sink의 같은 검사(13 MB)보다 크다. 클라이언트의 보내기 대기열(32 MB)이 차는 것이 주된 차이로 보이나, 구성 요소별로 재지는 않았다. Step 7의 측정에서 `CDC_KAFKA_QUEUE_KBYTES`를 바꿔 본다.

### 실수

- `two`를 처음에 "두 번째 `cdc`를 시작하면 첫 번째가 밀려난다"로 썼다. 시작 검사가 슬롯을 먼저 본다는 것을 확인하지 않았고, 첫 전체 실행이 14분 뒤 그 항목에서 실패했다.
- `big`을 처음에 "트랜잭션을 넣고 3초 뒤 브로커를 멈춘다"로 썼다. 10만 행은 그 전에 지나갈 수 있어 정지와 겹친다는 보장이 없었다. 브로커를 먼저 멈추고 트랜잭션을 넣도록 바꿨다.

## Step 7: Kafka 경로의 측정 (완료 2026-12-21)

Kafka 경로의 지연, 유휴 비용, 적재 처리량을 재고 개발용 Sink와 비교했다(조건 14). 결과와 해석은 `notes/measurement.md`의 "Kafka 경로" 절에 있다. 파이프라인과 Sink의 코드는 고치지 않았다.

### 한 것

- `scripts/kafka-bench.sh`와 `make kafka-bench`(포트 55468, 55469, 55481–55483). `BATCHES`의 값마다 새 원본과 새 Sink에서 적재를 잰다.
- `apps/verifier/examples/kafka_bench.rs`: 지연을 한 시계로 재는 도구(`latency`)와, 위치 레코드가 어떤 위치에 이른 시각을 내는 도구(`until`).
- 같은 크기로 `make bench`를 실행해 비교 값을 얻었다.

### 결정

- **Kafka의 묶음 상한 기본값은 1,000이다**(개발용 Sink와 같다). 상한 1에서 초당 305건, 100에서 약 2만 건, 1,000에서 약 10만 건이고, 10,000과 100,000에서는 총 시간의 차이가 시작 비용의 편차 안이었다. 코드는 바꾸지 않았다.
- Step 6에서 본 최대 RSS 87 MB는 클라이언트의 보내기 대기열이 원인이다. `CDC_KAFKA_QUEUE_KBYTES=4096`에서 같은 검사가 27 MB였다. 기본값 32768은 그대로 둔다. `make kafka-faults`의 상한 200 MB도 그대로다.

### 확인한 것

- 지연 p50 / p95 / 최대 11.5 / 16.8 / 28.1 ms(원본의 COMMIT 응답부터 `read_committed` 소비자가 받을 때까지).
- 단일 행 트랜잭션 10만 건 2.59초(시작 1.61초 포함), 100만 행 트랜잭션 5.55초(초당 약 18만 행). 같은 크기의 개발용 Sink는 1.68초와 13.21초다.
- 측정 뒤 `verifier kafka`와 `verifier state`가 구성마다 통과했다.
- `make check` 통과.

### 실행하지 않은 것

- 반복 측정. 각 구성은 한 번이다.
- 왕복 지연을 준 측정, 브로커 여러 대와 복제, 키가 있는 테이블과 여러 파티션에서의 처리량, 큰 이벤트.
- 묶음 상한 1,000 위에서 처리량이 늘지 않는 이유의 확인(나이 제한 50 ms로 추정).
- 유휴 중 원본의 WAL 313,880바이트의 원인 확인.
- `make sim`, `make kafka-sink`, `make kafka-faults`의 전체 실행, `make verify`, `make faults`. 이 Step은 측정 스크립트와 도구, 문서만 더했다. CI가 네 작업을 실행한다.

### 실수

- 스크립트의 변수 이름 `tool`이 `scripts/broker.sh`의 함수 `kafka`가 쓰는 전역 변수와 같아, 브로커를 시작한 뒤 값이 `topics`로 바뀌었다. 측정 도구 대신 없는 명령이 실행됐고 오류 출력을 버리고 있어서, 첫 시험 실행은 음수의 시간을 결과로 냈다. 변수 이름을 바꾸고, 도구의 오류를 남기고, 도구가 시각을 내지 않으면 실패하게 했다.
- `sed`의 `\t`를 탭으로 썼다(macOS의 `sed`에서는 탭이 아니다). Step 3에서 한 번 한 실수다. `awk`로 바꿨다.

## Step 8: CI, README, `CLAUDE.md` (2026-12-21)

CI가 Kafka 경로를 실행한다(조건 15). 문서를 Phase가 끝난 상태에 맞췄다.

### 한 것

- `.github/workflows/ci.yml`: 작업 둘을 더했다. `kafka-sink`는 `make kafka-sink`, `kafka-faults`는 `make kafka-faults BIG_ROWS=100000`이다. 실패하면 로그 디렉터리를 아티팩트로 남긴다. 작업은 여섯이 되었다.
- `README.md`: 첫 문단, Kafka Sink의 처리 규칙과 한계, CI가 실행하는 것.
- `CLAUDE.md`: Phase 6이 끝난 상태, CI의 작업 여섯.
- `notes/v0.6-spec.md`의 상태, `notes/pg-row-dev-plan-spec.md`의 Phase 6 제목.

### 정한 것

- CI의 `kafka-faults`는 큰 트랜잭션을 10만 행으로 줄인다. `verify` 작업이 `BIG_ROWS=100000`을 쓰는 것과 같은 이유(러너의 시간)다. 100만 행은 로컬의 `make kafka-faults`가 확인한다.
- `make kafka-bench`와 `make kafka-contract`는 CI에 넣지 않는다. 측정은 러너에서 의미가 없고, 실험은 이 Phase의 코드를 쓰지 않는다.

### 확인한 것, 실행하지 않은 것

- **조건 15**: 커밋 `de6fd81`의 CI 실행 50706118130에서 여섯 작업이 모두 통과했다. `kafka-sink`는 14분, `kafka-faults`는 18분이 걸렸다.
- **PostgreSQL 버전별 실행**: 15, 16, 18, 19에서 `verifier-check`, 줄인 `verify`, `faults`가 통과했다. 이 실행은 PostgreSQL Sink의 경로다.
- 실행하지 않은 것: 17의 버전별 실행(이 Phase의 모든 로컬 실행과 CI가 17이다). Kafka 경로(`make kafka-sink`, `make kafka-faults`)는 17에서만 실행했다. `make smoke`, `make live`, 전체 설정의 `make verify`, `make kafka-contract`.

### 실수

- `make versions`의 첫 실행이 15 뒤에 "no image"로 끝났다. 레지스트리에서 이미지를 받지 못하면 로컬에 이미지가 있어도 실패하는 스크립트였다. 로컬의 이미지를 쓰도록 고치고 16, 18, 19를 다시 실행했다.

## Phase 6의 완료 조건

| # | 조건 | 확인 |
|---:|---|---|
| 1 | 개발용 Sink의 동작이 그대로다 | Step 2. 각 Step의 `make verify`, `make faults`, CI |
| 2 | 시뮬레이션 통과 | Step 4. `make sim`, CI의 `sim` |
| 3 | S1–S6이 실제 브로커에서 성립 | Step 3. `make kafka-sink`의 `contract` |
| 4, 5, 6 | Kafka 경로의 I1–I4 | Step 5의 `load`(파티션 1개와 3개), Step 6의 고장 주입 뒤 |
| 7 | I5 | Step 6의 `crash` |
| 8 | I6 | Step 6의 `big`: 100만 행, 최대 RSS 87 MB |
| 9 | 스키마 변경 | Step 5의 `load`, Step 6 |
| 10 | 식별자와 TRUNCATE | Step 5의 `multi` |
| 11 | 한 명 보장 | Step 3의 `one`, Step 6의 `two` |
| 12 | 고장 주입 | Step 6. `make kafka-faults` |
| 13 | `verifier`가 손상을 검출 | Step 5의 `damage` |
| 14 | 측정 | Step 7. `measurement.md` |
| 15 | CI가 Kafka 경로를 실행 | Step 8 |

## CI의 `kafka-faults` 실패와 Kafka Sink의 결함 (2026-12-21)

PR #8을 만든 커밋 `070e296`의 두 CI 실행 가운데 하나에서 `kafka-faults`의 `big`이 실패했다("the pipeline ended"). 검사 스크립트가 아니라 `sink-kafka`의 결함이었다.

- **본 것**: 브로커가 멈춘 동안 파이프라인이 "the sink did not answer `commit` within 30 s"로 다시 시작했고, 5초 뒤 `asking for the end of a partition: … UnknownPartition (Local: Unknown partition)`로 프로세스가 끝났다. 브로커가 풀린 시각과 겹친다.
- **원인**: 다시 시작한 파이프라인은 위치 토픽의 파티션 목록을 브로커에서 받은 뒤 각 파티션의 끝을 묻는다. 브로커가 막 응답을 시작한 때에는 클라이언트가 그 파티션의 리더를 아직 모를 수 있고, 그때 클라이언트는 지역 오류 "Unknown partition"을 낸다. `sink-kafka`는 이 코드를 "같은 요청은 늘 같은 식으로 실패한다"로 분류해 재시도 없이 끝났다.
- **고친 것**: 브로커가 방금 알려 준 파티션에 대한 질문에서는 이 오류를 일시 오류로 본다(`failed_for_listed`, `crates/sink-kafka/src/reader.rs`의 끝을 묻는 자리). 다른 자리의 분류는 그대로다. 단위 테스트 하나를 더했다.
- **확인한 것**: `make check`, `make kafka-sink`, `ONLY=big BIG_ROWS=100000 make kafka-faults` 3회 통과. CI의 결과는 `notes/results-v0.6.md`.
- **확인하지 못한 것**: 이 실패를 로컬에서 재현하지 못했다. Step 6과 7의 로컬 실행 여섯 번과 CI의 다른 두 실행은 고치기 전의 코드로 통과했다. 다시 시작한 시각이 브로커가 풀리는 시각과 겹쳐야 하기 때문으로 본다. 원인은 로그의 두 줄에서 추론한 것이고, 고친 뒤 없어졌는지는 실행이 쌓여야 안다.
- **의미**: 브로커가 잠시 답하지 않다가 돌아오는 것은 운영에서 흔한 일이다. 그때 파이프라인이 끝나 버리는 것은 조건 12가 막으려던 결함이며, 로컬의 두 번의 전체 실행은 이것을 드러내지 못했다. 영구 오류로 분류한 다른 코드들(`permanent`)이 지역 오류일 때도 옳은지는 점검하지 않았다. Phase 9(브로커 여러 대, 리더 교체)에서 다시 본다.
