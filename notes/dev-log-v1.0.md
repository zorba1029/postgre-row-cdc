# v1.0(Phase 10) 개발 기록

명세는 `v1.0-spec.md`다. 끝낸 Step마다 한 것, 명세와 달라진 것, 확인한 것, 실행하지 않은 것, 실수를 적는다. 결과 줄은 `results-v1.0.md`에 있다.

## Step 1: 스펙 확정, 선행 확인 (2026-12-27)

### 한 것

- `notes/v1.0-spec.md`. 이름은 `pg-row-cdc`, 라이선스는 아직 부여하지 않기로 소유자가 정했다. 나머지 결정은 제안대로다.
- 작업 장비를 맥북에서 맥미니로 옮겼다. 실험실의 컨테이너를 새로 만들었다.
- 저장소의 비밀 검색과 푸시 보호를 켰다.
- 선행 확인 다섯(`v1.0-spec.md` 8.1). 레코드의 원문은 `experiments/v10-precheck/`에 있다.

### 선행 확인이 바꾼 설계

- 이벤트에 행의 LSN을 더한다. 커밋의 LSN만 쓰면 `lsn`으로 순서를 가리는 소비자가 한 트랜잭션 안의 뒤 변경을 버릴 수 있다.
- 스냅샷의 표식을 `<접두사>.snapshots`에 시도마다 다른 키로 남긴다.
- 헤더에 `schema_version`을 더한다.

### 실행하지 않은 것

- 이 장비에서 `make faults`, `make kafka-faults`, `make kafka-cluster`, `make snapshot`, `make ops`, `make verify`를 아직 돌리지 않았다. 코드는 CI가 통과한 `cfa3bab`과 같다.
- Debezium의 레코드는 PostgreSQL 17에서만 봤다. `NOTHING` 테이블의 UPDATE와 DELETE는 만들지 않았다(서버가 거부한다).

## Step 2: 이름과 README (2026-12-27)

- README의 제목을 `pg-row-cdc`로 바꾸고, 사용 허락이 없다는 절을 더했다. 단계의 수가 Phase 7에서 멈춰 있던 첫 문단과 표를 고쳤다.
- 저장소, 로컬 디렉터리, 컨테이너와 Compose 프로젝트의 이름은 그대로다. `Cargo.toml`의 버전은 Step 9에서 올린다.

## Step 3: 삭제 표식, 지정한 키 (2026-12-27)

### 한 것

- `cdc_core::Encoder::encode`가 레코드의 목록을 돌려준다. 값이 없는 레코드(삭제 표식)를 허용하고, `sink-kafka`는 한 이벤트의 레코드를 같은 Kafka 트랜잭션으로 쓴다. 둘째 레코드부터 헤더 `part`가 있다.
- 설정 둘. `sink.kafka.tombstones`(`CDC_KAFKA_TOMBSTONES`, 기본 0), `sink.kafka.keys`(`CDC_KAFKA_KEYS=스키마.테이블=컬럼+컬럼,…`). 지정한 키는 레코드의 키만 정한다. 값의 `"key"`는 식별자를 뜻하므로 `null` 그대로다.
- **지정한 키는 바꿀 수 없다.** 위치 레코드에 `keys`를 적고, Sink가 이미 이벤트를 가진 테이블의 키가 달라지면(없던 것을 더하는 경우도) 시작을 거부한다. 스펙에는 없던 규칙이다. 허용하면 한 행의 변경이 두 파티션으로 갈라진다(I3). 지정한 키가 없으면 위치 레코드의 바이트는 v0.9와 같다.
- `verifier kafka`: 결과 필드 `tombstones`, 손상의 종류 `tombstone_missing`, `tombstone_stray`. 표식은 같은 파티션에서 그 DELETE의 바로 다음 레코드여야 한다. 표식의 누락은 `VERIFIER_KAFKA_TOMBSTONES=1`일 때만 센다(설정이 꺼진 Sink에서는 정상이다). 지정한 키는 위치 레코드에서 읽고, 키의 값은 이벤트의 행에서 따로 계산한다.
- `make kafka-sink`의 부분 `tombstones`, 계약 시험 하나. CI가 `v1.*` 브랜치에서도 돈다.

### 확인한 것

조건 2(기본 형식의 바이트): 고정된 기대값의 단위 테스트가 바뀌지 않고 통과한다. 조건 1은 이 장비에서 `make check`, `make sim` 20,000 시드, `make kafka-sink`의 모든 부분까지다. 나머지는 CI에서 본다.

### 남는 것

- 지정한 컬럼이 행마다 유일한지 확인하지 않는다.
- `FULL`인 테이블의 식별자가 `DEFAULT`로 바뀌면 그때부터 키는 식별자를 따른다. 지정한 컬럼과 다르면 한 행의 키가 바뀐다.

## Step 4: Debezium 형식 (2026-12-27)

### 한 것

- 크레이트 `cdc-debezium`: `cdc-core`에만 의존하는 인코더. 스키마 버전과 스냅샷의 표식은 넘겨받은 기존 인코더가 쓴다.
- 행의 LSN을 이벤트에 더했다(`RowEvent.lsn`). 기본 형식의 레코드에는 나타나지 않는다.
- 설정 `sink.kafka.format`. 위치 레코드에 `format`을 적으며, 기본 형식이면 적지 않는다(위치 레코드의 바이트가 v0.9와 같다). `cdc status`에 `format=`.
- 스냅샷의 표식은 `<접두사>.snapshots`에 `<OID>/<LSN>/<순번>`을 키로 쓴다. 진행 상태를 읽는 쪽은 숫자만으로 된 키만 읽는다.
- `experiments/debezium-compare/records.sh`, `records.py`: 한 원본을 Debezium과 `cdc`가 함께 읽고 레코드를 하나씩 비교한다. 약 50초. CI에는 넣지 않았다(이미지가 크다).
- `make kafka-sink`의 부분 `format`(조건 5와 표식).
- `operations.md` 10장: 설정, 타입의 표, 다른 점의 목록.

### 비교가 고친 것

선행 확인의 레코드에 없던 타입과 경우를 비교에 더했고, 인코더의 다음 규칙이 틀린 것으로 나왔다.

- `bit(n)`, `varbit`: 끝의 0 바이트를 쓰지 않는다. `varbit(1)`은 불리언이 아니라 바이트다.
- `timetz`의 `24:00:00+00`은 `24:00:00Z`다.
- enum 배열은 JSON 배열이다.
- 오지 않은 TOAST 값의 표현이 원소의 타입에 따라 다르다. `FULL`인 테이블에서는 이전 행의 값을 쓴다.

허용한 차이가 스펙 8.1의 목록보다 늘었다: Debezium이 컬럼을 빼거나 null로 쓰는 타입을 더 찾았다. 값을 잃는 쪽을 따라 하지 않고 서버의 값을 싣는다. `box`는 유일하게 Debezium이 값을 제대로 싣는데 다르게 쓰는 타입이다.

### 확인한 것

- 조건 3: 테이블 9, 레코드 59개, 목록에 없는 차이 0.
- 조건 5: 기본 형식의 Sink를 `debezium`으로 여는 시도 셋(파이프라인, `setup sink`, `snapshot`)이 거부되고 위치 레코드와 토픽이 그대로다. 반대 방향은 파이프라인만 확인했다.

### 실행하지 않은 것

- 비교는 PostgreSQL 17에서만 했다. `line`, `lseg`, `path`, `polygon`, `circle`은 비교하지 않았다.
- 부하와 고장 주입은 Step 5다. 그때까지 이 형식의 누락과 중복은 확인되지 않은 상태다.

### 실수

- 비교 스크립트의 첫 실행은 끝나지 않아 멈췄다. 도착을 확인하는 소비자의 제한 시간 3초가 짧아 레코드를 하나도 읽지 못했다. 오프셋과 `cdc inspect`로 바꿨다.
- 슬롯이 활성인 것을 Debezium의 스냅샷이 끝난 것으로 보았다. 스냅샷이 읽기 전에 변경과 `TRUNCATE`가 먼저 들어가 레코드가 어긋났다. 이제 로그의 `Starting streaming`을 기다린다.
- Step 3의 CI에서 `kafka-sink`가 실패했다. `tombstones`가 쓰는 예제 `kafka_put`을 뒤의 부분에서만 빌드했고, 이 장비에는 이전 실행이 남긴 것이 있어 드러나지 않았다. 스크립트가 시작할 때 빌드한다. 이 장비에서 통과한 것이 깨끗한 환경에서도 통과한다는 뜻은 아니다.

## Step 5: `verifier`의 Debezium 해석, 부하와 고장 주입 (2026-12-27)

### 한 것

- `apps/verifier/src/debezium.rs`: Debezium 레코드를 기본 형식의 이벤트로 되돌린다. `operations.md` 10장의 표를 보고 따로 썼으며 파이프라인의 코드를 쓰지 않는다. 되돌린 뒤의 대조(`state`, `events`, `snapshot`, `journal`, `schemas`)는 바뀌지 않았다.
- 형식은 위치 레코드에서 읽는다. 열의 타입은 레코드에 없으므로 헤더 `oid`, `schema_version`이 가리키는 스키마 버전에서 얻는다.
- 키가 바뀐 `UPDATE`의 두 레코드를 하나의 이벤트로 합친다. 서로 다른 파티션에 있을 수 있다. 짝이 없거나 서로 다른 키를 가리키면 결과의 새 필드 `halves`에 센다.
- 이 형식에서만 하는 확인: `source`의 이름과 위치가 헤더, 스키마 버전과 맞는지, 한 트랜잭션 안에서 `source.lsn`이 줄지 않는지, 키가 행의 값과 같은지. 틀리면 `malformed`다.
- `make kafka-sink`의 부분 `debezium`(타입, 일부러 만든 손상, 부하)과 `dsnapshot`(스냅샷). `FORMAT=debezium make kafka-faults`. CI의 `kafka-faults`는 두 형식으로 한 번씩 돈다.

### 비교하지 못하는 것

- 원본의 텍스트가 남지 않는 타입(`timetz`, `varbit`, `money`, 실수의 배열)과 되돌리는 규칙을 만들지 않은 타입(`bit`, `point`). 이런 열이 있으면 대조를 거부한다. 차이로 보고하면 결함과 구별되지 않고, 넘어가면 확인하지 않은 것이 확인한 것으로 보인다.
- `TRUNCATE`의 옵션. 형식에 자리가 없다.

### 검사가 찾은 것

- **스냅샷 표식의 키가 헤더와 달랐다.** 키에는 스냅샷의 위치가, 헤더 `lsn`에는 그보다 1 작은 이벤트의 위치가 있었다. 문서의 `<LSN>`은 어느 쪽인지 적지 않았다. 키를 헤더와 같은 값으로 고치고 문서에 적었다. Step 4의 단위 테스트는 이전 값을 기대값으로 두고 있었으므로 함께 고쳤다. 이 형식은 아직 배포되지 않았다.
- `verifier`가 실수의 `-0`을 `0`으로 되돌렸다. `jsonb`가 부호를 지우기 때문이며, 기본 형식은 텍스트로 싣는다. `verifier`를 고쳤다. 레코드는 옳았다.

## Step 6: 보안 점검 (2026-12-27)

결과와 남긴 것은 `security-review.md`에 있다. 여기에는 바뀐 것과 결정만 적는다.

### 한 것

- `deny.toml`, `make deny`, CI 작업 `deny`. CI의 액션을 커밋으로 지정했다.
- `scripts/security.sh`, `make security`: 부분 `secrets`, `admin`, `names`, `roles`. CI에서는 `ops` 작업의 한 단계다.
- 설정 `admin.allow_remote`. 관리 주소의 연결 수, 시간, 요청 크기의 한도.
- 비밀번호가 드러나는 다섯 경로를 고쳤다.
- `openssl-src`를 `400.1.0+4.1.0`에서 `400.0.3+4.0.4`로 내렸다.
- 작업 공간 전체에 `unsafe_code = "forbid"`.
- `SECURITY.md`.

### 결정

- **OpenSSL의 더 낮은 판을 골랐다.** 4.1.1을 담은 크레이트가 없고 4.0.4가 같은 날의 수정을 담고 있다. 결함이 이 프로그램에 닿지 않더라도, 알려진 취약점이 있는 판을 담고 이유를 설명하는 것보다 낫다.
- **`cargo-deny`는 액션이 아니라 배포된 실행 파일을 체크섬으로 확인해 쓴다.** 신뢰하는 액션을 늘리지 않는다.
- 원격 관리 주소의 거부는 v0.9의 설정과 호환되지 않는 변경이다. 스펙의 결정 7대로 1.0 전에 한다.

## Step 7: 호환성 범위 (2026-12-27)

### 한 것

- 스크립트가 원본과 Sink의 PostgreSQL 버전을 따로 받는다(`PG_SOURCE_VERSION`, `PG_SINK_VERSION`). Kafka 4.2에서 이름이 바뀐 콘솔 도구의 옵션을 브로커의 버전에 맞춘다.
- `scripts/takeover.sh`, `make takeover`: v0.9의 `cdc`로 Sink를 만들고 부하 중에 강제 종료한 뒤 이 버전이 이어받는다. 테이블 하나를 다시 읽고, v0.9로 한 번 되돌렸다가 다시 이 버전으로 끝낸다.
- 결과의 표와 v1.x 동안 바꾸지 않는 것은 `operations.md` 8장에 있다.

### 확인한 것

- 원본 15와 Sink 19, 원본 19와 Sink 15에서 부하의 대조, 강제 종료, 스냅샷. 엔진을 고칠 것이 없었다.
- Kafka 3.9.2와 4.0.2에서 `make kafka-sink`의 여덟 부분(`contract setup events crash multi tombstones debezium snapshot`).
- Rust 1.88에서 빌드와 단위 테스트.
- v0.9의 두 Sink를 이어받은 뒤의 대조. 차이 0.

### 실행하지 않은 것

- 섞은 버전에서 네트워크 고장, 운영 기능, Kafka Sink. 3.9.2와 4.0.2에서 고장 주입과 브로커 세 대.
- v0.9보다 앞선 버전의 Sink. `make takeover`는 CI에 없다(이전 버전의 실행 파일이 필요하다).

### 실수

- 이전 브로커의 첫 실행은 `events`에서 아무 말 없이 끝났다. 엔진이 아니라 콘솔 도구의 옵션 이름 때문이었다.
- `takeover`의 첫 판은 테이블을 다시 읽은 뒤에 저널을 비교해 실패했다. 다시 읽은 행은 `INSERT`와 `READ`에 모두 있으므로 저널은 그 전에 비교한다.

## Step 8: 운영 문서 (2026-12-27)

- `notes/quickstart.md`: 빌드에서 첫 대조, 멈추기, Kafka로 전달하기까지.
- `scripts/quickstart.sh`, `make quickstart`: 문서의 코드 블록 11개를 뽑아 차례로 실행한다. 바꾸는 것은 주소와 빌드 종류뿐이다. 명령을 스크립트에 옮겨 적지 않았으므로 문서를 고치면 검사도 바뀐다. CI의 `ops` 작업에 넣었다.
- README와 `operations.md`를 지금 상태에 맞췄다. README에는 Phase 8 때의 문장이 남아 있었다(현재 단계의 스펙, CI 작업의 수, 삭제 표식을 쓰지 않는다는 문장, Kafka를 브로커 한 대에서만 검증했다는 문장).

## Step 9: `1.0.0-rc.1` (2026-12-27 시작)

- 버전을 `0.4.0`에서 `1.0.0-rc.1`로 올렸다. `0.4.0`은 Phase 4부터 바뀌지 않은 번호였다. `cdc --version`과 `cdc --help`를 더했다(전에는 없었다).
- 전체 검사: `make check`, `deny`, `sim`(20,000 시드), `versions`(PostgreSQL 15–19의 다섯 검사, 25개), `kafka-sink`, `kafka-faults`(기본 형식, 100만 행), `kafka-cluster`, `snapshot-faults`, `disk-full`, Debezium과의 레코드 비교. 모두 통과했다. 세 묶음을 동시에 실행했다. Debezium 형식의 `kafka-faults`는 이 버전에서는 CI(10만 행)로만 실행했다. 100만 행은 Step 5의 코드로 실행했다.
- GitHub의 비공개 취약점 신고를 켰다. `SECURITY.md`가 안내하는 방법이다.
- 장시간 실행은 `target/rc1-bin`에 따로 둔 실행 파일로 한다. 도중에 다시 빌드해도 실행 중인 것이 바뀌지 않는다. 6시간과 72시간은 같은 실행 파일과 같은 기록을 쓰므로 6시간에 통과한 주기는 72시간에 포함된다.
