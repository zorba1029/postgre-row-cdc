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
