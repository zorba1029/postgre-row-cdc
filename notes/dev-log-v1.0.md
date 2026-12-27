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
