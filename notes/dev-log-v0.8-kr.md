# v0.8(Phase 8) 개발 기록

[English](dev-log-v0.8.md) | 한국어

명세는 `v0.8-spec.md`다. 끝낸 Step마다 한 것, 명세와 달라진 것, 확인한 것, 실행하지 않은 것, 실수를 적는다. 결과 줄은 `results-v0.8.md`에 있다.

이 Phase는 결정 14건을 처음에 모두 정하고 Step 1–8을 이어서 진행했다. 그래서 Step마다 커밋하지 않고, 전체 회귀를 끝낸 뒤 한 번에 커밋했다. 각 Step의 실행은 그 Step의 코드가 들어간 시점의 것이며, 마지막에 전체를 다시 실행했다("전체 회귀").

## Step 1: 스펙 확정과 선행 확인 (2026-12-25)

### 한 것

- `notes/v0.8-spec.md`. 결정 14건을 제안대로 정했다.
- `experiments/ops-precheck`(`run.sh`, `check.py`)와 `make ops-precheck`. 임시 서버에서 다섯 부분(`subxact sync async boundary wrap`)을 실행한다. 호스트의 포트를 쓰지 않는다. `wrap`은 다음 트랜잭션 번호가 2³² 바로 앞인 클러스터를 만들어(`pg_resetwal`) 부하가 순환을 넘게 한다.

### 선행 확인이 바꾼 것

- **운영 중 대조의 규칙이 틀렸다(P4).** 처음의 안은 "`xid < xmax`이고 `xip`에 없으면 본 것. 커밋 위치가 `L0` 이상인 이벤트에만 적용"이었다. 커밋 기록이 `L0` 앞에 있는데도 스냅샷이 보지 못한 트랜잭션이 부하 중의 스냅샷 40개 가운데 3–9개에 있었고, 그 규칙으로 고른 변경으로 만든 테이블은 그때마다 스냅샷과 달랐다. 동기 복제를 기다리는 커밋에서는 일부러 만들 수 있었다(`sync`). `xmin`을 기준으로 32비트 번호를 놓는 규칙은 15–19, 순환을 넘는 구간에서 틀린 것이 없었다. 3.5의 6을 고쳤다.
- **`L1`은 삽입 위치여야 한다(P3).** `pg_current_wal_lsn()`과 플러시 위치는 스냅샷이 본 커밋의 기록보다 앞에 있을 때가 있었다(`synchronous_commit=off`에서 매번). 3.5의 3을 고쳤다.
- **Kafka 클라이언트에 TLS가 없었다(P6).** 지금까지의 빌드는 `ENABLE_SSL 0`이었다. `ssl-vendored`로 바꿨다.
- **`tokio-postgres`가 `verify-full`과 `sslrootcert`를 모른다(P7).** URL을 직접 해석하는 크레이트 `pg-connect`를 만들었다(명세 4장은 새 크레이트를 만들지 않는다고 했다).

### 확인한 것

- P1–P4: PostgreSQL 15.20, 16.16, 17.12, 18.7, 19.0에서 `ALL PASS`. 경계 검사가 틀린 규칙을 가려내는지도 같은 실행이 보인다: 본 트랜잭션 하나를 빼면 40번 중 40번, 보지 못한 것 하나를 더하면 40번 중 40번 달랐다.

### 실행하지 않은 것

- P5(Kafka의 커밋된 끝)는 프로그램을 따로 만들지 않았다. Step 5의 `make ops ONLY=online`이 답한다.
- P8, P9는 구현으로 답했다. `hyper`를 넣기 전후의 빌드 시간은 재지 않았다.

### 실수

- 선행 확인을 맡긴 두 보조 작업이 보고 없이 끝났다. 프로그램은 남아 있었으므로 직접 실행해 결과를 얻었다. TLS에 관한 질문(P6, P7)은 크레이트의 소스를 읽어 답했다.

## Step 2: 설정 파일, 이름, 제한 시간

### 한 것

- `apps/cdc/src/config.rs`: 설정의 표(`KEYS`: 파일의 이름, 환경 변수, 기본값), TOML 파일(`--config`, `CDC_CONFIG`), `cdc config`. 파일의 값은 환경 변수가 없을 때 그 환경 변수의 자리에 놓인다. 모르는 키, 형이 다른 값, 읽을 수 없는 파일은 시작 전에 거부한다.
- `cdc-core/src/names.rs`: 슬롯과 Publication의 이름(`set_names`, `slot()`, `publication()`), 이름의 검사(소문자, 숫자, `_`. 슬롯 40바이트).
- `cdc-engine`의 `Settings`에 `batch_age`, `sink_call`, `connect`, `backoff_min`, `backoff_max`, `idle_interval`, `idle_check`. 기본값은 이전의 상수다.
- 두 Sink가 다른 슬롯 이름의 위치 기록을 가진 Sink를 거부한다(`a sink belongs to one slot`). 치명적 오류다.
- `verifier`의 `VERIFIER_SLOT`, `VERIFIER_PUBLICATION`, `producer`의 `CDC_PUBLICATION`.
- `cdc setup source`는 설정의 이름이 실험실의 것과 다르면 거부한다.

### 명세와 달라진 것

- 이름을 값으로 전달하지 않고 프로세스에 한 번 정한다. 이름을 쓰는 곳이 Source, 두 Sink, 두 Connector, 스냅샷, `tap`에 있고 한 프로세스는 파이프라인 하나만 실행한다.
- 설정을 구조체로 읽지 않고 표로 둔다. 설정을 읽는 기존 코드(환경 변수)를 바꾸지 않아도 되고, `cdc config`가 같은 표에서 나온다.
- Kafka의 커밋, 취소, 여는 단계의 제한은 따로 설정하지 않고 `sink_call_secs`, `connect_secs`에서 정한다(Step 4에서 넣었다).

### 확인한 것

- `make ops ONLY="config names"`: 우선순위(환경, 파일, 기본값, `--config`가 `CDC_CONFIG`보다 앞), 거부되는 설정 8가지, 다른 이름(`ops_slot`, `ops_pub`)으로 처음 시작(스냅샷, 부하)부터 강제 종료와 다시 시작, 대조 여섯 가지. 다른 슬롯 이름으로 `--once`, `setup sink`, `status`, `snapshot --all`이 거부되고 Sink가 바뀌지 않으며 슬롯이 생기지 않는다(조건 3, 4, 5).

## Step 3: 지표

### 한 것

- `cdc-core/src/meter.rs`: `Meter`와 `Measured`(받음, 기다림, WAL 끝, 커밋, 청크, 테이블 완료, 재시작, 단계).
- 엔진의 측정 지점(`Env`, `supervisor::run_metered`). 시간은 `tokio::time`으로만 잰다.
- `cdc-telemetry/src/metrics.rs`: `Counters`(원자 변수)와 Prometheus 텍스트. `apps/cdc/src/admin.rs`: `hyper`로 `/metrics`, `/status`, `/health`, 그리고 로그의 `statistics` 줄.
- `cdc-testkit`: `World`가 `Meter`를 구현해 사건을 기록한다. 불변식 `Violation::Measured`.

### 명세와 달라진 것

- 지표의 이름과 정의 일부(3.2의 표에 적었다). `cdc_lag_seconds`는 받았으나 커밋하지 못한 가장 오래된 트랜잭션의 나이다.
- 시뮬레이션의 불변식은 "`Meter`가 들은 커밋 위치는 Sink의 위치를 넘지 않는다"다. 답이 오지 않은 커밋은 Sink에만 있다.
- 시뮬레이션에서 "진행하지 못했다(`Stuck`)"의 예외 하나를 없앴다: 유휴 확인이 생겨 요청을 받은 조용한 파이프라인이 끝난다.

### 확인한 것

- `make sim SEEDS=20000`: 실패 0.
- `make ops ONLY="names metrics kafka"`: 부하 뒤 `cdc_rows_committed_total`이 Sink의 스트림 이벤트 수와, `cdc_snapshot_rows_total`의 합이 `READ` 이벤트 수와 같다(두 Sink). Sink를 멈추면(`docker pause`) `cdc_lag_bytes`와 `cdc_lag_seconds`가 늘고, 풀면 0이 된다(조건 6).
- 지표의 비용(조건 7)은 "전체 회귀"의 `make bench`에 있다.

## Step 4: JSON 로그, `cdc status`, 유휴 확인

### 한 것

- `CDC_LOG_FORMAT=json`(`cdc-telemetry`의 `init_as`).
- `apps/cdc/src/status.rs`: `cdc status [--json] [--max-lag-bytes N]`. 종료 코드 0, 1, 2.
- `Sink::check`(두 Sink와 메모리 구현)와 Sink Actor의 유휴 확인(`idle_check`).
- Kafka Sink의 제한 시간을 파이프라인의 제한에서 정한다. `sink.postgres.insert_rows`.

### 명세와 달라진 것

- 로그의 문구는 바꾸지 않았다(3.3). `/status`에 마지막 오류가 없다(3.4).
- `/health`는 스냅샷을 읽는 동안에도 200이다.

### 확인한 것

- `make ops ONLY="status idle metrics"`: `cdc status`의 종료 코드와 사유(Sink를 초기화하기 전, 처음 시작 전, 읽을 수 없는 테이블, 행 필터, 컬럼 목록, 멈춰 있고 뒤처짐, 기다리는 스냅샷, 요청 뒤의 소유자, 슬롯 없음, 무효화된 슬롯, 원본에 닿지 못함), `--json`, DDL 뒤의 `versions_since_snapshot=1`(조건 8). 유휴 전진을 한 시간으로 둔 조용한 원본에서, 확인이 없으면 요청 뒤 15초 동안 끝나지 않았고 3초마다 확인하면 3초 뒤 `superseded`로 끝났다(조건 9). JSON 로그 67줄을 한 줄씩 해석했다.

### 실수

- `cdc status --json`의 항목에 `kind`가 둘이었다(항목의 종류와 Sink의 종류). Sink의 것을 `type`으로 바꿨다.
- `status`의 검사가 처음 시작 뒤의 세대를 1로 기대했다. 처음 시작은 Sink를 두 번 연다(스냅샷, 스트림).
- `idle`의 검사가 "조용한 원본"에서도 유휴 전진이 커밋을 만든다는 것을 빠뜨렸다. 유휴 전진을 한 시간으로 두고 확인의 유무만 비교하게 했다.
- `metrics`의 검사가 세 번째 통계 줄이 나오기 전에 줄 수를 셌다.

## Step 5: 운영 중 대조

### 한 것

- `verifier state --online [--wait SECS] [--kafka] [--table SCHEMA.TABLE]...`(`apps/verifier/src/state.rs`의 `Boundary`, `read_source`, `events_sql`). `--table`은 `--online` 없이도 쓸 수 있다.
- `verifier kafka --online [--wait SECS]`(`apps/verifier/src/kafka.rs`): 커밋된 끝까지 읽고, 위치 레코드 하나까지의 것만 사본에 넣는다.
- `scripts/ops.sh`의 `online`: 부하(DDL, `TRUNCATE`, 준비된 트랜잭션 포함)가 도는 동안 대조를 반복하고, 두 번째 대조 뒤 파이프라인을 강제 종료하고 다시 시작한다. PostgreSQL Sink, 그 다음 Kafka Sink.
- `scripts/verifier-check.sh`: 실행 중인 파이프라인과 준비된 채로 남은 트랜잭션 하나를 두고 손상을 만든다.

### 명세와 달라진 것

- 규칙과 `L1`(Step 1).
- 명세에 없던 것 셋을 더했다. (1) 테이블의 잠금과 파일 비교: `TRUNCATE`와 다시 쓰는 `ALTER TABLE`은 스냅샷 뒤에 커밋되면 그 스냅샷에 빈 테이블을 보인다(Phase 7의 선행 확인이 보인 것과 같다). (2) 스키마 버전의 제한: 스냅샷이 보지 못한 DDL이 만든 버전을 쓰면, 그 뒤에 없어진 컬럼의 값이 본 이벤트에서도 빠진다. (3) 파이프라인이 테이블을 다시 읽는 중이면 대조하지 않는다: `READ` 행에는 트랜잭션 번호가 없다.
- Kafka에서 "위치 레코드가 `L1`에 이르렀는지"만으로는 부족했다. 위치 레코드가 보여도 그 트랜잭션의 표식이 테이블의 파티션에 아직 없을 수 있다. 다음 위치 레코드가 보이거나 열린 트랜잭션이 없을 때까지 기다린 뒤 끝을 묻는다(3.5).

### 확인한 것

- `make ops ONLY=online`: PostgreSQL Sink에서 부하 중 대조 63회, Kafka Sink에서 3회. 불일치 0, 대조하지 못한 것 0. 모든 대조의 경계에 진행 중인 트랜잭션이 있거나 경계 뒤의 이벤트가 있었다(조건 10).
- `make verifier-check`: 진행 중인 트랜잭션보다 뒤에 시작한 트랜잭션의 INSERT를 뺌(`missing=1`), 앞에 끝난 트랜잭션의 것을 뺌(`missing=1`), `READ`를 뺌, 값을 바꿈(`different=1`), 본 트랜잭션의 번호로 이벤트를 더함(`extra=1`). 스냅샷 뒤에 커밋된 트랜잭션의 이벤트는 세지 않는다(`events_after=1`, 일치). 그 트랜잭션을 본 다음 대조에서는 그 INSERT를 빼면 `missing=1`. 다시 읽는 중인 테이블과 따라오지 않는 Sink는 종료 코드 2(조건 11).

### 실행하지 않은 것

- Kafka Sink에서의 손상 검출을 `--online`으로 따로 하지 않았다. 사본을 만든 뒤의 비교는 PostgreSQL Sink와 같은 코드다.
- 큰 테이블에서의 비용(시간, 원본의 정리가 묶이는 정도). 6장이 Phase 9로 넘긴다.
- 트랜잭션 번호가 2³¹개 이상 떨어진 이벤트가 있는 Sink.

### 실수

- `verifier-check`의 첫 판이 두 번 틀렸다. (1) "오래된 트랜잭션의 INSERT를 뺀다"의 대상 행에 그 뒤의 UPDATE가 있었다. `orders`는 행 전체가 식별자이므로 UPDATE만으로 행이 복원되어 일치로 나왔다. 대조의 결함이 아니라 검사의 잘못이다. (2) 파이프라인을 멈춘 뒤 원본에 쓴 것이 없어서 대조가 Sink를 기다리지 않고 끝났다. 멈춘 동안 트랜잭션 하나를 커밋하게 했다.

## Step 6: TLS, 비밀번호 파일, TCP 설정

### 한 것

- `crates/pg-connect`: URL의 `sslmode`, `sslrootcert`를 해석하고 rustls 설정을 만든다(`split`, `connector`, `open`, `client`, `tls_failure`). 파이프라인의 모든 PostgreSQL 연결, `verifier`, `producer`가 쓴다. 복제 연결은 `pgwire-replication`의 `tls-rustls`에 같은 모드를 넘긴다.
- TLS 실패를 치명적 오류로 분류한다(`source-postgres`, `sink-postgres`).
- `source.password_file`, `sink.password_file`.
- Kafka: `rdkafka`의 `ssl-vendored`. 접속에 관한 클라이언트 설정을 소비자와 관리 클라이언트에도 넘긴다. `verifier`의 `VERIFIER_KAFKA_CLIENT`.
- `scripts/ops.sh`의 `tls`, `ktls`. `scripts/check-deps.sh`에 `pg-connect`의 규칙.

### 명세와 달라진 것

- 새 크레이트(Step 1).
- `prefer`, `verify-ca`를 거부한다.
- 복제 연결에는 TCP 설정이 없다(P7).
- `cdc setup sink`가 Kafka에 닿지 못하는 이유를 보이게 하려고, 초기화가 먼저 소비자로 묻는다: 관리 클라이언트는 librdkafka의 로그를 전달하지 않아 제한 시간만 보였다.

### 확인한 것

- `make ops ONLY=tls`: 두 서버가 암호화된 접속만 받을 때 `verify-full`과 비밀번호 파일로 처음 시작, 부하, 대조. 복제 연결이 암호화되었다(`pg_stat_ssl`). 다른 기관의 인증서, 인증서에 없는 호스트(IP 주소), 암호화하지 않은 접속, `prefer`, 없는 인증서 파일은 다시 시도 없이 끝난다. 로그에 비밀번호가 없다(조건 12, 13).
- `make ops ONLY=ktls`: TLS와 SCRAM-SHA-256만 받는 브로커에서 초기화, 처음 시작과 스냅샷, 변경, 테이블 요청과 다음 시작, `cdc status`, `cdc inspect`, `verifier`. 암호화하지 않은 접속, 다른 기관의 인증서, 틀린 비밀번호는 거부된다.

### 실행하지 않은 것

- 복제 연결만 틀린 인증서를 받는 경우를 따로 만들지 않았다. 같은 URL의 일반 연결이 먼저 실패한다.
- TCP keepalive와 `tcp_user_timeout`의 효과(끊긴 접속을 알아채는 시간)를 재지 않았다. 설정이 드라이버에 전달되는 것만 확인했다.
- 실행 중인 파이프라인이 Kafka의 틀린 인증서를 만나는 경우. librdkafka는 이것을 전송 실패로 알리므로 다시 시도할 것으로 본다. 확인한 것은 `setup sink`와 `verifier`의 거부다.
- 클라이언트 인증서(mTLS).

### 실수

- `target()`(`apps/cdc/src/main.rs`)이 URL을 드라이버로 직접 해석하고 있어 `verify-full`에서 실패했다. `pg_connect::open`으로 바꿨다.
- `ops.sh`에서 인증서의 디렉터리와 로그 파일의 이름이 같았다(`$logs/tls`).

## Step 7: 조사

### 한 것

- `experiments/failover`(`run.sh`, `lib.sh`, `tools.py`)와 `notes/failover-report.md`. 주 서버, 물리 대기 서버, Sink를 컨테이너로 띄우고 장애 조치 뒤의 재개(부분 `slot clean crash async diverge held`), 이어 갈 수 없을 때의 절차(`resnap`), 15와 16(`resnap spare`), 두 번째 `cdc` 프로세스(`two takeover cut`)를 실행했다. 17.12는 전부, 18.7과 19.0은 장애 조치 부분, 15.20과 16.16은 `resnap spare`.
- 조사의 결론은 보고서 1장과 7장에 있다. 구현한 것은 아래의 수정 하나다.

### 명세와 달라진 것

- 3.7은 조사만 하고 구현하지 않는다고 했다. 조사가 시작 검사의 결함을 찾았고 그것은 고쳤다. `cdc`는 원본의 타임라인을 `pg_control_checkpoint()`에서 읽었는데, 이 값은 마지막 체크포인트의 타임라인이어서 승격된 서버는 복구를 끝내는 체크포인트가 끝날 때까지(측정값 66–69초) 옛 타임라인을 말한다. 그 사이에 새 원본의 WAL이 Sink의 위치를 지나면 `cdc`는 거부하지 않고 시작해서 커밋된 행을 건너뛰었다. 지금은 서버가 쓰고 있는 WAL 파일의 이름에서 읽는다(`source_postgres::TIMELINE`; `identity`, `cdc status`, `cdc setup sink`).
- 보고서가 제안한 나머지(승격된 원본에서 이어 가기, failover 슬롯 설정, `cdc snapshot`의 오류 문구, 밀려난 프로세스의 소유자 확인 순서, 대기 방식)는 구현하지 않았다.

### 확인한 것

- 고치기 전: `experiments/failover/run.sh`의 `diverge`에서 `cdc --once`가 종료 코드 0으로 시작했고 `verifier state`가 `extra=19999 different=1`이었다(17.12, 18.7, 19.0).
- 고친 뒤: 같은 단계에서 타임라인이 다르다는 오류로 끝난다(17.12, `diverge clean`). `diverge`는 그 단계에서 `cdc`가 시작하면 실패하도록 바꿨다.

### 실행하지 않은 것

- 고친 바이너리로 18.7, 19.0의 장애 조치 실험과 17.12의 나머지 부분.
- 보고서 8장의 목록(Kafka Sink, `pg_rewind`, 두 번째 장애 조치, 시점 복구 등).
- `experiments/failover`는 `make`의 대상이 아니고 CI에 없다. 타임라인 수정의 회귀 검사는 이 실험을 손으로 실행하는 것뿐이다.

### 실수

- 타임라인을 마지막 체크포인트에서 읽은 것은 Phase 4의 시작 검사부터 있었다. 승격 직후의 서버로 시작 검사를 실행한 적이 없었다.

## Step 8: 버전별 실행, CI, 문서

### 한 것

- `scripts/versions.sh`의 기본 검사에 `ops`. CI에 작업 `ops`(여덟 번째 작업).
- `notes/operations.md`, README, `CLAUDE.md`, `pg-row-dev-plan-spec.md`의 상태.

### 확인한 것, 실행하지 않은 것

"전체 회귀"에 적는다.

### 실수

- `ops.sh`의 `idle` 부분은 유휴 전진을 한 시간 간격으로 둔 파이프라인이 스냅샷 뒤에 WAL의 끝까지 따라잡기를 기다렸다. 서버가 그 사이에 자기 레코드를 쓰면 그 파이프라인은 따라잡지 못한다(유휴 전진이 없으므로). 17에서는 그 사이에 쓰인 것이 없어 통과했고 19의 첫 실행에서 실패했다. 그 경우에는 스트림이 시작했다는 로그 줄을 기다리게 했다.
- `ops.sh`의 `tls` 부분은 Sink의 위치를 문자열 `0/0`과 비교했다. PostgreSQL 19는 `0/00000000`으로 쓴다. `snapshot.sh`에 같은 주석이 있었는데 새 스크립트에서 다시 틀렸다. 서버가 비교하게 했다.

## 전체 회귀 (2026-12-25)

결과 줄은 `results-v0.8.md`의 "전체 회귀"에 있다. 실행은 두 번으로 나뉜다: 타임라인의 수정(Step 7) 전의 코드로 한 첫 실행, 그 뒤의 확인.

### 첫 실행 (PostgreSQL 17, 수정 전)

| 명령 | 결과 | 시간 |
|---|---|---:|
| `make ops` | 통과 | 572초 |
| `make verify BIG_ROWS=100000 ROUNDS=6 QUIET_SECS=120` | 통과 | 622초 |
| `make faults` | 통과 | 510초 |
| `make snapshot` | 통과 | 273초 |
| `make kafka-sink` | 통과 | 1,226초 |
| `make kafka-faults` | 통과 | 1,406초 |
| `make versions VERSIONS="15 16 18 19" CHECKS="verifier-check ops"` | 15, 16, 18 통과. 19는 `verifier-check` 통과, **`ops` 실패**(`idle`, 위의 실수) | 2,036초 |
| `make bench` | 아래 | 106초 |

그 전에 `make check`, `make sim SEEDS=20000`(실패 0), `make verifier-check`(세 번째 실행에서 통과, Step 5)를 실행했다.

### 수정 뒤

타임라인을 읽는 SQL은 모든 시작이 지나는 곳이므로 버전마다 다시 실행했다.

| 명령 | 결과 |
|---|---|
| `make check` | 통과 |
| `PG_VERSION=19 make ops` | **실패**(`tls`, 위의 실수). `idle`은 통과 |
| `make ops` (17) | 통과 |
| `make snapshot` (17) | 통과 |
| `make versions VERSIONS="15 16 18" CHECKS="ops"` | 통과 |
| `PG_VERSION=19 make ops` (`tls`의 비교를 고친 뒤) | 통과 |
| `PG_VERSION=17 sh experiments/failover/run.sh diverge clean` | 통과(Step 7) |

### 지표의 비용 (완료 조건 7)

`make bench` 한 번의 값과 Phase 7의 마지막 기준(`results-v0.7.md`, 다중 스레드 런타임으로 바꾼 뒤의 두 번).

| 측정 | Phase 7 (두 번) | Phase 8 (한 번) |
|---|---|---|
| 지연 p50 / p95 (ms) | 4.9 / 8.3, 4.7 / 7.0 | 3.6 / 7.2 |
| 한 행 트랜잭션 20,000개 (행/초) | 55,556, 62,500 | 60,606 |
| 200,000행 트랜잭션 하나 (행/초) | 84,746, 94,340 | 86,957 |
| 최대 RSS (MB) | 12, 11 | 13 |
| 유휴 30초의 파이프라인 CPU (ms) | 0, 0 | 0 |

Phase 7의 두 값 사이이거나 그보다 낫다. Phase 8의 값은 한 번의 실행이고, RSS는 1 MB 크다. Kafka 경로(`make kafka-bench`)는 실행하지 않았다.

### 완료 조건 (명세 5장)

| # | 근거 | 상태 |
|---:|---|---|
| 1 | 첫 실행의 `verify`, `faults`, `snapshot`, `kafka-sink`, `kafka-faults`, `verifier-check` | 통과. "이벤트의 바이트가 같다"는 따로 비교하지 않았다: `cdc-json`은 이 Phase에서 바뀌지 않았다 |
| 2 | `make sim SEEDS=20000` | 통과 |
| 3, 4, 5, 6, 8, 9, 12, 13 | `make ops`의 `names`, `kafka`, `config`, `metrics`, `status`, `idle`, `tls`, `ktls` | 통과(15–19) |
| 7 | 위의 표 | 한 번의 실행으로 본 범위 안 |
| 10 | `make ops`의 `online` | 통과. 고장 주입은 파이프라인의 강제 종료 하나다(`faults.sh`의 고장 중에는 실행하지 않았다) |
| 11 | `make verifier-check` | 통과. Kafka의 운영 중 대조에서 손상을 검출하는지는 실행하지 않았다(Step 5) |
| 14 | `failover-report.md` | 완료 |
| 15 | `versions.sh`, CI의 `ops`, `operations.md` | 완료. CI의 결과는 `results-v0.8.md` |

### 실행하지 않은 것

- 타임라인을 고친 뒤의 `make verify`, `make faults`, `make kafka-sink`, `make kafka-faults`, `make verifier-check`. 첫 실행은 수정 전의 코드다. CI가 PostgreSQL 17에서 실행한다(결과는 `results-v0.8.md`의 CI 표).
- 17이 아닌 버전의 `verify`, `faults`, `snapshot`. 이 Phase의 코드로는 `verifier-check`(수정 전)와 `ops`만 15–19에서 실행했다.
- `make kafka-bench`, `make snapshot-bench`, `make snapshot-faults`, `make round-trips`.
- 각 Step의 "실행하지 않은 것".
