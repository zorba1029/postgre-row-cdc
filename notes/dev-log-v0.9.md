# v0.9(Phase 9) 개발 기록

명세는 `v0.9-spec.md`다. 끝낸 Step마다 한 것, 명세와 달라진 것, 확인한 것, 실행하지 않은 것, 실수를 적는다. 결과 줄은 `results-v0.9.md`에 있다.

## Step 1: 스펙 확정, 선행 확인, Phase 8에서 넘어온 수정 (2026-12-25)

### 한 것

- `notes/v0.9-spec.md`. 결정 12건을 제안대로 정했다. 장비와 시간을 쓰는 세 건(장시간 실행의 장소와 길이, 측정의 장소)은 따로 물어 정했다: 이 장비에서, 합계 72시간을 이어서 실행할 수 있게.
- **밀려난 파이프라인이 원본에 닿지 않아도 끝난다**(`failover-report.md` 6.3). 두 커넥터(`apps/cdc/src/connector.rs`, `kafka.rs`)의 `inspect`가 Sink의 소유자를 원본에 접속하기 전에 확인한다. 이전에는 원본 접속이 먼저여서, 원본으로 가는 길이 끊긴 프로세스는 시작 상태를 읽는 데서 10초마다 포기하기만 하고 자기가 밀려났다는 것을 알지 못했다.
  - Sink에 접속하지 못했을 때 원본이 붙잡은 WAL을 알리는 경고(`the source keeps the WAL`)는 원본 접속이 있어야 한다. 순서가 바뀌었으므로, 그 경우에는 원본 접속을 그 자리에서 시도한다.
- **시뮬레이션에 원본의 단절을 넣었다**(`cdc-testkit`). `Plan::cut_at`: 그 호출부터 그 생의 끝까지 원본의 모든 호출(스트림, 스냅샷, 접속)이 일시적 오류로 실패하고 Sink는 답한다. 시드 넷 중 하나에, 다른 파이프라인이 Sink를 여는 시점의 앞뒤 30호출 안에 둔다. 성질: Sink를 연 뒤에 밀려났고 원본에 닿지 못하는 파이프라인은 `superseded`로 끝난다(따라잡은 뒤였으면 그대로 끝난다). 가짜 커넥터의 순서도 실제 커넥터와 같게 했다(소유자 확인, 그 다음 원본).
- **`cdc snapshot`의 오류 문구**(`failover-report.md` 4.1). `may_ask`가 "위치가 0이다"와 "슬롯이 없다"를 한 문장으로 거부하던 것을 나눴다. Sink에 위치가 있고 슬롯이 없으면 "슬롯이 없고 Sink에는 위치가 있다. 스냅샷으로도 이어 갈 수 없다. 새 Sink가 필요하다"로 말한다. 시작한 적이 없는 Sink의 문구는 그대로다(`snapshot.sh`, `kafka-sink.sh`, `ops.sh`가 읽는다).

- **선행 확인 Q1, Q2, Q3, Q5**를 실행하고 결과를 명세 8.1에 적었다. Q2, Q3, Q5는 에이전트 셋이 각자의 컨테이너와 포트로 나란히 실행했고, 스크립트와 영문 보고서가 `experiments/v09-precheck/`에 있다. Q4와 Q6은 Step 6의 실행이 답한다.

### 명세와 달라진 것

- 수정 두 건은 없음.
- 선행 확인이 설계 두 곳을 바꿨다(명세를 고쳤다).
  - 3.5: 겸용 브로커 세 대에서 두 대를 내리면 조정자 정족수가 함께 없어져 `NotEnoughReplicas`가 나오지 않고 요청이 시간을 넘긴다. 그 실행의 기대를 고치고, `min.insync.replicas=3`인 토픽에서 한 대를 내리는 실행을 더했다.
  - 3.6: 데이터와 WAL이 한 파일 시스템인 PostgreSQL Sink는 디스크가 차면 커밋이 실패하는 것이 아니라 서버가 PANIC으로 내려간다. 기대를 두 경우로 나눴다.

### 확인한 것

- 순서를 바꾸기 전의 가짜 커넥터로는 새 성질이 2,000 시드 중 131개에서 깨졌다(모두 "끝나지 않고 멈춤 요청까지 갔다"). 바꾼 뒤 20,000 시드 통과.
- `make check`, `make sim`(5,000 시드).
- 실제 서버: `experiments/failover/run.sh cut`(첫 프로세스의 원본 쪽 네트워크를 Toxiproxy로 끊고 두 번째를 시작, `wal_sender_timeout=10s`, 2회). 첫 프로세스는 스트림을 잃은 뒤 0.5–0.8초에 `superseded`로 끝났다(종료 코드 1). Phase 8의 같은 실행에서는 끝나지 않았다(`superseded_s=never ended_by_itself=no`).
- `may_ask`의 단위 테스트(세 경우).
- 실제 서버: `experiments/failover/run.sh resnap`. 승격된 서버(슬롯 없음)에서 Sink의 타임라인 기록을 손으로 고친 뒤의 `cdc snapshot --all`이 새 문구로 거부한다. 나머지 단계의 결과는 Phase 8의 실행과 같다(`ALL PASS`).

- 선행 확인의 스크립트는 무엇을 실행하는지와 저장소에 올리면 안 되는 내용이 없는지만 훑어보았고, 다시 실행하지 않았다. 보고서의 결과 줄은 에이전트의 실행에서 온 것이다. 끝난 뒤 그 컨테이너가 남아 있지 않은 것은 확인했다.

### 실행하지 않은 것

- 선행 확인 가운데: 이 프로젝트의 파이프라인(librdkafka, tokio-postgres)을 세 대의 브로커나 찬 디스크에 붙인 실행은 없다(Step 4, Step 5의 일). PostgreSQL 17 이외의 판, Debezium에 이미 있는 publication과 복제 역할을 준 구성도 실행하지 않았다.
- `cut`을 Kafka Sink로는 실행하지 않았다(실험은 PostgreSQL Sink만 쓴다). Kafka 커넥터의 순서는 코드로만 바꿨고, 시뮬레이션의 Kafka형 Sink가 같은 가짜 커넥터를 쓴다.
- `wal_sender_timeout=60s`의 `cut`.

### 실수

- 시뮬레이션의 새 성질을 처음 넣었을 때 5,000 시드 중 3개가 실패했다. 파이프라인의 결함이 아니었다: 큰 트랜잭션의 중간에 밀려난 파이프라인은 메일박스에 있는 행을 먼저 저장하고 커밋에서 안다. 그 생의 멈춤 요청을 단절 뒤 300호출에 두었는데 그 전에 왔다. 3,000호출로 늦췄다.

## Step 2: 단계별 측정과 보고서 (2026-12-25)

### 한 것

- **구간별 시간**(`cdc_core::Stage`, `Measured::Stage`, `cdc_core::Stages`). `Settings::stage_times`(`CDC_STAGE_TIMES=1`, `pipeline.stage_times`; 기본 끔)이면 엔진의 두 액터가 기다린 것마다 시간을 재고(`source`, `mailbox`, `write`, `commit`, `drain`, `close`, `prepare`, `shut`; `tokio::time`), 소스와 두 Sink가 그 안의 부분을 잰다(`decode`, `encode`, `exchange`, `finish`; `std::time::Instant`). 끄면 시계를 읽지 않는다.
- **내보내는 곳.** `/metrics`의 `cdc_stage_seconds_total{stage}`와 `cdc_stage_measurements_total{stage}`(잰 것이 있을 때만), 그리고 단계를 떠날 때와 끝날 때의 로그 한 줄 `stages`(`apps/cdc/src/admin.rs`의 `Counting::lap`).
- **`make stages`**(`scripts/stages.sh`): 부하 넷, 두 Sink, 왕복 지연 0과 20 ms. `PROFILE=초`는 실행마다 `/usr/bin/sample`로 표본을 뜨고, `STAGE_TIMES=0`은 재지 않은 실행의 시간만 낸다.
- **`make online-bench`**(`scripts/online-bench.sh`): 큰 테이블에서 `verifier state --online`의 시간, 메모리, `xmin`이 묶인 시간.
- **보고서**: `measurement.md`의 "시간이 가는 곳".
- `scripts/broker.sh`가 브로커를 지울 때 익명 볼륨도 지운다(`docker rm -f -v`; 선행 확인 Q2가 알린 것).

### 명세와 달라진 것

- **구간은 다섯이 아니라 열둘이다.** 3.2의 다섯(수신과 해석, 채널 대기, 인코딩, Sink 쓰기, 커밋)으로는 액터의 시간이 다 설명되지 않았다. 처음 실행에서 Kafka Sink의 스냅샷은 39%, 단일 행 부하는 55%만 설명되었다. 빠진 것은 일이 아니라 시작과 끝이었다: 스냅샷의 준비(Sink를 열고 슬롯을 만들고 스냅샷을 잡는 시간), Sink를 닫는 시간, 수신 쪽이 읽기를 멈추고 Sink 쪽을 기다리는 시간, 원본을 닫는 시간(클라이언트가 마지막 위치를 자기 주기로 알리므로 최대 1초). 이들을 구간으로 더했고, 처리량을 볼 때는 뺀다.
- **`Source::next`의 "기다린 시간과 일한 시간"은 나누지 않았다.** 해석(`decode`)만 따로 재고, 나머지는 원본을 기다린 시간으로 둔다. 수신 쪽은 어느 부하에서도 병목이 아니어서 더 나눌 이유가 없었다.
- **엔진의 구간은 엔진이 `tokio::time`으로 잰다**(결정 5는 "소스와 Sink가 벽시계로 잰다"). 액터가 기다린 시간은 액터만 안다. 시뮬레이션에서는 측정을 켜지 않는다.
- **시뮬레이션의 메모리 구현은 0을 넘기지 않고 아무것도 넘기지 않는다**(`Stages`가 비어 있다).
- **측정을 켠 비용(조건 4)은 `make bench`에서는 오차 안이나, `make kafka-bench`의 단일 행 적재에서는 켠 쪽이 다섯 쌍 모두 느렸다**(0.07–0.83초). 아래 "실행하지 않은 것"에 적었다. 조건 4의 문구(`make bench`)는 채웠다.
- **결정 6의 결론: 가벼운 대조는 만들지 않는다.** 1,000만 행의 전체 대조가 58.3초, `verifier`의 메모리 9 MB였다.
- **Step 3의 대상**은 3.3의 네 후보 가운데 어느 것도 아니고, 이미 있는 설정(`CDC_SINK_INSERT_ROWS`)의 기본값이다. 3.3의 둘째 후보(답을 기다리지 않고 이어 보내기)와 목적이 같다.

### 확인한 것

- `make stages` 16개 실행 모두에서 구간의 합이 수신 쪽 시간의 90–99%, Sink 쪽 시간의 97–101%.
- `make check`, `make sim`(5,000 시드) 통과.
- `admin.rs`의 단위 테스트: `cdc_core::Stage`의 순서와 `cdc_telemetry::STAGES`의 이름이 맞는다.
- 측정을 켠 것과 끈 것: `make bench` 세 번씩, `make kafka-bench` 세 번씩과 큰 적재로 두 번씩, `cdc --once`로 두 번씩.
- CPU 프로파일 여섯(두 Sink × 큰 트랜잭션, 넓은 행, 스냅샷).
- `make online-bench`: 1,000만 행, `missing=0 extra=0 different=0`.

### 실행하지 않은 것

- **Kafka 경로의 계속 실행에서 측정을 켰을 때 단일 행 적재가 느려지는 원인.** 구간의 코드에는 행마다 시계 읽기 몇 번과 원자적 덧셈 둘뿐이고, 같은 부하의 `cdc --once`와 큰 트랜잭션에서는 차이가 없다. 더 찾지 않았다. 측정은 기본이 끔이다.
- 조합마다 한 번만 실행했다. 왕복 지연은 0과 20 ms뿐이다.
- 구간 측정을 켠 채의 시뮬레이션, 다른 PostgreSQL 판, Kafka의 파티션 여럿.
- 프로파일의 호출 트리를 따라가 할당과 복사를 호출자별로 나누는 일.
- 이 Step의 변경 뒤 데이터베이스를 쓰는 기존 검사(`make verify`, `make faults`, `make snapshot`, `make ops`, `make kafka-sink`, `make kafka-faults`)는 로컬에서 돌리지 않았다. 측정을 끈 경로의 변경은 `begin()`이 `None`을 돌려주는 것뿐이다. CI가 돌린다.

### 실수

- 처음에는 구간을 넷(원본, 메일박스, 쓰기, 커밋)만 두고 "합이 시간을 설명한다"고 보았다. PostgreSQL Sink의 작은 실행에서 7–8%만 설명되어 틀린 것을 알았다: 5,000건을 0.08초에 저장하고 원본을 닫는 데 0.94초를 썼다.
- 도중에 이 장비의 Rust 안정판이 1.101.0으로 바뀌어 `make sim`이 한 번 컴파일러를 찾지 못하고 끝났다. 다시 실행해 통과했다. 측정은 모두 1.101.0으로 빌드한 것이다.
- 측정을 켠 비용을 PostgreSQL 경로에서만 재고 "차이 없음"으로 적으려 했다. 프로파일에서 시계가 CPU의 18%까지 나온 것을 보고 Kafka 경로도 쟀고, 거기서 차이가 나왔다.

## Step 3: 병목의 개선 (2026-12-25 – 26)

### 한 것

- **PostgreSQL Sink가 한 번에 보내는 행 수의 기본값을 500에서 2,000으로 올렸다**(`sink_postgres::INSERT_ROWS`, `CDC_SINK_INSERT_ROWS`). 코드의 구조는 그대로다: 그만큼 모이면 INSERT 하나로 보내고 답을 받은 뒤 다음을 보낸다.
- `measurement.md`에 값 넷(500, 1,000, 2,000, 5,000)의 표와 2,000으로 정한 이유. 운영 문서에 왕복이 긴 곳에서 올리라는 안내.
- **컨테이너 시작의 재시도**(`scripts/pair.sh`의 `pg_run`, `scripts/broker.sh`의 `broker_start`). Step 2의 커밋에 대한 CI 실행 둘 가운데 하나에서 `ops`가 실패했다: 브로커의 호스트 포트 55534를 실행기의 다른 연결이 쓰고 있었다(`failed to bind host port 127.0.0.1:55534/tcp: address already in use`). 이 프로젝트의 포트(554xx–556xx)는 Linux가 나가는 연결의 로컬 포트로 쓰는 범위(32768–60999) 안에 있다. 시작에 실패하면 3초 뒤 다시 시도한다(다섯 번까지).

### 명세와 달라진 것

- 3.3의 네 후보 가운데 하나를 구현하지 않고 설정의 기본값을 바꿨다. 둘째 후보(답을 기다리지 않고 이어 보내기)와 같은 시간을 줄이고, 메모리의 상한과 오류를 아는 시점의 규칙(한 번에 보내는 만큼)은 값만 달라진다.
- `COPY`와 인코딩(`serde_json::Value`를 거치지 않기)은 하지 않았다. 결정 4(단계 하나)에 따른 것이다. 근거는 `measurement.md`의 "Step 3에서 할 것"에 남겼다: 왕복 지연이 없을 때 PostgreSQL 경로에 남는 것은 서버의 INSERT이고(COPY의 대상), Kafka 경로에 남는 것은 인코딩이다. 6장에 남는 것으로 옮긴다(Step 8의 문서 정리에서).

### 확인한 것

- 채택 기준: 왕복 20 ms의 큰 트랜잭션 2.7배, 왕복 지연 없이 +26%(대상 부하 +20% 이상). 다른 부하에서 5% 넘게 내려간 것은 없다(지연 없는 단일 행 부하는 같은 값의 두 실행이 27% 달라 판정에서 뺐다).
- 메모리: `make bench`의 최대 RSS 17 MB(단일 행, 큰 트랜잭션; 20 ms에서도 16–17 MB), 멈춘 Sink에서의 스냅샷(`make snapshot-bench ONLY=frozen`, 200만 행) 70 MB로 상한 300 MB 아래.
- `make check`, `make sim SEEDS=20000`, `make verify`(줄인 실행), `make faults`, `make snapshot`, `make ops`, `make verifier-check` 통과.
- Step 2의 커밋(`21c5670`)의 CI: 두 실행 가운데 하나는 여덟 작업 통과, 다른 하나는 `ops`만 위의 포트 문제로 실패.

### 실행하지 않은 것

- `make kafka-sink`, `make kafka-faults`는 로컬에서 돌리지 않았다(PostgreSQL Sink를 쓰지 않는다). CI가 돌린다.
- 멈춘 Sink에서 큰 트랜잭션의 스트림을 받는 실행의 메모리는 따로 재지 않았다(`make verify`의 `hang`이 멈춘 Sink에서의 동작을 보나 RSS를 재지 않는다). 한 번에 두는 행은 2,000건이고 채널은 1,024건이다.
- 넓은 행(행마다 약 700바이트)보다 큰 행에서의 값. 행이 수십 kB이면 2,000행이 수십 MB가 된다: 운영 문서에 적었다.
- PostgreSQL 15, 16, 18, 19(Step 8의 `make versions`).
- 포트 재시도는 포트가 실제로 쓰이는 상황에서 실행해 보지 않았다. 정상 경로(`make kafka-cluster ONLY=leader KILLS=1`과 이후의 실행)만 지났다.

### 실수

- 없음.

## Step 4: 브로커 세 대 (2026-12-26)

### 한 것

- **`scripts/cluster.sh`**: Kafka 4.4.0 노드 세 대(KRaft, 조정자와 브로커 겸용)를 `docker run`으로 띄우는 공용 파일. 토픽의 기본은 복제 3과 `min.insync.replicas=2`이고, 트랜잭션 상태 토픽도 같다. 노드의 강제 종료와 다시 시작, 파티션의 리더, 트랜잭션 조정자(`__transaction_state`의 파티션 리더), 클러스터가 온전한지(`in_sync`: 브로커 셋이 등록되고 복제가 모자란 파티션이 없음)를 묻는 함수가 있다.
- **`scripts/kafka-cluster.sh`(`make kafka-cluster`)**: 부하(`producer load`, DDL과 2단계 커밋 포함)를 쉬지 않고 걸면서 여섯 부분을 차례로 한다. 끝에 `verifier kafka`와 네 대조(`state`, `events`, `journal`, `schemas`)를 하고, 그 뒤 스냅샷 부분을 한다.

  | 부분 | 한 일 | 파이프라인이 한 일(실행 4) |
  |---|---|---|
  | `leader` | `orders` 토픽의 파티션 리더를 강제 종료하고 다시 시작, 3회. 노드가 없는 동안 새 테이블을 하나 만든다 | 이어 갔다. 다시 시작 2회: 새 토픽을 만들지 못함(`creating a topic: … OperationTimedOut`) |
  | `coordinator` | 파이프라인의 트랜잭션 조정자를 같은 방법으로, 3회 | 이어 갔다. 다시 시작 4회(같은 이유) |
  | `two` | 셋 중 둘을 45초 동안 내린다. 한 번 더, 남는 노드를 직전에 다시 시작한 뒤에 | 끝나지 않고 다시 시도했다(`asking for the end of a partition: … OperationTimedOut`, `the sink did not answer commit within 30 s`). 돌아오자 이어 갔다 |
  | `minisr` | `min.insync.replicas`를 3으로 올리고 리더를 내린다 | 끝나지 않고 다시 시도했다. 사유는 실행마다 달랐다: 커밋의 시간 초과, 다시 열 때의 `OffsetNotAvailable`, `asking for a topic`의 시간 초과. 노드가 돌아오자 이어 갔다 |
  | `rolling` | 세 노드를 차례로 멈췄다 시작, 3회 | 이어 갔다. 다시 시작 3회(`InvalidReplicationFactor`: 새 토픽) |
  | `snapshot` | `cdc snapshot --all` 뒤 테이블을 읽는 중에 리더를 강제 종료 | 330개 테이블을 다시 읽었다. 다시 시작 1회 |

- **고친 결함 셋**(`crates/sink-kafka`). 모두 브로커가 한 대일 때는 나타나지 않는 것이다.
  1. **브로커 한 대가 없는 동안 Sink를 열지 못했다.** Sink를 여는 단계의 읽기(`reader.rs`의 `read`)가 클라이언트의 통지 `BrokerTransportFailure`(브로커 하나와의 연결이 끊겼다)를 오류로 받아 읽기를 포기했다. 클라이언트는 나머지 브로커로 계속 읽는데도 그랬다. 첫 실행에서 리더 3회에 다시 시작 15회, 그 가운데 14회가 이것이었고, 브로커가 돌아올 때까지 Sink가 열리지 않았다. `BrokerTransportFailure`, `AllBrokersDown`, `Resolve`는 넘기고 읽기의 제한 시간에 맡긴다.
  2. **트랜잭션 안의 "Unknown topic or partition"으로 프로세스가 끝났다.** 방금 만든 토픽의 파티션을 트랜잭션에 넣는 요청을, 막 돌아온 조정자가 그 토픽을 아직 모른다며 거부했다(토픽을 만든 지 300 ms 뒤). 이 코드를 영구 오류로 분류하고 있었다. Sink가 쓰는 토픽은 모두 Sink가 브로커에 묻거나 만든 것이므로, 트랜잭션 안과 커밋에서는 일시적 오류로 분류한다(`failed_for_listed`. Phase 7에서 파티션의 끝을 묻는 곳에 이미 쓰던 분류다).
  3. **새 토픽의 "Invalid replication factor"로 프로세스가 끝났다.** 브로커 한 대가 내려가 있는 동안 새 테이블이 나타나면, 복제 3인 토픽을 브로커 둘로는 만들 수 없다. 쓰는 중인 Sink에서는 일시적 오류로 분류한다(Sink 자신의 토픽이 같은 복제 수로 만들어져 있으므로 그 수의 브로커가 있던 클러스터다). `cdc setup sink`에서는 그대로 치명적이다: 설정이 클러스터보다 크다는 뜻이다. 오류 문장에 복제 수를 적었다.
- **CI에 아홉째 작업 `kafka-cluster`**(`make kafka-cluster KILLS=1 ROLLS=1`: 각 고장 한 번씩).
- `kafka-cluster.sh`와 `disk-full.sh`는 `BIN=디렉터리`로 미리 빌드한 바이너리를 쓴다(긴 실행 중에 `target/debug`를 다시 빌드해도 되도록).

### 완료 조건 7: 분류를 고친 오류 코드

| 코드 | 어디서 | 전 | 뒤 |
|---|---|---|---|
| `BrokerTransportFailure`, `AllBrokersDown`, `Resolve` | Sink를 열 때의 읽기 | 읽기를 포기(일시적 오류, 다시 시작) | 넘기고 계속 읽음 |
| `UNKNOWN_TOPIC_OR_PART`(`UnknownTopic`, `UnknownPartition`) | 트랜잭션 안의 쓰기와 커밋 | 치명적 | 일시적 |
| `InvalidReplicationFactor` | 쓰는 중인 Sink가 테이블의 토픽을 만들 때 | 치명적 | 일시적 |

리더 교체와 조정자 교체 중에 파이프라인에 보인 그 밖의 오류는 모두 이미 일시적으로 분류되어 있었다: `OperationTimedOut`, `OffsetNotAvailable`, `CONCURRENT_TRANSACTIONS`, `DestroyBroker`, 그리고 엔진이 Sink 호출을 제한 시간(30초)에 포기한 것. `NotLeaderOrFollower`, `NOT_ENOUGH_REPLICAS`, `COORDINATOR_LOAD_IN_PROGRESS`는 다시 시작의 사유로 나오지 않았다: 클라이언트(librdkafka)가 안에서 다시 보낸다(`NOT_ENOUGH_REPLICAS`는 `minisr`만 돌린 실행의 로그에 0줄, `Coordinator load in progress: retrying`은 클라이언트의 경고 줄로 보인다).

### 완료 조건 8: Phase 7의 브로커 결함

강제 종료된 브로커가 표식 없이 트랜잭션을 완료로 기록한 결함(브로커 한 대, 복제 없음, CI에서 한 번)은 **세 대에서 나타나지 않았다.** 끝의 대조까지 간 실행에서 브로커를 강제로 종료한 횟수는 43회다(실행 4: 13회, 되풀이 2: 리더 15회와 조정자 15회). 모두 부하 중이었고, `verifier kafka`의 `duplicated`와 `position_back`은 0이었다. `min.insync.replicas=3` 부분만 따로 돌린 실행의 1회를 더하면 44회다.

이 횟수가 말하는 것은 제한적이다. 한 대에서도 이 결함은 수십 번의 실행에 한 번 나타났으므로, 44회에 0번은 "세 대에서는 일어나지 않는다"의 근거가 되지 못한다. 원인(다시 시작한 브로커가 파티션의 리더를 아직 찾지 못해 삭제된 것으로 본다)으로 보면 복제가 있는 클러스터에서는 다른 브로커가 리더를 넘겨받으므로 같은 경로가 없으리라고 추정할 뿐이다. 문서는 "브로커 한 대, 복제 없음에서 본 결함. 세 대에서는 44회의 강제 종료에 나타나지 않았다"로 고친다. Step 6의 장시간 실행이 주기마다 브로커 한 대를 강제 종료하므로 횟수가 더해진다.

### 명세와 달라진 것

- **3.5의 첫 줄("`make kafka-sink`의 흐름을 세 대에서")은 그 스크립트를 세 대에서 돌린 것이 아니다.** `kafka-cluster.sh`가 세 대에서 하는 것은 Sink의 초기화, DDL이 있는 부하, 네 대조, 스냅샷(`cdc snapshot --all`)이다. `make kafka-sink`의 계약 테스트, 충돌 지점, 배치 한도, 느린 브로커에서의 새 토픽, 손상 검출은 한 대에서만 돌았다.
- **`min.insync.replicas=3`에서 파이프라인이 `NOT_ENOUGH_REPLICAS`를 보지 못한다.** 3.5는 "브로커가 `NOT_ENOUGH_REPLICAS`로 거부한다. 커밋이 실패한다"고 적었다. 브로커는 그렇게 답하나 클라이언트가 다시 보내므로, 파이프라인에는 커밋이 Sink 호출의 제한 시간(30초)을 넘긴 것으로 보이고, 다시 열 때는 파티션의 끝을 알 수 없다는 답(`OffsetNotAvailable`: 복제가 모자라 high watermark가 전진하지 못한다)이 온다. 결과(기다리고, 돌아오면 이어 간다)는 같다. 설정은 토픽마다가 아니라 브로커의 기본값으로 바꿨다(`--entity-default`).
- **"두 대를 내린다"의 둘째 경우**(남는 노드를 직전에 다시 시작): 선행 확인(Q2)에서 Java 프로듀서가 7분 넘게 말없이 기다린 경우다. librdkafka를 쓰는 파이프라인은 45초 동안 한두 번 호출을 포기하고 다시 시작했다: 말없이 기다리지 않는다.
- **브로커 한 대가 없는 동안에는 새 테이블의 토픽을 만들 수 없다**(Kafka의 규칙). 3.5에 없던 것이다. 파이프라인은 그 테이블의 변경에서 다시 시작을 되풀이하며 기다리고, 그동안 다른 테이블의 변경도 전달되지 않는다(커밋은 원본 트랜잭션의 순서대로이므로). 운영 문서에 적었다. 토픽을 복제 수보다 적은 브로커로 만드는 방법(복제 배치를 지정)은 넣지 않았다.
- `rolling`은 강제 종료가 아니라 `docker restart -t 30`(정상 종료)이다.

### 확인한 것

- `make kafka-cluster` 전체 통과(실행 4, 약 32분). 그 앞의 세 실행은 위의 결함 셋(과 스크립트의 결함 하나)으로 실패했고, 하나를 고칠 때마다 다음 것이 나왔다.
- 강제 종료 30회의 실행 통과(되풀이 2).
- `cargo test -p sink-kafka`(분류의 단위 테스트 하나 추가), `cargo clippy --workspace --all-targets -- -D warnings`.
- 고친 뒤 `make check`, `make kafka-sink`(PASS 49줄), `make kafka-faults BIG_ROWS=100000`(PASS 17줄) 통과. `make sim`은 돌리지 않았다: 엔진을 바꾸지 않았다(`make check`의 200 시드만).

### 실행하지 않은 것

- 조정자와 브로커를 나눈 클러스터, 브로커 다섯 대, 여러 가용 영역, `unclean.leader.election.enable=true`, 랙 인식.
- 네트워크 분할(브로커끼리는 통하지 않고 클라이언트와는 통하는 경우). 프록시 없이 프로세스의 종료만 했다.
- 세 대에서의 TLS와 SASL(`make ops ONLY=ktls`는 한 대다).
- 스냅샷의 **첫 시작**을 브로커 고장 중에(다시 읽기만 했다).
- 결함 2와 3은 실행에서 나타난 뒤 고쳤고, 고친 뒤의 실행에서 같은 상황이 다시 나왔는지는 결함 3만 확인된다(실행 4의 `rolling`에 `InvalidReplicationFactor`로 다시 시작 3회, 끝나지 않음). 결함 2(조정자가 새 토픽을 모름)는 시점에 달린 것이어서, 실행 4와 되풀이 2에 그 답이 왔는지는 확인하지 않았다. 단위 테스트는 분류만 본다.
- `verifier kafka`는 토픽마다 소비자를 새로 만든다. 토픽 773개에서 약 17분이 걸렸다: 테이블이 많은 Sink의 대조는 느리다. 고치지 않았다.

### 실수

- `min.insync.replicas`를 되돌릴 때 브로커 기본값의 설정을 지우려 했다. Kafka 4.x는 ELR(eligible leader replicas)이 켜져 있으면 클러스터 수준의 `min.insync.replicas`를 지우지 못하게 한다: 2로 다시 설정한다.
- 되풀이 실행의 첫 시도에서 브로커의 힙(512 MB)이 모자랐다. 부하의 실행마다 테이블이 여덟 개 생기고 테이블마다 토픽(파티션 3, 복제 3)이므로, 실행 101번에 토픽이 713개였다. 검사 환경의 한계이고 파이프라인의 결함이 아니나, 49분의 실행이 대조 없이 끝났다. 운영 문서에 파티션 수와 힙의 관계를 적었다.
- 실패한 실행의 로그 디렉터리(`target/kafka-cluster-logs`)를 다음 실행이 지운다. 실행 4의 로그로 `minisr`에서 브로커가 무엇이라 답했는지를 보려 했을 때 이미 없어서 그 부분만 다시 돌렸다.

## Step 5: 디스크 부족 (2026-12-26)

### 한 것

- **`scripts/disk-full.sh`(`make disk-full`).** 서버의 데이터를 크기가 정해진 tmpfs에 두고, 0으로 채운 파일로 몇 MB만 남긴 뒤 부하로 나머지를 채운다. 그 파일을 비우는 것이 운영자가 공간을 만드는 일이다. 서버가 끝나도 tmpfs가 남도록 컨테이너의 첫 프로세스는 서버를 다시 실행하는 셸이다(선행 확인 Q3의 방법). 여섯 부분:

  | 부분 | 무엇이 차는가 | 서버가 한 일 | 파이프라인이 한 일 |
  |---|---|---|---|
  | `slot` | 원본의 WAL, `max_slot_wal_keep_size=32MB` | 슬롯을 무효화했다 | `cdc status --max-lag-bytes`가 그 전에 경고했다(종료 코드 1). 그 뒤의 시작은 거부된다 |
  | `wal` | 원본의 WAL, 한도 없음 | `PANIC: could not write to file "pg_wal/xlogtemp…"`으로 끝났다 | `cdc status`가 그 전에 경고했다. 서버가 없는 동안 시작한 파이프라인은 다시 시도만 했다(끝나지 않는다). 공간을 만들고 서버를 다시 시작하자 모두 저장했고 슬롯의 WAL이 54 MB에서 0 MB가 되었다 |
  | `sink` | Sink의 데이터와 WAL(한 파일 시스템) | `ERROR: could not extend file …: No space left on device`(53100). 서버는 떠 있었다 | 다시 시작을 되풀이했다. 공간이 생기자 이어 갔다 |
  | `sinkdata` | Sink의 데이터(WAL은 다른 파일 시스템) | 같음 | 같음 |
  | `sinkwal` | Sink의 WAL의 파일 시스템 | `PANIC`으로 끝났다 | 끊긴 접속을 다시 시도했다. 공간을 만들고 서버를 다시 시작하자 이어 갔다 |
  | `broker` | 브로커의 로그 디렉터리 | 브로커가 끝났다 | 다시 시도했다. 공간을 만들고 브로커를 다시 시작하자 이어 갔다 |

  공간이 생긴 뒤에는 `verifier state`(Kafka는 `verifier kafka` 뒤)로 대조한다: 여섯 부분 모두 `missing=0 extra=0 different=0`, Kafka는 `duplicated=0`.
- **SQLSTATE 53100(disk_full)을 일시적 오류로 분류했다**(`sink-postgres`와 `source-postgres`의 `transient_state`). 고치기 전에는 Sink의 데이터 디스크가 찬 때 파이프라인이 끝났다: 고치기 전의 바이너리로 같은 부분을 돌려 확인했다(`results-v0.9.md`). WAL을 쓰지 못한 서버가 끝나기 직전에 보내는 `PANIC`도 같은 코드로 온다.
- 운영 문서의 절차(5장)에 원본의 WAL, PostgreSQL Sink, 브로커의 디스크가 찬 경우를 더했다.

### 명세와 달라진 것

- **3.6은 "데이터와 WAL이 한 파일 시스템이면 Sink 서버가 PANIC으로 내려간다"고 적었으나, 이 실행에서는 테이블 파일을 늘리지 못한 오류(53100)가 먼저 왔고 서버는 떠 있었다.** 어느 쪽이 먼저 오는지는 남은 공간이 WAL 세그먼트를 새로 만들 때 떨어지는지, 테이블을 늘릴 때 떨어지는지에 달려 있다. 선행 확인(Q3)의 `one`은 슬롯이 없는 서버에 큰 트랜잭션을 넣어 WAL이 먼저 찬 경우였다. 서버가 끝나는 경우는 WAL의 파일 시스템을 따로 채우는 부분(`sinkwal`)으로 만들었다. 그래서 Sink의 경우가 둘이 아니라 셋이다.
- `slot`은 디스크를 채우지 않는다: 한도(`max_slot_wal_keep_size`)가 디스크보다 먼저 온다는 것이 그 설정의 뜻이다.
- 원본의 WAL이 쌓이는 양은 `the source keeps the WAL`의 `behind_bytes`로 적었다(4–6 MB). 부하를 Sink가 따라온 뒤에 한 트랜잭션씩 넣었으므로 작다: 쌓이는 양은 장애의 길이와 쓰기의 양이 정한다.

### 확인한 것

- `make disk-full` 전체 통과(6분 42초). 실패한 실행 셋은 스크립트의 문제였다(실수).
- `cargo test -p sink-postgres -p source-postgres`(분류의 단위 테스트 하나 추가), `cargo clippy --workspace --all-targets -- -D warnings`.

### 실행하지 않은 것

- 실제 디스크. tmpfs는 가득 찬 때의 오류(`ENOSPC`)는 같으나, 느려지다가 차는 과정이나 파일 시스템의 예약 공간은 다르다.
- 원본의 데이터 디렉터리만 찬 경우(WAL은 다른 파일 시스템). 응용의 쓰기가 53100으로 거부되고 서버는 떠 있다는 것은 선행 확인(Q3의 `data`)이 보았다. 파이프라인은 원본에 쓰지 않으므로 계속 읽는다고 예상하나 실행하지 않았다.
- Kafka의 브로커 세 대 가운데 한 대의 디스크만 찬 경우(Step 4의 "한 대가 없다"와 같다고 본다), 여러 로그 디렉터리(JBOD).
- 스냅샷을 읽는 동안 Sink의 디스크가 찬 경우.
- PostgreSQL 15, 16, 18, 19. CI에 넣지 않았다(결정 9).

### 실수

- `wal` 부분의 첫 판정은 `pg_wal`의 크기가 줄었는지를 보았다. 서버는 쓸 일이 없는 세그먼트도 `min_wal_size`(80 MB)까지 남겨 다시 쓰므로 크기는 줄지 않는다. 슬롯이 붙잡은 양(`pg_current_wal_lsn() - restart_lsn`)으로 고쳤다.
- `sinkwal`을 더했을 때 Sink의 데이터 디스크를 400 MB로 두어, 대조하는 `verifier`의 작업 DB(같은 서버)가 들어가지 못했다. 파이프라인이 아니라 검사 쪽의 실패였다.
- 53100의 분류를, 고치기 전의 실행으로 실패를 확인하기 전에 먼저 고쳤다. 고치기 전의 빌드가 `target/debug`에 남아 있어 그 사본으로 실패를 확인할 수 있었다.

