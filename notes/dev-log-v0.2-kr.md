# pg-row-cdc 개발 기록 — Phase 2 (v0.2 논리 스트리밍)

[English](dev-log-v0.2.md) | 한국어

v0.2 구현을 단계별로 기록한다. 단계의 정의는 [v0.2-spec.md](v0.2-spec-kr.md) 7장에 있다. 각 항목은 변경 내용, 검증 결과, 확인된 사실, 다음 단계에 주는 영향을 적는다. 최신 단계가 아래에 온다.

| 단계 | 내용 | 상태 | 날짜 |
|---:|---|---|---|
| 1 | 타입이 있는 디코더, 폴링 분리, CLI | 완료 | 2026-12-17 |
| 2 | 복제 클라이언트 선정과 복제 연결 | 완료 | 2026-12-17 |
| 3 | Receiver, Sink, Supervisor | 완료 | 2026-12-17 |
| 4 | 유휴 전진, 역압력, 재연결, 정상 종료 | 완료 | 2026-12-17 |
| 5 | 시작 검사, 고장 주입, 상태 복원, 큰 트랜잭션 | 완료 | 2026-12-17 |
| 6 | 폴링 대비 측정, 다중 행 INSERT, CI | 완료 | 2026-12-18 |

검증에 쓰는 DB는 실습 DB(포트 55432)가 아니라 임시 컨테이너(`postgres:17-alpine`, 포트 55433)다. 실습 DB에는 v0.1 Consumer가 실행 중이어서 advisory lock을 잡고 있기 때문이다. 임시 컨테이너는 검증 후 삭제한다.

## 1단계: 타입이 있는 디코더와 폴링 분리 (2026-12-17)

### 변경

- `src/pgoutput.rs`: pgoutput 메시지 하나를 `Change` 하나로 바꾼다. `public.orders` 고정을 없앴고 type OID와 typmod를 보존한다.
- `src/event.rs` (신규): 지원 테이블 검사(`public.orders`, FULL)와 JSON 변환을 디코더에서 분리했다. 저장 형식은 v0.1과 같다.
- `src/polling.rs` (신규): v0.1의 폴링 루프를 옮겼다.
- `src/consumer.rs`: CLI만 남겼다. `--mode polling|streaming`, `--crash-at before-sink|mid-sink|after-sink|after-feedback`을 추가했다. 기본값은 폴링이다.
- `Makefile` (신규): `check`, `smoke`, `live`.

### 검증

| 항목 | 결과 |
|---|---|
| `make check` (fmt, clippy, 단위 테스트) | 통과. 테스트 13개 (v0.1은 2개) |
| `smoke.sh`, `live-test.sh` | PASS |
| `--crash-at` 네 지점 | 모두 종료 코드 86. 재실행 시 before-sink와 mid-sink는 `inserted=1`, after-sink는 `inserted=0`, after-feedback은 재전달 없음 |
| 상태 복원 SQL (스펙 부록 B) | 차이 0행 |

### 확인된 사실

- 폴링의 peek은 호출마다 새 디코딩 세션이므로 Relation 메시지가 매번 다시 온다. 그래서 `Decoder`를 peek마다 새로 만든다.
- 스펙의 `Cell::Text(Bytes)`를 `Text(String)`으로 바꿨다. 저장 형식이 JSON 문자열이어서 UTF-8 검사가 어차피 필요하다.

## 2단계: 복제 클라이언트와 복제 연결 (2026-12-17)

### 변경

- 복제 클라이언트로 `pgwire-replication` 0.5.0을 선정했다. Tokio 기반이며 라이선스는 Apache-2.0 OR MIT다. TLS 기능은 끄고 SCRAM 인증만 켰다.
- `src/streaming.rs` (신규): `DATABASE_URL`에서 복제 연결 설정을 만들고, Sink 체크포인트를 시작 위치로 `START_REPLICATION`을 보낸다.
- `consumer tap [--once]` (신규): 복제 스트림을 받아 출력하고 저장하지 않는다. 새 위치를 보고하지 않으므로 슬롯이 전진하지 않는다. `--once`는 시작 시점의 WAL 끝까지 받은 뒤 끝난다.
- `Decoder`에 `begin`, `commit`을 추가했다. 클라이언트가 BEGIN과 COMMIT을 해석해서 주기 때문이다.

### 검증

| 항목 | 결과 |
|---|---|
| `make check` | 통과. 테스트 15개 |
| SCRAM-SHA-256 인증과 `START_REPLICATION` | 성공. `pg_stat_replication`에 `pg-row-cdc`, `streaming`으로 표시 |
| 쌓여 있던 트랜잭션 3개 수신 | BEGIN, RELATION, INSERT/UPDATE/DELETE, COMMIT 순서로 수신. 내용은 폴링 결과와 같음 |
| tap 이후 슬롯과 저장 | `confirmed_flush_lsn` 변화 없음, `row_events` 0건 |
| tap 이후 폴링 Consumer | 같은 트랜잭션 3개를 그대로 저장 (`inserted=1,1,2`) |
| 체크포인트 이후 tap | 시작 위치가 체크포인트(`0/198A3D0`)이고 저장된 트랜잭션은 다시 오지 않음 |
| 실시간 수신 | Producer의 변경 5건을 각각 수신 |
| tap 종료 후 슬롯 | `active = f` |

### 확인된 사실

- 스펙 6장의 세 조건 중 Keepalive의 WAL 끝 전달과 flush 값 지정은 실행으로 확인했다. 읽기 중단 중의 피드백은 소스로만 확인했고 4단계에서 실행으로 확인한다.
- 클라이언트가 보고한 flush가 서버의 전송 위치보다 뒤에 있으면, 서버는 트랜잭션을 보낸 직후와 다음 트랜잭션을 보내기 직전에 Keepalive를 보낸다. 트랜잭션 하나에 Keepalive가 두 번 왔다. Keepalive는 드물게 온다고 가정하면 안 된다.
- 발행 대상이 아닌 WAL만 생겨도 Keepalive의 `wal_end`가 전진한다(`0/198B0D8` → `0/198B110`). 이 값이 유휴 전진(`Idle`)의 근거가 된다.
- 체크포인트가 없을 때 시작 위치 `0/0`을 주면 서버가 슬롯의 `confirmed_flush_lsn`부터 보낸다. 이때 보고되는 flush는 `0/0`이고 슬롯은 움직이지 않았다.
- 복제 연결과 피드백 타이머는 클라이언트의 내부 워커가 소유한다. `stop_at_lsn`은 XLogData에서만 판정하므로 유휴 상태에서는 끝나지 않는다. `--once`의 종료는 Keepalive의 `wal_end`로 판정했다.

### 다음 단계에 주는 영향

- Receiver Actor는 `recv()`로 받은 이벤트를 `Change`로 바꿔 채널에 넣고, `durable_lsn`이 바뀌면 `update_applied_lsn`을 호출한다. 스펙 3.1의 피드백 타이머는 직접 구현하지 않는다.
- `Idle` 표식은 Keepalive마다 만들지 않고, 트랜잭션 밖에서 `wal_end`가 마지막 COMMIT의 끝보다 앞설 때만, 최대 10초에 한 번 만든다.
- 3단계에서 `tokio`의 `sync`, `rt-multi-thread`, `macros` 기능이 추가로 필요하다.

## 3단계: Receiver, Sink, Supervisor (2026-12-17)

### 변경

- `src/sink.rs` (신규): Sink Actor. `tokio-postgres`로 SQL 연결을 소유한다. 행을 도착 순서대로 쓰고, 소스 트랜잭션 경계에서 체크포인트와 함께 커밋한 뒤 `Durable { lsn, with_events }`를 watch 채널로 알린다. 묶음은 1,000행, 50ms, Mailbox가 빈 시점 중 먼저 오는 조건에서 닫는다. `Idle` 처리도 구현했다(보내는 쪽은 4단계).
- `src/receiver.rs` (신규): Receiver Actor. 복제 이벤트를 `Change`로 바꿔 유한 채널(1,024)에 넣고, `durable_lsn`이 바뀌면 `update_applied_lsn`을 호출한다. Mailbox가 가득 찬 동안에도 `durable_lsn` 전달은 계속한다.
- `src/supervisor.rs` (신규): 두 Actor를 시작하고 기다린다. 하나가 오류로 끝나면 다른 하나를 즉시 중단한다. 재시도는 없다(4단계).
- `consumer --mode streaming [--once] [--crash-at POINT]`이 동작한다. 기본값은 아직 폴링이다.
- `Change::Begin`에 `final_lsn`을 추가했다.
- `smoke.sh`, `live-test.sh`, `Makefile`이 `MODE`를 받는다. 예: `make smoke MODE=streaming`.

### 검증

| 항목 | 결과 |
|---|---|
| `make check` | 통과. 테스트 15개 |
| `smoke.sh` (streaming, polling) | 둘 다 PASS. 종료 시 `confirmed_flush_lsn >= end_lsn` 포함 |
| `live-test.sh` (streaming, polling) | 둘 다 PASS |
| 변경에서 저장까지의 지연 | 스트리밍 2~4ms, 폴링 35~530ms (Producer와 Consumer의 로그 시각 차이, 표본 3건씩) |
| `--crash-at` 네 지점 (streaming) | 모두 종료 코드 86. 재실행 시 before-sink와 mid-sink는 `inserted=1`, after-sink와 after-feedback은 재전달 없음 |
| after-sink 직후 | 슬롯(`0/198AF20`)이 체크포인트(`0/198B470`)보다 뒤에 있고, 재실행 후 같아짐 |
| 트랜잭션 30개(3,000행)와 3,000행 단일 트랜잭션 | 소스 트랜잭션 31개 모두 저장 |
| 20,000행 단일 트랜잭션 | 저장 완료 (3.2초, 디버그 빌드) |
| 상태 복원 SQL | 각 시나리오 뒤 차이 0행 |

### 확인된 사실

- pgoutput의 BEGIN에 들어 있는 final LSN이 COMMIT의 commit LSN과 같다. Sink가 COMMIT 전에 저장 키를 알 수 있어 트랜잭션을 메모리에 모으지 않는다. Sink는 COMMIT에서 두 값이 같은지 검사한다.
- 폴링과 다른 점: after-sink에서 종료하면 폴링은 같은 트랜잭션을 다시 받아 `inserted=0`이 되지만, 스트리밍은 체크포인트를 시작 위치로 주므로 서버가 다시 보내지 않는다. 멱등 키는 체크포인트보다 앞에서 시작하는 경우의 보호 수단으로 남는다.
- 행 이벤트 로그는 저장 시점에 출력한다. Sink 트랜잭션이 롤백되면 출력된 행이 저장되지 않았을 수 있다. 저장 확정은 `commit=... events=... inserted=...` 줄이다.
- 클라이언트의 `stop()`은 마지막 피드백을 보내지 않는다. 종료 시 Receiver가 최종 `durable_lsn`의 전송을 확인한 뒤(최대 10초) 연결을 닫는다.
- 클라이언트의 `status_interval`은 Keepalive 주기이자 `durable_lsn` 전송 지연의 상한이다. 1초로 두었다.
- `tokio::select!`의 결과가 채널의 `Permit`을 담으면 `self` 전체가 빌려진 것으로 처리된다. 송신자를 복제해서 해결했다.

### 남은 것

- 행마다 INSERT를 한 번씩 왕복한다. 처리량 개선(다중 행 INSERT 또는 파이프라이닝)은 6단계 측정 뒤에 판단한다.
- 스트리밍의 오류는 프로세스 종료로 끝난다. 재연결, Ctrl+C 정상 종료, `Idle` 송신, 역압력 테스트는 4단계다.
- Supervisor와 두 Actor에는 DB 없이 도는 단위 테스트가 없다. 검증은 임시 DB의 통합 시나리오로 했다.

## 4단계: 유휴 전진, 역압력, 재연결, 정상 종료 (2026-12-17)

### 변경

- `src/receiver.rs`: 트랜잭션 밖에서 받은 Keepalive의 `wal_end`가 이미 전달한 위치보다 앞서면 `Change::Idle`을 보낸다. 간격은 10초 이상이다. 종료 신호(watch)를 받으면 읽기를 멈춘다. 클라이언트 내부 버퍼를 1,024로 줄였다.
- `src/supervisor.rs`: 오류를 일시 오류와 치명 오류로 나눈다. 일시 오류는 두 Actor를 모두 내리고 백오프(1초~30초, 상위 절반에 분산) 후 체크포인트부터 다시 시작한다. 60초 이상 동작했으면 백오프를 처음으로 되돌린다. Ctrl+C와 SIGTERM을 받으면 종료 순서를 실행하고 10초 안에 끝나지 않으면 중단한다.
- 일시 오류의 기준: 입출력 오류, 연결 종료, SQLSTATE 08xxx, 57P01~57P03, 53300, 55006(슬롯이 아직 사용 중). 그 밖의 오류는 재시도하지 않는다.
- 잠금용 SQL 연결이 끊겼으면 재시작할 때 다시 연결하고 advisory lock을 다시 잡는다.

### 검증

| 조건 | 결과 |
|---|---|
| 4 유휴 전진 | `orders`는 그대로 두고 다른 테이블에 5,000행을 쓴 뒤 `confirmed_flush_lsn`이 `0/198A028`에서 `0/19DB098`로 전진. 체크포인트와 같은 값, 행 이벤트 0건 |
| 6 재연결 | walsender 종료, Sink 연결 종료, DB 재시작 각각에서 복구하고 이후 변경을 저장 |
| 5 역압력 | `wal_sender_timeout=5s`에서 Sink를 15초 멈추고 30,000행을 넣음. 같은 walsender가 유지되고 재시작 없이 모두 저장. Consumer RSS 약 9MB |
| 정상 종료 | SIGTERM, SIGINT 모두 종료 코드 0. 종료 후 슬롯 위치와 체크포인트가 같고 슬롯은 비활성 |
| 단위 테스트 | 19개 (유휴 판정, 오류 분류, 백오프) |

### 확인된 사실

- 스펙 6장의 마지막 조건인 읽기 중단 중의 피드백을 실행으로 확인했다. 30,000행은 두 버퍼(각 1,024)를 넘으므로 실제로 소켓 읽기가 멈춘 상태였다.
- 유휴 표식이 있으면 Receiver가 보고한 위치가 서버의 전송 위치와 같아지고, 그 뒤로는 Keepalive가 잦지 않다.
- 처음 만든 검증 스크립트는 Sink 연결 대신 잠금용 연결을 끊었다. 두 연결을 구분할 수 없었기 때문이다. Sink 연결에 `application_name = pg-row-cdc-sink`를 주고 5단계 스크립트에서 다시 검증했다.
- 이 실수로 드러난 사실: 동작 중에 잠금용 연결만 끊기면 Consumer는 알지 못하고 advisory lock이 풀린다. 스트리밍 모드에서는 슬롯이 한 연결만 허용하므로 두 번째 Consumer는 슬롯에서 막히지만, 폴링 모드에는 이 보호가 없다. 수정하지 않았다.

## 5단계: 시작 검사, 슬롯 무효화, 고장 주입, 큰 트랜잭션 (2026-12-17)

### 변경

- `src/supervisor.rs`: 시작할 때마다 슬롯을 검사한다. 슬롯이 없거나, `wal_status = lost`이거나, `confirmed_flush_lsn`이 체크포인트보다 앞서 있으면 원인과 복구 방법을 출력하고 재시도 없이 종료한다. 체크포인트가 없으면 슬롯의 위치에서 시작한다.
- 기본 모드를 스트리밍으로 바꿨다. `--mode polling`은 남아 있다.
- `verify.sh`, `make verify` (신규): 전용 임시 컨테이너에서 조건 2~9를 검사한다. `state-check.sql` (신규)은 조건 2의 상태 복원 SQL이다.

### 검증 (`make verify`, 2026-12-17 실행)

| 조건 | 결과 |
|---|---|
| 4, 5, 6, 정상 종료 | PASS (4단계와 같은 내용. 6은 Sink 연결 종료를 올바르게 수행) |
| 2, 3 고장 주입 | 부하 중 12회 종료(`--crash-at` 네 지점 각 2회, `kill -9` 4회) 후 32,770건의 이벤트로 복원한 상태가 `orders`와 같음 |
| 9 큰 트랜잭션 | 100만 행 단일 트랜잭션을 142초에 저장. 최대 RSS 9MB (디버그 빌드) |
| 8 시작 검사 | 슬롯을 수동으로 전진시키면 시작을 거부하고 재시도하지 않음 |
| 7 슬롯 무효화 | `max_slot_wal_keep_size=1MB`에서 Sink를 멈춘 채 WAL을 쌓아 `wal_status = lost`를 만들면, 실행 중이던 Consumer가 종료 코드 1로 끝나고 재실행도 거부됨 |
| 단위 테스트 | 20개 |

### 확인된 사실

- 슬롯이 무효화되면 서버가 walsender를 끊는다. Consumer는 이를 일시 오류로 보고 재시작 절차에 들어가지만, 시작 검사가 `lost`를 발견해 종료한다. 재시도 루프에 빠지지 않는다.
- 100만 행 처리 시간의 대부분은 행마다 한 번씩 보내는 INSERT다(초당 약 7,000행). 메모리는 트랜잭션 크기와 무관했다.
- 기본 모드를 바꾼 뒤 `smoke.sh`와 `live-test.sh`를 다시 실행하지는 않았다. 두 스크립트는 3단계에서 두 모드 모두 통과했고, 바뀐 것은 `MODE`의 기본값뿐이다.

### 남은 것

- 6단계: 폴링 대비 측정, 처리량 개선 여부 판단, CI.
- 시작 검사는 스트리밍 모드에만 있다.
- `verify.sh`는 Docker가 필요하고 몇 분 걸리므로 CI에는 `BIG_ROWS`를 줄여 넣어야 한다.

## 6단계: 폴링 대비 측정, 처리량 개선, CI (2026-12-18)

### 변경

- `bench.sh`, `make bench` (신규): 릴리스 빌드로 두 모드의 지연, 유휴 비용, 적재 처리량, 최대 RSS를 측정한다. 전용 임시 컨테이너(포트 55434)를 쓴다. 지연과 적재 시간은 서버의 커밋 타임스탬프로 계산한다.
- `src/sink.rs`: 행을 500개까지 모아 `unnest` 배열을 쓰는 INSERT 한 번으로 보낸다. 소스 트랜잭션별 `inserted` 수는 INSERT가 돌려주는 `commit_lsn`별 건수로 계산한다. 행 출력은 INSERT 시점에 한다.
- `.github/workflows/ci.yml` (신규): `make check`와 `make verify BIG_ROWS=100000 ROUNDS=6`을 실행한다. 외부 액션은 `actions/checkout`만 쓴다.
- `Makefile`: `bench` 추가, `verify`가 `BIG_ROWS`와 `ROUNDS`를 받는다. `Cargo.toml`: `rust-version = "1.88"`.
- `notes/measurement.md` (신규): 측정 보고서.

### 검증

| 항목 | 결과 |
|---|---|
| 지연 p50 | 폴링 262ms, 스트리밍 5.8ms |
| 단일 행 트랜잭션 20,000건 적재 | 폴링 82.5초, 스트리밍 1.96초(행별 INSERT), 0.28초(다중 행 INSERT) |
| 20만 행 트랜잭션 적재 | 폴링 43.7초 / RSS 343MB, 스트리밍 19.3초 → 2.0초 / RSS 9MB |
| `make verify` (Sink 변경 후, 100만 행) | 조건 2~9 모두 PASS. 100만 행 트랜잭션 142초 → 32초, 최대 RSS 11MB (디버그 빌드) |
| `make check` | 단위 테스트 20개 통과 |

### 확인된 사실

- 행별 INSERT에서는 작은 트랜잭션과 큰 트랜잭션이 모두 초당 약 1만 행에서 멈췄다. 제한 요인은 왕복 횟수였다.
- 폴링은 큰 트랜잭션을 통째로 메모리에 올린다(20만 행에 343MB). 스트리밍의 메모리는 트랜잭션 크기와 무관하다.
- 폴링은 유휴 상태에서도 서버 CPU를 쓴다(30초에 250ms). peek 호출마다 디코딩 세션을 만들기 때문이다.

### 남은 것

- CI 워크플로는 GitHub에서 실행해 보지 않았다. push 후 첫 실행 결과를 확인해야 한다.
- 측정은 항목당 한 번이다. 한계는 measurement.md에 적었다.
- 기본 모드를 바꾼 뒤에도 `smoke.sh`와 `live-test.sh`는 다시 실행하지 않았다(실습 DB에 v0.1 Consumer가 실행 중).
- 시작 검사는 스트리밍 모드에만 있다. 잠금용 연결만 끊기는 경우(4단계)는 수정하지 않았다.
