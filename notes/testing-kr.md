# 검사와 측정

[English](testing.md) | 한국어

| 항목 | 기준 |
|---|---|
| 독자 | 이 저장소의 코드를 바꾸는 개발자 |
| 용도 | 어떤 명령이 무엇을 확인하고 얼마나 걸리는지 찾는다 |
| 결과 | 검사가 출력한 결과 줄은 `results-v0.N.md`와 `results-v1.0.md`에 있다 |

6장의 둘을 빼면 모두 전용 임시 컨테이너를 쓰거나 컨테이너가 필요 없으며, 실습 환경을 건드리지 않는다. 표에 적은 시간은 개발에 쓴 장비에서의 값이다. 대부분의 명령은 `ONLY="이름 이름"`으로 일부만 실행할 수 있다.

## 1. DB 없이 실행하는 검사

코드를 바꾼 뒤 먼저 실행한다.

| 명령 | 내용 |
|---|---|
| `make check` | 형식, clippy, 단위 테스트, 크레이트 의존 규칙, 워크스페이스 밖 실험의 빌드 |
| `make sim` | 고장 시뮬레이션. `SEEDS=5000 START=1`처럼 시드의 수와 시작을 준다 |
| `make deny` | 의존성의 알려진 취약점, 사용 허락, 출처. `cargo-deny`가 필요하다 |

시뮬레이션은 실제 엔진을 메모리 안의 소스와 Sink에 연결하고, 시드마다 연결 끊김, 저장 실패, 프로세스 중단, 정지 요청을 넣은 뒤 누락과 중복, 순서를 검사한다. 실패한 시드는 `SIM_SEED=<시드> cargo test -p cdc-testkit --test simulation seeds -- --nocapture`로 재현한다.

## 2. 전달 보장

| 명령 | 내용 |
|---|---|
| `make verify` | 임시 컨테이너(포트 55433, 55443)에서 재연결, 역압력, 강제 종료, 슬롯 무효화, 100만 행 트랜잭션, 맞지 않는 Sink의 거부, 실행 하나 제한, 응답 없는 서버, 유휴 10분, 여러 테이블과 식별자와 TRUNCATE, 스키마 변경, 시드 부하를 검사한다. 20분 이상 걸린다. `ONLY="4 6 load"`로 일부만, `BIG_ROWS=100000 ROUNDS=6 QUIET_SECS=120`으로 줄여 실행한다 |
| `make verifier-check` | 이벤트, 스키마 기록, 스냅샷과 그 진행 상태를 일부러 손상시켜 `verifier`의 검사가 각각 검출하는지 본다. 운영 중 대조(`state --online`)는 진행 중인 트랜잭션을 둔 채로 손상시킨다 |
| `make faults` | 부하(DDL 포함)가 계속 쓰는 동안 엔진 종료, 서버 재시작, 네트워크 고장(Toxiproxy)을 차례로 주고 네 검사를 한다. 약 12분 |
| `make snapshot` | 초기 스냅샷(포트 55451, 55452): 슬롯 없이 처음 시작해 기존 행을 읽고 이어서 변경을 받는다. 식별자 네 가지와 타입 전부, `CDC_SNAPSHOT=never`, 스냅샷과 읽기 사이의 DDL, 읽기 연결 사이에서 기다리는 DDL(`wait`), 스냅샷 전과 도중과 뒤의 부하, 원본에 쓰는 것, 처음 시작의 일곱 지점에서 강제 종료한 뒤의 재개(`crash`), `cdc snapshot`으로 테이블을 다시 읽기(`again`: 행을 바꾸는 DDL 뒤, 나중에 발행한 테이블, 도중의 종료, `--all`, 삭제된 테이블, 거부되는 요청). 약 7분 |
| `make snapshot-faults` | 스냅샷 도중의 고장(포트 55511–55515, Toxiproxy): 읽기 연결 종료, 원본 재시작, Sink 단절, 두 번째 파이프라인, 지연과 연결 초기화, 열린 트랜잭션이 있을 때의 시작. 끝난 테이블은 다시 읽지 않고 읽던 테이블은 새 스냅샷으로 다시 읽는다. 약 7분. CI에 없다 |
| `make disk-full` | 디스크가 찬 서버(포트 55611, 55612, 55615): 원본의 WAL, PostgreSQL Sink의 데이터와 WAL, 브로커. 공간을 만든 뒤 이어 가는지 본다. 약 7분. CI에 없다 |

## 3. Kafka Sink

| 명령 | 내용 |
|---|---|
| `make kafka-sink` | Kafka Sink를 임시 소스와 브로커(포트 55439, 55449, 55497–55499)에서 확인한다: 브로커에서의 Sink 계약, 느린 브로커에서 트랜잭션 도중에 만든 토픽(`new`), 초기화와 시작 검사, 키와 파티션과 TRUNCATE와 스키마 버전, 네 중단 지점, 묶음 상한, 다른 파이프라인의 인수, 그리고 `verifier`가 Kafka를 읽어 하는 검사(`multi`, 파티션 1개와 3개에서의 `load`, 손상 검출 `damage`), 초기 스냅샷(`snapshot`: 부하 중에 슬롯 없이 처음 시작, `cdc snapshot`과 도중의 종료, 한 파티션에만 있는 표식). 약 20분 |
| `make kafka-faults` | Kafka 경로의 고장 주입(포트 55461–55467): 부하가 계속되는 동안 파이프라인 강제 종료, 원본과 브로커의 재시작, 네트워크 단절과 지연, 다른 파이프라인의 인수를 일으키고, 브로커를 멈춘 채 100만 행 트랜잭션을 넣는다. 끝에 `verifier`가 Kafka를 읽어 검사한다. 그 뒤 모든 테이블을 다시 요청하고(`snapshot`), 읽는 도중에 파이프라인을 강제 종료하고 브로커를 재시작한다. 약 30분 |
| `make kafka-cluster` | 브로커 세 대(포트 55601, 55602, 55605–55607)에서 부하 중에 리더와 조정자의 강제 종료, 두 대의 정지, `min.insync.replicas` 미달, 차례로 하는 재시작, 스냅샷을 거친 뒤 `verifier`로 검사한다. 약 32분. CI는 `KILLS=1 ROLLS=1`로 줄여 실행한다 |
| `make kafka-contract` | (Phase 4의 실험) Sink 계약을 임시 Kafka 브로커에서 확인한다. 약 25분. 결과는 [notes/kafka-contract-report.md](kafka-contract-report-kr.md) |

## 4. 운영, 보안, 호환

| 명령 | 내용 |
|---|---|
| `make ops` | 운영 기능(포트 55531–55536): 설정의 우선순위와 거부, 다른 이름의 슬롯과 Publication으로 처음 시작부터 대조까지(두 Sink), `/metrics`의 합과 지연, `cdc status`의 출력과 종료 코드, 조용한 파이프라인의 유휴 확인, 부하와 강제 종료 중의 운영 중 대조(두 Sink), TLS만 받는 PostgreSQL과 TLS와 SCRAM만 받는 Kafka. 약 10분. `ONLY="names status"`로 일부만 |
| `make security` | 보안 점검([notes/security-review.md](security-review-kr.md))이 근거로 삼는 검사(포트 55681–55683, 55685–55687): 모든 명령의 출력에 비밀번호가 없음, SQL이 든 이름, 역할의 한계, 관리 주소. 약 2분 |
| `make quickstart` | [notes/quickstart.md](quickstart-kr.md)의 코드 블록을 그대로 실행한다(포트 55675–55679). 약 1분 |
| `make takeover` | 이전 버전이 채운 두 Sink를 이 버전이 이어받고 되돌려 준다(포트 55691, 55692, 55694–55696). 이전 버전의 실행 파일이 필요하다(`OLD=`). 약 3분. CI에 없다 |
| `make versions` | PostgreSQL 15–19 각각에서 `verifier-check`, 줄인 `verify`, `faults`, `snapshot`, `ops`를 실행한다. 버전 하나에 약 36분. `PG_VERSION=16 make verify`처럼 한 버전만 줄 수도 있다 |

## 5. 측정과 장시간 실행

| 명령 | 내용 |
|---|---|
| `make bench` | 릴리스 빌드로 지연, 유휴 비용, 적재 처리량을 측정한다. `RTT_MS=20`은 엔진과 각 서버 사이에 왕복 지연을 준다. 결과는 [notes/measurement.md](measurement-kr.md) |
| `make kafka-bench` | Kafka 경로의 지연, 유휴 비용, 적재 처리량을 릴리스 빌드로 측정한다(포트 55468, 55469, 55481–55483). `BATCHES="1 1000"`은 묶음 상한별로 잰다. 결과는 [notes/measurement.md](measurement-kr.md) |
| `make round-trips` | 왕복 지연을 준 실행과 주지 않은 실행의 지연을 비교해 Sink 트랜잭션이 왕복 2회인지 본다 |
| `make stages` | 파이프라인의 구간별 시간(포트 55581–55588): 두 Sink, 네 가지 부하, 왕복 지연의 유무. CI에 없다. 결과는 [measurement.md](measurement-kr.md) |
| `make online-bench` | 큰 테이블(기본 1,000만 행)에서 `verifier state --online`의 비용(포트 55591, 55592). 약 5분. CI에 없다 |
| `make snapshot-bench` | 스냅샷의 측정(포트 55453, 55454): 읽기 연결 1, 2, 4, 8개의 시간(Sink가 있을 때와 없을 때), 청크 크기, 서버의 `COPY` 단독, 붙잡힌 WAL, Sink를 멈춘 동안의 메모리. 약 7분. CI에 없다 |
| `make soak` | 장시간 실행(포트 55621–55629, 55631, 55632): 부하, 고장, 대조를 통과한 주기의 합이 `HOURS`(기본 6)에 이를 때까지 되풀이한다. 중단한 뒤 이어서 할 수 있다. CI에 없다 |

## 6. 실습 환경의 검사

실행하기 전에 실행 중인 `cdc`와 `producer`를 종료한다. 실습 환경에 데이터를 추가한다.

| 명령 | 내용 |
|---|---|
| `make smoke` | **실습 환경을 쓴다.** 직접 SQL 변경, 롤백, 결과 저장 직후의 강제 종료와 재처리, 중복 방지 |
| `make live` | **실습 환경을 쓴다.** `cdc`와 `producer`를 함께 띄우고 한 주문의 INSERT, UPDATE, DELETE 순서를 확인한다 |

## 7. CI

CI(`.github/workflows/ci.yml`)는 push와 PR마다 열 가지 작업을 실행한다: `check`, `deny`, `sim`(실행마다 다른 20,000 시드), `verify`(`verifier-check`와 줄인 `verify`), `faults`, `snapshot`, `ops`(`security`와 `quickstart` 포함), `kafka-sink`, `kafka-faults`(큰 트랜잭션은 10만 행, 두 형식 각각), `kafka-cluster`.

## 8. 실행할 때 주의할 점

- 긴 실행 중에 장비가 절전에 들어가면 컨테이너 런타임이 멈출 수 있다. macOS에서는 `caffeinate -i make faults`처럼 실행한다.
- 실행 중에 컨테이너 런타임을 다시 시작하면 검사가 실패한다.
- 실행 중인 스크립트를 고치지 않는다. 셸이 스크립트를 실행하면서 읽는다.
- `cdc --crash-at before-sink|mid-sink|after-sink|after-feedback|after-slot[:N]`은 그 지점에서 종료 코드 86으로 끝낸다. 검사가 강제 종료의 시점을 정하는 데 쓴다.
