# pg-row-cdc

[English](README.md) | 한국어

**PostgreSQL의 행 변경을 Kafka나 다른 PostgreSQL로 전달하는 변경 데이터 캡처(CDC) 엔진이다.** Rust로 만들었고, JVM과 Kafka Connect 없이 실행 파일 하나로 동작한다. Kafka에는 Debezium과 같은 모양의 레코드를 쓸 수 있다.

애플리케이션은 고치지 않는다. `cdc`가 WAL에서 커밋된 변경을 논리 복제(`pgoutput`)로 읽으며, 트리거가 필요 없고 원본 DB에는 아무것도 쓰지 않는다.

> **상태: 1.0.0.** 계획한 열 단계를 마쳤다. 검증에 쓴 부하와 고장은 모두 생성한 것이며 **실제 서비스에서 운영한 적은 없다.** 라이선스는 아직 정하지 않았다([사용 허락](#사용-허락)).

~~~mermaid
flowchart LR
  A[애플리케이션의 SQL] --> T[(원본 PostgreSQL)]
  T -->|WAL / pgoutput| C[cdc]
  C -->|이벤트 + 위치| K[(Kafka)]
  C -->|이벤트 + 위치| S[(다른 PostgreSQL)]
  C -.->|저장이 확인된 위치만 보고| T
~~~

## 할 수 있는 것

- **변경 수집:** INSERT, UPDATE, DELETE, TRUNCATE. 여러 테이블과 복제 식별자 네 가지, 스키마 변경의 기록
- **초기 스냅샷:** 기존 행을 먼저 전달하고 변경을 잇는다. 테이블을 지정해 다시 읽을 수 있다
- **전달:** 최소 한 번. 이벤트마다 중복을 알아볼 수 있는 키가 있다. Kafka에는 트랜잭션으로 쓴다
- **복구:** 일시적 오류에서 다시 시작하고, Sink에 저장된 위치부터 잇는다
- **운영:** 설정 파일, Prometheus 지표, 상태 조회, JSON 로그, TLS, 쓰기를 멈추지 않는 대조

확인한 버전은 PostgreSQL 15–19, Kafka 3.9.2, 4.0.2, 4.4.0이다.

## 빠른 시작

컨테이너로 된 원본과 Sink에서 주문 데이터의 변경이 전달되는 것을 본다. Rust 1.88 이상, C 컴파일러, make, perl, Docker Compose v2가 필요하다.

터미널 1에서 준비하고 `cdc`를 실행한다.

~~~sh
docker compose up -d --wait
cargo build --locked --workspace --bins
./target/debug/cdc setup
./target/debug/cdc
~~~

`consumer ready`가 보이면 터미널 2에서 주문을 만든다. 1초마다 주문의 생성, 결제, 삭제를 되풀이한다.

~~~sh
./target/debug/producer demo 1000
~~~

터미널 1에 변경마다 `stored` 줄이 나온다. 둘 다 Ctrl+C로 멈추고, 저장된 이벤트를 본 뒤 서버를 정지한다.

~~~sh
./target/debug/cdc inspect
docker compose stop
~~~

로그를 읽는 방법과 테이블의 설명은 [notes/lab.md](notes/lab-kr.md)에 있다. **자신의 PostgreSQL에 연결하려면** [notes/quickstart.md](notes/quickstart-kr.md)를 따른다.

## 검증한 방법

전달 보장을 먼저 정의하고 그것을 검사하는 수단을 함께 만들었다. 보장은 일곱 가지 불변식(완전성, 무결성, 순서, 중복의 식별, 위치의 안전성, 유한한 자원, 원본 비간섭)과 Sink의 계약으로 정했다([계획 스펙](notes/pg-row-dev-plan-spec-kr.md) 5장).

| 수단 | 내용 |
|---|---|
| 결정적 시뮬레이션 | 같은 엔진 코드를 메모리 안의 소스와 Sink에 연결하고 시드마다 다른 고장을 넣는다. CI는 실행마다 새 시드 20,000개를 쓴다 |
| 독립된 검증기 | `verifier`는 엔진과 코드를 공유하지 않고, 전달된 이벤트를 원본과 대조한다 |
| 실제 서버의 고장 | 부하 중에 강제 종료, 서버와 브로커의 재시작, 네트워크 단절, 디스크 부족을 일으킨 뒤 대조한다 |
| 장시간 실행 | 부하, 고장, 대조를 합계 72시간 되풀이했다. 145주기에서 누락과 중복이 없었다. 한 프로세스가 가장 오래 실행된 시간은 2시간 17분이다 |

`make check`와 `make sim`은 DB 없이 실행된다. 나머지 명령은 [notes/testing.md](notes/testing-kr.md)에 있다.

## Debezium과의 비교

같은 원본, 테이블, 브로커에서 Debezium 3.8과 비교해 측정했다. 범위는 Debezium의 설정에 따른 차이다.

| 항목 | pg-row-cdc | Debezium 3.8 |
|---|---|---|
| 지연 p50 | 7 ms | 64–487 ms |
| 스냅샷 1,000만 행 | 25초 | 38–84초 |
| 메모리 | 16–93 MB (프로세스의 RSS) | 1.2–2.7 GB (컨테이너의 최대 메모리) |
| 단일 행 트랜잭션의 처리량 | 1 | 최대 1.8배 (조정한 설정, Kafka 트랜잭션 없음) |

메모리는 잰 대상이 달라 자릿수만 비교할 수 있다. 조건과 전체 결과는 [notes/debezium-comparison.md](notes/debezium-comparison-kr.md)에 있다.

**Debezium에 있고 여기에는 없는 것:** PostgreSQL 이외의 소스, 스키마 레지스트리와 Avro, 증분 스냅샷, 변환(SMT).

## 주요 한계

- 원본이 대기 서버로 넘어가면 자동으로 이어 가지 않는다. 엔진의 고가용성 구성도 없다.
- DDL 자체는 전달하지 않는다. 기존 행을 바꾸는 DDL 뒤에는 `cdc snapshot`으로 그 테이블을 다시 읽어야 한다.
- 초기 스냅샷은 파티션 테이블, 행 필터, 컬럼 목록이 든 Publication을 거부한다.
- 이벤트를 저장할 뿐 다른 DB의 같은 테이블에 반영하지는 않는다. 반영하는 소비자는 따로 만들어야 한다.
- 복제 없는 Kafka 브로커 한 대가 커밋 도중에 강제 종료되면 이벤트가 두 번 쓰일 수 있다. CI에서 두 번 보았고 고치지 않았다.

전체 규칙과 한계는 [notes/behavior.md](notes/behavior-kr.md)에 있다.

## 문서

| 하려는 일 | 문서 |
|---|---|
| 실습 환경에서 동작 보기 | [notes/lab.md](notes/lab-kr.md) |
| 자신의 PostgreSQL에 연결하기 | [notes/quickstart.md](notes/quickstart-kr.md) |
| 설정, 관찰, 장애의 절차 | [notes/operations.md](notes/operations-kr.md) |
| 이벤트를 받는 프로그램 만들기 | [notes/behavior.md](notes/behavior-kr.md), Debezium 형식은 [notes/operations.md](notes/operations-kr.md) 10장 |
| 보안 | [SECURITY.md](SECURITY.md), [notes/security-review.md](notes/security-review-kr.md) |
| 성능 | [notes/measurement.md](notes/measurement-kr.md) |
| 코드를 바꾸고 검사하기 | [notes/testing.md](notes/testing-kr.md), [CLAUDE.md](CLAUDE.md) |
| 설계와 개발의 기록 | [notes/pg-row-dev-plan-spec.md](notes/pg-row-dev-plan-spec-kr.md)와 단계별 스펙, 개발 기록, 검사 결과(`notes/`의 `v*-spec.md`, `dev-log-v*.md`, `results-v*.md`) |

## 저장소 구조

| 경로 | 내용 |
|---|---|
| `apps/cdc` | 파이프라인의 실행 파일: 명령, 설정, 소스와 Sink의 조합, 관리 주소 |
| `apps/verifier` | Sink를 원본과 대조하는 검증기 |
| `apps/producer` | 주문 생성기와 시드로 정해지는 부하 |
| `crates/cdc-core`, `cdc-engine` | 공용 타입과 인터페이스, 엔진(수신, 저장, 재시작, 스냅샷 단계). DB 드라이버에 의존하지 않는다 |
| `crates/source-postgres` | 복제 스트림, `pgoutput` 디코더, 초기 스냅샷 |
| `crates/sink-postgres`, `sink-kafka` | 두 Sink |
| `crates/cdc-json`, `cdc-debezium` | 이벤트의 두 형식 |
| `crates/pg-connect`, `cdc-telemetry` | PostgreSQL 접속의 TLS, 로그와 지표 |
| `crates/cdc-testkit` | 시뮬레이션: 가짜 소스와 Sink, 고장 주입, 불변식 검사기 |
| `experiments/`, `scripts/`, `sql/` | 설계 전의 확인과 비교 실험, 검사 스크립트, 테이블 정의 |

크레이트 사이의 의존 방향은 규칙이며 `make check`가 검사한다.

## 개발 과정

Phase 1–10으로 나누어 만들었다: 논리 스트리밍, 엔진의 구조와 시뮬레이션, Sink 계약과 검증기, 여러 테이블과 타입, Kafka Sink, 초기 스냅샷, 운영 기능, 성능, 1.0. 단계마다 스펙과, 하지 않은 일과 실수까지 적은 개발 기록이 있다.

1.0 이후의 후보는 MySQL 소스, exactly-once 전달, 증분 스냅샷, 파일과 S3 Sink, 웹 관리 콘솔이다. 정해진 일정은 없다.

## 사용 허락

아직 라이선스를 정하지 않았다. 저장소는 공개되어 있으나, 이 코드를 사용, 수정, 배포할 허락은 주지 않은 상태다. 더 완성된 뒤에 정한다.
