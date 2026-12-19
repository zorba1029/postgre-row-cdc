# 개발 기록 — v0.5 (Phase 5: 일반화)

스펙은 `v0.5-spec.md`다. Step이 끝날 때마다 한 것, 확인한 것, 실행하지 않은 것, 실수를 적는다.

---

## Step 1: 스펙과 선행 확인 (완료 2026-12-19)

### 한 것

| 대상 | 내용 |
|---|---|
| `notes/v0.5-spec.md` | `v0.5-spec-draft.md`를 대체한다. 결정 13건을 제안대로 확정했다 |
| 선행 확인 | `postgres:17-alpine`의 임시 컨테이너에서 서버의 동작 8가지를 실행해 스펙 8장에 적었다 |
| 검토 | 독립 검토 15건(코드를 읽은 검토)과 클라우드 리뷰 10건을 반영했다(스펙 10장) |
| `notes/pg-row-dev-plan-spec.md` | Phase 5의 Step, 스트리밍을 미루는 제안, 왕복 지연 작업을 Step 6으로 앞당긴 결정 |

### 선행 확인에서 초안과 달랐던 것

- domain 컬럼에 대해 서버는 기반 타입의 이름을 보낸다. 초안은 domain을 텍스트로 뒀다.
- 진행 중인 트랜잭션을 스트리밍으로 받다가 끊으면, 받은 위치를 확인 위치로 보고했어도 서버는 처음부터 다시 보낸다(6만 행 가운데 49,839행을 받은 뒤 끊고 다시 연결하자 6만 행). 스트리밍이 "자주 끊기는 연결에서 큰 트랜잭션이 통과하지 못한다"를 해결하지 못한다.

### 검토에서 나온 현재 코드의 결함

- 원본에서 `pg_logical_emit_message`가 한 번 불리면 엔진이 멈춘다. 복제 클라이언트가 논리 메시지를 항상 요청하고, `source-postgres`가 그것을 오류로 끝낸다. Step 2에서 고친다.

### `main`의 CI 실패 한 건 (v0.4의 병합 직후)

`verify`의 `one`이 "a pipeline superseded while idle kept running"으로 실패했다. 같은 내용의 커밋이 브랜치의 CI와 로컬의 실행에서는 통과했다.

- 검사는 유휴 상태의 엔진을 밀어내고 Sink 연결을 끊은 뒤, 엔진이 다음 유휴 전진에서 Sink를 쓰다가 끝나기를 40초 기다린다.
- 실패한 실행의 엔진 로그는 시작 줄 하나뿐이고 42초 동안 아무 일도 없었다.
- 유휴 전진은 원본의 WAL이 움직였을 때만 일어난다. 이 검사는 기다리는 동안 원본에 아무것도 쓰지 않는다. 통과한 실행에서는 직전 단계가 남긴 서버의 기록(체크포인트 등)이 그 사이에 WAL을 움직였을 것으로 본다. 실패한 실행에서 WAL이 움직이지 않았다는 것을 직접 확인하지는 못했다(로그에 위치가 없다).
- 검사가 발행되지 않은 테이블에 쓰도록 고쳤다. 고친 뒤 `ONLY="one"` 3회 통과. 고치기 전에도 로컬에서는 통과했으므로 이 3회가 원인을 증명하지는 않는다.
- 엔진의 결함은 아니라고 본다. 밀려난 엔진이 Sink를 쓸 일이 없으면 끝나지 않는 것은 S6의 설계다(커밋할 때 세대를 검사한다).

---

## Step 2: 내부 모델과 디코더 (완료 2026-12-19)

값은 아직 전부 텍스트로 싣고, 저장되는 이벤트의 형식(1판)과 `orders` 한 테이블이라는 범위는 그대로다. 바뀐 것은 모델의 모양과 디코더가 읽는 메시지의 범위다.

### 한 것

| 대상 | 내용 |
|---|---|
| `cdc-core` | 스펙 3.1의 모델. `Cell` → `Value`(`Bool`, `Int`, `Float` 추가), `Old::{None, Key, Full}`, `RowOp`와 `Op`(`Truncate`는 `Op`에만), `TxInfo`, `Change::Begin`의 `commit_time`, `Change::Truncate`, `Column.type_name`. `RowEvent`는 `position`, `index`, `tx: Option<TxInfo>`, `old`, `new` |
| `source-postgres`의 디코더 | Type(`Y`)을 기억해 컬럼의 타입 이름에 쓴다. Truncate(`T`) → `Change::Truncate`. Origin(`O`)과 논리 메시지(`M`)는 형식을 확인하며 읽고 버린다. 이전 튜플의 종류(`K`/`O`)를 `Old`로 구분한다. Begin의 커밋 시각을 1970년 기준 마이크로초로 바꾼다 |
| `source-postgres/src/types.rs` | 내장 타입 43종과 그 배열 타입의 OID → 이름 표. 표에 없고 서버도 이름을 보내지 않은 타입은 `oid:<번호>` |
| `source-postgres`의 Source | 복제 클라이언트가 따로 올려 주는 논리 메시지를 오류로 끝내지 않고 버린다(debug 로그). 복제 연결의 세션 설정을 시작 옵션으로 고정한다: `datestyle=ISO`, `intervalstyle=postgres`, `extra_float_digits=3`, `timezone=UTC`, `bytea_output=hex` |
| `cdc-engine` | Sink Actor가 `Change::Truncate`를 테이블마다 이벤트 하나로 만든다(순번은 서버가 적은 순서). 행과 TRUNCATE가 키를 받는 곳을 한 함수로 모았다 |
| `sink-postgres` | 새 모델을 받아 1판 JSON을 그대로 만든다. `orders`가 아닌 테이블과 TRUNCATE는 지금처럼 치명적 오류다. 텍스트가 아닌 값은 "아직 저장할 수 없다"는 오류다(Step 3에서 없앤다) |
| `cdc tap` | 발행된 어느 테이블이든 보여 준다. TRUNCATE와 논리 메시지도 한 줄로 보여 준다 |
| `cdc-testkit`, `experiments/kafka-contract` | 새 모델에 맞춘 최소 수정. 시뮬레이션의 커밋 시각은 위치에서 만든 값이다 |
| `scripts/verify.sh` | `msg`: 트랜잭션 밖 1건, 메시지만 있는 트랜잭션 1건, 행의 앞뒤 2건의 논리 메시지를 낸 뒤 엔진이 재시작 없이 그 행 하나만 저장하는지 본다 |

### 스펙과 다르게 한 것

- `Value`에 같음을 줬다(`Float`는 비트로 비교). 스펙 3.1은 `Value`를 `Eq`가 아닌 것으로 두고 시험용 타입만 비트로 비교한다고 했다. `Change`와 `RowEvent`를 `==`로 비교하는 곳이 엔진의 시험, 시뮬레이션의 검사기, 디코더의 속성 테스트에 걸쳐 있어 규칙을 한 곳에 뒀다. 스펙 3.1을 고쳤다.
- 세션 설정을 "시작할 때 확인"하는 것은 넣지 않았다. 설정이 적용되는지는 아래처럼 한 번 확인했다. 시작 검사로 넣는 것은 값이 실제로 타입으로 바뀌는 Step 3에서 한다.

### 확인한 것

- `make check` 통과. 디코더의 단위 테스트에 이전 튜플 없음/`K`/`O`(UPDATE와 DELETE), Type에서 온 이름과 표에서 온 이름, domain(스키마가 빈 이름), 이름 없는 타입, Truncate의 옵션과 거부되는 경우 4가지, Origin과 논리 메시지가 디코더의 상태를 바꾸지 않는 것, 커밋 시각의 기준 변환을 넣었다.
- 속성 테스트의 모델에 Truncate, Type, Origin, 논리 메시지를 넣었다. `PROPTEST_CASES=200000`으로 4개 속성 통과.
- `make sim`(5,000 seed) 통과.
- 세션 설정: 임시 컨테이너에서 `cdc_replicator`의 기본값을 `datestyle=German, DMY`, `intervalstyle=sql_standard`, `timezone=Asia/Seoul`, `bytea_output=escape`, `extra_float_digits=-3`으로 바꾸고 `timestamptz`, `date`, `float8`, `float4`, `bytea`, `interval` 컬럼의 테이블을 발행에 넣었다. 같은 설정의 `psql`은 `19.12.2026 15:04:05.123456 KST`, `0.3`, `a\000b`, `+1-2 +3 +4:05:06`을 보였고, `cdc tap`은 `2026-12-19 06:04:05.123456+00`, `0.30000000000000004`, `\x610062`, `1 year 2 mons 3 days 04:05:06`을 받았다. 시작 옵션이 역할의 기본값보다 앞선다.
- `make verify` 전체(기본값: 100만 행, 충돌 12회, 유휴 600초) ALL PASS: `4 msg 6 5 stop 3 9 match one 8 7 hang quiet load i7`. `msg`는 논리 메시지 4건 뒤에 재시작 없이 행 하나만 저장됐다. `load`는 518,073개 이벤트에서 세 비교의 차이 0.
- `experiments/kafka-contract`: `cargo clippy -D warnings` 통과. `ONLY=errors` 5가지 통과. `ONLY=s1`은 아래의 수정 뒤 8회(파티션 1개와 3개, 16건) 통과.

### Kafka 실험의 `s1`이 가끔 실패하던 것

`s1`(확인된 커밋 뒤에 브로커를 강제 종료하고 다시 읽는다)이 이번 변경 뒤 5회 가운데 2회 실패했다. 이번 변경 전의 커밋(`dea0c83`)을 따로 꺼내 돌려도 13회 가운데 3회 실패했으므로 이번 변경이 만든 것이 아니다.

- 본 실패는 두 가지다. 변경 전 커밋에서는 검사가 `NotLeaderForPartition`으로 끝났다. 변경 뒤 코드에서는 검사가 읽기는 했으나 "체크포인트가 확인된 커밋보다 뒤에 있다, 체크포인트 이하의 이벤트가 없다"고 답했다(체크포인트 `1/48C000`, 확인된 위치 `1/48F000`).
- 검사는 브로커가 다시 답하기 시작한 직후에 한 번 읽는다. 브로커는 답하기 시작한 뒤에도 몇 초 동안 파티션의 리더를 정하고 마지막 트랜잭션을 복구한다.
- 재시작 직후의 검사를 30초까지 되풀이하도록 고쳤다(`check_settled`). 잃은 커밋은 다시 읽어도 나타나지 않으므로, 되풀이가 S1의 위반을 가리지 않는다. 좋지 않았던 답은 로그에 남기고 통과 줄 앞에 적는다.
- 고친 뒤 8회에서 처음 답이 `NotLeaderForPartition`이었다가 통과한 것이 2건 있었다. 두 번째 형태("확인된 커밋보다 뒤")는 고친 뒤에 다시 나오지 않았다. 그것이 기다리면 사라지는 답이라는 것은 직접 보지 못했다. 다시 나오고 30초 뒤에도 그대로면 S1의 위반으로 봐야 한다.
- `notes/kafka-contract-report.md`의 S1 판정("성립")은 바꾸지 않았다.

### 실행하지 않은 것

- `make faults`, `make verifier-check`, `make bench`. 엔진의 흐름은 바꾸지 않았고(이벤트를 만드는 곳만 한 함수로 모았다) `make sim`과 `make verify`가 그것을 덮는다고 봤다. CI가 push 뒤에 `verifier-check`와 `faults`를 돌린다.
- Kafka 실험의 나머지 시나리오(`s2 s3 s4 i6 cost discard`).
- TRUNCATE와 Type 메시지를 실제 서버에서 받아 저장하는 경로. 디코더는 읽지만 Sink가 아직 `orders`만 받으므로 Step 3과 4에서 확인한다. `cdc tap`으로는 다른 테이블의 행을 받는 것만 봤다.

### 실수

- 이전 Step들에서 `.omc/` 아래의 도구 상태 파일 4개를 커밋했다(`crates/cdc-testkit`, `experiments/kafka-contract`. `main`에도 들어가 있다). 추적을 끊고 `.gitignore`에 넣었다(`015e0b6`).
- `cdc tap`이 논리 메시지에서 멈추는 것을 Source만 고치고 놓쳤다. 세션 설정을 확인하던 중에 드러나 고쳤다.
- 디코더가 Origin과 논리 메시지를 처음에는 내용을 보지 않고 통째로 버리게 썼다. 길이가 틀린 메시지를 받아들이게 되어 "잘린 메시지는 오류" 속성과 맞지 않으므로 형식대로 읽게 고쳤다.
- 변경 전 커밋에서 Kafka 실험을 돌릴 때 빌드 위치를 바꾸는 환경 변수를 줘서, 스크립트가 실행 파일을 찾지 못하고 "broker not ready"로 6회(각 90초)를 보냈다.
