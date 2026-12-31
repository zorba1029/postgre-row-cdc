# 직접 해 본 시험의 기록 (Phase 5 Step 3 시점)

[English](test-phase5-step3.md) | 한국어

- 날짜: 2026-12-19. 코드: 브랜치 `v0.5-generalization`, 커밋 `64d0f06`(Step 3)과 같은 내용.
- 독자: 이 프로젝트를 나중에 다시 보는 사람. 용도: 터미널 두 개로 파이프라인을 직접 돌려 보고, 화면에 나온 줄이 무엇을 뜻하는지 확인한다.
- 이 문서의 출력은 그날 실제로 나온 것이다. LSN, xid, 시각은 실행할 때마다 달라진다.

## 요약

원본 서버의 `orders`에 변경을 만들면 `cdc`가 그것을 Sink 서버의 `row_events`에 JSON 이벤트로 저장한다. 손으로 만든 변경 7건과 부하 생성기의 변경 36,185건이 모두 저장됐고, `verifier`의 세 대조에서 차이가 0이었다. 이 시험으로 눈으로 확인한 것은 다음 다섯 가지다.

1. 값이 타입을 가진다: `"id":4`, `"total_cents":1200`이 문자열이 아니라 수다.
2. 저장되는 이벤트가 2판이다: `v`, `op`, `key`, `before`, `after`. 테이블 이름은 이벤트 안에 없다.
3. 이벤트가 스키마의 판 `(relation_oid, version)`을 가리키고, 판은 그것을 처음 쓰는 이벤트와 같은 트랜잭션에 저장된다.
4. 논리 메시지(`pg_logical_emit_message`)가 와도 엔진이 멈추지 않는다.
5. 원본과 Sink가 일치한다: 빠진 것, 남는 것, 다른 것, 순서가 바뀐 것이 없다.

## 전체 흐름

```mermaid
sequenceDiagram
    autonumber
    participant T2 as 터미널 2<br/>producer, psql, verifier
    participant SRC as 원본 서버 :55472<br/>row_lab.orders
    participant CDC as 터미널 1<br/>cdc (엔진)
    participant SNK as Sink 서버 :55476<br/>row_events, row_schemas, row_checkpoint

    T2->>SRC: INSERT / UPDATE / DELETE (커밋)
    SRC-->>CDC: WAL의 변경 (논리 복제, pgoutput)<br/>Relation, Begin, Insert…, Commit
    Note over CDC: 디코더가 컬럼 타입에 따라 값을 바꾼다<br/>(int8 → 수, text → 문자열)
    CDC->>SNK: 한 트랜잭션으로 저장<br/>(새 판이면 row_schemas) + row_events + row_checkpoint
    SNK-->>CDC: 커밋됨
    CDC-->>SRC: 저장이 끝난 위치를 보고 (슬롯 전진)
    T2->>SNK: cdc inspect, psql로 조회
    T2->>SRC: verifier: 원본과 기준 슬롯을 읽음
    T2->>SNK: verifier: 저장된 이벤트를 읽어 비교
```

핵심 규칙은 5번과 6번의 순서다. 원본 서버에 보고하는 위치는 Sink가 저장을 끝낸 위치뿐이다(불변식 I5). 그래서 엔진이 중간에 죽어도 저장되지 않은 변경은 다시 전달된다.

## 준비: 시험용 환경

기본 실습 환경(55432/55436)은 쓰지 않았다. 그 Sink에는 Phase 4의 1판 이벤트가 있어서, 지금 코드의 `cdc setup`은 거기서 멈추고 지우라고 알린다. 대신 다른 포트에 별도의 Compose 프로젝트를 띄웠다.

```sh
cd ~/fun/rust-projects/postgres-cdc/postgres-row-cdc
unset DATABASE_URL
make build
make up SOURCE_PORT=55472 SINK_PORT=55476

export CDC_SOURCE_URL=postgresql://cdc_replicator:local_only@127.0.0.1:55472/row_lab
export CDC_SOURCE_ADMIN_URL=postgresql://postgres:local_only@127.0.0.1:55472/row_lab
export CDC_SINK_URL=postgresql://postgres:local_only@127.0.0.1:55476/row_sink
export VERIFIER_SOURCE_URL=postgresql://cdc_verifier:local_only@127.0.0.1:55472/row_lab
export VERIFIER_SINK_URL=$CDC_SINK_URL
export VERIFIER_WORK_URL=postgresql://postgres:local_only@127.0.0.1:55476/row_verify
export PAGER=cat

./target/debug/cdc setup
```

- `export` 줄은 터미널마다 실행해야 한다.
- `cdc setup`은 원본에 테이블, publication, 슬롯, 역할을 만들고 Sink에 테이블과 체크포인트를 만든다.
- `PAGER=cat`이 없으면 `psql`이 넓은 결과를 `less`로 보여 주고, 나오면 화면에 아무것도 남지 않는다.

그날 겪은 일 두 가지.

- 처음에 포트 55452/55456을 썼다가 `Bind for 127.0.0.1:55456 failed: port is already allocated`가 났다. 55456은 `make faults`의 프록시가 쓰는 포트다. 스크립트들이 쓰는 포트는 55433–55466 범위와 55492에 흩어져 있으므로 그 밖의 번호를 골라야 한다. 반쯤 만들어진 환경은 `docker compose -p postgres-row-cdc-55452-55456 down -v`로 지웠다.
- `psql`이 없어서 `zsh: command not found: psql`이 났다. `brew install libpq` 후 `brew link --force libpq`로 설치했다. 설치하지 않으려면 `docker exec -i postgres-row-cdc-55472-55476-source-1 psql -U postgres -d row_lab -c "..."`처럼 컨테이너 안의 것을 쓴다.

## 1. 엔진 실행 (터미널 1)

```sh
RUST_LOG=info,sink_postgres=debug ./target/debug/cdc
```

`sink_postgres=debug`는 행마다 `event` 줄을 보기 위한 것이다. 기본 수준(`info`)에서는 트랜잭션마다 `stored` 한 줄만 나온다.

```text
17:34:37.819  INFO stream{run=1}: cdc_engine::supervisor: consumer ready: public.orders mode=streaming start=0/197DBE8
17:34:37.849 DEBUG stream{run=1}: sink_postgres::sink: sink connected
17:34:37.856 DEBUG stream{run=1}: sink_postgres::sink: sink opened generation=1 floor=0/197DBE8 tables=0
```

| 줄 | 뜻 |
|---|---|
| `consumer ready … start=0/197DBE8` | Sink의 체크포인트에서 읽기를 시작한다. 슬롯의 위치가 아니라 Sink의 위치가 기준이다 |
| `stream{run=1}` | 두 Actor의 첫 번째 생애. 재시작하면 `run=2`가 된다 |
| `sink opened generation=1` | 이 Sink를 연 첫 번째 파이프라인. 열 때마다 1씩 오르고, 커밋할 때 세대를 확인한다(Sink 하나에 파이프라인 하나) |
| `floor=0/197DBE8` | 열 때 읽은 체크포인트. 이보다 앞에서 커밋된 트랜잭션이 다시 전달되면 쓰지 않는다 |
| `tables=0` | 저장된 스키마 판이 아직 없다 |

## 2. 변경 만들기 (터미널 2)

```sh
id=$(./target/debug/producer create "서울" 1200)
psql "$CDC_SOURCE_ADMIN_URL" -c "UPDATE orders SET status='paid' WHERE id=$id"
psql "$CDC_SOURCE_ADMIN_URL" -c "DELETE FROM orders WHERE id=$id"
psql "$CDC_SOURCE_ADMIN_URL" -c "SELECT pg_logical_emit_message(true, 'lab', 'hello')"
```

```text
UPDATE 1
DELETE 1
 pg_logical_emit_message
-------------------------
 0/19C9C28
(1 row)
```

`producer create`는 만든 주문의 id만 표준 출력에 낸다(그래서 `id=$(...)`로 받을 수 있다). `0/19C9C28`은 논리 메시지가 WAL에 기록된 위치다.

그날은 `psql`을 설치하기 전에 `producer create`를 몇 번 더 실행했기 때문에 주문이 네 개 만들어졌다.

| id | 한 일 | 원본에 남은 상태 |
|---|---|---|
| 1 | INSERT | `created` |
| 2 | INSERT, UPDATE | `paid` |
| 3 | INSERT | `created` |
| 4 | INSERT, UPDATE, DELETE | 없음 |

### 터미널 1에 나온 것

첫 이벤트. 스키마의 판이 만들어진다.

```text
17:34:58.240  INFO stream{run=1}: sink_postgres::sink: schema version table=public.orders relation=16386 version=1 first=0/19C5A28
17:34:58.241 DEBUG stream{run=1}: sink_postgres::sink: rows sent rows=1
17:34:58.241 DEBUG stream{run=1}: sink_postgres::sink: event op=INSERT table=public.orders commit=0/19C5A28 index=0 key=null before=null after={"customer":"서울","id":1,"note":null,"origin":null,"status":"created","total_cents":1200}
17:34:58.244  INFO stream{run=1}: sink_postgres::sink: stored commit=0/19C5A28 xid=755 events=1 inserted=1
```

id 4의 INSERT, UPDATE, DELETE.

```text
17:41:54.822 DEBUG … event op=INSERT table=public.orders commit=0/19C9A70 index=0 key=null before=null after={"customer":"서울","id":4,"note":null,"origin":null,"status":"created","total_cents":1200}
17:41:54.826  INFO … stored commit=0/19C9A70 xid=759 events=1 inserted=1
17:41:54.866 DEBUG … event op=UPDATE table=public.orders commit=0/19C9B28 index=0 key=null before={"customer":"서울","id":4,"note":null,"origin":null,"status":"created","total_cents":1200} after={"customer":"서울","id":4,"note":null,"origin":null,"status":"paid","total_cents":1200}
17:41:54.870  INFO … stored commit=0/19C9B28 xid=760 events=1 inserted=1
17:41:54.894 DEBUG … event op=DELETE table=public.orders commit=0/19C9BB8 index=0 key=null before={"customer":"서울","id":4,"note":null,"origin":null,"status":"paid","total_cents":1200} after=null
17:41:54.898  INFO … stored commit=0/19C9BB8 xid=761 events=1 inserted=1
```

읽는 법.

| 부분 | 뜻 |
|---|---|
| `schema version … version=1 first=0/19C5A28` | `orders`의 1판을 만들었다. `first`가 바로 아래 `stored commit=`과 같다. 판과 그 판을 처음 쓰는 이벤트가 같은 Sink 트랜잭션에 들어갔다는 뜻이다. 이후의 이벤트는 같은 판을 가리키므로 이 줄은 다시 나오지 않는다 |
| `commit=0/19C9A70 index=0` | 이벤트의 키. 원본 트랜잭션의 커밋 위치와 그 안의 순번이다. 같은 키가 다시 오면 `ON CONFLICT DO NOTHING`으로 걸러진다 |
| `"id":4`, `"total_cents":1200` | `int8` 컬럼의 값이 수로 실린다. Phase 4까지는 `"id":"4"`였다 |
| `key=null` | `orders`의 복제 식별자가 `FULL`이기 때문이다. 이 경우 키 대신 `before`에 행 전체가 온다 |
| `before`, `after` | INSERT는 `after`만, DELETE는 `before`만, UPDATE는 둘 다 |
| `table=public.orders` | 로그에만 있다. 저장되는 이벤트에는 테이블 이름이 없고 `relation_oid`와 `schema_version` 열이 그것을 가리킨다 |
| `stored … events=1 inserted=1` | 원본 트랜잭션 하나의 저장이 끝났다. 다시 전달된 트랜잭션이면 `inserted=0`이 된다 |
| 메시지 뒤에 줄이 없음 | 논리 메시지는 버려진다. 버렸다는 줄은 `source_postgres`의 debug 로그(`logical message dropped`)여서 이 설정에서는 보이지 않는다. `ERROR`나 `restarting`이 없으면 정상이다 |

## 3. 저장된 것 보기 (터미널 2)

```sh
./target/debug/cdc inspect
```

```text
0/19C5A28 #0 public.orders v1 {"v": 2, "op": "INSERT", "key": null, "after": {"id": 1, "note": null, "origin": null, "status": "created", "customer": "서울", "total_cents": 1200}, "before": null}
0/19C9458 #0 public.orders v1 {"v": 2, "op": "INSERT", "key": null, "after": {"id": 2, …}, "before": null}
0/19C9548 #0 public.orders v1 {"v": 2, "op": "UPDATE", "key": null, "after": {"id": 2, … "status": "paid", …}, "before": {"id": 2, … "status": "created", …}}
0/19C9610 #0 public.orders v1 {"v": 2, "op": "INSERT", "key": null, "after": {"id": 3, …}, "before": null}
0/19C9A70 #0 public.orders v1 {"v": 2, "op": "INSERT", "key": null, "after": {"id": 4, …}, "before": null}
0/19C9B28 #0 public.orders v1 {"v": 2, "op": "UPDATE", "key": null, "after": {"id": 4, … "status": "paid", …}, "before": {"id": 4, … "status": "created", …}}
0/19C9BB8 #0 public.orders v1 {"v": 2, "op": "DELETE", "key": null, "after": null, "before": {"id": 4, … "status": "paid", …}}
```

7줄이다(INSERT 4, UPDATE 2, DELETE 1). 줄의 구성은 `커밋 위치 #순번 테이블 v판 이벤트`이고, `public.orders v1`은 `row_schemas`와 조인해서 붙인 것이다. JSON 안의 키 순서가 로그와 다른 것은 `jsonb`가 키를 자기 순서로 저장하기 때문이다.

```sh
psql "$CDC_SINK_URL" -c "SELECT relation_oid, version, table_name, replica_identity, first_commit_lsn FROM row_schemas"
```

```text
 relation_oid | version | table_name | replica_identity | first_commit_lsn
--------------+---------+------------+------------------+------------------
        16386 |       1 | orders     | f                | 0/19C5A28
```

`columns` 열에는 여섯 컬럼이 테이블의 순서대로 기록돼 있다(`-x`를 주고 `jsonb_pretty(columns)`로 보면 읽기 쉽다).

| name | type | type_oid | key |
|---|---|---|---|
| id | int8 | 20 | true |
| customer | text | 25 | true |
| total_cents | int8 | 20 | true |
| status | text | 25 | true |
| note | text | 25 | true |
| origin | text | 25 | true |

모든 컬럼의 `key`가 `true`인 것은 식별자가 `FULL`일 때 서버가 그렇게 표시하기 때문이다. 그래서 이벤트의 `key`를 정할 때는 이 표시가 아니라 `replica_identity`(`f`)를 본다.

```sh
psql "$CDC_SINK_URL" -c "SELECT commit_lsn, event_index, xid, schema_version, commit_time, event->>'op' AS op FROM row_events ORDER BY 1, 2"
```

```text
 commit_lsn | event_index | xid | schema_version |          commit_time          |   op
------------+-------------+-----+----------------+-------------------------------+--------
 0/19C5A28  |           0 | 755 |              1 | 2026-12-19 08:34:58.23498+00  | INSERT
 0/19C9458  |           0 | 756 |              1 | 2026-12-19 08:36:30.322207+00 | INSERT
 0/19C9548  |           0 | 757 |              1 | 2026-12-19 08:37:31.147726+00 | UPDATE
 0/19C9610  |           0 | 758 |              1 | 2026-12-19 08:37:34.511451+00 | INSERT
 0/19C9A70  |           0 | 759 |              1 | 2026-12-19 08:41:54.811621+00 | INSERT
 0/19C9B28  |           0 | 760 |              1 | 2026-12-19 08:41:54.859298+00 | UPDATE
 0/19C9BB8  |           0 | 761 |              1 | 2026-12-19 08:41:54.887175+00 | DELETE
```

- `xid` 755–761은 엔진 로그의 `stored … xid=`와 같다.
- `commit_time`은 원본에서 그 트랜잭션이 커밋된 시각이다(UTC). 첫 줄 `08:34:58.235`는 한국 시간 17:34:58.235이고, 엔진이 `stored`를 찍은 것은 17:34:58.244다. 차이 약 9 ms가 그 이벤트의 전달 지연이다.

## 4. 검증 (터미널 2)

```sh
./target/debug/verifier reference start
./target/debug/producer load --seed 7 --sessions 3 --transactions 100 --journal /tmp/journal.jsonl
sleep 3
./target/debug/verifier state
./target/debug/verifier events
./target/debug/verifier journal /tmp/journal.jsonl
```

`verifier`는 저장된 이벤트를 서로 다른 세 기준과 비교한다. 파이프라인과 코드를 공유하지 않는다.

```mermaid
flowchart LR
    subgraph 원본 서버
        O[(orders<br/>현재 상태)]
        R[기준 슬롯<br/>test_decoding]
    end
    J[/journal.jsonl<br/>producer load의 기록/]
    subgraph Sink 서버
        E[(row_events)]
    end
    E -- "이벤트를 차례로 적용해<br/>테이블을 다시 만든다" --> S{{state}}
    O --> S
    R -- "서버가 따로 디코딩한 변경" --> V{{events}}
    E --> V
    J -- "커밋·롤백의 기록" --> W{{journal}}
    E --> W
```

| 대조 | 기준 | 잡아내는 것 |
|---|---|---|
| `state` | 원본 테이블의 현재 상태 | 최종 결과가 달라지는 누락, 중복, 값의 차이 |
| `events` | 같은 WAL을 서버가 `test_decoding`으로 디코딩한 것 | 건별 누락, 추가, 값의 차이, 순서 |
| `journal` | 부하 생성기가 적은 각 트랜잭션의 결과 | 커밋된 것이 없거나 두 번 있음, 롤백된 것이 있음 |

`reference start`를 부하보다 먼저 실행하는 이유는, 기준 슬롯이 만들어진 뒤의 변경만 서버가 보관하기 때문이다.

### 터미널 2의 결과

```text
reference slot=verifier_reference from=0/19C9DD0
INFO producer::load: load starts settings=Settings { seed: 7, run: 1, sessions: 3, transactions: 100, big_rows: 20000, two_phase: false } plan_only=false
load seed=7 run=1 sessions=3 transactions=300 committed=264 rolled_back=36 failed=1 unknown=0 reconnects=0 seconds=5.9
INFO verifier::state: copied to the work database source_rows=35716 events=36192
state source_rows=35716 events=36192 rebuilt_rows=35716 missing=0 extra=0 different=0
INFO verifier::events: reference read transactions=243 changes=36185 upto=0/2131860
events from=0/19C9DD0 upto=0/2131860 reference_transactions=243 reference_events=36185 sink_transactions=243 sink_events=36185 missing=0 extra=0 different=0 misordered=0
journal transactions=279 committed=243 rolled_back=36 unknown=0 missing=0 duplicated=0 rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0
```

`INFO`로 시작하는 줄은 표준 오류의 로그이고, 나머지는 표준 출력의 결과 줄이다. 스크립트는 결과 줄의 `필드=값`만 읽는다.

| 줄 | 뜻 |
|---|---|
| `load` | 세션 3개가 100개씩, 300개 트랜잭션을 5.9초에 실행했다. 커밋 264, 롤백 36. `unknown=0`은 결과를 알 수 없는 트랜잭션이 없다는 뜻이다. `failed=1`은 실패한 문장이 하나 있었다는 뜻이고, 그 트랜잭션의 결과도 기록대로 판정됐다 |
| `state` | 이벤트 36,192개로 다시 만든 테이블이 35,716행이고 원본도 35,716행이다. 빠진 행, 남는 행, 다른 행이 없다 |
| `events` | 기준 243개 트랜잭션·36,185개 변경과 Sink의 것이 수가 같고, 빠진 것·남는 것·다른 것·순서가 바뀐 것이 없다 |
| `journal` | 커밋된 243개는 Sink에 한 번씩 있고(`missing=0 duplicated=0`), 롤백된 36개는 없다(`rolled_back_present=0`). 세이브포인트로 되돌린 문장의 행도 없다(`undone_present=0`) |

숫자가 서로 다른 두 곳.

- **36,192와 36,185.** `state`는 Sink의 모든 이벤트를 쓰고, `events`는 `reference start` 이후의 구간(`from=0/19C9DD0`)만 본다. 차이 7은 그 전에 손으로 만든 이벤트다.
- **커밋 264와 243.** `load`의 21개 트랜잭션은 `orders`에 표지 행을 남기지 않아 `journal`의 대조 대상이 아니다. 전체도 300과 279로 같은 21만큼 다르고, 243은 `events`의 기준 트랜잭션 수와 같다.

### 그동안 터미널 1

```text
17:51:21.386 DEBUG … event op=INSERT table=public.orders commit=0/21312E8 index=4 key=null before=null after={"customer":"c1","id":1001000000020189,"note":null,"origin":"r1.s1.t99.n4","status":"created","total_cents":81909}
17:51:21.386 DEBUG … event op=DELETE table=public.orders commit=0/21312E8 index=5 key=null before={"customer":"c1","id":1001000000000254,"note":null,"origin":"r1.s1.t18.n23","status":"returned","total_cents":2249} after=null
17:51:21.387 DEBUG … event op=UPDATE table=public.orders commit=0/21312E8 index=6 key=null before={… "id":1001000000019993, "origin":"r1.s1.t78.n15","status":"shipped","total_cents":8835} after={… "origin":"r1.s1.t99.n7","status":"paid","total_cents":31332}
17:51:21.392  INFO … stored commit=0/21312E8 xid=1531 events=7 inserted=7
```

- 세 줄의 `commit=`이 같다. 한 원본 트랜잭션의 변경이고, `index`가 그 안의 순서다. `stored … events=7`이 그 트랜잭션 전체다.
- `origin`의 `r1.s1.t99.n4`는 부하 생성기가 행에 적는 출처다: 실행 1, 세션 1, 트랜잭션 99, 문장 4. `journal` 대조가 이것으로 행과 트랜잭션을 잇는다.
- `1001000000020189` 같은 큰 `bigint`도 수로 실린다.

## 5. 엔진 끝내기 (터미널 1)

터미널 1에서 Ctrl-C를 눌렀다.

```text
17:51:21.392  INFO stream{run=1}: sink_postgres::sink: stored commit=0/21312E8 xid=1531 events=7 inserted=7
^C18:01:34.288  INFO stream{run=1}: cdc_engine::supervisor: stop requested; storing what was received
18:01:34.288  INFO stream{run=1}: cdc_engine::supervisor: consumer stopped
```

| 줄 | 뜻 |
|---|---|
| `stop requested; storing what was received` | 종료 신호를 받았다. 새 변경을 읽는 것을 멈추고, 이미 받은 것을 Sink에 저장한다 |
| `consumer stopped` | 저장과 위치 보고를 마치고 두 Actor가 끝났다. 종료 코드는 0이다 |

엔진은 신호를 받고 바로 죽지 않고 정리한 뒤 끝난다. 두 줄의 시각이 같은 것은 저장할 것이 남아 있지 않았기 때문이다. 마지막 `stored`가 17:51이었고 그 뒤 10분 동안 원본에 변경이 없었다.

이렇게 끝난 뒤에는 원본의 슬롯 위치와 Sink의 체크포인트가 같아야 한다(`make verify`의 `graceful stop` 검사가 보는 조건). 터미널 2에서 확인했다.

```sh
psql "$CDC_SOURCE_ADMIN_URL" -c "SELECT confirmed_flush_lsn FROM pg_replication_slots WHERE slot_name='row_lab_slot'"
psql "$CDC_SINK_URL" -c "SELECT end_lsn, generation, owner FROM row_checkpoint"
```

```text
 confirmed_flush_lsn
---------------------
 0/2144B20

  end_lsn  | generation |         owner
-----------+------------+------------------------
 0/2144B20 |          1 | 18f29aaf04099b70-37269
```

두 값이 `0/2144B20`으로 같다.

| 값 | 뜻 |
|---|---|
| `confirmed_flush_lsn` | 엔진이 원본 서버에 "여기까지 저장했다"고 보고한 위치. 서버는 이보다 앞의 WAL을 지워도 된다 |
| `end_lsn` | Sink가 이벤트와 같은 트랜잭션으로 저장한 체크포인트. 다음 실행은 여기서 시작한다 |
| `generation` | 이 Sink를 연 횟수. 엔진을 다시 실행하면 2가 된다 |
| `owner` | 이 Sink를 연 엔진 프로세스가 정한 이름. 다른 파이프라인이 Sink를 열면 이 값이 바뀌고, 먼저 있던 쪽은 커밋할 때 그것을 알아차리고 `superseded`로 끝난다 |

위치가 마지막 이벤트(`0/21312E8`)보다 뒤에 있는 것도 정상이다. 부하가 끝난 뒤에도 원본의 WAL은 조금씩 늘어난다(`verifier`의 기준 슬롯 작업, 서버의 체크포인트 등). `orders`에 변경이 없는 동안에는 엔진이 서버의 keepalive를 받아 최대 10초에 한 번씩 위치만 전진시킨다. 그래서 테이블이 조용해도 슬롯이 WAL을 붙잡아 두지 않는다.

## 6. 재시작 뒤의 판 (이날은 실행하지 않음)

엔진을 다시 실행한 뒤, 주문을 하나 더 만든다.

```sh
./target/debug/producer create "부산" 500
psql "$CDC_SINK_URL" -c "SELECT relation_oid, version, first_commit_lsn FROM row_schemas"
```

기대하는 것: 엔진의 첫 부분이 `sink opened generation=2 … tables=1`이고 `schema version` 줄이 나오지 않으며, `row_schemas`는 여전히 1판 하나다. 다시 연 Sink가 저장된 판을 읽어 이어 가기 때문이다. 이 경로는 `make verify`의 `schema` 검사가 충돌 12회 뒤에 확인한다.

## 7. 정리

엔진이 끝난 상태에서 실행한다. 이 시험용 환경과 그 데이터만 지워진다.

```sh
docker compose -p postgres-row-cdc-55472-55476 down -v
```

## 이 시험이 보여 주지 않는 것

- 장애 상황(엔진의 충돌, 서버 재시작, 네트워크 단절)은 `make verify`와 `make faults`가 다룬다.
- `orders` 이외의 테이블, 다른 복제 식별자, TRUNCATE, 스키마 변경은 Step 4와 5의 범위다. 지금의 엔진은 `orders` 외의 테이블의 변경에서 멈춘다. 다른 타입의 값을 눈으로 보려면 테이블을 publication에 넣고, 엔진을 끈 채 `./target/debug/cdc tap --once`를 쓴다(저장 없이 이벤트만 보여 준다).
