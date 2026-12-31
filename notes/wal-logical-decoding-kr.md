# WAL은 누가 읽는가: logical decoding과 SQL 함수

[English](wal-logical-decoding.md) | 한국어

consumer는 WAL 파일을 직접 읽지 않는다. Postgres 서버가 WAL을 읽어 해석(logical decoding)하고, consumer는 그 결과를 SQL 함수의 반환값으로 받는다.

대상 코드 (`src/consumer.rs`):

```rust
let rows = db.query(
    "SELECT data FROM pg_logical_slot_peek_binary_changes(
 'row_lab_slot', NULL, 1000, 'proto_version','1','publication_names','row_lab_pub')",
    &[],
)?;
```

## 이 쿼리에서 일어나는 일

1. `pg_logical_slot_peek_binary_changes(...)`를 호출하면 서버가 `row_lab_slot`에 기록된 위치부터 WAL을 읽는다.
2. 서버가 WAL 레코드를 트랜잭션 단위로 재조립하고, 커밋된 트랜잭션만 커밋 순서대로 내보낸다.
3. `pgoutput` 플러그인이 이를 논리적 변경 메시지(Begin / Insert / Update / Delete / Commit)로 바꾼다. 이때 `row_lab_pub` publication에 속한 테이블만 걸러낸다.
4. 그 바이너리 메시지가 `data` 컬럼(bytea)으로 한 행씩 돌아오고, consumer 코드는 이 바이트를 파싱한다.

## 인자의 의미

| 인자 | 값 | 의미 |
|---|---|---|
| `slot_name` | `'row_lab_slot'` | 읽을 replication slot |
| `upto_lsn` | `NULL` | 읽을 LSN 상한. `NULL`이면 제한 없음 |
| `upto_nchanges` | `1000` | 반환할 변경 수의 상한 (아래 주의 참고) |
| `proto_version` | `'1'` | pgoutput 프로토콜 버전 |
| `publication_names` | `'row_lab_pub'` | 변경을 걸러낼 publication |

## 왜 WAL 파일을 직접 읽지 않는가

- **WAL은 물리적 포맷이다.** "어느 파일의 어느 페이지에 이 바이트를 썼다" 수준이라 테이블명이나 컬럼 타입이 없다. 해석하려면 그 시점의 시스템 카탈로그가 필요한데, 이는 서버만 알고 있다.
- **트랜잭션이 뒤섞여 있다.** 여러 트랜잭션의 레코드가 섞여 기록되고 롤백된 것도 포함되므로, 직접 재조립해야 한다.
- **슬롯이 WAL 보존을 보장한다.** 슬롯은 consumer가 아직 읽지 않은 WAL을 서버가 지우지 않게 막아준다. 파일을 직접 읽으면 이 보장이 없다.
- **파일 접근 권한이 필요하다.** WAL은 서버의 `pg_wal/` 디렉터리에 있어서 원격 클라이언트는 접근할 수 없다.

## 주의할 점

- **`peek`은 슬롯을 전진시키지 않는다.** 같은 변경이 다음 호출에도 다시 나온다. 소비하려면 `pg_logical_slot_get_binary_changes`를 쓰거나 `pg_replication_slot_advance`로 위치를 옮겨야 한다.
- **`1000`은 정확한 상한이 아니다.** `upto_nchanges`는 트랜잭션 경계에서만 확인되므로, 큰 트랜잭션이 있으면 1000행보다 많이 반환될 수 있다.

## SQL 함수 방식과 스트리밍 방식

| | SQL 함수 (이 프로젝트) | Replication 프로토콜 |
|---|---|---|
| 호출 | `pg_logical_slot_peek/get_binary_changes` | `START_REPLICATION SLOT ... LOGICAL` |
| 전달 방식 | 폴링 (consumer가 주기적으로 조회) | 스트리밍 (서버가 변경을 밀어줌) |
| 연결 | 일반 SQL 연결 | replication 전용 연결 |
| 용도 | 학습, 실험, 디버깅 | 실제 CDC 도구 (Debezium 등) |

어느 방식이든 WAL 디코딩은 서버가 한다.
