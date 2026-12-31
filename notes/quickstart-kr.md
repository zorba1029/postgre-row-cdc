# 처음 시작하기

[English](quickstart.md) | 한국어

| 항목 | 기준 |
|---|---|
| 독자 | 자신의 PostgreSQL에 `cdc`를 처음 연결하는 운영자 |
| 용도 | 빌드에서 첫 대조까지의 명령. 설정의 뜻과 장애의 절차는 `operations.md`에 있다 |
| 확인 | `make quickstart`가 이 문서의 코드 블록을 위에서부터 그대로 실행한다. 바꾸는 것은 서버의 주소와 빌드 종류뿐이다 |

**필요한 것.** Rust 1.88 이상, C 컴파일러, make, perl(빌드), `psql`. PostgreSQL 15–19의 원본(`wal_level = logical`)과, Sink로 쓸 다른 PostgreSQL 서버 또는 Kafka 클러스터. 예의 주소 `source.example:5432`, `sink.example:5432`, `kafka.example:9092`와 비밀번호를 자신의 것으로 바꾼다.

## 1. 빌드

```sh
cargo build --release --locked
```

실행 파일은 `target/release/cdc`(파이프라인)와 `target/release/verifier`(대조)다.

## 2. 원본의 준비

원본의 관리자가 원본의 데이터베이스에서 실행한다. 여기서는 데이터베이스 `shop`의 테이블 둘을 전달한다.

```sql source
CREATE ROLE cdc_replicator LOGIN REPLICATION PASSWORD 'change-me-1';
CREATE ROLE cdc_verifier LOGIN REPLICATION PASSWORD 'change-me-2';
CREATE PUBLICATION shop_pub FOR TABLE public.orders, public.order_items
  WITH (publish = 'insert,update,delete,truncate');
GRANT SELECT ON public.orders, public.order_items TO cdc_replicator, cdc_verifier;
```

`pg_hba.conf`는 두 역할의 일반 접속과 `replication` 접속을 허용해야 한다. 슬롯은 만들지 않는다.

## 3. Sink의 준비

Sink 서버의 관리자가 실행한다. `shop_events`에는 이벤트가, `shop_verify`에는 대조의 작업 테이블이 들어간다.

```sql sink
CREATE ROLE cdc_sink LOGIN PASSWORD 'change-me-3';
CREATE DATABASE shop_events OWNER cdc_sink;
CREATE DATABASE shop_verify OWNER cdc_sink;
```

## 4. 설정

비밀번호는 소유자만 읽는 파일에 둔다.

```sh
umask 077
echo 'change-me-1' > source.pw
echo 'change-me-3' > sink.pw
cat > cdc.toml <<'END'
[source]
url = "postgresql://cdc_replicator@source.example:5432/shop"
password_file = "source.pw"
slot = "shop_cdc"
publication = "shop_pub"

[sink]
url = "postgresql://cdc_sink@sink.example:5432/shop_events"
password_file = "sink.pw"

[admin]
listen = "127.0.0.1:9187"
END
target/release/cdc --config cdc.toml config
```

다른 호스트의 서버에는 URL에 `?sslmode=verify-full&sslrootcert=/경로/ca.crt`를 붙인다(`operations.md` 7장).

## 5. 초기화와 첫 시작

`status`는 이때 종료 코드 1과 `attention no pipeline has started on this sink`를 낸다. 다른 `attention` 줄이 있으면 먼저 해결한다.

```sh
target/release/cdc --config cdc.toml setup sink
target/release/cdc --config cdc.toml status || true
```

파이프라인을 시작한다. 첫 시작은 슬롯을 만들고, 이미 있던 행을 스냅샷으로 전달한 뒤 변경을 따라간다. 운영에서는 끝나면 다시 시작하는 프로세스 관리자 아래에 둔다.

```sh
nohup target/release/cdc --config cdc.toml > cdc.log 2>&1 &
echo $! > cdc.pid
sleep 10
curl -fsS http://127.0.0.1:9187/health
target/release/cdc --config cdc.toml status
```

`/health`의 답은 `streaming`(스냅샷이 끝나지 않았으면 `snapshot`)이고, `status`의 종료 코드는 0이다.

## 6. 대조

원본에 쓰기가 계속되는 동안 실행해도 된다. 종료 코드 0과 `missing=0 extra=0 different=0`이면 Sink의 이벤트로 원본의 테이블이 복원된다.

```sh
export VERIFIER_SLOT=shop_cdc VERIFIER_PUBLICATION=shop_pub
export VERIFIER_SOURCE_URL="postgresql://cdc_verifier:change-me-2@source.example:5432/shop"
export VERIFIER_SINK_URL="postgresql://cdc_sink:change-me-3@sink.example:5432/shop_events"
export VERIFIER_WORK_URL="postgresql://cdc_sink:change-me-3@sink.example:5432/shop_verify"
target/release/verifier state --online --wait 60
```

## 7. 이벤트 보기

```sql events
SELECT s.table_name, e.event->>'op' AS op, count(*)
FROM row_events e JOIN row_schemas s ON s.relation_oid = e.relation_oid AND s.version = e.schema_version
GROUP BY 1, 2 ORDER BY 1, 2;
```

## 8. 멈추기

`TERM` 신호를 받으면 하던 커밋을 마치고 끝난다. 다시 시작하면 Sink의 위치에서 이어 간다. **멈춘 동안 원본은 슬롯의 WAL을 지우지 못한다.** 더 쓰지 않을 때는 파이프라인을 멈춘 뒤 원본에서 슬롯을 지운다(9장의 끝).

```sh
kill -TERM "$(cat cdc.pid)"
```

## 9. Kafka로 전달하기

같은 원본을 Kafka로도 전달하려면 Sink마다 슬롯과 설정 파일을 따로 둔다. 형식은 처음에 정하며 나중에 바꿀 수 없다(`operations.md` 10장). 브로커가 셋 이상이면 `replication = 3`으로 한다.

```sh
cat > kafka.toml <<'END'
[source]
url = "postgresql://cdc_replicator@source.example:5432/shop"
password_file = "source.pw"
slot = "shop_kafka"
publication = "shop_pub"

[sink]
url = "kafka://kafka.example:9092/shop"

[sink.kafka]
format = "debezium"
partitions = 3
replication = 1
END
target/release/cdc --config kafka.toml setup sink
target/release/cdc --config kafka.toml --once
target/release/cdc --config kafka.toml inspect --last 1
```

`--once`는 원본의 지금 위치까지 전달하고 끝난다. 계속 전달하려면 5장처럼 실행한다. 소비자는 `isolation.level=read_committed`로 토픽 `shop.public.orders`를 읽는다.

쓰지 않게 된 슬롯을 지운다. 지운 뒤에는 그 Sink로 이어 갈 수 없다.

```sql source
SELECT pg_drop_replication_slot('shop_kafka');
SELECT pg_drop_replication_slot('shop_cdc');
```
