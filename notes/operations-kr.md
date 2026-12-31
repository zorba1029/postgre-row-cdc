# pg-row-cdc 운영 문서

[English](operations.md) | 한국어

| 항목 | 기준 |
|---|---|
| 독자 | 파이프라인(`cdc`)을 실험실 밖의 원본과 Sink에 연결해 실행하는 운영자 |
| 용도 | 원본과 Sink의 준비, 설정, 관찰, 대조, 자주 생기는 상황의 절차 |
| 수준 | 절차와 설정값. 설계의 이유는 `v0.8-spec.md`와 그 앞의 스펙에 있다 |
| 기준 | v1.0. 처음 시작하는 순서는 `quickstart.md`에 있다. 여기 적힌 것은 `make ops`, `make security`가 실행해 확인한 것이며, 확인하지 않은 것은 9장에 따로 적는다 |

**요약.** 파이프라인 하나는 슬롯 하나, Publication 하나, Sink 하나를 맡는다. 운영자가 원본에 Publication과 역할을 만들고, `cdc setup sink`로 Sink를 초기화한 뒤 `cdc`를 실행한다. 실행 중에는 `/metrics`와 `cdc status`로 지연과 주의할 점을 보고, `verifier state --online`으로 쓰기를 멈추지 않고 대조한다. 프로세스는 스스로 다시 시작하지 않는 오류에서 끝나므로, 프로세스 관리자(systemd, 컨테이너 런타임)가 다시 시작하게 한다.

## 1. 원본의 준비

`cdc setup source`는 실험실의 테이블과 이름만 다룬다. 다른 원본에서는 관리자가 아래를 직접 실행한다.

```sql
-- 서버 설정: wal_level = logical (다시 시작 필요), max_replication_slots, max_wal_senders 여유
-- 슬롯이 붙잡을 WAL의 상한: max_slot_wal_keep_size (넘으면 슬롯이 무효화된다. 5장)
CREATE ROLE cdc_replicator LOGIN REPLICATION PASSWORD '...';
CREATE PUBLICATION shop_pub FOR TABLE public.orders, public.order_items
  WITH (publish = 'insert,update,delete,truncate');
GRANT SELECT ON public.orders, public.order_items TO cdc_replicator;  -- 스냅샷이 읽는다
-- 대조를 할 경우: 읽기와 복제 권한을 가진 역할 하나 더
CREATE ROLE cdc_verifier LOGIN REPLICATION PASSWORD '...';
GRANT SELECT ON public.orders, public.order_items TO cdc_verifier;
```

- `pg_hba.conf`에 두 역할의 일반 접속과 `replication` 접속을 허용한다.
- Publication에는 일반 테이블만 둔다. 행 필터, 컬럼 목록, 생성 컬럼의 게시는 거부된다.
- 키가 없는 테이블의 `UPDATE`, `DELETE`를 전달하려면 `REPLICA IDENTITY`를 정한다(`FULL` 또는 인덱스).
- 슬롯은 만들지 않는다. 파이프라인이 처음 시작할 때 만들고, 그때 테이블에 있는 행을 스냅샷으로 전달한다.

준비가 맞는지는 `cdc status`가 알린다(4장): Publication이 없음, 게시하지 않는 동작, 읽을 권한이 없는 테이블, 거부 대상.

## 2. 설정

값의 출처는 셋이고 앞의 것이 이긴다: 환경 변수, 설정 파일(`cdc --config FILE` 또는 `CDC_CONFIG=FILE`), 기본값. 모르는 키와 잘못된 값은 시작하기 전에 거부된다. `cdc config`는 모든 설정의 값과 출처를 출력하며 비밀번호는 가린다.

```toml
[source]
url = "postgresql://cdc_replicator@db1.internal:5432/shop?sslmode=verify-full&sslrootcert=/etc/cdc/ca.crt"
password_file = "/run/secrets/source"   # 첫 줄이 비밀번호. 소유자만 읽게 한다
slot = "shop_cdc"                       # 소문자, 숫자, _ ; 40바이트까지
publication = "shop_pub"

[sink]
url = "kafka://k1:9092,k2:9092/shop"    # 또는 postgresql://...
# password_file = "/run/secrets/sink"

[sink.kafka]
partitions = 3
replication = 3

[sink.kafka.client]                     # librdkafka에 그대로 넘긴다
"security.protocol" = "SASL_SSL"
"sasl.mechanism" = "SCRAM-SHA-256"
"sasl.username" = "cdc"
"sasl.password" = "..."
"ssl.ca.location" = "/etc/cdc/kafka-ca.crt"

[pipeline]
stats_secs = 60

[admin]
listen = "127.0.0.1:9187"
```

| 파일의 이름 | 환경 변수 | 기본값 | 뜻 |
|---|---|---|---|
| `source.url`, `sink.url` | `CDC_SOURCE_URL`, `CDC_SINK_URL` | 실험실 | 원본, Sink(`kafka://호스트:포트[,…]/접두사`이면 Kafka) |
| `source.password_file`, `sink.password_file` | `CDC_SOURCE_PASSWORD_FILE`, `CDC_SINK_PASSWORD_FILE` | 없음 | URL의 사용자 비밀번호가 든 파일 |
| `source.slot`, `source.publication` | `CDC_SLOT`, `CDC_PUBLICATION` | `row_lab_slot`, `row_lab_pub` | 이름 |
| `pipeline.batch_rows`, `pipeline.batch_age_ms` | `CDC_BATCH_ROWS`, `CDC_BATCH_AGE_MS` | 1000, 50 | 커밋 하나에 묶는 행 수와 기다리는 시간 |
| `pipeline.sink_call_secs`, `pipeline.connect_secs` | `CDC_SINK_CALL_SECS`, `CDC_CONNECT_SECS` | 30, 10 | Sink 호출, 접속의 제한 시간 |
| `pipeline.backoff_min_secs`, `pipeline.backoff_max_secs` | `CDC_BACKOFF_MIN_SECS`, `CDC_BACKOFF_MAX_SECS` | 1, 30 | 다시 시작하기 전의 대기 |
| `pipeline.idle_secs` | `CDC_IDLE_SECS` | 10 | 원본이 조용할 때 위치를 전진시키는 간격 |
| `pipeline.idle_check_secs` | `CDC_IDLE_CHECK_SECS` | 10 | 커밋이 없을 때 Sink의 소유권과 요청을 확인하는 간격(0: 하지 않음) |
| `pipeline.stats_secs` | `CDC_STATS_SECS` | 60 | 로그의 통계 줄 간격(0: 없음) |
| `pipeline.stage_times` | `CDC_STAGE_TIMES` | 0 | 1이면 구간별 시간을 잰다(아래 4장) |
| `snapshot.mode`, `snapshot.chunk_blocks`, `snapshot.workers`, `snapshot.start_secs` | `CDC_SNAPSHOT`, `CDC_SNAPSHOT_CHUNK_BLOCKS`, `CDC_SNAPSHOT_WORKERS`, `CDC_SNAPSHOT_START_SECS` | `initial`, 512, 4, 300 | 스냅샷 |
| `sink.postgres.insert_rows` | `CDC_SINK_INSERT_ROWS` | 2000 | PostgreSQL Sink가 한 번에 보내는 행 수. 이보다 큰 트랜잭션은 이만큼마다 왕복 한 번이 든다. Sink까지의 왕복이 길면(수십 ms) 5000 이상으로 올린다: 20 ms에서 50만 행 트랜잭션이 2,000일 때 초당 약 3.8만 행, 5,000일 때 약 5.7만 행이었다. 메모리에 그만큼의 행을 둔다(행이 수십 kB이면 낮춘다) |
| `sink.kafka.*` | `CDC_KAFKA_PARTITIONS` 등 | `cdc config` 참조 | Kafka Sink |
| `sink.kafka.format` | `CDC_KAFKA_FORMAT` | `native` | 레코드의 형식. `debezium`이면 Debezium 호환(10장). Sink를 처음 초기화할 때 정하며 바꿀 수 없다 |
| `sink.kafka.tombstones` | `CDC_KAFKA_TOMBSTONES` | `native`에서 0, `debezium`에서 1 | 1이면 키가 있는 DELETE 뒤에 같은 키의 삭제 표식(값이 null인 레코드)을 쓴다 |
| `sink.kafka.keys` | `CDC_KAFKA_KEYS=스키마.테이블=컬럼+컬럼,…` | 없음 | 식별자가 `FULL`, `NOTHING`인 테이블의 레코드 키. 파일에서는 `"public.orders" = ["id"]` |
| `sink.kafka.client` | `CDC_KAFKA_CLIENT=이름=값,…` | 없음 | Kafka 클라이언트 설정 |
| `admin.listen` | `CDC_ADMIN_LISTEN` | 없음(듣지 않음) | `/metrics`, `/status`, `/health`의 주소 |
| `admin.allow_remote` | `CDC_ADMIN_ALLOW_REMOTE` | 0 | 1이면 다른 호스트가 닿을 수 있는 주소도 연다. 아니면 시작을 거부한다 |
| `log.format` | `CDC_LOG_FORMAT` | `text` | `json`이면 한 줄에 JSON 객체 하나 |

설정은 시작할 때만 읽는다. **Sink 하나는 슬롯 하나의 것이다.** 사용 중인 Sink에 다른 슬롯 이름으로 실행하면 `a sink belongs to one slot`으로 거부되고 Sink는 바뀌지 않는다.

## 3. 시작과 종료

```sh
cdc --config /etc/cdc/cdc.toml setup sink    # Sink의 테이블(또는 토픽)을 만들고 이 원본의 것으로 초기화
cdc --config /etc/cdc/cdc.toml               # 실행. 슬롯이 없으면 만들고 스냅샷을 읽은 뒤 변경을 전달한다
```

- 정상 종료: `SIGTERM` 또는 `SIGINT`. 종료 코드 0.
- 일시적 오류(접속 끊김, 제한 시간)는 프로세스 안에서 1–30초 간격으로 다시 시작한다(`restarting`).
- Kafka Sink에서 시작이 `a transaction of the sink has not ended`로 거듭 포기되면, 브로커가 받아들인 커밋의 레코드를 아직 읽을 수 있게 만들지 못한 것이다(위치 토픽의 동기화된 복제본이 `min.insync.replicas`보다 적다). 빠진 브로커가 돌아오면 파이프라인이 스스로 이어 간다. 그동안 원본의 슬롯은 WAL을 붙잡는다.
- 그 밖의 오류는 프로세스를 끝낸다(종료 코드 1). 시작 검사의 거부(슬롯이 없음, 무효화됨, Sink보다 앞섬, 다른 원본의 Sink, 다른 슬롯의 Sink), TLS 실패, `superseded`가 여기에 속한다. 자동으로 다시 시작하게 하되, 같은 이유로 반복해서 끝나면 5장의 절차를 본다.
- 한 Sink에는 파이프라인 하나만 쓴다. 두 번째 파이프라인이 Sink를 열면 첫 번째는 `superseded`로 끝난다.

## 4. 관찰

**`cdc status [--json] [--max-lag-bytes N]`.** 원본과 Sink를 읽기만 하며 파이프라인이 실행 중이 아니어도 동작한다. 종료 코드 0은 할 일이 없음, 1은 주의가 필요함(사유마다 `attention …` 줄), 2는 조회하지 못함이다.

```text
source id=7445…/shop timeline=1 wal_end=3/A1C0F28 version=17.12
slot name=shop_cdc exists=true wal_status=reserved active=true active_pid=412 confirmed=3/A1C0EF0 retained_bytes=56
publication name=shop_pub publishes=insert,update,delete,truncate tables=2
sink type=kafka initialised=true source=7445…/shop timeline=1 position=3/A1C0EF0 owner=… generation=4
lag bytes=56
table name=public.orders published=true select=true snapshot=done snapshot_lsn=0/1A2B3C0 schema_versions=2 versions_since_snapshot=1
status result=ok
```

주의 사유: 슬롯이 무효화되었거나 WAL이 보존 한도를 넘음, 슬롯을 읽는 연결이 없음(파이프라인이 실행 중이 아님), Publication이 없거나 일부 동작을 게시하지 않음, 거부 대상(행 필터, 컬럼 목록, 일반 테이블이 아닌 것), 읽을 권한이 없는 테이블, 초기화되지 않은 Sink, 다른 원본이나 타임라인의 Sink, Sink에 위치가 있는데 슬롯이 없음, `--max-lag-bytes`를 넘는 지연, Publication에 없는 테이블에 대한 요청, 읽기를 기다리는 테이블이 있는데 파이프라인이 없음.

`versions_since_snapshot`이 0이 아닌 테이블은 마지막 스냅샷 뒤에 스키마가 바뀐 테이블이다. 기존 행을 바꾸는 DDL(기본값이 있는 컬럼 추가, 컬럼 이름 변경)이었다면 이벤트만으로는 테이블을 복원할 수 없으므로 `cdc snapshot`으로 다시 읽게 한다. 파이프라인은 이것을 판정하지 못한다.

**실행 중인 프로세스**(`admin.listen`의 주소. 인증이 없으므로 로컬 주소나 신뢰하는 망에서만 연다. 로컬이 아닌 주소에는 `admin.allow_remote = 1`이 필요하다. 연결은 한 번에 32개, 하나에 10초까지 받는다).

| 경로 | 내용 |
|---|---|
| `GET /health` | 변경을 전달하는 중이거나 스냅샷을 읽는 중이면 200, 시작 중이거나 다시 시작을 기다리는 중이면 503 |
| `GET /status` | 단계, 이름, 위치, 지연, 누적 수를 JSON으로 |
| `GET /metrics` | Prometheus 텍스트 형식 |

| 지표 | 볼 것 |
|---|---|
| `cdc_lag_bytes` | 원본의 WAL 끝과 Sink의 위치의 차이. 계속 늘면 Sink가 원본보다 느리다 |
| `cdc_lag_seconds` | 받았으나 커밋하지 못한 가장 오래된 트랜잭션의 나이. 따라잡았으면 0 |
| `cdc_rows_received_total`, `cdc_rows_committed_total` | 받은 행과 커밋한 행. 다시 전달하면 뒤의 것이 더 크다 |
| `cdc_commit_seconds` | Sink 커밋 하나의 시간(히스토그램) |
| `cdc_backpressure_seconds_total` | 수신 쪽이 Sink를 기다린 시간 |
| `cdc_restarts_total` | 다시 시작한 횟수. 늘면 로그의 `restarting` 줄에 이유가 있다 |
| `cdc_snapshot_rows_total{table}`, `cdc_snapshot_tables_done_total` | 스냅샷의 진행 |
| `cdc_phase{phase}`, `cdc_up` | 단계(`starting`, `snapshot`, `streaming`, `waiting`) |

지표를 수집하지 않아도 로그에 `stats_secs`마다 한 줄이 남는다: `statistics phase=streaming rows=… transactions=… commits=… commit_ms=… waited_ms=… checkpoint=… lag_bytes=… lag_s=… restarts=…`. 로그는 표준 오류로 나가며 `log.format = "json"`이면 한 줄이 JSON 객체다.

**구간별 시간.** `pipeline.stage_times = 1`이면 파이프라인이 구간마다 걸린 시간을 더한다. `/metrics`에 `cdc_stage_seconds_total{stage}`와 `cdc_stage_measurements_total{stage}`가 생기고, 단계(스냅샷, 스트림)를 떠날 때와 끝날 때 로그에 `stages phase=… seconds=… rows=… … times=source=… mailbox=… write=… commit=… drain=… close=… prepare=… shut=… decode=… encode=… exchange=… finish=…` 한 줄이 남는다. 앞의 여덟(`source`: 원본을 기다림, `mailbox`: Sink 쪽이 받을 것을 기다림, `write`, `commit`: Sink의 쓰기와 커밋, `drain`, `close`, `prepare`, `shut`: 시작과 끝)은 두 액터의 시간을 나눈 것이고, 뒤의 넷은 그 일부다(`decode`는 `source`의, `encode`는 `write`의, `exchange`는 `write`와 `commit`의, `finish`는 `commit`의). 느린 곳을 찾을 때 켠다. 기본은 끔이다.

## 5. 절차

| 상황 | 확인 | 할 일 |
|---|---|---|
| 지연이 계속 는다 | `cdc_lag_bytes`, `cdc_commit_seconds`, `cdc_backpressure_seconds_total` | Sink의 처리량을 본다. 원본은 슬롯 때문에 WAL을 지우지 못하므로 `retained_bytes`가 `max_slot_wal_keep_size`에 가까워지기 전에 조치한다 |
| 슬롯이 무효화되었다(`wal_status=lost`) | `cdc status`, 시작 검사의 `invalidated` | 그 슬롯으로는 이어 갈 수 없다: Sink의 위치 뒤의 변경 일부가 원본에서 지워졌다. 슬롯을 지우고, 새 Sink를 초기화해 처음부터 시작한다(스냅샷부터). `max_slot_wal_keep_size`와 Sink의 처리량 중 무엇이 원인이었는지 먼저 본다 |
| 테이블을 다시 읽어야 한다(복원할 수 없는 DDL, 의심되는 불일치) | `versions_since_snapshot`, 대조 결과 | `cdc snapshot SCHEMA.TABLE...` 또는 `--all`. 실행 중인 파이프라인은 `superseded`로 끝나고(조용한 원본에서도 `idle_check_secs` 안에), 다음에 시작한 파이프라인이 그 테이블을 읽은 뒤 스트림을 이어 간다 |
| Publication에 테이블을 더했다 | `cdc status`의 `snapshot=none` | 더한 뒤의 변경은 전달된다. 그 전의 행이 필요하면 `cdc snapshot`으로 요청한다 |
| `superseded`로 끝났다 | 로그, `cdc status`의 `owner` | 다른 파이프라인이 Sink를 열었거나 요청이 있었다. 한 Sink에 파이프라인이 둘 실행되고 있지 않은지 본 뒤 다시 시작한다 |
| `a sink belongs to one slot` | 설정의 `source.slot` | 슬롯 이름을 Sink를 초기화할 때의 것으로 되돌린다. 이름을 바꾸려면 새 Sink를 쓴다 |
| 원본이 대기 서버로 넘어갔다 | 시작 검사가 타임라인이 다르다고 거부한다 | `notes/failover-report.md` |
| 원본의 디스크가 WAL로 찬다 | `cdc status --max-lag-bytes N`(종료 코드 1), `retained_bytes`, `cdc_lag_bytes` | 파이프라인이 읽지 않는 동안 원본은 슬롯의 WAL을 지우지 못한다. `max_slot_wal_keep_size`가 있으면 한도에서 슬롯이 무효화된다(위의 줄). 없으면 디스크가 찬 때 원본 서버가 PANIC으로 끝난다: 응용의 쓰기도 멈춘다. 공간을 만들고 서버를 다시 시작한 뒤 파이프라인을 실행하면 슬롯이 전진하고 다음 체크포인트에 WAL이 지워진다. 서버가 내려가 있는 동안 파이프라인은 다시 시도만 한다 |
| PostgreSQL Sink의 디스크가 찼다 | 로그의 `restarting` 줄에 `No space left on device`(SQLSTATE 53100), 또는 접속이 끊긴다 | 파이프라인은 끝나지 않고 다시 시도한다. 그동안 원본에 WAL이 쌓인다(위의 줄). 데이터의 파일 시스템만 찼으면 서버는 떠 있고, 공간을 만들면 이어 간다. WAL의 파일 시스템이 찼으면 서버가 끝나므로 공간을 만든 뒤 서버를 다시 시작한다 |
| Kafka 브로커의 디스크가 찼다 | 브로커가 로그 디렉터리를 닫고 끝난다 | 파이프라인은 다시 시도한다. 공간을 만들고 브로커를 다시 시작하면 이어 간다 |
| Kafka 브로커 일부가 없다 | 로그의 `restarting` 줄 | 셋 중 한 대가 없으면(복제 3, `min.insync.replicas=2`) 이어 간다. 다만 그동안 Sink에 처음 나타난 테이블의 토픽은 만들지 못하므로(복제 수만큼의 브로커가 필요하다: `InvalidReplicationFactor`, 또는 `creating a topic`의 시간 초과) 그 테이블의 변경에서 기다리고, 브로커가 돌아오면 이어 간다. 과반이 없으면 요청이 시간을 넘기고 파이프라인은 다시 시도만 한다 |
| Kafka의 소비자가 이벤트를 보지 못한다 | 소비자의 `isolation.level` | `read_committed`여야 한다. 파이프라인이 강제 종료된 뒤에는 다음 파이프라인이 열린 트랜잭션을 끝낼 때까지 그 뒤의 레코드가 보이지 않는다 |

## 6. 대조

쓰기를 멈추지 않고 Sink가 원본과 같은지 본다. `verifier`는 파이프라인과 코드를 공유하지 않는다.

```sh
export VERIFIER_SOURCE_URL=… VERIFIER_SINK_URL=… VERIFIER_WORK_URL=…   # 작업 DB는 verifier 전용
export VERIFIER_SLOT=shop_cdc VERIFIER_PUBLICATION=shop_pub
verifier state --online [--wait 60] [--table public.orders]
# Kafka Sink: VERIFIER_SINK_URL은 사본을 둘 빈 DB, VERIFIER_KAFKA_URL=kafka://…/shop
verifier state --online --kafka
```

- 종료 코드 0은 일치, 1은 불일치(`missing`, `extra`, `different`와 예시 줄), 2는 대조하지 못함이다. 2는 불일치가 아니다: Sink가 제한 시간 안에 따라오지 못했거나, 파이프라인이 테이블을 다시 읽는 중이거나, 스냅샷 다섯 번 모두에서 테이블이 바뀌었다(DDL, `TRUNCATE`).
- 비용: Publication의 테이블 전체와 Sink의 이벤트 전체를 작업 DB에 복사한다. 복사하는 동안 원본의 정리(VACUUM)가 그 시점에 묶이고, 그 테이블의 `TRUNCATE`와 `ALTER TABLE`이 기다린다. 큰 테이블은 `--table`로 나누거나 한가한 시간에 한다.
- 실행 중인 파이프라인이 있어야 한다. 조용한 원본에서는 Sink의 위치가 `idle_secs`마다 전진하므로 그만큼 기다린다.
- 기존 행을 바꾸는 DDL 뒤의 테이블은 다시 읽기 전까지 불일치로 나온다(4장).
- Kafka의 사본에만 있는 검사(같은 이벤트가 두 번, 파티션 안의 순서, 키의 파티션)도 함께 출력된다(`kafka …` 줄).

쓰기를 멈출 수 있을 때의 대조(`verifier state`, `events`, `journal`, `schemas`, `snapshot`, `kafka`)는 `CLAUDE.md`의 "Checking what was stored"에 있다.

## 7. 암호화와 비밀번호

- PostgreSQL: URL에 `sslmode=verify-full&sslrootcert=/경로/ca.crt`. `require`는 암호화만 하고 서버를 확인하지 않는다. 기본은 `disable`이며 `prefer`와 `verify-ca`는 거부된다. `verify-full`에서 호스트는 인증서에 있는 이름이어야 하고 IP 주소는 받지 않는다. `sslrootcert`가 없으면 공개 인증 기관의 목록으로 확인한다.
- TLS 실패(다른 기관의 인증서, 이름 불일치, 서버가 암호화를 받지 않음)에서는 다시 시도하지 않고 끝난다.
- 비밀번호는 `password_file`에 둔다. URL이나 환경 변수에 두어도 로그, `cdc config`, `cdc status`에는 나오지 않는다.
- 끊긴 접속을 빨리 알아채려면 일반 연결의 URL에 `keepalives_idle`, `keepalives_interval`, `keepalives_retries`, `tcp_user_timeout`을 준다. 복제 연결은 서버의 `wal_sender_timeout` 동안 아무것도 오지 않으면 끊긴 것으로 본다.
- Kafka: `[sink.kafka.client]`에 `security.protocol`, `ssl.ca.location`, `sasl.*`를 준다. `verifier`에는 `VERIFIER_KAFKA_CLIENT=이름=값,…`로 준다.

## 8. 올릴 때

**확인한 범위**

| 대상 | 버전 |
|---|---|
| PostgreSQL | 15–19. 원본과 Sink가 다른 조합은 15와 19를 양쪽 방향으로(부하, 강제 종료, 스냅샷) |
| Kafka 브로커 | 4.4.0(한 대와, 세 대: KRaft, 조정자 겸용, 복제 3, `min.insync.replicas=2`). 3.9.2와 4.0.2는 한 대로 |
| 실행 환경 | macOS arm64, Linux x86_64. Linux arm64는 확인하지 않았다 |
| Rust | 1.88 이상(1.88에서 빌드와 단위 테스트) |
| 이전 버전의 Sink | v0.9가 채운 PostgreSQL Sink와 Kafka Sink를 그대로 이어받는다. 기본 형식으로 쓰는 동안은 v0.9로 되돌아갈 수도 있다 |

**v0.9에서 올릴 때.** 파이프라인을 멈추고 실행 파일을 바꾼 뒤 시작한다. Sink의 변환은 없다. 바꿔야 하는 설정은 하나다: `admin.listen`이 로컬이 아닌 주소이면 `admin.allow_remote = 1`을 더한다.

**v1.x 동안 바꾸지 않는 것.** 이벤트 형식 2의 필드와 뜻, Debezium 형식의 표현, Sink의 테이블과 토픽의 이름과 구조, 설정의 이름과 뜻, 종료 코드, 지표의 이름. 필드와 설정과 지표를 더할 수는 있으므로 소비자는 모르는 필드를 무시해야 한다. 로그의 문구, 크레이트의 Rust API, `verifier`와 `producer`의 출력은 약속하지 않는다.

- `sink.kafka.keys`는 테이블의 첫 이벤트가 Sink에 들어가기 전에 정한다. 그 뒤에 더하거나 빼거나 바꾸면 시작이 거부된다(`cannot be changed`): 한 행의 변경이 두 파티션으로 갈라지기 때문이다. 지정한 컬럼이 테이블에 없으면 그 테이블의 첫 변경에서 파이프라인이 끝난다. 식별자가 키를 정하는 테이블(`DEFAULT`, `USING INDEX`)에서는 쓰이지 않는다. 지정한 컬럼이 행마다 유일한지는 확인하지 않는다.
- 삭제 표식의 헤더는 `lsn`, `index`(그 DELETE와 같다)와 `part=1`이다. `sink.kafka.tombstones`는 언제든 바꿀 수 있다. 이 엔진이 만드는 토픽은 압축(compaction)하지 않으므로, 표식으로 옛 레코드를 지우려면 토픽의 `cleanup.policy`를 직접 바꾼다. 모든 DELETE에 표식이 있는지는 `VERIFIER_KAFKA_TOMBSTONES=1 verifier kafka`가 검사한다.
- `sink.kafka.replication`은 `cdc setup sink`가 만드는 토픽과 파이프라인이 테이블마다 만드는 토픽에 같이 쓰인다. 초기화한 뒤에 클러스터의 브로커 수보다 큰 값으로 바꾸면 새 테이블의 토픽을 만들지 못하고 다시 시도만 한다.
- 브로커의 힙은 파티션 수에 맞춘다. 검사에서 힙 512 MB의 브로커는 토픽 약 700개(파티션 약 2,100개, 복제 3)에서 `OutOfMemoryError`로 끝났다. 테이블마다 토픽이 하나다.
- 빌드에는 perl이 필요하다(Kafka 클라이언트의 TLS를 위해 OpenSSL을 소스에서 빌드한다).

## 9. 확인하지 않은 것과 한계

- 클라이언트 인증서(mTLS), 조정자와 브로커를 나눈 Kafka 클러스터, 여러 디스크(JBOD)를 쓰는 브로커.
- 관리 주소에는 인증과 암호화가 없다.
- 설정은 실행 중에 바뀌지 않는다.
- 원본의 장애 조치 뒤 자동으로 이어 가지 않는다. 엔진의 대기 인스턴스가 없다(`notes/failover-report.md`).
- 운영 중 대조는 테이블 전체를 복사한다. 건수나 체크섬만 비교하는 방법은 없다.
- 스냅샷이 끝나야 스트림이 시작한다. 그동안 원본이 쓴 WAL은 슬롯이 붙잡는다: 양은 스냅샷의 시간 × 원본이 WAL을 쓰는 속도다(1,000만 행을 PostgreSQL Sink로 읽는 110–120초 동안, 초당 2,000건을 쓰는 원본에서 48 MB였고 따라잡는 데 5초였다). 큰 테이블의 스냅샷 앞에는 원본의 디스크와 `max_slot_wal_keep_size`를 그 양에 맞춘다: 넘으면 슬롯이 무효가 되고 처음부터 다시 해야 한다.
- Kafka Sink에서 원본 트랜잭션 하나는 Kafka 트랜잭션 제한 시간(`sink.kafka.txn_timeout_ms`, 기본이자 브로커의 최대인 15분) 안에 다 써져야 한다. 측정한 처리량으로는 약 2,400만 행(넓은 행, 브로커까지 왕복 20 ms)에서 3억 행(좁은 행, 왕복 없음)이다. 넘는 트랜잭션은 통과하지 못하고 파이프라인이 같은 곳에서 되풀이한다.
- 큰 트랜잭션은 커밋된 뒤에야 전달된다. 그동안 원본 서버가 `logical_decoding_work_mem`(기본 64 MB)을 넘는 변경을 디스크에 둔다(500만 행에 801 MB, 테이블 크기의 약 2.8배).
- 알려진 결함 둘은 그대로다(`CLAUDE.md`): 강제 종료된 Kafka 브로커가 표식 없이 트랜잭션을 완료한 경우(브로커 한 대, 복제 없음에서 두 번 보았다. 이벤트가 두 번 들어간다. `verifier kafka`의 `duplicated`, `position_back`으로 드러난다. 세 대에서는 부하 중의 강제 종료 189회에 나타나지 않았으나, 일어나지 않는다고 말할 횟수는 아니다), 부하와 DDL 중에 만든 슬롯의 WAL을 원본 서버가 디코딩하지 못하는 경우.

## 10. Debezium 호환 형식

`sink.kafka.format = "debezium"`이면 테이블의 토픽에 Debezium 3.8.0.Final의 PostgreSQL 커넥터와 같은 모양의 JSON을 쓴다. 기준으로 삼은 Debezium의 설정은 하나다(`notes/v1.0-spec.md` 3.1: 스키마 없음, 소수와 `interval`은 문자열, `bytea`는 base64, 삭제 표식 있음). 다른 설정의 Debezium과는 값의 표현이 다르다.

- **형식은 바뀌지 않는다.** `cdc setup sink`를 할 때의 형식이 위치 레코드에 남고, 다른 형식으로는 파이프라인, `cdc setup sink`, `cdc snapshot`이 모두 거부된다(`holds events of the format …`). 바꾸려면 새 접두사로 시작한다. `cdc status`의 `sink` 줄에 `format=`이 있다.
- `sink.kafka.int8_as_text`는 이 형식과 함께 쓸 수 없다.
- 식별자가 `FULL`, `NOTHING`인 테이블의 키를 Debezium은 기본 키로 정한다. 이 엔진에서는 `sink.kafka.keys`로 지정한다. 지정하지 않으면 키와 삭제 표식이 없다.
- 키가 바뀐 `UPDATE`는 이전 키의 `d`, 삭제 표식, 새 키의 `c`로 나뉜다. 셋은 한 Kafka 트랜잭션에 있다.
- 식별자가 `FULL`이 아니면 `before`의 키가 아닌 컬럼은 null이다. 원래 null인 것과 구분되지 않는다(Debezium과 같다).
- 스냅샷의 시작과 끝은 테이블의 토픽이 아니라 `<접두사>.snapshots`에 `<OID>/<LSN>/<순번>`을 키로 하여 쓴다. LSN과 순번은 헤더 `lsn`, `index`와 같다.
- 헤더 `lsn`, `index`(중복의 식별), `part`(한 이벤트의 둘째 레코드부터), `oid`, `schema_version`은 이 엔진이 더한 것이다.

**값의 표현**

| 타입 | JSON |
|---|---|
| 정수, 실수, 불리언, `oid` | 수, 불리언. `NaN`과 무한대는 문자열 |
| `numeric`, `money` | 문자열. `NaN`은 `"NAN"`, 무한대는 `"POSITIVE_INFINITY"`, `"NEGATIVE_INFINITY"` |
| `date` | 1970-01-01부터의 일수 |
| `timestamp`, `time` | 정밀도 0–3이면 밀리초, 그 밖에는 마이크로초 |
| `timestamptz`, `timetz` | UTC의 문자열(`2026-12-27T01:11:12.123456Z`, `01:11:12.5Z`) |
| `interval` | `P1Y2M3DT4H5M6.7S` |
| `bytea` | base64 |
| `bit(1)` | 불리언 |
| `bit(n)`, `varbit` | 리틀 엔디언 바이트의 base64. 끝의 0 바이트는 없다 |
| `point` | `{"x":…,"y":…,"wkb":…,"srid":null}` |
| 1차원 배열 | JSON 배열. 원소는 위의 규칙 |
| 그 밖의 타입 | 서버의 텍스트 |
| 서버가 보내지 않은 TOAST 값 | `"__debezium_unavailable_value"`. `bytea`는 그 문자열의 base64, 배열은 그것을 원소로 하는 배열(정수 배열은 문자의 코드, `uuid` 배열은 `b68a35a7-17ad-35b3-af2a-ae46edb4545a`). `FULL`인 테이블에서는 이전 행의 값을 쓴다 |

**대조.** `verifier kafka`는 위치 레코드에서 형식을 알아보고, 나머지 명령(`state`, `events`, `snapshot`, `journal`, `schemas`, `state --online --kafka`)은 그대로 쓴다. 이 형식이 원본의 값을 그대로 담지 못하는 타입의 컬럼이 있으면 대조하지 않고 종료 코드 2로 끝난다: `timetz`(시간대), `varbit`(길이), `money`(로캘의 표기), `real`·`double precision`의 배열, 그리고 되돌리는 규칙을 만들지 않은 `bit`와 `point`. `TRUNCATE`의 옵션은 비교하지 않는다. 하한이 1이 아닌 배열은 다르다고 나온다.

**Debezium과 다른 점.** `experiments/debezium-compare/records.sh`가 한 원본을 둘이 함께 읽게 하고 레코드를 하나씩 비교한다. 아래에 없는 차이는 실패다.

- `source.version`, `source.name`, 레코드를 만든 시각 `ts_ms`, `ts_us`, `ts_ns`.
- `source.sequence`의 첫 값. 스냅샷 레코드의 `source.ts_*`, `source.lsn`, `source.txId`, `source.sequence`, `source.snapshot`(언제나 `"true"`).
- Debezium의 헤더 `__debezium.context.*`가 없고, 위의 헤더가 더 있다.
- `TRUNCATE`는 파티션마다 하나다.
- 식별자가 `FULL`이고 키가 없는 테이블의 `DELETE` 뒤에 Debezium은 키와 값이 모두 없는 레코드를 쓴다. 이 엔진은 쓰지 않는다.
- Debezium이 컬럼을 빼는 타입은 서버의 텍스트나 배열로 싣는다: 복합 타입, `pg_lsn`, 다중 범위, `interval`·도메인·`point`·`varbit`·`money`·`xml`의 배열.
- Debezium이 null로 쓰는 값을 싣는다: 다차원 배열(서버의 텍스트), `name`, `bit`의 배열, `NaN`이나 무한대가 든 `numeric` 배열, 오지 않은 TOAST 값 중 `varbit`와 `numeric`·`timestamp`의 배열(위의 문자열).
- `box`는 서버의 텍스트다(Debezium은 도형 객체). 다른 도형 타입은 비교하지 않았다.
