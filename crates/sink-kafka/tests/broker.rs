//! The sink contract (S1-S6 of `cdc_core::Sink`) on a real broker, with the sink called as
//! the pipeline calls it. These are the scenarios of the experiment of Phase 4
//! (notes/kafka-contract-report.md), run on the sink that came out of it.
//!
//! They need a broker: `KAFKA_TEST_BROKERS=host:port`. Without it every test passes without
//! doing anything, so that `cargo test` needs no broker; `make kafka-sink` starts one and
//! checks that none was skipped. Each test has topics of its own.
use cdc_core::{
    Advance, Claim, Column, Error, NoProbe, Old, Op, Progress, Relation, RowEvent, Sink, SinkState,
    SourceId, TableId, TxInfo, Value, SNAPSHOT_INDEX,
};
use cdc_json::{JsonEncoder, Options};
use sink_kafka::{initialise, partition_of, snapshots, stored, tail, Config, KafkaSink, Record};
use std::{sync::Arc, time::Duration};

const START: u64 = 0x100;

/// The sink of one test, or `None` when no broker was named.
fn config(test: &str) -> Option<Config> {
    let Ok(brokers) = std::env::var("KAFKA_TEST_BROKERS") else {
        println!("SKIPPED {test}: KAFKA_TEST_BROKERS is not set");
        return None;
    };
    let url = format!("kafka://{brokers}/t{}-{test}", std::process::id());
    println!("RAN {test}");
    Some(Config::parse(&url).unwrap())
}

fn source() -> SourceId {
    SourceId::new("7000", "lab")
}

/// `id` (bigint) and `note` (text); the key is `id` unless the identity is FULL.
fn table(oid: u32, name: &str, identity: u8, columns: &[&str]) -> Arc<Relation> {
    let full = identity == b'f';
    let mut all = vec![Column {
        name: "id".into(),
        type_oid: 20,
        type_name: "int8".into(),
        type_mod: -1,
        is_key: true,
    }];
    for name in columns {
        all.push(Column {
            name: (*name).into(),
            type_oid: 25,
            type_name: "text".into(),
            type_mod: -1,
            is_key: full,
        });
    }
    Arc::new(Relation {
        oid,
        schema: "public".into(),
        name: name.into(),
        identity,
        columns: all,
    })
}

fn items() -> Arc<Relation> {
    table(16400, "items", b'd', &["note"])
}

fn row(relation: &Arc<Relation>, id: i64, note: &str) -> Vec<Value> {
    let mut row = vec![Value::Int(id)];
    row.resize(relation.columns.len(), Value::Text(note.into()));
    row
}

fn event(relation: &Arc<Relation>, position: u64, index: u64, op: Op, id: i64) -> RowEvent {
    let tuple = row(relation, id, "n");
    let (old, new) = match op {
        Op::Insert | Op::Update | Op::Read => (Old::None, Some(tuple)),
        Op::Delete => (Old::Key(tuple), None),
        Op::Truncate { .. } | Op::SnapshotBegin | Op::SnapshotEnd => (Old::None, None),
    };
    RowEvent {
        position,
        index,
        lsn: position,
        tx: Some(TxInfo {
            xid: 700 + (position >> 8) as u32,
            commit_time: 1_766_207_674_975_000,
        }),
        relation: relation.clone(),
        op,
        old,
        new,
    }
}

async fn set_up(config: &Config) -> Arc<Config> {
    let config = Arc::new(config.clone());
    assert!(initialise(config.clone(), &source(), 1, START)
        .await
        .unwrap());
    config
}

async fn open(
    config: &Arc<Config>,
    owner: &str,
    from: Option<&[&str]>,
    start: u64,
) -> Result<KafkaSink, Error> {
    let encoder = JsonEncoder {
        options: Options {
            source: true,
            int8_as_text: false,
        },
        ..JsonEncoder::default()
    };
    // As a connector leaves its claim: before the first opening, after an attempt whose
    // answer may have been lost, and after an opening it knows of.
    let mut claim = Claim::new(owner);
    match from {
        None => {}
        Some([only]) if *only == owner => claim.opened(),
        Some([me, found]) if *me == owner => claim.attempting(found),
        Some(other) => panic!("no claim of {owner} allows {other:?}"),
    }
    KafkaSink::open(
        config.clone(),
        Box::new(encoder),
        Arc::new(NoProbe),
        &claim,
        start,
    )
    .await
}

fn failure(result: Result<KafkaSink, Error>) -> Error {
    match result {
        Ok(_) => panic!("the sink was opened"),
        Err(e) => e,
    }
}

/// Every committed record of one topic of the sink.
async fn topic(config: &Arc<Config>, name: &str) -> Vec<Record> {
    let wanted = format!("{}.{name}", config.prefix);
    let all = tail(config.clone(), 0).await.unwrap();
    all.into_iter().filter(|r| r.topic == wanted).collect()
}

fn json(record: &Record) -> serde_json::Value {
    serde_json::from_slice(record.value.as_deref().unwrap()).unwrap()
}

/// `(partition, lsn, index, op)` of every committed event of a table, in the order read.
async fn events(config: &Arc<Config>, table: &str) -> Vec<(i32, String, u64, String)> {
    let records = topic(config, &format!("public.{table}")).await;
    records
        .iter()
        .map(|record| {
            let value = json(record);
            (
                record.partition,
                value["source"]["lsn"].as_str().unwrap().to_owned(),
                value["source"]["index"].as_u64().unwrap(),
                value["op"].as_str().unwrap().to_owned(),
            )
        })
        .collect()
}

async fn position(config: &Arc<Config>) -> u64 {
    stored(config.clone()).await.unwrap().unwrap().lsn
}

/// S1, S3: events, the schema version they need and the position are read together.
#[tokio::test]
async fn a_commit_makes_events_schema_and_position_readable_together() {
    let Some(config) = config("commit") else {
        return;
    };
    let config = set_up(&config).await;
    let mut sink = open(&config, "a", None, START).await.unwrap();
    let items = items();
    sink.write(event(&items, 0x200, 0, Op::Insert, 1))
        .await
        .unwrap();
    sink.write(event(&items, 0x200, 1, Op::Insert, 2))
        .await
        .unwrap();
    sink.write(event(&items, 0x200, 2, Op::Update, 1))
        .await
        .unwrap();
    // Sent, and not committed: a consumer of committed records has none of it.
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(events(&config, "items").await.is_empty());
    assert!(topic(&config, "schemas").await.is_empty());
    assert_eq!(position(&config).await, START);

    sink.commit(0x300).await.unwrap();
    assert_eq!(
        events(&config, "items").await,
        [
            (0, "0/200".into(), 0, "INSERT".into()),
            (0, "0/200".into(), 1, "INSERT".into()),
            (0, "0/200".into(), 2, "UPDATE".into()),
        ]
    );
    let record = &topic(&config, "public.items").await[2];
    assert_eq!(record.key.as_deref(), Some(&br#"{"id":1}"#[..]));
    assert_eq!(
        String::from_utf8(record.value.clone().unwrap()).unwrap(),
        r#"{"after":{"id":1,"note":"n"},"before":null,"key":{"id":1},"op":"UPDATE","source":{"commit_time":"2025-12-20T05:14:34.975000Z","index":2,"lsn":"0/200","oid":16400,"schema":"public","schema_version":1,"table":"items","xid":702},"v":2}"#
    );
    // The key of the event for a consumer that does not read values.
    assert_eq!(
        record.headers,
        [
            ("lsn".to_string(), b"0/200".to_vec()),
            ("index".to_string(), b"2".to_vec())
        ]
    );
    let schemas = topic(&config, "schemas").await;
    assert_eq!(schemas.len(), 1);
    assert_eq!(
        schemas[0].key.as_deref(),
        Some(&br#"{"oid":16400,"version":1}"#[..])
    );
    assert_eq!(json(&schemas[0])["first_commit_lsn"], "0/200");
    let record = stored(config.clone()).await.unwrap().unwrap();
    assert_eq!(
        (record.lsn, record.owner.as_str(), record.generation),
        (0x300, "a", 1)
    );
    assert_eq!(
        record.state(vec![]).unwrap(),
        SinkState::Initialised {
            source: source(),
            timeline: 1,
            checkpoint: 0x300,
            snapshots: vec![],
        }
    );
    // A commit without events moves the position only.
    sink.commit(0x380).await.unwrap();
    assert_eq!(position(&config).await, 0x380);
    assert_eq!(events(&config, "items").await.len(), 3);
    // The position never moves back.
    sink.commit(0x350).await.unwrap();
    assert_eq!(position(&config).await, 0x380);
    sink.close().await.unwrap();
}

/// S2: what was written and not committed is not read, whether the sink was dropped, as
/// after a failure, or told to discard it. The same events arrive again and are read once.
#[tokio::test]
async fn what_was_not_committed_is_not_read() {
    let Some(config) = config("uncommitted") else {
        return;
    };
    let config = set_up(&config).await;
    let items = items();
    let mut sink = open(&config, "a", None, START).await.unwrap();
    sink.write(event(&items, 0x200, 0, Op::Insert, 1))
        .await
        .unwrap();
    sink.write(event(&items, 0x200, 1, Op::Insert, 2))
        .await
        .unwrap();
    drop(sink);

    // The next sink of the same pipeline: the position is where it was.
    let mut sink = open(&config, "a", Some(&["a"]), START).await.unwrap();
    assert!(events(&config, "items").await.is_empty());
    sink.write(event(&items, 0x200, 0, Op::Insert, 1))
        .await
        .unwrap();
    sink.discard().await.unwrap();
    sink.commit(0x180).await.unwrap();
    assert!(events(&config, "items").await.is_empty());
    assert!(topic(&config, "schemas").await.is_empty());
    assert_eq!(position(&config).await, 0x180);

    sink.write(event(&items, 0x200, 0, Op::Insert, 1))
        .await
        .unwrap();
    sink.write(event(&items, 0x200, 1, Op::Insert, 2))
        .await
        .unwrap();
    sink.commit(0x300).await.unwrap();
    assert_eq!(events(&config, "items").await.len(), 2);
    // The version that was made in a transaction that never committed was made again,
    // with the same number.
    let schemas = topic(&config, "schemas").await;
    assert_eq!(schemas.len(), 1);
    assert_eq!(json(&schemas[0])["version"], 1);
}

/// The position the pipeline read can be old by the time the sink is the only writer: a
/// commit it stopped waiting for may have gone through (S2). Nothing here drops an event
/// that arrives twice, so the opening must fail, and the next one starts from what is true.
#[tokio::test]
async fn a_position_that_moved_fails_the_opening_once() {
    let Some(config) = config("moved") else {
        return;
    };
    let config = set_up(&config).await;
    let items = items();
    let mut sink = open(&config, "a", None, START).await.unwrap();
    sink.write(event(&items, 0x200, 0, Op::Insert, 1))
        .await
        .unwrap();
    sink.commit(0x300).await.unwrap();
    drop(sink);

    let error = failure(open(&config, "a", Some(&["a"]), START).await);
    assert!(error.is_transient(), "{error}");
    assert!(
        error.to_string().contains("moved from 0/100 to 0/300"),
        "{error}"
    );
    let mut sink = open(&config, "a", Some(&["a"]), 0x300).await.unwrap();
    // Sent again by a source that was started too early: left out.
    sink.write(event(&items, 0x200, 0, Op::Insert, 1))
        .await
        .unwrap();
    sink.write(event(&items, 0x400, 0, Op::Insert, 2))
        .await
        .unwrap();
    sink.commit(0x500).await.unwrap();
    assert_eq!(
        events(&config, "items").await,
        [
            (0, "0/200".into(), 0, "INSERT".into()),
            (0, "0/400".into(), 0, "INSERT".into()),
        ]
    );
}

/// S6: of two pipelines only the one that opened the sink last commits. The other one ends,
/// and does not take the sink back; the one that holds the sink goes on after it.
#[tokio::test]
async fn only_the_sink_that_was_opened_last_commits() {
    let Some(config) = config("one-writer") else {
        return;
    };
    let config = set_up(&config).await;
    let items = items();
    let mut first = open(&config, "first", None, START).await.unwrap();
    first
        .write(event(&items, 0x200, 0, Op::Insert, 1))
        .await
        .unwrap();
    first.commit(0x300).await.unwrap();

    // Another process; it found `first` named when it looked.
    let mut second = open(&config, "second", Some(&["second", "first"]), 0x300)
        .await
        .unwrap();
    first
        .write(event(&items, 0x400, 0, Op::Insert, 2))
        .await
        .ok();
    let error = first.commit(0x500).await.unwrap_err();
    assert!(!error.is_transient(), "{error}");
    assert!(error.to_string().contains("superseded"), "{error}");
    assert!(error.to_string().contains("(second)"), "{error}");
    assert!(events(&config, "items").await.len() == 1);

    second
        .write(event(&items, 0x400, 0, Op::Insert, 2))
        .await
        .unwrap();
    second.commit(0x500).await.unwrap();

    // The first pipeline starts again for whatever reason. It must not open the sink.
    let error = failure(open(&config, "first", Some(&["first"]), 0x500).await);
    assert!(!error.is_transient(), "{error}");
    assert!(error.to_string().contains("superseded"), "{error}");
    let record = stored(config.clone()).await.unwrap().unwrap();
    assert_eq!((record.owner.as_str(), record.generation), ("second", 2));

    // That attempt turned the second pipeline's producer down. It is still named in the
    // position record, so for it this is a failure that a new sink mends.
    second
        .write(event(&items, 0x600, 0, Op::Insert, 3))
        .await
        .ok();
    let error = second.commit(0x700).await.unwrap_err();
    assert!(error.is_transient(), "{error}");
    drop(second);
    let mut second = open(&config, "second", Some(&["second"]), 0x500)
        .await
        .unwrap();
    second
        .write(event(&items, 0x600, 0, Op::Insert, 3))
        .await
        .unwrap();
    second.commit(0x700).await.unwrap();
    assert_eq!(
        events(&config, "items").await,
        [
            (0, "0/200".into(), 0, "INSERT".into()),
            (0, "0/400".into(), 0, "INSERT".into()),
            (0, "0/600".into(), 0, "INSERT".into()),
        ]
    );
    assert_eq!(position(&config).await, 0x700);
}

/// The broker aborts a transaction that is open for longer than `transaction.timeout.ms`
/// and tells the producer what it tells one that was superseded. Nobody else opened the
/// sink, so this is a failure that starting again mends.
#[tokio::test]
async fn a_transaction_that_was_open_for_too_long_is_a_passing_failure() {
    let Some(mut config) = config("timeout") else {
        return;
    };
    config.transaction_timeout_ms = 3000;
    let config = set_up(&config).await;
    let items = items();
    let mut sink = open(&config, "a", None, START).await.unwrap();
    sink.write(event(&items, 0x200, 0, Op::Insert, 1))
        .await
        .unwrap();
    // The limit, and the broker looks for such transactions every 10 s.
    tokio::time::sleep(Duration::from_secs(20)).await;
    let error = sink.commit(0x300).await.unwrap_err();
    assert!(error.is_transient(), "{error}");
    assert!(!error.to_string().contains("superseded"), "{error}");
    drop(sink);
    assert!(events(&config, "items").await.is_empty());

    let mut sink = open(&config, "a", Some(&["a"]), START).await.unwrap();
    sink.write(event(&items, 0x200, 0, Op::Insert, 1))
        .await
        .unwrap();
    sink.commit(0x300).await.unwrap();
    assert_eq!(events(&config, "items").await.len(), 1);
}

/// A sink numbers the versions of a table's schema, and goes on where the one before it
/// stopped: it reads them when it opens.
#[tokio::test]
async fn schema_versions_are_numbered_across_openings() {
    let Some(config) = config("schemas") else {
        return;
    };
    let config = set_up(&config).await;
    let items = items();
    let wider = table(16400, "items", b'd', &["note", "memo"]);
    let other = table(16500, "accounts", b'd', &["note"]);
    let mut sink = open(&config, "a", None, START).await.unwrap();
    sink.write(event(&items, 0x200, 0, Op::Insert, 1))
        .await
        .unwrap();
    sink.write(event(&other, 0x200, 1, Op::Insert, 1))
        .await
        .unwrap();
    sink.commit(0x300).await.unwrap();
    drop(sink);

    let mut sink = open(&config, "a", Some(&["a"]), 0x300).await.unwrap();
    sink.write(event(&items, 0x400, 0, Op::Insert, 2))
        .await
        .unwrap();
    sink.write(event(&wider, 0x400, 1, Op::Insert, 3))
        .await
        .unwrap();
    sink.commit(0x500).await.unwrap();
    drop(sink);

    let mut sink = open(&config, "a", Some(&["a"]), 0x500).await.unwrap();
    sink.write(event(&wider, 0x600, 0, Op::Insert, 4))
        .await
        .unwrap();
    sink.commit(0x700).await.unwrap();

    let schemas = topic(&config, "schemas").await;
    let keys: Vec<_> = schemas
        .iter()
        .map(|r| String::from_utf8(r.key.clone().unwrap()).unwrap())
        .collect();
    assert_eq!(
        keys,
        [
            r#"{"oid":16400,"version":1}"#,
            r#"{"oid":16500,"version":1}"#,
            r#"{"oid":16400,"version":2}"#,
        ]
    );
    assert_eq!(json(&schemas[2])["first_commit_lsn"], "0/400");
    assert_eq!(json(&schemas[2])["columns"].as_array().unwrap().len(), 3);
    let versions: Vec<_> = topic(&config, "public.items")
        .await
        .iter()
        .map(|r| json(r)["source"]["schema_version"].as_i64().unwrap())
        .collect();
    assert_eq!(versions, [1, 1, 2, 2]);
}

/// The changes of one row stay in one partition and in their order; a table whose rows
/// nothing names has one partition; TRUNCATE is read from every partition.
#[tokio::test]
async fn a_key_has_one_partition_and_truncate_reaches_all() {
    let Some(mut config) = config("partitions") else {
        return;
    };
    config.partitions = 3;
    let config = set_up(&config).await;
    let items = items();
    let full = table(16600, "orders", b'f', &["note"]);
    let mut sink = open(&config, "a", None, START).await.unwrap();
    for round in 0..3u64 {
        let position = 0x200 + round * 0x100;
        let mut index = 0;
        for id in 0..40 {
            let op = [Op::Insert, Op::Update, Op::Delete][round as usize];
            sink.write(event(&items, position, index, op, id))
                .await
                .unwrap();
            sink.write(event(&full, position, index + 1, Op::Insert, id))
                .await
                .unwrap();
            index += 2;
        }
        if round == 1 {
            let truncate = Op::Truncate {
                cascade: false,
                restart_identity: false,
            };
            sink.write(event(&items, position, index, truncate, 0))
                .await
                .unwrap();
        }
        sink.commit(position + 0x80).await.unwrap();
    }

    let records = topic(&config, "public.items").await;
    let mut seen = [0; 3];
    let mut last = [(0, 0); 3];
    let mut truncated = [0; 3];
    for record in &records {
        let value = json(record);
        let partition = record.partition as usize;
        seen[partition] += 1;
        // In a partition the events are in the order of the source.
        let at = (
            cdc_core::parse_lsn(value["source"]["lsn"].as_str().unwrap()).unwrap(),
            value["source"]["index"].as_u64().unwrap(),
        );
        assert!(
            last[partition] <= at,
            "{:?} after {:?}",
            at,
            last[partition]
        );
        last[partition] = at;
        match &record.key {
            Some(key) => assert_eq!(record.partition, partition_of(key, 3)),
            None => {
                assert_eq!(value["op"], "TRUNCATE");
                truncated[partition] += 1;
            }
        }
    }
    assert_eq!(records.len(), 3 * 40 + 3);
    assert_eq!(truncated, [1, 1, 1]);
    assert!(seen.iter().all(|n| *n > 1), "{seen:?}");
    // Each row: INSERT, UPDATE, DELETE in one partition, in that order.
    for id in 0..40 {
        let key = format!("{{\"id\":{id}}}");
        let of: Vec<_> = records
            .iter()
            .filter(|r| r.key.as_deref() == Some(key.as_bytes()))
            .map(|r| (r.partition, json(r)["op"].as_str().unwrap().to_owned()))
            .collect();
        let partition = of[0].0;
        assert_eq!(
            of,
            [
                (partition, "INSERT".to_string()),
                (partition, "UPDATE".to_string()),
                (partition, "DELETE".to_string()),
            ]
        );
    }
    let full = topic(&config, "public.orders").await;
    assert_eq!(full.len(), 3 * 40);
    assert!(full.iter().all(|r| r.partition == 0 && r.key.is_none()));
}

/// A DELETE and its tombstone are read together and in this order, a table with identity
/// FULL is keyed by the columns that were chosen, and that choice stays.
#[tokio::test]
async fn a_delete_brings_its_tombstone_and_a_chosen_key_stays() {
    let Some(mut config) = config("tombstones") else {
        return;
    };
    config.partitions = 3;
    config.keys.insert("public", "orders", vec!["id".into()]);
    let config = set_up(&config).await;
    let full = table(16600, "orders", b'f', &["note"]);
    let encoder = JsonEncoder {
        options: Options {
            source: true,
            int8_as_text: false,
        },
        tombstones: true,
        keys: config.keys.clone(),
    };
    let claim = Claim::new("a");
    let probe = Arc::new(NoProbe);
    let mut sink = KafkaSink::open(config.clone(), Box::new(encoder), probe, &claim, START)
        .await
        .unwrap();
    for id in 0..6 {
        let position = 0x200 + id as u64 * 0x100;
        sink.write(event(&full, position, 0, Op::Insert, id))
            .await
            .unwrap();
        let mut delete = event(&full, position, 1, Op::Delete, id);
        delete.old = Old::Full(row(&full, id, "n"));
        sink.write(delete).await.unwrap();
        sink.commit(position + 0x80).await.unwrap();
    }
    sink.close().await.unwrap();

    let records = topic(&config, "public.orders").await;
    assert_eq!(records.len(), 3 * 6);
    for id in 0..6 {
        let key = format!("{{\"id\":{id}}}");
        let of: Vec<_> = records
            .iter()
            .filter(|r| r.key.as_deref() == Some(key.as_bytes()))
            .collect();
        assert_eq!(of.len(), 3);
        assert!(of
            .iter()
            .all(|r| r.partition == partition_of(key.as_bytes(), 3)));
        assert_eq!(json(of[1])["op"], "DELETE");
        assert_eq!(of[2].value, None);
        // The tombstone names the event it belongs to and says that it is its second record.
        assert_eq!(of[1].headers[..], of[2].headers[..2]);
        assert_eq!(of[2].headers[2], ("part".to_string(), b"1".to_vec()));
    }

    // Opened again with no key for the table: refused for good, and the position stays.
    let mut without = (*config).clone();
    without.keys = Default::default();
    let at = position(&config).await;
    let refused = open(&Arc::new(without), "b", None, at).await.err().unwrap();
    assert!(!refused.is_transient(), "{refused}");
    assert!(refused.to_string().contains("cannot be changed"));
    assert_eq!(position(&config).await, at);
}

/// The record of snapshots (notes/v0.7-spec.md 3.7): stored with the events it speaks of
/// or not at all, read again by the next sink, and the events of a snapshot are written
/// although they lie before the position.
#[tokio::test]
async fn the_record_of_snapshots_is_stored_with_its_events() {
    let Some(mut config) = config("snapshots") else {
        return;
    };
    config.partitions = 3;
    let config = set_up(&config).await;
    let items = items();
    let id = TableId::of(&items);
    let state = |sink: &KafkaSink| sink.snapshots()[0].progress.clone();
    let read = |position: u64, index: u64, op: Op, row: i64| RowEvent {
        tx: None,
        ..event(&items, position, index, op, row)
    };
    let first = SNAPSHOT_INDEX;

    // The stream first: a sink that is in use, at 0x480.
    let mut sink = open(&config, "a", None, START).await.unwrap();
    assert!(sink.snapshots().is_empty());
    for row in 0..10 {
        sink.write(event(&items, 0x400, row as u64, Op::Insert, row))
            .await
            .unwrap();
    }
    sink.commit(0x480).await.unwrap();
    // The table is asked for: recorded with the position the sink has.
    let asked = Advance::Requested {
        tables: vec![id.clone()],
    };
    sink.advance(asked).await.unwrap();
    assert_eq!(state(&sink), Progress::PENDING);
    let recorded = snapshots(config.clone()).await.unwrap();
    assert_eq!(recorded.len(), 1);
    assert_eq!(recorded[0].requested, Some(0x480));
    assert_eq!(position(&config).await, 0x480);

    // A snapshot made at 0x300, before the position: its events are written all the same.
    // The marker and its record are one transaction; what is rolled back leaves neither.
    let at = 0x300;
    sink.write(read(at - 1, first, Op::SnapshotBegin, 0))
        .await
        .unwrap();
    sink.discard().await.unwrap();
    assert_eq!(events(&config, "items").await.len(), 10);
    let begun = |next_index| Advance::Begun {
        table: id.clone(),
        at,
        next_index,
    };
    sink.write(read(at - 1, first, Op::SnapshotBegin, 0))
        .await
        .unwrap();
    sink.advance(begun(first + 1)).await.unwrap();
    for row in 0..20 {
        sink.write(read(at - 1, first + 1 + row as u64, Op::Read, row))
            .await
            .unwrap();
    }
    let chunk = Advance::Chunk {
        oid: id.oid,
        chunk: 0,
        next_index: first + 21,
    };
    sink.advance(chunk).await.unwrap();
    // A change that does not follow from the record is refused, not transiently.
    let again = Advance::Chunk {
        oid: id.oid,
        chunk: 0,
        next_index: first + 21,
    };
    assert!(!sink.advance(again).await.unwrap_err().is_transient());
    drop(sink);

    // The next sink finds what the first one recorded, and finishes.
    let mut sink = open(&config, "b", Some(&["b", "a"]), 0x480).await.unwrap();
    match state(&sink) {
        Progress::Copying {
            at: found,
            chunks,
            next_index,
        } => {
            assert_eq!((found, next_index), (at, first + 21));
            assert!(chunks.contains(0) && chunks.len() == 1);
        }
        other => panic!("{other:?}"),
    }
    sink.write(read(at - 1, first + 21, Op::SnapshotEnd, 0))
        .await
        .unwrap();
    let finished = Advance::Finished {
        oid: id.oid,
        next_index: first + 22,
    };
    sink.advance(finished).await.unwrap();
    let done = Progress::Done {
        from: at,
        next_index: first + 22,
    };
    assert_eq!(state(&sink), done);
    let recorded = snapshots(config.clone()).await.unwrap();
    assert_eq!(recorded[0].table.progress, done);
    assert_eq!(recorded[0].requested, Some(0x480));
    // The position did not move, and the stream goes on from it.
    assert_eq!(position(&config).await, 0x480);
    sink.write(event(&items, 0x500, 0, Op::Update, 3))
        .await
        .unwrap();
    sink.commit(0x580).await.unwrap();

    // The markers are in every partition, a row is in the partition of its key, and in
    // each partition a row's READ is before its later change.
    let records = topic(&config, "public.items").await;
    let (mut begins, mut ends) = ([0; 3], [0; 3]);
    let mut reads = 0;
    for record in &records {
        let value = json(record);
        match value["op"].as_str().unwrap() {
            "SNAPSHOT_BEGIN" => begins[record.partition as usize] += 1,
            "SNAPSHOT_END" => ends[record.partition as usize] += 1,
            "READ" => {
                reads += 1;
                let key = record.key.as_deref().unwrap();
                assert_eq!(record.partition, partition_of(key, 3));
                assert!(value["source"]["xid"].is_null());
            }
            _ => {}
        }
    }
    assert_eq!((begins, ends, reads), ([1; 3], [1; 3], 20));
    let key = br#"{"id":3}"#;
    let of_three: Vec<String> = records
        .iter()
        .filter(|r| r.key.as_deref() == Some(&key[..]))
        .map(|r| json(r)["op"].as_str().unwrap().to_owned())
        .collect();
    assert_eq!(of_three, ["INSERT", "READ", "UPDATE"]);
}

/// S5: a sink that was never set up says so, and is not opened.
#[tokio::test]
async fn a_sink_that_was_not_set_up_is_not_opened() {
    let Some(config) = config("setup") else {
        return;
    };
    let config = Arc::new(config);
    assert_eq!(stored(config.clone()).await.unwrap(), None);
    assert!(initialise(config.clone(), &source(), 4, 0x1_0000_0100)
        .await
        .unwrap());
    let first = stored(config.clone()).await.unwrap().unwrap();
    assert_eq!(
        (
            first.lsn,
            first.timeline,
            first.owner.as_str(),
            first.generation
        ),
        (0x1_0000_0100, 4, "", 0)
    );
    // Setting up again changes nothing, whatever it is told.
    assert!(
        !initialise(config.clone(), &SourceId::new("7001", "other"), 1, 0x900)
            .await
            .unwrap()
    );
    assert_eq!(stored(config.clone()).await.unwrap().unwrap(), first);

    let mut bare = (*config).clone();
    bare.prefix.push_str("-bare");
    let bare = Arc::new(bare);
    assert_eq!(stored(bare.clone()).await.unwrap(), None);
    let error = failure(open(&bare, "a", None, START).await);
    assert!(!error.is_transient(), "{error}");
    assert!(error.to_string().contains("not initialised"), "{error}");
}

/// An event the broker will never take ends the pipeline: sending it again changes nothing.
#[tokio::test]
async fn a_record_that_is_too_large_is_not_a_passing_failure() {
    let Some(mut config) = config("large") else {
        return;
    };
    config
        .client
        .push(("message.max.bytes".into(), "2000".into()));
    let config = set_up(&config).await;
    let items = items();
    let mut sink = open(&config, "a", None, START).await.unwrap();
    let mut large = event(&items, 0x200, 0, Op::Insert, 1);
    large.new = Some(vec![Value::Int(1), Value::Text("x".repeat(5000))]);
    let error = sink.write(large).await.unwrap_err();
    assert!(!error.is_transient(), "{error}");
    assert!(!error.to_string().contains("superseded"), "{error}");
}

/// Two tables whose names become the same topic name could not be told apart there.
#[tokio::test]
async fn two_tables_do_not_share_a_topic() {
    let Some(config) = config("names") else {
        return;
    };
    let config = set_up(&config).await;
    let spaced = table(16700, "a b", b'd', &["note"]);
    let dotted = table(16701, "a.b", b'd', &["note"]);
    let mut sink = open(&config, "a", None, START).await.unwrap();
    sink.write(event(&spaced, 0x200, 0, Op::Insert, 1))
        .await
        .unwrap();
    let error = sink
        .write(event(&dotted, 0x200, 1, Op::Insert, 1))
        .await
        .unwrap_err();
    assert!(!error.is_transient(), "{error}");
    assert!(
        error.to_string().contains("public.a b and public.a.b"),
        "{error}"
    );
    drop(sink);
    // Also after a restart, when the first table's version is all that tells of it.
    let mut sink = open(&config, "a", Some(&["a"]), START).await.unwrap();
    sink.write(event(&spaced, 0x200, 0, Op::Insert, 1))
        .await
        .unwrap();
    sink.commit(0x300).await.unwrap();
    drop(sink);
    let mut sink = open(&config, "a", Some(&["a"]), 0x300).await.unwrap();
    let error = sink
        .write(event(&dotted, 0x400, 0, Op::Insert, 1))
        .await
        .unwrap_err();
    assert!(!error.is_transient(), "{error}");
    assert_eq!(events(&config, "a_b").await.len(), 1);
}
