//! Looks for an event that is lost when its topic is created inside the Kafka transaction
//! that writes it (notes/dev-log-v0.7.md: seen twice in CI, each time the first record of a
//! topic that had just been created).
//!
//! Every round is one commit of the pipeline: some events of a table whose topic exists,
//! then events of a table that is new, so that the sink creates its topic while the
//! transaction is open. Afterwards every event must be readable as a committed record.
//!
//! A commit that fails with an error that passes is done again with a new sink, as the
//! pipeline does it; `refused` counts them.
//!
//! Needs a broker: `KAFKA_REPRO_BROKERS=host:port`. Without it the test does nothing.
//! `KAFKA_REPRO_TOPICS` (default 300) rounds, `KAFKA_REPRO_PARTITIONS` (default 3),
//! `KAFKA_REPRO_NEW` (default 8) events of the new table, `KAFKA_REPRO_CLIENT=name=value;…`
//! further settings of the producing client.
use cdc_core::{
    Claim, Column, NoProbe, Old, Op, Relation, RowEvent, Sink, SourceId, TxInfo, Value,
};
use cdc_json::{JsonEncoder, Options};
use sink_kafka::{initialise, stored, tail, Config, KafkaSink};
use std::{collections::BTreeSet, sync::Arc};

const START: u64 = 0x100;

fn number(name: &str, default: u64) -> u64 {
    std::env::var(name).map_or(default, |text| text.parse().unwrap())
}

fn table(oid: u32, name: &str) -> Arc<Relation> {
    let column = |name: &str, type_oid, type_name: &str, is_key| Column {
        name: name.into(),
        type_oid,
        type_name: type_name.into(),
        type_mod: -1,
        is_key,
    };
    Arc::new(Relation {
        oid,
        schema: "public".into(),
        name: name.into(),
        identity: b'd',
        columns: vec![
            column("id", 20, "int8", true),
            column("note", 25, "text", false),
        ],
    })
}

fn insert(relation: &Arc<Relation>, position: u64, index: u64, id: i64) -> RowEvent {
    RowEvent {
        position,
        index,
        lsn: position,
        tx: Some(TxInfo {
            xid: 700 + (position >> 8) as u32,
            commit_time: 1_766_207_674_975_000,
        }),
        relation: relation.clone(),
        op: Op::Insert,
        old: Old::None,
        new: Some(vec![Value::Int(id), Value::Text("n".into())]),
    }
}

/// A sink at the position that is stored. `again`: this process has opened it before.
async fn open(config: &Arc<Config>, again: bool) -> KafkaSink {
    let mut claim = Claim::new("repro");
    if again {
        claim.opened();
    }
    for _ in 0..20 {
        let encoder = JsonEncoder {
            options: Options {
                source: true,
                int8_as_text: false,
            },
            ..JsonEncoder::default()
        };
        let start = match stored(config.clone()).await {
            Ok(Some(position)) => position.lsn,
            other => panic!("the position: {other:?}"),
        };
        match KafkaSink::open(
            config.clone(),
            Box::new(encoder),
            Arc::new(NoProbe),
            &claim,
            start,
        )
        .await
        {
            Ok(sink) => return sink,
            Err(e) if e.is_transient() => println!("OPENING again: {e}"),
            Err(e) => panic!("opening the sink: {e}"),
        }
        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
    }
    panic!("the sink could not be opened");
}

#[tokio::test(flavor = "multi_thread")]
async fn no_event_of_a_topic_created_in_its_transaction_is_lost() {
    let Ok(brokers) = std::env::var("KAFKA_REPRO_BROKERS") else {
        return;
    };
    let rounds = number("KAFKA_REPRO_TOPICS", 300);
    let fresh = number("KAFKA_REPRO_NEW", 8);
    let url = format!("kafka://{brokers}/n{}", std::process::id());
    let mut config = Config::parse(&url).unwrap();
    config.partitions = number("KAFKA_REPRO_PARTITIONS", 3) as i32;
    if let Ok(settings) = std::env::var("KAFKA_REPRO_CLIENT") {
        // The client's own log lines (`debug=…`) come out through the log of the test.
        cdc_telemetry::init();
        for setting in settings.split(';') {
            let (name, value) = setting.split_once('=').unwrap();
            config.client.push((name.into(), value.into()));
        }
    }
    let config = Arc::new(config);
    assert!(
        initialise(config.clone(), &SourceId::new("7000", "lab"), 1, START)
            .await
            .unwrap()
    );
    let mut sink = open(&config, false).await;

    // `(topic, lsn, index, first of its topic)` of everything that was committed.
    let mut wanted = BTreeSet::new();
    let mut refused = 0;
    let base = table(16_400, "base");
    for round in 0..rounds {
        let position = 0x1000 + round * 0x100;
        let new = table(20_000 + round as u32, &format!("t{round}"));
        let mut index = 0;
        let mut write = |relation: &Arc<Relation>, id: i64, first: bool| {
            let event = insert(relation, position, index, id);
            let topic = format!("{}.public.{}", config.prefix, relation.name);
            wanted.insert((topic, format!("0/{position:X}"), index, first));
            index += 1;
            event
        };
        let mut events = vec![];
        for n in 0..5 {
            events.push(write(&base, (round * 5 + n) as i64, round == 0 && n == 0));
        }
        for n in 0..fresh {
            events.push(write(&new, n as i64, n == 0));
        }
        loop {
            let mut outcome = Ok(());
            for event in &events {
                outcome = sink.write(event.clone()).await;
                if outcome.is_err() {
                    break;
                }
            }
            if outcome.is_ok() {
                outcome = sink.commit(position + 0x80).await;
            }
            match outcome {
                Ok(()) => break,
                Err(e) if e.is_transient() => {
                    refused += 1;
                    println!("REFUSED round {round}: {e}");
                    let _ = sink.close().await;
                    sink = open(&config, true).await;
                }
                Err(e) => panic!("round {round}: {e}"),
            }
        }
    }
    sink.close().await.unwrap();

    let found: BTreeSet<(String, String, u64)> = tail(config.clone(), 0)
        .await
        .unwrap()
        .iter()
        .filter(|record| record.topic.contains(".public."))
        .map(|record| {
            let value: serde_json::Value =
                serde_json::from_slice(record.value.as_deref().unwrap()).unwrap();
            (
                record.topic.clone(),
                value["source"]["lsn"].as_str().unwrap().to_owned(),
                value["source"]["index"].as_u64().unwrap(),
            )
        })
        .collect();
    let missing: Vec<_> = wanted
        .iter()
        .filter(|(topic, lsn, index, _)| !found.contains(&(topic.clone(), lsn.clone(), *index)))
        .collect();
    let first = missing.iter().filter(|event| event.3).count();
    println!(
        "RESULT prefix={} rounds={rounds} refused={refused} written={} read={} missing={} missing_first_of_topic={first}",
        config.prefix,
        wanted.len(),
        found.len(),
        missing.len()
    );
    for (topic, lsn, index, first) in &missing {
        println!("MISSING {topic} {lsn}#{index} first_of_topic={first}");
    }
    assert!(missing.is_empty());
}
