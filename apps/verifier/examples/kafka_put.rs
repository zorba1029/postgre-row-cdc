//! Writes records to a topic as nothing in this repository would: for the check that the
//! verifier reports a damaged Kafka sink (scripts/kafka-sink.sh, part `damage`).
//!
//!   kafka_put BROKERS TOPIC PARTITION [--abort | --hang]
//!
//! Each line of the input is one record:
//! `KEY<tab>VALUE[<tab>LSN<tab>INDEX[<tab>PART[<tab>NAME=VALUE]...]]`. `-` as the key is no key,
//! as the value none (a tombstone), as PART no such header; LSN, INDEX and PART become the
//! headers `lsn`, `index` and `part`, and each NAME one more. PARTITION -1 lets the key choose,
//! as Kafka's Java client would. With `--abort` the records are written in a
//! transaction that is aborted; with `--hang` in one that is left open for the broker to end
//! after 10 s.
use rdkafka::{
    message::{Header, OwnedHeaders},
    producer::{BaseProducer, BaseRecord, Producer},
    ClientConfig,
};
use std::{io::BufRead, time::Duration};

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let (brokers, topic, partition) = match args.as_slice() {
        [brokers, topic, partition, ..] => {
            (brokers, topic, partition.parse::<i32>().expect("partition"))
        }
        _ => panic!("kafka_put BROKERS TOPIC PARTITION [--abort | --hang]"),
    };
    let mode = args.get(3).map(String::as_str);
    let transactional = mode.is_some();
    let mut config = ClientConfig::new();
    config
        .set("bootstrap.servers", brokers)
        .set("partitioner", "murmur2_random")
        .set("linger.ms", "0");
    if transactional {
        config
            .set(
                "transactional.id",
                format!("kafka-put-{}", std::process::id()),
            )
            .set("transaction.timeout.ms", "10000");
    }
    let producer: BaseProducer = config.create().expect("producer");
    let limit = Duration::from_secs(20);
    if transactional {
        producer.init_transactions(limit).expect("init");
        producer.begin_transaction().expect("begin");
    }
    let mut sent = 0;
    for line in std::io::stdin().lock().lines() {
        let line = line.expect("input");
        let fields: Vec<&str> = line.split('\t').collect();
        let (key, value) = (fields[0], fields[1]);
        let mut record = BaseRecord::<str, str>::to(topic);
        if value != "-" {
            record = record.payload(value);
        }
        if key != "-" {
            record = record.key(key);
        }
        if partition >= 0 {
            record = record.partition(partition);
        }
        if let [_, _, lsn, index, part @ ..] = fields.as_slice() {
            let mut headers = OwnedHeaders::new()
                .insert(Header {
                    key: "lsn",
                    value: Some(*lsn),
                })
                .insert(Header {
                    key: "index",
                    value: Some(*index),
                });
            for (n, text) in part.iter().enumerate() {
                let (key, value) = match n {
                    0 if *text == "-" => continue,
                    0 => ("part", *text),
                    _ => text.split_once('=').expect("NAME=VALUE"),
                };
                headers = headers.insert(Header {
                    key,
                    value: Some(value),
                });
            }
            record = record.headers(headers);
        }
        producer.send(record).map_err(|(e, _)| e).expect("send");
        sent += 1;
    }
    producer.flush(limit).expect("flush");
    match mode {
        Some("--abort") => producer.abort_transaction(limit).expect("abort"),
        // The process ends with the transaction open.
        Some("--hang") => std::process::exit(0),
        Some(other) => panic!("{other}?"),
        None => {}
    }
    eprintln!("kafka_put: {sent} record(s) to {topic}");
}
