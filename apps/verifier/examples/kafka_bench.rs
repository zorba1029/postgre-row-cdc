//! What a consumer of a Kafka sink sees, with one clock: for scripts/kafka-bench.sh.
//!
//!   kafka_bench latency BROKERS TOPIC N GAP_MS
//!       Writes N single-row transactions to `orders` (CDC_SOURCE_ADMIN_URL), GAP_MS apart,
//!       and reads TOPIC as a consumer of committed records. Prints, in milliseconds, how
//!       long after the source answered the COMMIT the event was given to the consumer
//!       (`ack`), and how long after the INSERT was sent (`sent`): p50, p95 and the maximum
//!       of each. Both times are this process's clock.
//!
//!   kafka_bench until BROKERS TOPIC LSN
//!       Reads the position topic TOPIC and ends when a position record at or beyond LSN is
//!       given to it. Prints the time of that moment, in seconds since the epoch.
use rdkafka::{
    consumer::{BaseConsumer, Consumer},
    ClientConfig, Message, Offset, TopicPartitionList,
};
use serde_json::Value;
use std::{
    collections::HashMap,
    sync::mpsc,
    thread,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

fn consumer(brokers: &str, topic: &str, from: Offset) -> BaseConsumer {
    let consumer: BaseConsumer = ClientConfig::new()
        .set("bootstrap.servers", brokers)
        .set("group.id", "pg-row-cdc-bench")
        .set("enable.auto.commit", "false")
        .set("isolation.level", "read_committed")
        // The broker answers a waiting fetch when there is something to give; this bounds
        // what the wait can add if it does not.
        .set("fetch.wait.max.ms", "5")
        .create()
        .expect("consumer");
    let mut assignment = TopicPartitionList::new();
    assignment
        .add_partition_offset(topic, 0, from)
        .expect("assignment");
    consumer.assign(&assignment).expect("assign");
    consumer
}

fn lsn(text: &str) -> u64 {
    let (high, low) = text.split_once('/').expect("an LSN");
    (u64::from_str_radix(high, 16).expect("an LSN") << 32)
        | u64::from_str_radix(low, 16).expect("an LSN")
}

fn summary(mut ms: Vec<f64>) -> String {
    ms.sort_by(f64::total_cmp);
    let at = |p: f64| ms[((ms.len() - 1) as f64 * p).round() as usize];
    format!("{:.1} / {:.1} / {:.1}", at(0.5), at(0.95), ms[ms.len() - 1])
}

fn latency(brokers: &str, topic: &str, n: usize, gap: Duration) {
    let (_, end) = BaseConsumer::fetch_watermarks(
        &consumer(brokers, topic, Offset::End),
        topic,
        0,
        Duration::from_secs(10),
    )
    .expect("the end of the topic");
    let consumer = consumer(brokers, topic, Offset::Offset(end));
    // The first fetch is under way before the first row is written.
    let warm = Instant::now();
    while warm.elapsed() < Duration::from_secs(2) {
        consumer.poll(Duration::from_millis(100));
    }
    let url = std::env::var("CDC_SOURCE_ADMIN_URL").expect("CDC_SOURCE_ADMIN_URL");
    let (written, writes) = mpsc::channel();
    let writer = thread::spawn(move || {
        let mut source = postgres::Client::connect(&url, postgres::NoTls).expect("the source");
        for i in 0..n as i64 {
            let sent = Instant::now();
            source
                .execute(
                    "INSERT INTO orders(customer,total_cents) VALUES ('lat', $1)",
                    &[&i],
                )
                .expect("insert");
            written.send((i, sent, Instant::now())).expect("channel");
            thread::sleep(gap);
        }
    });
    let mut arrived: HashMap<i64, Instant> = HashMap::new();
    let limit = Instant::now() + gap * n as u32 + Duration::from_secs(60);
    while arrived.len() < n {
        assert!(
            Instant::now() < limit,
            "only {} of {n} events arrived",
            arrived.len()
        );
        let Some(message) = consumer.poll(Duration::from_millis(100)) else {
            continue;
        };
        let now = Instant::now();
        let message = message.expect("message");
        let value: Value =
            serde_json::from_slice(message.payload().unwrap_or_default()).expect("JSON");
        if value["after"]["customer"] == "lat" {
            arrived.insert(
                value["after"]["total_cents"].as_i64().expect("a number"),
                now,
            );
        }
    }
    writer.join().expect("writer");
    let (mut ack, mut sent) = (vec![], vec![]);
    for (i, sent_at, answered) in writes.iter() {
        let at = arrived[&i];
        ack.push(at.saturating_duration_since(answered).as_secs_f64() * 1000.0);
        sent.push(at.saturating_duration_since(sent_at).as_secs_f64() * 1000.0);
    }
    println!("ack\t{}", summary(ack));
    println!("sent\t{}", summary(sent));
}

fn until(brokers: &str, topic: &str, target: u64) {
    let consumer = consumer(brokers, topic, Offset::Beginning);
    loop {
        let Some(message) = consumer.poll(Duration::from_millis(100)) else {
            continue;
        };
        let message = message.expect("message");
        let Ok(value) = serde_json::from_slice::<Value>(message.payload().unwrap_or_default())
        else {
            continue;
        };
        if value["lsn"].as_str().is_some_and(|at| lsn(at) >= target) {
            let now = SystemTime::now().duration_since(UNIX_EPOCH).expect("clock");
            println!("{:.3}", now.as_secs_f64());
            return;
        }
    }
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    match args.as_slice() {
        ["latency", brokers, topic, n, gap] => latency(
            brokers,
            topic,
            n.parse().expect("N"),
            Duration::from_millis(gap.parse().expect("GAP_MS")),
        ),
        ["until", brokers, topic, target] => until(brokers, topic, lsn(target)),
        _ => panic!("kafka_bench latency BROKERS TOPIC N GAP_MS | until BROKERS TOPIC LSN"),
    }
}
