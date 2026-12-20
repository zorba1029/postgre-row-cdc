//! Questions about Kafka and its client that the spec of Phase 6 leaves to a run
//! (notes/v0.6-spec.md section 8). Each subcommand prints `RESULT` lines; `run.sh` starts
//! the broker. Nothing here is careful about errors: a surprise ends the program.
use rdkafka::{
    admin::{AdminClient, AdminOptions, NewTopic, TopicReplication},
    client::DefaultClientContext,
    consumer::{BaseConsumer, Consumer},
    error::{KafkaError, RDKafkaErrorCode as Code},
    producer::{BaseRecord, DefaultProducerContext, Producer, ThreadedProducer},
    ClientConfig, Message, Offset, TopicPartitionList,
};
use std::{
    env,
    process::Command,
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc,
    },
    thread,
    time::{Duration, Instant},
};

type Sender = ThreadedProducer<DefaultProducerContext>;
const WAIT: Duration = Duration::from_secs(30);

fn brokers() -> String {
    env::var("PC_BROKERS").unwrap_or_else(|_| "127.0.0.1:55493".into())
}

fn number(name: &str, default: u64) -> u64 {
    env::var(name).ok().and_then(|v| v.parse().ok()).unwrap_or(default)
}

fn topic(name: &str) -> String {
    format!("pc.{name}.{}", std::process::id())
}

fn ms(since: Instant) -> String {
    format!("{:.1}", since.elapsed().as_secs_f64() * 1000.0)
}

/// A transactional producer, already initialised.
fn producer(id: &str, settings: &[(&str, &str)]) -> Result<Sender, KafkaError> {
    let mut config = ClientConfig::new();
    config
        .set("bootstrap.servers", brokers())
        .set("transactional.id", id)
        .set("linger.ms", "0");
    for (name, value) in settings {
        config.set(*name, *value);
    }
    let producer: Sender = config.create()?;
    producer.init_transactions(WAIT)?;
    Ok(producer)
}

fn send(producer: &Sender, topic: &str, partition: i32, key: &str, value: &str) {
    loop {
        match producer.send(BaseRecord::to(topic).partition(partition).key(key).payload(value)) {
            Ok(()) => return,
            Err((KafkaError::MessageProduction(Code::QueueFull), _)) => {
                thread::sleep(Duration::from_millis(1))
            }
            Err((e, _)) => panic!("send: {e}"),
        }
    }
}

fn commit(producer: &Sender) {
    producer.flush(WAIT).expect("flush");
    producer.commit_transaction(WAIT).expect("commit");
}

fn consumer(committed: bool) -> BaseConsumer {
    ClientConfig::new()
        .set("bootstrap.servers", brokers())
        .set("group.id", "pc-reader")
        .set("enable.auto.commit", "false")
        .set("enable.partition.eof", "true")
        .set(
            "isolation.level",
            if committed { "read_committed" } else { "read_uncommitted" },
        )
        .create()
        .expect("consumer")
}

fn create(topic: &str, partitions: i32) {
    let admin: AdminClient<DefaultClientContext> = ClientConfig::new()
        .set("bootstrap.servers", brokers())
        .create()
        .expect("admin");
    let new = NewTopic::new(topic, partitions, TopicReplication::Fixed(1));
    let runtime = tokio::runtime::Builder::new_current_thread().build().unwrap();
    let results = runtime
        .block_on(admin.create_topics([&new], &AdminOptions::new()))
        .expect("create topics");
    for result in results {
        result.expect("create topic");
    }
}

/// Reads one partition from `from` until the client says it is at the end, or nothing came
/// for `quiet`. Returns the messages (offset, value) and whether the end was signalled.
fn read(committed: bool, topic: &str, partition: i32, from: Offset, quiet: Duration) -> (Vec<(i64, String)>, bool) {
    let consumer = consumer(committed);
    let mut list = TopicPartitionList::new();
    list.add_partition_offset(topic, partition, from).unwrap();
    consumer.assign(&list).unwrap();
    let mut out = vec![];
    let mut last = Instant::now();
    loop {
        match consumer.poll(Duration::from_millis(50)) {
            None => {
                if last.elapsed() > quiet {
                    return (out, false);
                }
            }
            Some(Ok(message)) => {
                let value = String::from_utf8_lossy(message.payload().unwrap_or(&[])).into_owned();
                out.push((message.offset(), value));
                last = Instant::now();
            }
            Some(Err(KafkaError::PartitionEOF(_))) => return (out, true),
            Some(Err(e)) => panic!("read: {e}"),
        }
    }
}

fn watermarks(committed: bool, topic: &str, partition: i32) -> (i64, i64) {
    consumer(committed)
        .fetch_watermarks(topic, partition, Duration::from_secs(10))
        .expect("watermarks")
}

/// The last committed record, looked for from the end: `back` offsets before `end`, twice
/// as many each time nothing is there. Returns the value, the offsets read back, the reads.
fn last_committed(topic: &str, end: i64) -> (Option<String>, i64, u32) {
    let mut back = 2;
    let mut reads = 0;
    loop {
        let from = (end - back).max(0);
        let (found, _) = read(true, topic, 0, Offset::Offset(from), Duration::from_secs(5));
        reads += 1;
        if let Some((_, value)) = found.last() {
            return (Some(value.clone()), back, reads);
        }
        if from == 0 {
            return (None, back, reads);
        }
        back *= 2;
    }
}

/// P2: the last committed position record, read from the end of its topic.
fn p2() {
    let topic = topic("p2");
    create(&topic, 1);
    let records = number("PC_RECORDS", 300);
    let writer = producer(&format!("{topic}.a"), &[]).unwrap();
    let started = Instant::now();
    for i in 0..records {
        writer.begin_transaction().unwrap();
        send(&writer, &topic, 0, "slot", &format!("position {i}"));
        commit(&writer);
    }
    println!("RESULT p2 {records} position records, one transaction each: {} ms", ms(started));

    let report = |case: &str| {
        let all = watermarks(false, &topic, 0);
        let stable = watermarks(true, &topic, 0);
        println!("RESULT p2 {case}: watermarks read_uncommitted {all:?}, read_committed {stable:?}");
        let started = Instant::now();
        let (whole, eof) = read(true, &topic, 0, Offset::Beginning, Duration::from_secs(5));
        println!(
            "RESULT p2 {case}: from the beginning {} records, last {:?}, end signalled {eof}: {} ms",
            whole.len(),
            whole.last().map(|(_, value)| value),
            ms(started)
        );
        for (name, end) in [("high watermark", all.1), ("read_committed watermark", stable.1)] {
            let started = Instant::now();
            let (value, back, reads) = last_committed(&topic, end);
            println!(
                "RESULT p2 {case}: from the {name}: last {value:?}, {back} offsets back, {reads} reads: {} ms",
                ms(started)
            );
        }
        let started = Instant::now();
        let (tail, eof) = read(true, &topic, 0, Offset::OffsetTail(2), Duration::from_secs(5));
        println!(
            "RESULT p2 {case}: OffsetTail(2): {:?}, end signalled {eof}: {} ms",
            tail.last().map(|(_, value)| value),
            ms(started)
        );
    };
    report("after commits");

    let aborted = number("PC_ABORTED", 5000);
    writer.begin_transaction().unwrap();
    for i in 0..aborted {
        send(&writer, &topic, 0, "slot", &format!("aborted {i}"));
    }
    writer.flush(WAIT).unwrap();
    writer.abort_transaction(WAIT).unwrap();
    report(&format!("after {aborted} aborted records"));

    let other = producer(&format!("{topic}.b"), &[("transaction.timeout.ms", "60000")]).unwrap();
    other.begin_transaction().unwrap();
    for i in 0..10 {
        send(&other, &topic, 0, "slot", &format!("open {i}"));
    }
    other.flush(WAIT).unwrap();
    report("with a transaction of 10 records left open");
}

/// What one small transaction costs, by its parts.
fn cost() {
    let topic = topic("cost");
    create(&topic, 1);
    let writer = producer(&topic, &[]).unwrap();
    let (mut flushing, mut committing) = (Duration::ZERO, Duration::ZERO);
    let rounds = 30;
    for i in 0..rounds {
        writer.begin_transaction().unwrap();
        send(&writer, &topic, 0, "slot", &format!("position {i}"));
        let started = Instant::now();
        writer.flush(WAIT).unwrap();
        flushing += started.elapsed();
        let started = Instant::now();
        writer.commit_transaction(WAIT).unwrap();
        committing += started.elapsed();
    }
    println!(
        "RESULT cost one record per transaction, {rounds} transactions: flush {:.1} ms, commit_transaction {:.1} ms each",
        flushing.as_secs_f64() * 1000.0 / rounds as f64,
        committing.as_secs_f64() * 1000.0 / rounds as f64
    );
}

/// P3: a topic made while the producer is running, and written to at once.
fn p3() {
    let writer = producer(&topic("p3"), &[]).unwrap();
    for round in 0..5 {
        let topic = format!("{}.{round}", topic("p3"));
        let started = Instant::now();
        create(&topic, 3);
        let created = ms(started);
        let started = Instant::now();
        writer.begin_transaction().unwrap();
        for partition in 0..3 {
            send(&writer, &topic, partition, "k", "first");
        }
        commit(&writer);
        println!("RESULT p3 topic {round}: created in {created} ms, first transaction to it {} ms", ms(started));
        let seen: usize = (0..3)
            .map(|partition| read(true, &topic, partition, Offset::Beginning, Duration::from_secs(5)).0.len())
            .sum();
        println!("RESULT p3 topic {round}: {seen} of 3 records read back");
    }
}

fn rss_kb() -> u64 {
    let out = Command::new("ps")
        .args(["-o", "rss=", "-p", &std::process::id().to_string()])
        .output()
        .expect("ps");
    String::from_utf8_lossy(&out.stdout).trim().parse().unwrap_or(0)
}

/// P4: one transaction of many rows, and the longest transaction the broker allows.
fn p4() {
    let topic = topic("p4");
    create(&topic, 3);
    let rows = number("PC_ROWS", 1_000_000);
    let value = "x".repeat(number("PC_VALUE_BYTES", 300) as usize);
    let writer = producer(
        &topic,
        &[("queue.buffering.max.kbytes", "32768"), ("transaction.timeout.ms", "900000")],
    )
    .unwrap();
    let peak = Arc::new(AtomicU64::new(0));
    let done = Arc::new(AtomicBool::new(false));
    let watcher = {
        let (peak, done) = (peak.clone(), done.clone());
        thread::spawn(move || {
            while !done.load(Ordering::Relaxed) {
                peak.fetch_max(rss_kb(), Ordering::Relaxed);
                thread::sleep(Duration::from_millis(100));
            }
        })
    };
    let started = Instant::now();
    writer.begin_transaction().unwrap();
    for i in 0..rows {
        send(&writer, &topic, (i % 3) as i32, &i.to_string(), &value);
    }
    let sent = ms(started);
    let committing = Instant::now();
    commit(&writer);
    done.store(true, Ordering::Relaxed);
    watcher.join().unwrap();
    let total = started.elapsed().as_secs_f64();
    println!(
        "RESULT p4 one transaction of {rows} records of {} bytes: handed over in {sent} ms, flush and commit {} ms, {:.0} records/s, peak RSS {} MB (queue limit 32 MB)",
        value.len(),
        ms(committing),
        rows as f64 / total,
        peak.load(Ordering::Relaxed) / 1024
    );
    let stored: i64 = (0..3).map(|p| watermarks(true, &topic, p).1).sum();
    println!("RESULT p4 end offsets of the three partitions together: {stored}");
    for timeout in ["900000", "900001", "3600000"] {
        let outcome = match producer(&format!("{topic}.{timeout}"), &[("transaction.timeout.ms", timeout)]) {
            Ok(_) => "accepted".to_string(),
            Err(e) => format!("refused: {e}"),
        };
        println!("RESULT p4 transaction.timeout.ms={timeout}: {outcome}");
    }
}

fn partition_of(key: &str, partitions: u32) -> i32 {
    // FNV-1a, 32 bits: fixed here, not the client's choice.
    let mut hash: u32 = 0x811c9dc5;
    for byte in key.bytes() {
        hash ^= byte as u32;
        hash = hash.wrapping_mul(0x01000193);
    }
    (hash % partitions) as i32
}

/// P5: partitions chosen by the sender inside one transaction, and one record copied to all.
fn p5() {
    let topic = topic("p5");
    create(&topic, 3);
    let writer = producer(&topic, &[]).unwrap();
    writer.begin_transaction().unwrap();
    let row = |index: u32, key: u32| {
        let key = format!("{{\"id\":{key}}}");
        send(&writer, &topic, partition_of(&key, 3), &key, &format!("{index} row"));
    };
    for key in 0..30 {
        row(key, key);
    }
    let truncate = 30;
    for partition in 0..3 {
        send(&writer, &topic, partition, "", &format!("{truncate} truncate"));
    }
    for key in 0..30 {
        row(31 + key, key);
    }
    commit(&writer);
    let mut ok = true;
    for partition in 0..3 {
        let (records, _) = read(true, &topic, partition, Offset::Beginning, Duration::from_secs(5));
        let indexes: Vec<u32> = records
            .iter()
            .map(|(_, value)| value.split(' ').next().unwrap().parse().unwrap())
            .collect();
        let ordered = indexes.windows(2).all(|pair| pair[0] < pair[1]);
        let copies = records.iter().filter(|(_, value)| value.ends_with("truncate")).count();
        let at = indexes.iter().position(|i| *i == truncate);
        println!(
            "RESULT p5 partition {partition}: {} records, in order {ordered}, copies of the truncate {copies}, at place {at:?}",
            records.len()
        );
        ok &= ordered && copies == 1;
    }
    println!("{}  p5 explicit partitions and a record copied to every partition, one transaction", if ok { "PASS" } else { "FAIL" });
}

/// P7: what a transaction left open does to a reader of committed records.
fn p7() {
    let timeout = number("PC_TXN_TIMEOUT_MS", 10000);
    for takeover in [false, true] {
        let topic = format!("{}.{takeover}", topic("p7"));
        create(&topic, 1);
        let dead_id = format!("{topic}.dead");
        let dead = producer(&dead_id, &[("transaction.timeout.ms", &timeout.to_string())]).unwrap();
        dead.begin_transaction().unwrap();
        for i in 0..10 {
            send(&dead, &topic, 0, "k", &format!("open {i}"));
        }
        dead.flush(WAIT).unwrap();
        let live = producer(&format!("{topic}.live"), &[]).unwrap();
        live.begin_transaction().unwrap();
        for i in 0..5 {
            send(&live, &topic, 0, "k", &format!("committed {i}"));
        }
        commit(&live);
        let started = Instant::now();
        let (seen, eof) = read(true, &topic, 0, Offset::Beginning, Duration::from_secs(3));
        println!(
            "RESULT p7 takeover={takeover}: 5 records committed behind an open transaction: a reader of committed records sees {}, end signalled {eof}; watermarks read_uncommitted {:?}, read_committed {:?}",
            seen.len(),
            watermarks(false, &topic, 0),
            watermarks(true, &topic, 0)
        );
        if takeover {
            let again = Instant::now();
            let _new = producer(&dead_id, &[]).unwrap();
            println!("RESULT p7 takeover=true: a new producer with the same transactional.id initialised in {} ms", ms(again));
        }
        loop {
            let (seen, _) = read(true, &topic, 0, Offset::Beginning, Duration::from_millis(500));
            if seen.len() == 5 {
                break;
            }
            assert!(started.elapsed() < Duration::from_secs(120), "never visible");
        }
        println!(
            "RESULT p7 takeover={takeover}: the 5 records became readable {:.1} s after the first look (transaction.timeout.ms={timeout})",
            started.elapsed().as_secs_f64()
        );
        drop(dead);
    }
}

/// One transaction with one record: for trying an address (P6).
fn ping() {
    let topic = env::var("PC_TOPIC").unwrap_or_else(|_| "pc.ping".into());
    let started = Instant::now();
    let writer = match producer(&format!("{topic}.{}", std::process::id()), &[("socket.timeout.ms", "5000"), ("transaction.timeout.ms", "10000")]) {
        Ok(writer) => writer,
        Err(e) => {
            println!("RESULT ping failed in {} ms: {e}", ms(started));
            std::process::exit(1);
        }
    };
    writer.begin_transaction().unwrap();
    send(&writer, &topic, 0, "k", "ping");
    commit(&writer);
    println!("RESULT ping committed in {} ms through {}", ms(started), brokers());
}

fn main() {
    match env::args().nth(1).as_deref() {
        Some("p2") => p2(),
        Some("cost") => cost(),
        Some("p3") => p3(),
        Some("p4") => p4(),
        Some("p5") => p5(),
        Some("p7") => p7(),
        Some("ping") => ping(),
        Some("create") => create(&env::args().nth(2).expect("topic"), 1),
        _ => {
            eprintln!("usage: kafka-precheck p2|p3|p4|p5|p7|ping|create TOPIC");
            std::process::exit(2);
        }
    }
}
