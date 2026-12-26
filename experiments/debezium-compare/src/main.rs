//! What a consumer of committed records sees of a table's topic, with one clock (this
//! machine's), whoever wrote the topic: `cdc` or Debezium. For run.sh.
//!
//!   dbz-probe count BROKERS TOPIC N QUIET_SECS LIMIT_SECS
//!       Reads TOPIC to its end as it is now, prints `ready records=R`, and then counts the
//!       row records that come. Prints `first=T last=T extra=E`: when the first and the N-th
//!       of them were given to it (seconds since the epoch), and how many more came in the
//!       QUIET_SECS after the N-th.
//!
//!   dbz-probe latency BROKERS TOPIC N GAP_MS        (SOURCE_URL: the source, as a role that writes)
//!       Writes N single-row transactions to `items`, GAP_MS apart, and reads TOPIC. Prints,
//!       in milliseconds, how long after the source answered the INSERT (which commits) the
//!       record was given to the consumer (`ack`), and how long after the INSERT was sent
//!       (`sent`): p50, p95 and the maximum of each.
//!
//!   dbz-probe tally BROKERS TOPIC EXPECTED QUIET_SECS LIMIT_SECS
//!       Reads TOPIC from its beginning and counts the records per key and operation; a
//!       record without a value is the operation `t` (a tombstone). Prints `ready records=R
//!       distinct=D` at the end of the topic as it is now, and when no record came for
//!       QUIET_SECS after EXPECTED different ones were seen (or after LIMIT_SECS) the sums,
//!       with `complete=T`: when the last of the EXPECTED was given to it.
//!
//! A row record is one whose value has an operation of a row: `c`, `u`, `d`, `r` (Debezium)
//! or `INSERT`, `UPDATE`, `DELETE`, `READ` (`cdc`). Anything else (the markers of a snapshot
//! `cdc` writes into the topic, a TRUNCATE) is not counted.
use rdkafka::{
    consumer::{BaseConsumer, Consumer},
    error::KafkaError,
    ClientConfig, Message, Offset, TopicPartitionList,
};
use serde_json::Value;
use std::{
    collections::HashMap,
    io::Write,
    sync::mpsc,
    thread,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

fn consumer(brokers: &str, topic: &str, from: Offset) -> BaseConsumer {
    let consumer: BaseConsumer = ClientConfig::new()
        .set("bootstrap.servers", brokers)
        .set("group.id", "pg-row-cdc-dbz-probe")
        .set("enable.auto.commit", "false")
        .set("isolation.level", "read_committed")
        // The end of the topic as a consumer of committed records can read it is reported
        // (an error PartitionEOF); the last offsets can be markers, which are not given.
        .set("enable.partition.eof", "true")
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

fn epoch() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock")
        .as_secs_f64()
}

/// `r` for a row record (`t` for a tombstone, the first letter of the operation otherwise:
/// c, u, d, r), `None` for anything else.
fn kind(payload: Option<&[u8]>) -> Option<u8> {
    let Some(value) = payload else {
        return Some(b't');
    };
    const MARK: &[u8] = b"\"op\":\"";
    // Debezium has the operation at the end of the value, `cdc` at its beginning: a quote in
    // a row's text is escaped, so the mark cannot be part of a value.
    let at = value.windows(MARK.len()).rposition(|w| w == MARK)?;
    let rest = &value[at + MARK.len()..];
    let name = &rest[..rest.iter().position(|b| *b == b'"')?];
    match name {
        b"c" | b"INSERT" => Some(b'c'),
        b"u" | b"UPDATE" => Some(b'u'),
        b"d" | b"DELETE" => Some(b'd'),
        b"r" | b"READ" => Some(b'r'),
        _ => None,
    }
}

fn say(line: &str) {
    let mut out = std::io::stdout();
    writeln!(out, "{line}").expect("stdout");
    out.flush().expect("stdout");
}

fn count(brokers: &str, topic: &str, n: u64, quiet: Duration, limit: Duration) {
    let consumer = consumer(brokers, topic, Offset::Beginning);
    let started = Instant::now();
    let (mut before, mut ready) = (0u64, false);
    let (mut seen, mut first, mut last) = (0u64, 0.0, 0.0);
    let mut reached: Option<Instant> = None;
    loop {
        if let Some(at) = reached {
            if at.elapsed() >= quiet {
                break;
            }
        } else if started.elapsed() > limit {
            say(&format!("timeout seen={seen} of={n}"));
            std::process::exit(1);
        }
        let Some(message) = consumer.poll(Duration::from_millis(100)) else {
            continue;
        };
        let message = match message {
            Ok(message) => message,
            Err(KafkaError::PartitionEOF(_)) => {
                if !ready {
                    ready = true;
                    say(&format!("ready records={before}"));
                }
                continue;
            }
            Err(e) => panic!("message: {e}"),
        };
        let row = matches!(kind(message.payload()), Some(b'c' | b'u' | b'd' | b'r'));
        if !ready {
            before += u64::from(row);
            continue;
        }
        if !row {
            continue;
        }
        seen += 1;
        if seen == 1 {
            first = epoch();
        }
        if seen == n {
            last = epoch();
            reached = Some(Instant::now());
        }
    }
    say(&format!("first={first:.3} last={last:.3} extra={}", seen - n));
}

fn summary(mut ms: Vec<f64>) -> String {
    ms.sort_by(f64::total_cmp);
    let at = |p: f64| ms[((ms.len() - 1) as f64 * p).round() as usize];
    format!("{:.1} {:.1} {:.1}", at(0.5), at(0.95), ms[ms.len() - 1])
}

fn latency(brokers: &str, topic: &str, n: usize, gap: Duration) {
    let consumer = consumer(brokers, topic, Offset::End);
    // The first fetch is under way before the first row is written.
    let warm = Instant::now();
    while warm.elapsed() < Duration::from_secs(2) {
        consumer.poll(Duration::from_millis(100));
    }
    let url = std::env::var("SOURCE_URL").expect("SOURCE_URL");
    let (written, writes) = mpsc::channel();
    let writer = thread::spawn(move || {
        let mut source = postgres::Client::connect(&url, postgres::NoTls).expect("the source");
        for i in 0..n as i32 {
            let sent = Instant::now();
            source
                .execute(
                    "INSERT INTO items(customer, cents, note) VALUES ('lat', $1, repeat('x', 40))",
                    &[&i],
                )
                .expect("insert");
            written.send((i, sent, Instant::now())).expect("channel");
            thread::sleep(gap);
        }
    });
    let mut arrived: HashMap<i64, Instant> = HashMap::new();
    let limit = Instant::now() + gap * n as u32 + Duration::from_secs(120);
    while arrived.len() < n {
        assert!(
            Instant::now() < limit,
            "only {} of {n} records arrived",
            arrived.len()
        );
        let Some(message) = consumer.poll(Duration::from_millis(100)) else {
            continue;
        };
        let now = Instant::now();
        let message = match message {
            Ok(message) => message,
            Err(KafkaError::PartitionEOF(_)) => continue,
            Err(e) => panic!("message: {e}"),
        };
        let Ok(value) = serde_json::from_slice::<Value>(message.payload().unwrap_or_default())
        else {
            continue;
        };
        if value["after"]["customer"] == "lat" {
            arrived.insert(value["after"]["cents"].as_i64().expect("a number"), now);
        }
    }
    writer.join().expect("writer");
    let (mut ack, mut sent) = (vec![], vec![]);
    for (i, sent_at, answered) in writes.iter() {
        let at = arrived[&i64::from(i)];
        ack.push(at.saturating_duration_since(answered).as_secs_f64() * 1000.0);
        sent.push(at.saturating_duration_since(sent_at).as_secs_f64() * 1000.0);
    }
    say(&format!("ack {}", summary(ack)));
    say(&format!("sent {}", summary(sent)));
}

/// How long `tally` waits for another record once records have come after the end.
const GIVEN_UP: Duration = Duration::from_secs(60);

fn tally(brokers: &str, topic: &str, expected: usize, quiet: Duration, limit: Duration) {
    let consumer = consumer(brokers, topic, Offset::Beginning);
    let started = Instant::now();
    let mut seen: HashMap<(Vec<u8>, u8), u32> = HashMap::new();
    let (mut records, mut other, mut ready) = (0u64, 0u64, false);
    let mut at_ready = 0u64;
    let mut complete: Option<f64> = None;
    let mut last = Instant::now();
    loop {
        let over = started.elapsed() > limit;
        // Records came after the end was reached, and then none for a minute: what is
        // still expected does not come (Debezium exactly once left out a tombstone).
        let given_up = ready && records > at_ready && last.elapsed() >= GIVEN_UP;
        if over || given_up || (complete.is_some() && last.elapsed() >= quiet) {
            break;
        }
        let Some(message) = consumer.poll(Duration::from_millis(100)) else {
            continue;
        };
        let message = match message {
            Ok(message) => message,
            Err(KafkaError::PartitionEOF(_)) => {
                if !ready {
                    ready = true;
                    at_ready = records;
                    say(&format!("ready records={records} distinct={}", seen.len()));
                }
                continue;
            }
            Err(e) => panic!("message: {e}"),
        };
        last = Instant::now();
        match kind(message.payload()) {
            Some(kind) => {
                records += 1;
                let key = message.key().unwrap_or_default().to_vec();
                *seen.entry((key, kind)).or_default() += 1;
                if complete.is_none() && seen.len() >= expected {
                    complete = Some(epoch());
                }
            }
            None => other += 1,
        }
    }
    let twice = |kind: u8| seen.iter().filter(|((_, k), n)| *k == kind && **n > 1).count();
    let of = |kind: u8| seen.keys().filter(|(_, k)| *k == kind).count();
    say(&format!(
        "complete={} records={records} distinct={} expected={expected} missing={} duplicates={} \
         twice_c={} twice_u={} twice_d={} twice_t={} twice_r={} most_copies={} distinct_c={} \
         distinct_u={} distinct_d={} distinct_t={} distinct_r={} other_records={other}",
        complete.map_or("none".into(), |at| format!("{at:.3}")),
        seen.len(),
        expected.saturating_sub(seen.len()),
        records - seen.len() as u64,
        twice(b'c'),
        twice(b'u'),
        twice(b'd'),
        twice(b't'),
        twice(b'r'),
        seen.values().max().copied().unwrap_or(0),
        of(b'c'),
        of(b'u'),
        of(b'd'),
        of(b't'),
        of(b'r'),
    ));
    // Not complete after records had come: a result (missing=N), not a failure to measure.
    if complete.is_none() && records == at_ready {
        std::process::exit(1);
    }
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    let secs = |text: &str| Duration::from_secs(text.parse().expect("seconds"));
    match args.as_slice() {
        ["count", brokers, topic, n, quiet, limit] => count(
            brokers,
            topic,
            n.parse().expect("N"),
            secs(quiet),
            secs(limit),
        ),
        ["latency", brokers, topic, n, gap] => latency(
            brokers,
            topic,
            n.parse().expect("N"),
            Duration::from_millis(gap.parse().expect("GAP_MS")),
        ),
        ["tally", brokers, topic, expected, quiet, limit] => tally(
            brokers,
            topic,
            expected.parse().expect("EXPECTED"),
            secs(quiet),
            secs(limit),
        ),
        _ => panic!(
            "dbz-probe count BROKERS TOPIC N QUIET_SECS LIMIT_SECS | latency BROKERS TOPIC N GAP_MS \
             | tally BROKERS TOPIC EXPECTED QUIET_SECS LIMIT_SECS"
        ),
    }
}
