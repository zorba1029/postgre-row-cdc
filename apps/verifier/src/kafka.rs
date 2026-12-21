//! A Kafka sink, read as its consumers read it (notes/v0.6-spec.md 3.9).
//!
//! `verifier kafka` reads every topic of the sink to its end, as a consumer of committed
//! records, checks what only Kafka can get wrong, and stores a copy in three tables of the
//! shape the PostgreSQL sink has. The other comparisons then run on that copy with the SQL
//! they have.
//!
//! What is checked here, for every topic of a table:
//! - no event is read twice from a partition (`duplicated`), and the events of a partition
//!   are in the order of the source (`misordered`);
//! - an event is in the partition its key names, the one Kafka's own client would choose,
//!   or in partition 0 if it has no key (`misplaced`); no key is in two partitions
//!   (`split`); a TRUNCATE is in every partition once (`truncate_copies`);
//! - the record is what its value says: key, headers and topic (`malformed`);
//! - nothing is committed beyond the position the sink recorded (`ahead`), and that
//!   position never moved back (`position_back`);
//! - a schema version is recorded once (`schema_twice`);
//! - read without regard to transactions, an event that is in the log more than once has
//!   the same bytes each time (`changed`).
//!
//! Nothing here is shared with the pipeline: the rule for the partition, the names of the
//! topics and the layout of the records are written down again from the specification.
use anyhow::{anyhow, bail, ensure, Context, Result};
use postgres::Client;
use rdkafka::{
    consumer::{BaseConsumer, Consumer, ConsumerContext},
    error::{KafkaError, RDKafkaErrorCode},
    message::{BorrowedMessage, Headers},
    ClientConfig, ClientContext, Message, Offset, TopicPartitionList,
};
use serde_json::Value;
use std::{
    collections::{hash_map::DefaultHasher, BTreeMap, HashMap, HashSet},
    fmt,
    hash::{Hash, Hasher},
    io::Write,
    time::{Duration, Instant},
};
use tracing::{debug, info};

const SCHEME: &str = "kafka://";
const SLOT: &str = "row_lab_slot";
const EXAMPLES: usize = 5;
/// Rows of the copy are sent to the database when they are this many bytes.
const SEND: usize = 1 << 20;
/// One question to the broker.
const STEP: Duration = Duration::from_secs(10);
/// A partition that gives nothing for this long is not going to.
const SILENCE: Duration = Duration::from_secs(60);

/// The sink `kafka://<host:port>[,…]/<prefix>` names.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Sink {
    pub brokers: String,
    pub prefix: String,
}

impl Sink {
    pub fn parse(url: &str) -> Result<Self> {
        let rest = url
            .strip_prefix(SCHEME)
            .with_context(|| format!("{url}: a Kafka sink is {SCHEME}<host:port>/<prefix>"))?;
        let (brokers, prefix) = rest
            .split_once('/')
            .with_context(|| format!("{url}: the prefix is missing"))?;
        ensure!(!brokers.is_empty(), "{url}: no broker");
        let allowed = |c: char| c.is_ascii_alphanumeric() || c == '_' || c == '-';
        ensure!(
            !prefix.is_empty() && prefix.chars().all(allowed),
            "{url}: the prefix may hold letters, digits, _ and -"
        );
        Ok(Self {
            brokers: brokers.into(),
            prefix: prefix.into(),
        })
    }

    fn checkpoint(&self) -> String {
        format!("{}.checkpoint", self.prefix)
    }

    fn schemas(&self) -> String {
        format!("{}.schemas", self.prefix)
    }

    /// The topic the events of a table are expected in: characters a topic name cannot
    /// hold, and the dot that separates its parts, are `_`.
    fn table(&self, schema: &str, table: &str) -> String {
        let part = |name: &str| -> String {
            name.chars()
                .map(|c| {
                    if c.is_ascii_alphanumeric() || c == '_' || c == '-' {
                        c
                    } else {
                        '_'
                    }
                })
                .collect()
        };
        format!("{}.{}.{}", self.prefix, part(schema), part(table))
    }
}

/// The partition Kafka's Java client chooses for a key: murmur2 with its seed, the sign
/// bit dropped, modulo the number of partitions.
pub fn partition_of(key: &[u8], partitions: i32) -> i32 {
    const M: u32 = 0x5bd1_e995;
    let mut h: u32 = 0x9747_b28c ^ key.len() as u32;
    let (words, tail) = key.as_chunks::<4>();
    for word in words {
        let mut k = u32::from_le_bytes(*word);
        k = k.wrapping_mul(M);
        k ^= k >> 24;
        k = k.wrapping_mul(M);
        h = h.wrapping_mul(M) ^ k;
    }
    for (n, byte) in tail.iter().enumerate().rev() {
        h ^= u32::from(*byte) << (8 * n);
    }
    if !tail.is_empty() {
        h = h.wrapping_mul(M);
    }
    h ^= h >> 13;
    h = h.wrapping_mul(M);
    h ^= h >> 15;
    ((h & 0x7fff_ffff) % partitions as u32) as i32
}

fn parse_lsn(text: &str) -> Result<u64> {
    let (high, low) = text.split_once('/').with_context(|| text.to_owned())?;
    let part = |t: &str| u64::from_str_radix(t, 16).with_context(|| text.to_owned());
    Ok((part(high)? << 32) | part(low)?)
}

fn lsn(position: u64) -> String {
    format!("{:X}/{:X}", position >> 32, position & 0xFFFF_FFFF)
}

/// The end of a partition is reported as an error. Here it is the expected end.
struct Quiet;

impl ClientContext for Quiet {
    fn error(&self, error: KafkaError, reason: &str) {
        if error.rdkafka_error_code() != Some(RDKafkaErrorCode::PartitionEOF) {
            debug!("{error}: {reason}");
        }
    }
}

impl ConsumerContext for Quiet {}

/// A consumer outside every group. `committed`: it is given what a consumer with
/// `isolation.level=read_committed` is given; otherwise everything in the log.
fn consumer(sink: &Sink, committed: bool) -> Result<BaseConsumer<Quiet>> {
    let isolation = if committed {
        "read_committed"
    } else {
        "read_uncommitted"
    };
    ClientConfig::new()
        .set("bootstrap.servers", &sink.brokers)
        .set("client.id", "pg-row-cdc-verifier")
        .set("group.id", "pg-row-cdc-verifier")
        .set("enable.auto.commit", "false")
        .set("enable.partition.eof", "true")
        .set("isolation.level", isolation)
        .create_with_context(Quiet)
        .context("creating a Kafka consumer")
}

/// The topics of the sink with the number of their partitions.
fn topics(sink: &Sink) -> Result<BTreeMap<String, i32>> {
    let consumer = consumer(sink, true)?;
    let metadata = consumer
        .fetch_metadata(None, STEP)
        .context("asking the broker for its topics")?;
    let own = format!("{}.", sink.prefix);
    Ok(metadata
        .topics()
        .iter()
        .filter(|t| t.name().starts_with(&own) && t.error().is_none())
        .map(|t| (t.name().to_owned(), t.partitions().len() as i32))
        .collect())
}

/// Of every partition of a topic: its first offset and its end, as this consumer sees it.
/// For a consumer of committed records the end is where the oldest open transaction
/// begins, if there is one.
fn ends(consumer: &BaseConsumer<Quiet>, topic: &str, partitions: i32) -> Result<Vec<(i64, i64)>> {
    (0..partitions)
        .map(|partition| {
            consumer
                .fetch_watermarks(topic, partition, STEP)
                .with_context(|| format!("asking for the end of {topic} [{partition}]"))
        })
        .collect()
}

/// One record as it was read.
struct Record {
    partition: i32,
    offset: i64,
    key: Option<Vec<u8>>,
    value: Vec<u8>,
    /// The headers `lsn` and `index`, if they are there and are text.
    headers: (Option<String>, Option<String>),
}

fn record(message: &BorrowedMessage<'_>) -> Record {
    let header = |name: &str| {
        let headers = message.headers()?;
        let found = headers.iter().find(|h| h.key == name)?;
        String::from_utf8(found.value?.to_vec()).ok()
    };
    Record {
        partition: message.partition(),
        offset: message.offset(),
        key: message.key().map(<[u8]>::to_vec),
        value: message.payload().unwrap_or_default().to_vec(),
        headers: (header("lsn"), header("index")),
    }
}

/// Gives every record of a topic up to `ends` to `each`, as it arrives: the records of a
/// partition in their order, those of several partitions mixed. Returns how many.
///
/// A consumer of its own for each topic: the signal for the end of a partition names the
/// partition only. Nothing is kept here, so a topic may hold more than memory does.
fn read(
    sink: &Sink,
    committed: bool,
    topic: &str,
    ends: &[(i64, i64)],
    mut each: impl FnMut(Record) -> Result<()>,
) -> Result<usize> {
    let mut assignment = TopicPartitionList::new();
    let mut open = 0;
    for (partition, (low, end)) in (0i32..).zip(ends) {
        if low < end {
            assignment.add_partition_offset(topic, partition, Offset::Offset(*low))?;
            open += 1;
        }
    }
    let mut records = 0;
    if open == 0 {
        return Ok(records);
    }
    let consumer = consumer(sink, committed)?;
    consumer.assign(&assignment)?;
    let mut ended = HashSet::new();
    let mut last = Instant::now();
    while ended.len() < open {
        ensure!(
            last.elapsed() < SILENCE,
            "{topic}: nothing was read for {} s before the end of a partition",
            SILENCE.as_secs()
        );
        match consumer.poll(Duration::from_millis(200)) {
            None => continue,
            Some(Ok(message)) => {
                last = Instant::now();
                let partition = message.partition();
                let end = ends[partition as usize].1;
                if message.offset() < end {
                    records += 1;
                    each(record(&message))?;
                }
                // The markers that end a transaction take offsets too, so the last record
                // is seldom the last offset; the signal below ends the partition then.
                if message.offset() + 1 >= end {
                    ended.insert(partition);
                }
            }
            Some(Err(KafkaError::PartitionEOF(partition))) => {
                ended.insert(partition);
            }
            Some(Err(e)) => return Err(e).with_context(|| format!("reading {topic}")),
        }
    }
    Ok(records)
}

/// The records of a small topic, partition by partition in the order of each.
fn read_all(sink: &Sink, topic: &str, ends: &[(i64, i64)]) -> Result<Vec<Record>> {
    let mut records = vec![];
    read(sink, true, topic, ends, |record| {
        records.push(record);
        Ok(())
    })?;
    records.sort_by_key(|r| (r.partition, r.offset));
    Ok(records)
}

/// What the comparison found. Every count but the first line's is a kind of damage.
#[derive(Debug, Default)]
pub struct Outcome {
    topics: usize,
    partitions: i32,
    /// Committed records of the topics of tables,
    records: usize,
    /// and the events they are: a TRUNCATE is one event in every partition.
    events: usize,
    schemas: usize,
    position: String,
    /// Records in the log that no consumer of committed records is given.
    uncommitted: usize,
    problems: Vec<(&'static str, usize)>,
    examples: Vec<String>,
}

const KINDS: [&str; 11] = [
    "duplicated",
    "misordered",
    "misplaced",
    "split",
    "truncate_copies",
    "malformed",
    "ahead",
    "position_back",
    "schema_twice",
    "changed",
    "unknown_topics",
];

impl Outcome {
    pub fn matches(&self) -> bool {
        self.problems.iter().all(|(_, count)| *count == 0)
    }

    fn found(&mut self, kind: &'static str, example: impl FnOnce() -> String) {
        let at = KINDS
            .iter()
            .position(|k| *k == kind)
            .expect("a kind of KINDS");
        self.problems[at].1 += 1;
        if self.examples.len() < EXAMPLES {
            self.examples.push(format!("{kind}: {}", example()));
        }
    }
}

impl fmt::Display for Outcome {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "kafka topics={} partitions={} records={} events={} schemas={} position={} uncommitted={}",
            self.topics,
            self.partitions,
            self.records,
            self.events,
            self.schemas,
            self.position,
            self.uncommitted
        )?;
        for (kind, count) in &self.problems {
            write!(f, " {kind}={count}")?;
        }
        writeln!(f)?;
        for example in &self.examples {
            writeln!(f, "{example}")?;
        }
        Ok(())
    }
}

/// What an event's value says about itself.
struct Event {
    lsn: u64,
    index: u32,
    truncate: bool,
    /// The row of the copy, in COPY's text format.
    row: String,
    /// The topic its table belongs in.
    topic: String,
    /// The key the value names; `Null` for none.
    key: Value,
}

/// A field of COPY's text format.
fn field(text: &str) -> String {
    let mut out = String::with_capacity(text.len() + 8);
    for c in text.chars() {
        match c {
            '\\' => out.push_str("\\\\"),
            '\t' => out.push_str("\\t"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            c => out.push(c),
        }
    }
    out
}

fn event(sink: &Sink, value: &[u8]) -> Result<Event> {
    let mut value: Value = serde_json::from_slice(value).context("the value is not JSON")?;
    let source = value
        .as_object_mut()
        .context("the value is not an object")?
        .remove("source")
        .context("no `source`")?;
    let text = |name: &str| {
        source[name]
            .as_str()
            .with_context(|| format!("source.{name}"))
    };
    let number = |name: &str| {
        source[name]
            .as_i64()
            .with_context(|| format!("source.{name}"))
    };
    let position = text("lsn")?;
    let lsn = parse_lsn(position)?;
    let index = u32::try_from(number("index")?)?;
    let xid = match &source["xid"] {
        Value::Null => "\\N".to_owned(),
        _ => number("xid")?.to_string(),
    };
    let commit_time = match &source["commit_time"] {
        Value::Null => "\\N".to_owned(),
        _ => field(text("commit_time")?),
    };
    let row = format!(
        "{position}\t{index}\t{xid}\t{}\t{}\t{commit_time}\t{}\n",
        number("oid")?,
        number("schema_version")?,
        field(&value.to_string())
    );
    Ok(Event {
        lsn,
        index,
        truncate: value["op"] == "TRUNCATE",
        row,
        topic: sink.table(text("schema")?, text("table")?),
        key: value["key"].clone(),
    })
}

/// A hash of what a record holds, to compare its copies without keeping them.
fn content(record: &Record) -> u64 {
    let mut hasher = DefaultHasher::new();
    record.key.hash(&mut hasher);
    record.value.hash(&mut hasher);
    hasher.finish()
}

/// The copy: tables of the shape the PostgreSQL sink has, and a note that says what they
/// are a copy of. A database that holds such tables without the note is somebody's sink.
fn prepare(copy: &mut Client, url: &str) -> Result<()> {
    let exists = |copy: &mut Client, table: &str| -> Result<bool> {
        Ok(copy
            .query_one("SELECT to_regclass($1) IS NOT NULL", &[&table])?
            .get(0))
    };
    if exists(copy, "public.row_events")? && !exists(copy, "public.verifier_kafka_copy")? {
        bail!(
            "VERIFIER_SINK_URL names a database that holds row_events of its own; the copy of \
             a Kafka sink needs a database that holds nothing else"
        );
    }
    copy.batch_execute(
        "SET client_min_messages = warning;
         DROP TABLE IF EXISTS public.row_events, public.row_schemas, public.row_checkpoint;
         CREATE TABLE IF NOT EXISTS public.verifier_kafka_copy(source text NOT NULL, made timestamptz NOT NULL);
         TRUNCATE public.verifier_kafka_copy;
         CREATE TABLE public.row_events(
           commit_lsn pg_lsn NOT NULL, event_index integer NOT NULL, xid bigint,
           relation_oid oid NOT NULL, schema_version integer NOT NULL, commit_time timestamptz,
           event jsonb NOT NULL);
         CREATE TABLE public.row_schemas(
           relation_oid oid NOT NULL, version integer NOT NULL, schema_name text NOT NULL,
           table_name text NOT NULL, replica_identity \"char\" NOT NULL, columns jsonb NOT NULL,
           first_commit_lsn pg_lsn NOT NULL);
         CREATE TABLE public.row_checkpoint(
           slot_name text PRIMARY KEY, system_identifier text NOT NULL, database text NOT NULL,
           timeline integer NOT NULL, generation bigint NOT NULL, end_lsn pg_lsn NOT NULL,
           owner text NOT NULL DEFAULT '');",
    )?;
    copy.execute(
        "INSERT INTO public.verifier_kafka_copy VALUES ($1, now())",
        &[&url],
    )?;
    Ok(())
}

fn store(copy: &mut Client, table: &str, rows: &str) -> Result<()> {
    let mut writer = copy.copy_in(&format!("COPY public.{table} FROM STDIN"))?;
    writer.write_all(rows.as_bytes())?;
    writer.finish()?;
    Ok(())
}

/// The position records in order: the last one is the sink's position.
fn position(sink: &Sink, records: &[Record], outcome: &mut Outcome) -> Result<(u64, String)> {
    let mut last: Option<(u64, i64, Value)> = None;
    for record in records {
        if record.key.as_deref() != Some(SLOT.as_bytes()) {
            continue;
        }
        let value: Value =
            serde_json::from_slice(&record.value).context("a position record is not JSON")?;
        let at = parse_lsn(value["lsn"].as_str().context("position: lsn")?)?;
        let generation = value["generation"]
            .as_i64()
            .context("position: generation")?;
        if let Some((before, generation_before, _)) = &last {
            if at < *before || generation < *generation_before {
                outcome.found("position_back", || {
                    format!(
                        "offset {}: {} generation {generation} after {} generation {generation_before}",
                        record.offset,
                        lsn(at),
                        lsn(*before)
                    )
                });
            }
        }
        last = Some((at, generation, value));
    }
    let (at, generation, value) = last.with_context(|| {
        format!(
            "{} holds no position record: the sink is not initialised",
            sink.checkpoint()
        )
    })?;
    let text = |name: &str| {
        value[name]
            .as_str()
            .with_context(|| format!("position: {name}"))
    };
    let (system, database) = text("source")?
        .split_once('/')
        .context("position: source")?;
    let row = format!(
        "{SLOT}\t{}\t{}\t{}\t{generation}\t{}\t{}\n",
        field(system),
        field(database),
        value["timeline"].as_i64().context("position: timeline")?,
        lsn(at),
        field(text("owner")?)
    );
    Ok((at, row))
}

/// The schema versions as rows of the copy.
fn schemas(records: &[Record], outcome: &mut Outcome) -> Result<String> {
    let mut seen = HashSet::new();
    let mut rows = String::new();
    for record in records {
        let value: Value =
            serde_json::from_slice(&record.value).context("a schema version is not JSON")?;
        let number = |name: &str| {
            value[name]
                .as_i64()
                .with_context(|| format!("schema: {name}"))
        };
        let text = |name: &str| {
            value[name]
                .as_str()
                .with_context(|| format!("schema: {name}"))
        };
        let (oid, version) = (number("oid")?, number("version")?);
        let key: Option<Value> = record
            .key
            .as_deref()
            .and_then(|k| serde_json::from_slice(k).ok());
        if key != Some(serde_json::json!({"oid": oid, "version": version})) {
            outcome.found("malformed", || {
                format!(
                    "schema version {oid}/{version} at offset {} has another key",
                    record.offset
                )
            });
        }
        if !seen.insert((oid, version)) {
            outcome.found("schema_twice", || {
                format!(
                    "version {version} of table {oid} at offset {}",
                    record.offset
                )
            });
            continue;
        }
        rows.push_str(&format!(
            "{oid}\t{version}\t{}\t{}\t{}\t{}\t{}\n",
            field(text("schema")?),
            field(text("table")?),
            field(text("replica_identity")?),
            field(&value["columns"].to_string()),
            text("first_commit_lsn")?
        ));
    }
    outcome.schemas = seen.len();
    Ok(rows)
}

/// The events of the copy.
#[derive(Default)]
struct Copied {
    /// The events it holds so far, of every topic,
    stored: HashSet<(u64, u32)>,
    /// and rows that are not sent to it yet.
    rows: String,
}

/// The committed records of one table's topic, as they are read.
struct Table<'a> {
    sink: &'a Sink,
    topic: &'a str,
    partitions: i32,
    /// The sink's position.
    position: u64,
    /// Where each key was read,
    homes: HashMap<Vec<u8>, i32>,
    /// in which partitions each TRUNCATE,
    truncates: BTreeMap<(u64, u32), Vec<i32>>,
    /// every event of every partition,
    seen: HashSet<(i32, u64, u32)>,
    /// and the event read last from each partition.
    last: HashMap<i32, (u64, u32)>,
}

impl<'a> Table<'a> {
    fn new(sink: &'a Sink, topic: &'a str, partitions: i32, position: u64) -> Self {
        Self {
            sink,
            topic,
            partitions,
            position,
            homes: HashMap::new(),
            truncates: BTreeMap::new(),
            seen: HashSet::new(),
            last: HashMap::new(),
        }
    }

    /// Checks one record and adds its event to the copy.
    fn record(&mut self, record: &Record, copied: &mut Copied, outcome: &mut Outcome) {
        let topic = self.topic;
        let place = format!("{topic} [{}] offset {}", record.partition, record.offset);
        let event = match event(self.sink, &record.value) {
            Ok(event) => event,
            Err(e) => {
                outcome.found("malformed", || format!("{place}: {e:#}"));
                return;
            }
        };
        let id = (event.lsn, event.index);
        let name = format!("{}#{}", lsn(event.lsn), event.index);
        outcome.records += 1;

        // The record is what its value says.
        let key: Option<Value> = record
            .key
            .as_deref()
            .and_then(|k| serde_json::from_slice(k).ok());
        let keyed = !event.truncate && !event.key.is_null();
        let wanted = keyed.then(|| event.key.clone());
        let headers = (Some(lsn(event.lsn)), Some(event.index.to_string()));
        if key != wanted || record.key.is_some() != keyed {
            outcome.found("malformed", || {
                format!(
                    "{place}: {name} has the key {:?}",
                    record.key.as_deref().map(String::from_utf8_lossy)
                )
            });
        } else if record.headers != headers {
            outcome.found("malformed", || {
                format!("{place}: {name} has the headers {:?}", record.headers)
            });
        } else if event.topic != topic {
            outcome.found("malformed", || {
                format!("{place}: {name} belongs in {}", event.topic)
            });
        }

        // Once in a partition, and in the order of the source.
        if !self.seen.insert((record.partition, event.lsn, event.index)) {
            outcome.found("duplicated", || format!("{place}: {name} again"));
            return;
        }
        if let Some((lsn_before, index_before)) = self.last.insert(record.partition, id) {
            if id < (lsn_before, index_before) {
                outcome.found("misordered", || {
                    format!("{place}: {name} after {}#{index_before}", lsn(lsn_before))
                });
            }
        }

        // In the partition its key names.
        if event.truncate {
            self.truncates.entry(id).or_default().push(record.partition);
        } else {
            let home = match record.key.as_deref() {
                Some(key) => {
                    let first = match self.homes.get(key) {
                        Some(first) => *first,
                        None => {
                            self.homes.insert(key.to_vec(), record.partition);
                            record.partition
                        }
                    };
                    if first != record.partition {
                        outcome.found("split", || {
                            format!(
                                "{place}: the key {} was in partition {first} before",
                                String::from_utf8_lossy(key)
                            )
                        });
                    }
                    partition_of(key, self.partitions)
                }
                None => 0,
            };
            if home != record.partition {
                outcome.found("misplaced", || {
                    format!("{place}: {name} belongs in partition {home}")
                });
            }
        }

        if event.lsn >= self.position {
            outcome.found("ahead", || {
                format!(
                    "{place}: {name} is beyond the position {}",
                    lsn(self.position)
                )
            });
        }
        // One row for an event, whichever partition gave it first.
        if copied.stored.insert(id) {
            outcome.events += 1;
            copied.rows.push_str(&event.row);
        } else if !event.truncate {
            outcome.found("duplicated", || {
                format!("{place}: {name} is in another topic or partition too")
            });
        }
    }

    /// After the last record: a TRUNCATE is in every partition.
    fn finish(self, outcome: &mut Outcome) {
        let (topic, partitions) = (self.topic, self.partitions);
        let everywhere: Vec<i32> = (0..partitions).collect();
        for ((at, index), mut found) in self.truncates {
            found.sort_unstable();
            if found != everywhere {
                outcome.found("truncate_copies", || {
                    format!(
                        "{topic}: the TRUNCATE {}#{index} is in the partitions {found:?} of {partitions}",
                        lsn(at)
                    )
                });
            }
        }
    }
}

/// Everything in the log of a table's topic, committed or not: an event that is there
/// more than once has the same content each time (S4).
#[derive(Default)]
struct Everything {
    /// The content of the first copy of each event of each partition.
    first: HashMap<(i32, u64, u32), u64>,
}

impl Everything {
    fn record(&mut self, sink: &Sink, topic: &str, record: &Record, outcome: &mut Outcome) {
        let Ok(event) = event(sink, &record.value) else {
            // A record nobody can read is reported where it is committed.
            return;
        };
        let content = content(record);
        let before = *self
            .first
            .entry((record.partition, event.lsn, event.index))
            .or_insert(content);
        if before != content {
            outcome.found("changed", || {
                format!(
                    "{topic} [{}] offset {}: {}#{} differs from its first copy",
                    record.partition,
                    record.offset,
                    lsn(event.lsn),
                    event.index
                )
            });
        }
    }
}

/// The sink's position as its newest position record gives it, in one line: for a script
/// that waits for the pipeline. Reads the end of one topic only.
pub fn position_line(url: &str) -> Result<String> {
    /// Offsets before the end to start at; the markers of transactions take some of them.
    const WINDOW: i64 = 200;
    let sink = Sink::parse(url)?;
    let topic = sink.checkpoint();
    let (low, end) = consumer(&sink, true)?
        .fetch_watermarks(&topic, 0, STEP)
        .with_context(|| format!("asking for the end of {topic}"))?;
    let mut newest = None;
    for from in [low.max(end - WINDOW), low] {
        read(&sink, true, &topic, &[(from, end)], |record| {
            if record.key.as_deref() == Some(SLOT.as_bytes()) {
                newest = Some(record.value);
            }
            Ok(())
        })?;
        if newest.is_some() || from == low {
            break;
        }
    }
    let value: Value = serde_json::from_slice(&newest.with_context(|| {
        format!("{topic} holds no position record: the sink is not initialised")
    })?)?;
    Ok(format!(
        "position lsn={} generation={} owner={}",
        value["lsn"].as_str().context("position: lsn")?,
        value["generation"],
        value["owner"].as_str().context("position: owner")?
    ))
}

pub fn run(url: &str, copy: &mut Client) -> Result<Outcome> {
    let sink = Sink::parse(url)?;
    let topics = topics(&sink)?;
    let (checkpoint, schema_topic) = (sink.checkpoint(), sink.schemas());
    ensure!(
        topics.contains_key(&checkpoint) && topics.contains_key(&schema_topic),
        "{url}: the topics {checkpoint} and {schema_topic} do not exist: the sink is not initialised"
    );
    let mut outcome = Outcome {
        topics: topics.len(),
        partitions: topics.values().sum(),
        problems: KINDS.iter().map(|kind| (*kind, 0)).collect(),
        ..Outcome::default()
    };

    // Where each partition ends for a consumer of committed records, and where its log
    // ends. They differ while a transaction is open: what follows it is not readable yet,
    // so a comparison now would report events as missing that are only late.
    let (committed, all) = (consumer(&sink, true)?, consumer(&sink, false)?);
    let mut limits = BTreeMap::new();
    let mut open = vec![];
    for (topic, partitions) in &topics {
        let readable = ends(&committed, topic, *partitions)?;
        let whole = ends(&all, topic, *partitions)?;
        for (partition, (r, w)) in readable.iter().zip(&whole).enumerate() {
            if r.1 != w.1 {
                open.push(format!("{topic} [{partition}] {} of {}", r.1, w.1));
            }
        }
        limits.insert(topic.clone(), (readable, whole));
    }
    drop((committed, all));
    ensure!(
        open.is_empty(),
        "a transaction is open: {} partition(s) cannot be read to the end by a consumer of \
         committed records ({}). The pipeline ends it when it starts, the broker when its \
         time limit has passed",
        open.len(),
        open.join(", ")
    );

    let started = Instant::now();
    let (at, checkpoint_row) = {
        let records = read_all(&sink, &checkpoint, &limits[&checkpoint].0)?;
        position(&sink, &records, &mut outcome)?
    };
    outcome.position = lsn(at);
    let schema_rows = {
        let records = read_all(&sink, &schema_topic, &limits[&schema_topic].0)?;
        schemas(&records, &mut outcome)?
    };

    prepare(copy, url)?;
    let mut tx = copy.transaction()?;
    let mut copied = Copied::default();
    for (topic, partitions) in &topics {
        if *topic == checkpoint || *topic == schema_topic {
            continue;
        }
        // `<prefix>.<schema>.<table>`: anything else under the prefix is not the sink's.
        if topic.split('.').count() != 3 {
            outcome.found("unknown_topics", || topic.clone());
            continue;
        }
        let (readable, whole) = &limits[topic];
        let mut table = Table::new(&sink, topic, *partitions, at);
        let mut writer = tx.copy_in("COPY public.row_events FROM STDIN")?;
        let committed = read(&sink, true, topic, readable, |record| {
            table.record(&record, &mut copied, &mut outcome);
            if copied.rows.len() >= SEND {
                writer.write_all(copied.rows.as_bytes())?;
                copied.rows.clear();
            }
            Ok(())
        })?;
        writer.write_all(copied.rows.as_bytes())?;
        copied.rows.clear();
        writer.finish()?;
        table.finish(&mut outcome);
        let mut everything = Everything::default();
        let all = read(&sink, false, topic, whole, |record| {
            everything.record(&sink, topic, &record, &mut outcome);
            Ok(())
        })?;
        outcome.uncommitted += all.saturating_sub(committed);
    }
    tx.commit()?;
    store(copy, "row_schemas", &schema_rows)?;
    store(copy, "row_checkpoint", &checkpoint_row)?;
    // The comparisons join on these.
    copy.batch_execute(
        "CREATE INDEX ON public.row_events (commit_lsn, event_index);
         CREATE INDEX ON public.row_schemas (relation_oid, version);
         ANALYZE public.row_events, public.row_schemas",
    )
    .map_err(|e| anyhow!(e).context("indexing the copy"))?;
    info!(
        topics = outcome.topics,
        records = outcome.records,
        seconds = %format_args!("{:.1}", started.elapsed().as_secs_f32()),
        "the Kafka sink was read and copied"
    );
    Ok(outcome)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_partition_of_a_key_is_the_one_of_kafkas_java_client() {
        // `Utils.murmur2` of these keys, from the tests of Kafka's Java client, as the
        // partition of a topic with as many partitions as there are numbers.
        for (key, hash) in [
            ("21", -973_932_308i32),
            ("foobar", -790_332_482),
            ("a-little-bit-long-string", -985_981_536),
            ("a-little-bit-longer-string", -1_486_304_829),
            (
                "lkjh234lh9fiuh90y23oiuhsafujhadof229phr9h19h89h8",
                -58_897_971,
            ),
            ("abc", 479_470_107),
        ] {
            let positive = (hash as u32) & 0x7fff_ffff;
            assert_eq!(
                partition_of(key.as_bytes(), i32::MAX) as u32,
                positive % i32::MAX as u32
            );
            assert_eq!(partition_of(key.as_bytes(), 3) as u32, positive % 3);
        }
    }

    #[test]
    fn a_sink_is_named_by_brokers_and_prefix() {
        let sink = Sink::parse("kafka://127.0.0.1:9092,other:9092/lab").unwrap();
        assert_eq!(sink.brokers, "127.0.0.1:9092,other:9092");
        assert_eq!(sink.checkpoint(), "lab.checkpoint");
        assert_eq!(sink.schemas(), "lab.schemas");
        assert_eq!(
            sink.table("public", "order items.v2"),
            "lab.public.order_items_v2"
        );
        for wrong in [
            "postgresql://h/db",
            "kafka://h:1",
            "kafka:///lab",
            "kafka://h:1/",
            "kafka://h:1/a.b",
        ] {
            assert!(Sink::parse(wrong).is_err(), "{wrong}");
        }
    }

    #[test]
    fn positions_are_read_and_written_as_postgresql_does() {
        assert_eq!(parse_lsn("0/1ACB110").unwrap(), 0x01AC_B110);
        assert_eq!(parse_lsn("1A/0").unwrap(), 0x1A << 32);
        assert_eq!(lsn(parse_lsn("2/FF00AA").unwrap()), "2/FF00AA");
        assert!(parse_lsn("12").is_err() && parse_lsn("x/1").is_err());
    }

    #[test]
    fn an_event_is_a_row_of_the_copy_without_its_source() {
        let sink = Sink::parse("kafka://h:1/lab").unwrap();
        let value = br#"{"after":{"id":1,"note":"a\tb\\c"},"before":null,"key":{"id":1},"op":"INSERT",
            "source":{"commit_time":"2026-12-20T05:14:34.975000Z","index":3,"lsn":"0/1ACB110","oid":16412,
                      "schema":"public","schema_version":2,"table":"orders","xid":2105},"v":2}"#;
        let event = event(&sink, value).unwrap();
        assert_eq!(
            (event.lsn, event.index, event.truncate),
            (0x01AC_B110, 3, false)
        );
        assert_eq!(event.topic, "lab.public.orders");
        assert_eq!(event.key, serde_json::json!({"id": 1}));
        assert_eq!(
            event.row,
            "0/1ACB110\t3\t2105\t16412\t2\t2026-12-20T05:14:34.975000Z\t\
             {\"after\":{\"id\":1,\"note\":\"a\\\\tb\\\\\\\\c\"},\"before\":null,\"key\":{\"id\":1},\"op\":\"INSERT\",\"v\":2}\n"
        );
        assert!(super::event(&sink, br#"{"op":"INSERT"}"#).is_err());
        assert!(super::event(&sink, b"not json").is_err());
    }
}
