//! A Kafka sink, read as its consumers read it (notes/v0.6-spec.md 3.9).
//!
//! `verifier kafka` reads every topic of the sink to its end, as a consumer of committed
//! records, checks what only Kafka can get wrong, and stores a copy in four tables of the
//! shape the PostgreSQL sink has (the record of snapshots, `<prefix>.snapshots`, as
//! `row_snapshots`: of each table the newest record). The other comparisons then run on that copy with the SQL
//! they have.
//!
//! What is checked here, for every topic of a table:
//! - no event is read twice from a partition (`duplicated`), and the events of a partition
//!   are in the order of the source (`misordered`);
//! - an event is in the partition its key names, the one Kafka's own client would choose,
//!   or in partition 0 if it has no key (`misplaced`); no key is in two partitions
//!   (`split`); a TRUNCATE is in every partition once (`truncate_copies`), and so are the
//!   two markers of a snapshot (`snapshot_copies`);
//! - the record is what its value says: key, headers and topic (`malformed`);
//! - nothing of the stream is committed beyond the position the sink recorded (`ahead`),
//!   and that position never moved back (`position_back`); the events of a snapshot are
//!   at the position before the one it was made at, which the stream may not have reached;
//! - a tombstone (a record without a value) comes right after the DELETE of its key, in the
//!   same partition and with the same `lsn` and `index` (`tombstone_stray`); with
//!   `VERIFIER_KAFKA_TOMBSTONES=1` every DELETE with a key has one (`tombstone_missing`);
//! - with the Debezium format, an UPDATE that changed the key is there as the `d` of the old
//!   key and the `c` of the new one, which name each other (`halves`), and the rows of a
//!   transaction are in the order of the WAL (`malformed`);
//! - a schema version is recorded once (`schema_twice`);
//! - read without regard to transactions, an event that is in the log more than once has
//!   the same bytes each time (`changed`).
//!
//! Nothing here is shared with the pipeline: the rule for the partition, the names of the
//! topics and the layout of the records are written down again from the specification.
use crate::debezium::{self, Half, Schema, Schemas};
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
/// The key of the position record: the name of the pipeline's slot (`VERIFIER_SLOT`, or
/// the lab's).
fn slot() -> &'static str {
    static NAME: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    NAME.get_or_init(|| std::env::var("VERIFIER_SLOT").unwrap_or_else(|_| "row_lab_slot".into()))
}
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

    fn snapshots(&self) -> String {
        format!("{}.snapshots", self.prefix)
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
    let mut client = ClientConfig::new();
    client
        .set("bootstrap.servers", &sink.brokers)
        .set("client.id", "pg-row-cdc-verifier")
        .set("group.id", "pg-row-cdc-verifier")
        .set("enable.auto.commit", "false")
        .set("enable.partition.eof", "true")
        .set("isolation.level", isolation);
    // How the brokers are reached, as the operator says it: `name=value,...`
    // (security.protocol, ssl.ca.location, sasl.username, ...).
    let settings = std::env::var("VERIFIER_KAFKA_CLIENT").unwrap_or_default();
    for setting in settings.split(',').filter(|setting| !setting.is_empty()) {
        // Its text is not shown: it can be the rest of a password with a `,` in it.
        let (name, value) = setting
            .split_once('=')
            .context("VERIFIER_KAFKA_CLIENT: a part is not name=value")?;
        client.set(name, value);
    }
    client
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
    /// `None`: a tombstone.
    value: Option<Vec<u8>>,
    /// The headers `lsn` and `index`, if they are there and are text.
    headers: (Option<String>, Option<String>),
    /// The header `part`: which record of its event it is, if it is not the first.
    part: Option<String>,
    /// Headers of the Debezium format: the version of the table's schema,
    oid: Option<String>,
    schema_version: Option<String>,
    /// and the other key of an UPDATE that changed it.
    newkey: Option<String>,
    oldkey: Option<String>,
}

impl Record {
    fn value(&self) -> &[u8] {
        self.value.as_deref().unwrap_or_default()
    }

    /// The event the headers name.
    fn named(&self) -> Option<(u64, u64)> {
        let (lsn, index) = &self.headers;
        Some((
            parse_lsn(lsn.as_deref()?).ok()?,
            index.as_deref()?.parse().ok()?,
        ))
    }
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
        value: message.payload().map(<[u8]>::to_vec),
        headers: (header("lsn"), header("index")),
        part: header("part"),
        oid: header("oid"),
        schema_version: header("schema_version"),
        newkey: header("__debezium.newkey"),
        oldkey: header("__debezium.oldkey"),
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
    /// Committed tombstones; they are not counted as records.
    tombstones: usize,
    schemas: usize,
    position: String,
    /// Records in the log that no consumer of committed records is given.
    uncommitted: usize,
    /// With `--online`: committed records of transactions after the position, left out.
    later: usize,
    /// With `--online`: how long the position that was read took to be complete everywhere.
    online: Option<Duration>,
    problems: Vec<(&'static str, usize)>,
    examples: Vec<String>,
}

const KINDS: [&str; 15] = [
    "duplicated",
    "misordered",
    "misplaced",
    "split",
    "truncate_copies",
    "snapshot_copies",
    "malformed",
    "tombstone_missing",
    "tombstone_stray",
    "halves",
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
            "kafka topics={} partitions={} records={} events={} tombstones={} schemas={} position={} uncommitted={}",
            self.topics,
            self.partitions,
            self.records,
            self.events,
            self.tombstones,
            self.schemas,
            self.position,
            self.uncommitted
        )?;
        for (kind, count) in &self.problems {
            write!(f, " {kind}={count}")?;
        }
        if let Some(waited) = self.online {
            write!(f, " later={} waited_ms={}", self.later, waited.as_millis())?;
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
    index: u64,
    /// An event without a row, which every partition gets: the kind of damage a missing
    /// copy is.
    everywhere: Option<&'static str>,
    /// `READ` or a marker of a snapshot.
    of_snapshot: bool,
    /// The row of the copy, in COPY's text format.
    row: String,
    /// The topic its table belongs in.
    topic: String,
    /// The key its record is to have: the one the value names, or the columns that were
    /// chosen for the table. `Null` for none.
    key: Value,
    /// Its record has a tombstone after it.
    delete: bool,
    /// The number its record is to have in the event, if it is not the first.
    part: Option<String>,
    /// Of the Debezium format: where the row is in the WAL,
    wal: Option<u64>,
    /// and whether this is one of the two records of an UPDATE that changed the key. Then
    /// `row` is empty until the other one is there.
    half: Half,
    native: Value,
}

/// How the sink writes its events: as its position record says.
enum Format {
    Native,
    Debezium(Schemas),
}

/// The columns that were chosen to key tables whose identity names none, by schema and
/// table, as the position record has them.
type Keys = BTreeMap<(String, String), Vec<String>>;

fn chosen(position: &Value) -> Result<Keys> {
    let mut keys = Keys::new();
    for one in position["keys"].as_array().into_iter().flatten() {
        let text = |value: &Value| value.as_str().map(str::to_owned);
        let columns = one["columns"].as_array().context("keys: columns")?;
        let columns: Option<Vec<String>> = columns.iter().map(text).collect();
        keys.insert(
            (
                text(&one["schema"]).context("keys: schema")?,
                text(&one["table"]).context("keys: table")?,
            ),
            columns.context("keys: columns")?,
        );
    }
    Ok(keys)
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

fn event(sink: &Sink, keys: &Keys, value: &[u8]) -> Result<Event> {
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
    let index = u64::try_from(number("index")?)?;
    let op = value["op"].as_str().context("op")?;
    let everywhere = match op {
        "TRUNCATE" => Some("truncate_copies"),
        "SNAPSHOT_BEGIN" | "SNAPSHOT_END" => Some("snapshot_copies"),
        _ => None,
    };
    let delete = op == "DELETE";
    let table = (text("schema")?.to_owned(), text("table")?.to_owned());
    let key = match (&value["key"], keys.get(&table)) {
        (Value::Null, Some(columns)) if everywhere.is_none() => {
            // The row as it was before the change, if there was one.
            let row = match &value["before"] {
                Value::Null => &value["after"],
                before => before,
            };
            let mut key = serde_json::Map::new();
            for column in columns {
                let value = row.get(column).with_context(|| format!("key: {column}"))?;
                key.insert(column.clone(), value.clone());
            }
            Value::Object(key)
        }
        (key, _) => key.clone(),
    };
    let of_snapshot = matches!(op, "READ" | "SNAPSHOT_BEGIN" | "SNAPSHOT_END");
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
        everywhere,
        of_snapshot,
        row,
        topic: sink.table(&table.0, &table.1),
        key,
        delete,
        part: None,
        wal: None,
        half: Half::Whole,
        native: Value::Null,
    })
}

/// The event of a record of the Debezium format.
fn debezium_event(sink: &Sink, keys: &Keys, schemas: &Schemas, record: &Record) -> Result<Event> {
    let (lsn, index) = record.named().context("no headers `lsn` and `index`")?;
    let headers = debezium::Headers {
        lsn,
        part: record.part.clone(),
        oid: record.oid.clone(),
        schema_version: record.schema_version.clone(),
        newkey: record.newkey.clone(),
        oldkey: record.oldkey.clone(),
    };
    let chosen = |schema: &str, table: &str| keys.get(&(schema.to_owned(), table.to_owned()));
    let read = debezium::read(&sink.prefix, schemas, chosen, &headers, record.value())?;
    let op = read.event["op"].as_str().context("op")?.to_owned();
    let mut event = Event {
        lsn,
        index,
        everywhere: (op == "TRUNCATE").then_some("truncate_copies"),
        of_snapshot: op == "READ",
        row: String::new(),
        topic: sink.table(&read.schema, &read.table),
        key: read.key.clone(),
        delete: op == "DELETE",
        part: record.part.clone(),
        wal: Some(read.wal),
        half: Half::Whole,
        native: Value::Null,
    };
    event.row = copy_row(lsn, index, &read, &read.event);
    event.native = read.event;
    event.half = read.half;
    Ok(event)
}

/// A row of the copy, without the event of a half: that is put in when both are there.
fn copy_row(at: u64, index: u64, read: &debezium::Read, event: &Value) -> String {
    let xid = read.xid.map_or("\\N".to_owned(), |xid| xid.to_string());
    let commit_time = read.commit_time.as_deref().unwrap_or("\\N");
    let start = format!(
        "{}\t{index}\t{xid}\t{}\t{}\t{commit_time}\t",
        lsn(at),
        read.oid,
        read.version
    );
    match read.half {
        Half::Whole => format!("{start}{}\n", field(&event.to_string())),
        _ => start,
    }
}

/// A hash of what a record holds, to compare its copies without keeping them.
/// When a record was written does not count: the Debezium format says it.
fn content(format: &Format, record: &Record) -> u64 {
    let mut hasher = DefaultHasher::new();
    record.key.hash(&mut hasher);
    match (format, record.value.as_deref()) {
        (Format::Debezium(_), Some(value)) => debezium::without_clock(value).hash(&mut hasher),
        (_, value) => value.hash(&mut hasher),
    }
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
         DROP TABLE IF EXISTS public.row_events, public.row_schemas, public.row_checkpoint,
           public.row_snapshots;
         CREATE TABLE IF NOT EXISTS public.verifier_kafka_copy(source text NOT NULL, made timestamptz NOT NULL);
         TRUNCATE public.verifier_kafka_copy;
         CREATE TABLE public.row_events(
           commit_lsn pg_lsn NOT NULL, event_index bigint NOT NULL, xid bigint,
           relation_oid oid NOT NULL, schema_version integer NOT NULL, commit_time timestamptz,
           event jsonb NOT NULL);
         CREATE TABLE public.row_schemas(
           relation_oid oid NOT NULL, version integer NOT NULL, schema_name text NOT NULL,
           table_name text NOT NULL, replica_identity \"char\" NOT NULL, columns jsonb NOT NULL,
           first_commit_lsn pg_lsn NOT NULL);
         CREATE TABLE public.row_checkpoint(
           slot_name text PRIMARY KEY, system_identifier text NOT NULL, database text NOT NULL,
           timeline integer NOT NULL, generation bigint NOT NULL, end_lsn pg_lsn NOT NULL,
           owner text NOT NULL DEFAULT '');
         CREATE TABLE public.row_snapshots(
           relation_oid oid PRIMARY KEY, schema_name text NOT NULL, table_name text NOT NULL,
           state text NOT NULL, snapshot_lsn pg_lsn, chunks jsonb NOT NULL, next_index bigint,
           requested_lsn pg_lsn);",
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

/// The sink's position, its row of the copy, the chosen keys, and whether the events are of
/// the Debezium format.
type Position = (u64, String, Keys, bool);

/// The position records in order: the last one is the sink's position.
fn position(sink: &Sink, records: &[Record], outcome: &mut Outcome) -> Result<Position> {
    let mut last: Option<(u64, i64, Value)> = None;
    for record in records {
        if record.key.as_deref() != Some(slot().as_bytes()) {
            continue;
        }
        let value: Value =
            serde_json::from_slice(record.value()).context("a position record is not JSON")?;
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
        "{}\t{}\t{}\t{}\t{generation}\t{}\t{}\n",
        slot(),
        field(system),
        field(database),
        value["timeline"].as_i64().context("position: timeline")?,
        lsn(at),
        field(text("owner")?)
    );
    let debezium = match value["format"].as_str() {
        None if value["format"].is_null() => false,
        Some("debezium") => true,
        _ => bail!("the sink has events of the format {}", value["format"]),
    };
    Ok((at, row, chosen(&value)?, debezium))
}

/// The record of snapshots as rows of the copy: of each table the newest record.
fn snapshots(topic: &str, records: &[Record], outcome: &mut Outcome) -> String {
    let mut newest: BTreeMap<u64, String> = BTreeMap::new();
    for record in records {
        let row = || -> Result<(u64, String)> {
            let value: Value = serde_json::from_slice(record.value()).context("not JSON")?;
            let oid = value["relation_oid"].as_u64().context("relation_oid")?;
            ensure!(
                record.key.as_deref() == Some(oid.to_string().as_bytes()),
                "the key is not the table's OID {oid}"
            );
            let text = |name: &str| value[name].as_str().with_context(|| name.to_owned());
            let position = |name: &str| -> Result<String> {
                match &value[name] {
                    Value::Null => Ok("\\N".to_owned()),
                    _ => Ok(lsn(parse_lsn(text(name)?)?)),
                }
            };
            let state = text("state")?;
            ensure!(
                ["pending", "copying", "done", "withdrawn"].contains(&state),
                "state {state}"
            );
            let next_index = match &value["next_index"] {
                Value::Null => "\\N".to_owned(),
                other => other.as_u64().context("next_index")?.to_string(),
            };
            ensure!(value["chunks"].is_array(), "chunks");
            let row = format!(
                "{oid}\t{}\t{}\t{state}\t{}\t{}\t{next_index}\t{}\n",
                field(text("schema")?),
                field(text("table")?),
                position("snapshot_lsn")?,
                field(&value["chunks"].to_string()),
                position("requested_lsn")?,
            );
            Ok((oid, row))
        };
        match row() {
            Ok((oid, row)) => {
                newest.insert(oid, row);
            }
            Err(e) => outcome.found("malformed", || {
                format!("{topic} [0] offset {}: {e:#}", record.offset)
            }),
        }
    }
    newest.into_values().collect()
}

/// The markers of snapshots, which a sink of the Debezium format has beside its record of
/// snapshots: as they are in the native format, under a key of their own.
fn markers(sink: &Sink, records: &[Record], copied: &mut Copied, outcome: &mut Outcome) {
    for record in records {
        let marker = || -> Result<Event> {
            let event = event(sink, &Keys::new(), record.value())?;
            ensure!(
                event.everywhere == Some("snapshot_copies"),
                "not a marker of a snapshot"
            );
            let value: Value = serde_json::from_slice(record.value())?;
            let oid = value["source"]["oid"].as_i64().context("oid")?;
            let key = format!("{oid}/{}/{}", lsn(event.lsn), event.index);
            ensure!(
                record.key.as_deref() == Some(key.as_bytes()),
                "its key is not {key}"
            );
            ensure!(
                record.named() == Some((event.lsn, event.index)),
                "other headers"
            );
            Ok(event)
        };
        match marker() {
            Ok(event) => {
                if copied.stored.insert((event.lsn, event.index)) {
                    outcome.events += 1;
                    copied.rows.push_str(&event.row);
                } else {
                    outcome.found("duplicated", || {
                        format!(
                            "{} offset {}: the marker again",
                            sink.snapshots(),
                            record.offset
                        )
                    });
                }
            }
            Err(e) => outcome.found("malformed", || {
                format!("{} [0] offset {}: {e:#}", sink.snapshots(), record.offset)
            }),
        }
    }
}

/// The schema versions as rows of the copy, and as the values of the events are read with.
fn schemas(records: &[Record], outcome: &mut Outcome) -> Result<(String, Schemas)> {
    let mut read = Schemas::new();
    let mut seen = HashSet::new();
    let mut rows = String::new();
    for record in records {
        let value: Value =
            serde_json::from_slice(record.value()).context("a schema version is not JSON")?;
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
        read.insert((oid, version), Schema::read(&value)?);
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
    Ok((rows, read))
}

/// The events of the copy.
#[derive(Default)]
struct Copied {
    /// The events it holds so far, of every topic,
    stored: HashSet<(u64, u64)>,
    /// and rows that are not sent to it yet.
    rows: String,
}

/// A record that ends a key: its event, the key, and the key that follows it, if it is one.
type Deleted = ((u64, u64), Vec<u8>, Option<String>);

struct Waiting {
    half: Half,
    key: Value,
    row: String,
    native: Value,
}

/// The committed records of one table's topic, as they are read.
struct Table<'a> {
    sink: &'a Sink,
    topic: &'a str,
    partitions: i32,
    /// The sink's position.
    position: u64,
    /// The sink is written to meanwhile: what committed after the position that was read
    /// is not damage, and is left out of the copy.
    online: bool,
    keys: &'a Keys,
    format: &'a Format,
    /// One record of an UPDATE that changed the key, until the other one is read: the event
    /// it is part of, its row, the key it has and the one it names.
    halves: HashMap<(u64, u64), Waiting>,
    /// The commit and the place in the WAL of the row read last from each partition.
    wal: HashMap<i32, (u64, u64)>,
    /// Every DELETE with a key has a tombstone.
    tombstones: bool,
    /// The DELETE a partition gave last, until its tombstone or another record comes.
    deleted: HashMap<i32, Deleted>,
    /// Where each key was read,
    homes: HashMap<Vec<u8>, i32>,
    /// in which partitions each event that every partition gets, and what it is,
    everywhere: BTreeMap<(u64, u64), (&'static str, Vec<i32>)>,
    /// every event of every partition,
    /// or half of one,
    seen: HashSet<(i32, u64, u64, bool)>,
    /// and the event read last from each partition.
    last: HashMap<i32, (u64, u64)>,
}

impl<'a> Table<'a> {
    fn new(
        sink: &'a Sink,
        topic: &'a str,
        partitions: i32,
        position: u64,
        online: bool,
        keys: &'a Keys,
        format: &'a Format,
    ) -> Self {
        Self {
            sink,
            topic,
            partitions,
            position,
            online,
            keys,
            format,
            halves: HashMap::new(),
            wal: HashMap::new(),
            tombstones: std::env::var("VERIFIER_KAFKA_TOMBSTONES").is_ok_and(|v| v == "1"),
            deleted: HashMap::new(),
            homes: HashMap::new(),
            everywhere: BTreeMap::new(),
            seen: HashSet::new(),
            last: HashMap::new(),
        }
    }

    /// A DELETE whose tombstone did not come right after it.
    fn left(&self, deleted: Deleted, partition: i32, outcome: &mut Outcome) {
        if self.tombstones {
            let ((at, index), key, _) = deleted;
            outcome.found("tombstone_missing", || {
                format!(
                    "{} [{partition}]: {}#{index}, the DELETE of {}",
                    self.topic,
                    lsn(at),
                    String::from_utf8_lossy(&key)
                )
            });
        }
    }

    /// Checks a record without a value.
    fn tombstone(&mut self, record: &Record, outcome: &mut Outcome) {
        let named = record.named();
        if self.online && named.is_some_and(|(at, _)| at >= self.position) {
            outcome.later += 1;
            return;
        }
        outcome.tombstones += 1;
        let before = self.deleted.remove(&record.partition);
        let follows = record.part.as_deref() == Some("1")
            && before.as_ref().is_some_and(|(id, key, next)| {
                Some(*id) == named && Some(key) == record.key.as_ref() && *next == record.newkey
            });
        if !follows {
            outcome.found("tombstone_stray", || {
                format!(
                    "{} [{}] offset {}: of the key {:?}, with the headers {:?}",
                    self.topic,
                    record.partition,
                    record.offset,
                    record.key.as_deref().map(String::from_utf8_lossy),
                    record.headers
                )
            });
            if let Some(deleted) = before {
                self.left(deleted, record.partition, outcome);
            }
        }
    }

    /// Checks one record and adds its event to the copy.
    fn record(&mut self, record: &Record, copied: &mut Copied, outcome: &mut Outcome) {
        if record.value.is_none() {
            return self.tombstone(record, outcome);
        }
        let topic = self.topic;
        let place = format!("{topic} [{}] offset {}", record.partition, record.offset);
        let read = match self.format {
            Format::Native => event(self.sink, self.keys, record.value()),
            Format::Debezium(schemas) => debezium_event(self.sink, self.keys, schemas, record),
        };
        let event = match read {
            Ok(event) => event,
            Err(e) => {
                outcome.found("malformed", || format!("{place}: {e:#}"));
                return;
            }
        };
        let id = (event.lsn, event.index);
        let name = format!("{}#{}", lsn(event.lsn), event.index);
        // A transaction that committed after the position was read. Its records may not be
        // readable in every partition yet, so nothing is said about it.
        if self.online && !event.of_snapshot && event.lsn >= self.position {
            outcome.later += 1;
            return;
        }
        outcome.records += 1;
        if let Some(deleted) = self.deleted.remove(&record.partition) {
            self.left(deleted, record.partition, outcome);
        }
        if let (true, Some(key)) = (event.delete, &record.key) {
            let next = record.newkey.clone();
            self.deleted
                .insert(record.partition, (id, key.clone(), next));
        }

        // The record is what its value says.
        let key: Option<Value> = record
            .key
            .as_deref()
            .and_then(|k| serde_json::from_slice(k).ok());
        let keyed = event.everywhere.is_none() && !event.key.is_null();
        let wanted = keyed.then(|| event.key.clone());
        let headers = (Some(lsn(event.lsn)), Some(event.index.to_string()));
        if key != wanted || record.key.is_some() != keyed {
            outcome.found("malformed", || {
                format!(
                    "{place}: {name} has the key {:?}",
                    record.key.as_deref().map(String::from_utf8_lossy)
                )
            });
        } else if record.headers != headers || record.part != event.part {
            outcome.found("malformed", || {
                format!(
                    "{place}: {name} has the headers {:?} part {:?}",
                    record.headers, record.part
                )
            });
        } else if event.topic != topic {
            outcome.found("malformed", || {
                format!("{place}: {name} belongs in {}", event.topic)
            });
        }

        // Once in a partition, and in the order of the source.
        let begins = matches!(event.half, Half::Begins(_));
        if !self
            .seen
            .insert((record.partition, event.lsn, event.index, begins))
        {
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

        // The rows of a transaction are in the order of the WAL: a consumer that takes a
        // change only if its `source.lsn` is not behind loses none.
        if let Some(wal) = event.wal {
            let before = self.wal.insert(record.partition, (event.lsn, wal));
            if before.is_some_and(|(commit, before)| commit == event.lsn && wal < before) {
                outcome.found("malformed", || {
                    format!("{place}: {name} has a source.lsn before that of the row before it")
                });
            }
        }

        // In the partition its key names.
        if let Some(kind) = event.everywhere {
            let found = self.everywhere.entry(id).or_insert((kind, vec![]));
            found.1.push(record.partition);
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

        // An event of a snapshot is at the position before the one the snapshot was made
        // at, and the stream may not have come that far.
        if !event.of_snapshot && event.lsn >= self.position {
            outcome.found("ahead", || {
                format!(
                    "{place}: {name} is beyond the position {}",
                    lsn(self.position)
                )
            });
        }
        let everywhere = event.everywhere;
        let Some(row) = self.whole(event, &place, outcome) else {
            return;
        };
        // One row for an event, whichever partition gave it first.
        if copied.stored.insert(id) {
            outcome.events += 1;
            copied.rows.push_str(&row);
        } else if everywhere.is_none() {
            outcome.found("duplicated", || {
                format!("{place}: {name} is in another topic or partition too")
            });
        }
    }

    /// The row of the copy: at once, or with the second half of an UPDATE.
    fn whole(&mut self, event: Event, place: &str, outcome: &mut Outcome) -> Option<String> {
        if event.half == Half::Whole {
            return Some(event.row);
        }
        let id = (event.lsn, event.index);
        let this = Waiting {
            half: event.half,
            key: event.key,
            row: event.row,
            native: event.native,
        };
        let Some(other) = self.halves.remove(&id) else {
            self.halves.insert(id, this);
            return None;
        };
        let (ends, begins) = match this.half {
            Half::Ends(_) => (this, other),
            _ => (other, this),
        };
        match (&ends.half, &begins.half) {
            (Half::Ends(new), Half::Begins(old)) if *new == begins.key && *old == ends.key => {
                let event = debezium::joined(&ends.native, &begins.native);
                Some(format!("{}{}\n", begins.row, field(&event.to_string())))
            }
            _ => {
                outcome.found("halves", || {
                    format!(
                        "{place}: the records of the keys {} and {} do not name each other",
                        ends.key, begins.key
                    )
                });
                None
            }
        }
    }

    /// After the last record: a TRUNCATE and a marker of a snapshot are in every partition.
    fn finish(mut self, outcome: &mut Outcome) {
        for (partition, deleted) in std::mem::take(&mut self.deleted) {
            self.left(deleted, partition, outcome);
        }
        let (topic, partitions) = (self.topic, self.partitions);
        for ((at, index), half) in std::mem::take(&mut self.halves) {
            outcome.found("halves", || {
                format!(
                    "{topic}: {}#{index} changed a key, and only the record of {} is there",
                    lsn(at),
                    half.key
                )
            });
        }
        let everywhere: Vec<i32> = (0..partitions).collect();
        for ((at, index), (kind, mut found)) in self.everywhere {
            found.sort_unstable();
            if found != everywhere {
                outcome.found(kind, || {
                    format!(
                        "{topic}: {}#{index} is in the partitions {found:?} of {partitions}",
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
    first: HashMap<(i32, u64, u64, Option<String>, bool), u64>,
}

impl Everything {
    fn record(
        &mut self,
        sink: &Sink,
        format: &Format,
        topic: &str,
        record: &Record,
        outcome: &mut Outcome,
    ) {
        let tombstone = record.value.is_none();
        let named = match format {
            Format::Debezium(_) => record.named(),
            Format::Native if tombstone => record.named(),
            Format::Native => event(sink, &Keys::new(), record.value())
                .ok()
                .map(|event| (event.lsn, event.index)),
        };
        let Some((at, index)) = named else {
            // A record nobody can read is reported where it is committed.
            return;
        };
        let content = content(format, record);
        let before = *self
            .first
            .entry((record.partition, at, index, record.part.clone(), tombstone))
            .or_insert(content);
        if before != content {
            outcome.found("changed", || {
                format!(
                    "{topic} [{}] offset {}: {}#{} differs from its first copy",
                    record.partition,
                    record.offset,
                    lsn(at),
                    index
                )
            });
        }
    }
}

/// Whether the sink's position has reached `target` (`X/Y`), and the position.
pub fn reached(url: &str, target: &str) -> Result<(String, bool)> {
    let line = position_line(url)?;
    let at = line
        .split_whitespace()
        .find_map(|word| word.strip_prefix("lsn="))
        .context("a position line without lsn")?;
    Ok((at.to_owned(), parse_lsn(at)? >= parse_lsn(target)?))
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
            if record.key.as_deref() == Some(slot().as_bytes()) {
                newest = record.value;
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

/// Where every partition of every topic ends: for a consumer of committed records, and its log.
type Limits = BTreeMap<String, (Vec<(i64, i64)>, Vec<(i64, i64)>)>;

/// The limits of all topics, and the partitions that a consumer of committed records cannot
/// read to the end: a transaction is open there.
fn limits(sink: &Sink, topics: &BTreeMap<String, i32>) -> Result<(Limits, Vec<String>)> {
    let (committed, all) = (consumer(sink, true)?, consumer(sink, false)?);
    let mut limits = BTreeMap::new();
    let mut open = vec![];
    for (topic, partitions) in topics {
        let readable = ends(&committed, topic, *partitions)?;
        let whole = ends(&all, topic, *partitions)?;
        for (partition, (r, w)) in readable.iter().zip(&whole).enumerate() {
            if r.1 != w.1 {
                open.push(format!("{topic} [{partition}] {} of {}", r.1, w.1));
            }
        }
        limits.insert(topic.clone(), (readable, whole));
    }
    Ok((limits, open))
}

/// The position record that a consumer of committed records reads last now.
fn position_now(sink: &Sink, outcome: &mut Outcome) -> Result<Position> {
    let topic = sink.checkpoint();
    let ends = ends(&consumer(sink, true)?, &topic, 1)?;
    position(sink, &read_all(sink, &topic, &ends)?, outcome)
}

/// `online`: the sink is written to meanwhile. Every partition is read as far as a consumer
/// of committed records can read it, and the copy holds what committed up to a position
/// that was complete in every partition; the time is how long to wait for that.
pub fn run(url: &str, copy: &mut Client, online: Option<Duration>) -> Result<Outcome> {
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

    let started = Instant::now();
    let (limits, at, checkpoint_row, keys, is_debezium) = match online {
        // Where each partition ends for a consumer of committed records, and where its log
        // ends. They differ while a transaction is open: what follows it is not readable
        // yet, so a comparison now would report events as missing that are only late.
        None => {
            let (limits, open) = limits(&sink, &topics)?;
            ensure!(
                open.is_empty(),
                "a transaction is open: {} partition(s) cannot be read to the end by a consumer of \
                 committed records ({}). The pipeline ends it when it starts, the broker when its \
                 time limit has passed; `verifier kafka --online` reads what is committed",
                open.len(),
                open.join(", ")
            );
            let records = read_all(&sink, &checkpoint, &limits[&checkpoint].0)?;
            let (at, row, keys, debezium) = position(&sink, &records, &mut outcome)?;
            (limits, at, row, keys, debezium)
        }
        // A position record can be read before the markers of its transaction are written
        // to the partitions of the tables: the broker writes them one partition after the
        // other. They are all written once the producer's next transaction is committed
        // (the broker does not let it begin before), or when no transaction is open at all.
        // So: a position, then a later one or a sink at rest, and only then the ends.
        Some(wait) => {
            let (at, row, keys, debezium) = position_now(&sink, &mut outcome)?;
            loop {
                let (limits, open) = limits(&sink, &topics)?;
                if open.is_empty() {
                    // The position may have moved before the ends were asked for; what is
                    // beyond the one that was read is left out either way.
                    outcome.online = Some(started.elapsed());
                    break (limits, at, row, keys, debezium);
                }
                if !reached(url, &lsn(at))?.1 {
                    bail!("the position went back from {}", lsn(at));
                }
                if reached(url, &lsn(at + 1))?.1 {
                    outcome.online = Some(started.elapsed());
                    break (self::limits(&sink, &topics)?.0, at, row, keys, debezium);
                }
                ensure!(
                    started.elapsed() < wait,
                    "a transaction stayed open for {} s and the position {} did not move: \
                     whether its records are complete cannot be told ({})",
                    wait.as_secs(),
                    lsn(at),
                    open.join(", ")
                );
                std::thread::sleep(Duration::from_millis(200));
            }
        }
    };
    outcome.position = lsn(at);
    let (schema_rows, versions) = {
        let records = read_all(&sink, &schema_topic, &limits[&schema_topic].0)?;
        schemas(&records, &mut outcome)?
    };
    let format = match is_debezium {
        true => {
            for version in versions.values() {
                version.comparable()?;
            }
            Format::Debezium(versions)
        }
        false => Format::Native,
    };
    let mut copied = Copied::default();
    // A sink that was set up before there were snapshots has no such topic.
    let snapshot_topic = sink.snapshots();
    let snapshot_rows = match limits.get(&snapshot_topic) {
        Some((readable, _)) => {
            let records = read_all(&sink, &snapshot_topic, readable)?;
            // The key of a marker is not a number alone.
            let of_marker = |r: &Record| r.key.as_deref().is_some_and(|k| k.contains(&b'/'));
            let (of_markers, records): (Vec<_>, Vec<_>) = records
                .into_iter()
                .partition(|record| is_debezium && of_marker(record));
            markers(&sink, &of_markers, &mut copied, &mut outcome);
            snapshots(&snapshot_topic, &records, &mut outcome)
        }
        None => String::new(),
    };

    prepare(copy, url)?;
    let mut tx = copy.transaction()?;
    for (topic, partitions) in &topics {
        if *topic == checkpoint || *topic == schema_topic || *topic == snapshot_topic {
            continue;
        }
        // `<prefix>.<schema>.<table>`: anything else under the prefix is not the sink's.
        if topic.split('.').count() != 3 {
            outcome.found("unknown_topics", || topic.clone());
            continue;
        }
        let (readable, whole) = &limits[topic];
        let mut table = Table::new(
            &sink,
            topic,
            *partitions,
            at,
            online.is_some(),
            &keys,
            &format,
        );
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
            everything.record(&sink, &format, topic, &record, &mut outcome);
            Ok(())
        })?;
        outcome.uncommitted += all.saturating_sub(committed);
    }
    tx.commit()?;
    // The markers of snapshots, if there was no table to store them with.
    store(copy, "row_events", &copied.rows)?;
    store(copy, "row_schemas", &schema_rows)?;
    store(copy, "row_checkpoint", &checkpoint_row)?;
    store(copy, "row_snapshots", &snapshot_rows)?;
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
        let event = event(&sink, &Keys::new(), value).unwrap();
        assert_eq!(
            (event.lsn, event.index, event.everywhere, event.of_snapshot),
            (0x01AC_B110, 3, None, false)
        );
        assert_eq!(event.topic, "lab.public.orders");
        assert_eq!(event.key, serde_json::json!({"id": 1}));
        assert_eq!(
            event.row,
            "0/1ACB110\t3\t2105\t16412\t2\t2026-12-20T05:14:34.975000Z\t\
             {\"after\":{\"id\":1,\"note\":\"a\\\\tb\\\\\\\\c\"},\"before\":null,\"key\":{\"id\":1},\"op\":\"INSERT\",\"v\":2}\n"
        );
        assert!(super::event(&sink, &Keys::new(), br#"{"op":"INSERT"}"#).is_err());
        assert!(super::event(&sink, &Keys::new(), b"not json").is_err());
    }

    #[test]
    fn the_events_of_a_snapshot_are_numbered_from_two_to_the_32nd() {
        let sink = Sink::parse("kafka://h:1/lab").unwrap();
        let of = |op: &str, index: u64| {
            let value = format!(
                r#"{{"after":null,"before":null,"key":null,"op":"{op}","source":{{"commit_time":null,
                    "index":{index},"lsn":"0/1ACB10F","oid":16412,"schema":"public","schema_version":1,
                    "table":"orders","xid":null}},"v":2}}"#
            );
            let event = event(&sink, &Keys::new(), value.as_bytes()).unwrap();
            assert!(event
                .row
                .starts_with(&format!("0/1ACB10F\t{index}\t\\N\t16412\t1\t\\N\t")));
            (event.everywhere, event.of_snapshot)
        };
        assert_eq!(
            of("SNAPSHOT_BEGIN", 1 << 32),
            (Some("snapshot_copies"), true)
        );
        assert_eq!(of("READ", (1 << 32) + 1), (None, true));
        assert_eq!(
            of("SNAPSHOT_END", (1 << 32) + 2),
            (Some("snapshot_copies"), true)
        );
        assert_eq!(of("TRUNCATE", 0), (Some("truncate_copies"), false));
    }

    #[test]
    fn the_newest_record_of_a_table_is_its_row_of_the_record_of_snapshots() {
        let record = |offset: i64, key: &str, value: &str| Record {
            partition: 0,
            offset,
            key: Some(key.as_bytes().to_vec()),
            value: Some(value.as_bytes().to_vec()),
            headers: (None, None),
            part: None,
            oid: None,
            schema_version: None,
            newkey: None,
            oldkey: None,
        };
        let records = [
            record(
                0,
                "16412",
                r#"{"chunks":[],"next_index":null,"relation_oid":16412,"requested_lsn":"0/0","schema":"public","snapshot_lsn":null,"state":"pending","table":"orders"}"#,
            ),
            record(
                1,
                "16420",
                r#"{"chunks":[],"next_index":null,"relation_oid":16420,"requested_lsn":"0/0","schema":"public","snapshot_lsn":null,"state":"withdrawn","table":"gone"}"#,
            ),
            record(
                2,
                "16412",
                r#"{"chunks":[[0,3]],"next_index":4294967301,"relation_oid":16412,"requested_lsn":"0/0","schema":"public","snapshot_lsn":"0/1ACB110","state":"copying","table":"orders"}"#,
            ),
            // Under another table's key, and a state there is none of.
            record(
                3,
                "16420",
                r#"{"chunks":[],"next_index":4294967301,"relation_oid":16412,"requested_lsn":null,"schema":"public","snapshot_lsn":"0/1ACB110","state":"done","table":"orders"}"#,
            ),
            record(
                4,
                "16412",
                r#"{"chunks":[],"next_index":4294967301,"relation_oid":16412,"requested_lsn":null,"schema":"public","snapshot_lsn":"0/1ACB110","state":"finished","table":"orders"}"#,
            ),
        ];
        let mut outcome = Outcome {
            problems: KINDS.iter().map(|kind| (*kind, 0)).collect(),
            ..Outcome::default()
        };
        assert_eq!(
            snapshots("lab.snapshots", &records, &mut outcome),
            "16412\tpublic\torders\tcopying\t0/1ACB110\t[[0,3]]\t4294967301\t0/0\n\
             16420\tpublic\tgone\twithdrawn\t\\N\t[]\t\\N\t0/0\n"
        );
        let malformed = outcome
            .problems
            .iter()
            .find(|(kind, _)| *kind == "malformed");
        assert_eq!(malformed, Some(&("malformed", 2)));
    }

    fn outcome() -> Outcome {
        Outcome {
            problems: KINDS.iter().map(|kind| (*kind, 0)).collect(),
            ..Outcome::default()
        }
    }

    /// What is reported of these records of one partition of `lab.public.orders`, whose
    /// events have the key `id` by choice.
    fn reported(tombstones: bool, records: &[Record]) -> (usize, Vec<(&'static str, usize)>) {
        let sink = Sink::parse("kafka://h:1/lab").unwrap();
        let position = serde_json::json!({"keys": [
            {"schema": "public", "table": "orders", "columns": ["id"]}]});
        let keys = chosen(&position).unwrap();
        let (mut outcome, mut copied) = (outcome(), Copied::default());
        let mut table = Table::new(
            &sink,
            "lab.public.orders",
            1,
            100,
            false,
            &keys,
            &Format::Native,
        );
        table.tombstones = tombstones;
        for record in records {
            table.record(record, &mut copied, &mut outcome);
        }
        table.finish(&mut outcome);
        let found = outcome.problems.iter().filter(|(_, count)| *count > 0);
        (outcome.tombstones, found.copied().collect())
    }

    fn change(op: &str, index: u64, key: Option<&str>) -> Record {
        let row = r#"{"id":1,"note":"a"}"#;
        let (before, after) = match op {
            "DELETE" => (row, "null"),
            _ => ("null", row),
        };
        let value = format!(
            r#"{{"after":{after},"before":{before},"key":null,"op":"{op}","source":{{"commit_time":null,
                "index":{index},"lsn":"0/10","oid":16412,"schema":"public","schema_version":1,
                "table":"orders","xid":7}},"v":2}}"#
        );
        Record {
            partition: 0,
            offset: index as i64,
            key: key.map(|key| key.as_bytes().to_vec()),
            value: Some(value.into_bytes()),
            headers: (Some("0/10".into()), Some(index.to_string())),
            part: None,
            oid: None,
            schema_version: None,
            newkey: None,
            oldkey: None,
        }
    }

    fn tombstone(index: u64, key: &str) -> Record {
        Record {
            value: None,
            part: Some("1".into()),
            ..change("DELETE", index, Some(key))
        }
    }

    #[test]
    fn a_tombstone_comes_right_after_the_delete_of_its_key() {
        const KEY: &str = r#"{"id":1}"#;
        let insert = |n| change("INSERT", n, Some(KEY));
        let delete = |n| change("DELETE", n, Some(KEY));
        let good = [insert(0), delete(1), tombstone(1, KEY), insert(2)];
        assert_eq!(reported(true, &good), (1, vec![]));
        assert_eq!(reported(false, &good), (1, vec![]));
        // Without one: damage only where every DELETE is to have one.
        let missing = vec![("tombstone_missing", 1)];
        assert_eq!(
            reported(true, &[delete(1), insert(2)]),
            (0, missing.clone())
        );
        assert_eq!(reported(true, &[delete(1)]), (0, missing));
        assert_eq!(reported(false, &[delete(1), insert(2)]), (0, vec![]));
        // One that nothing asked for, one twice, one of another event or key.
        let stray = vec![("tombstone_stray", 1)];
        assert_eq!(
            reported(false, &[insert(1), tombstone(1, KEY)]),
            (1, stray.clone())
        );
        let twice = [delete(1), tombstone(1, KEY), tombstone(1, KEY)];
        assert_eq!(reported(true, &twice), (2, stray.clone()));
        assert_eq!(
            reported(false, &[delete(1), tombstone(2, KEY)]),
            (1, stray.clone())
        );
        let other = [delete(1), tombstone(1, r#"{"id":2}"#)];
        assert_eq!(reported(false, &other), (1, stray));
    }

    #[test]
    fn a_table_with_a_chosen_key_has_it_in_every_record() {
        let malformed = vec![("malformed", 1)];
        assert_eq!(reported(false, &[change("INSERT", 1, None)]).1, malformed);
        let other = change("DELETE", 1, Some(r#"{"id":2}"#));
        assert_eq!(reported(false, &[other]).1, malformed);
    }
}
