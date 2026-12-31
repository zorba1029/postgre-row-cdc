//! Reading what the sink wrote: the position record, the schema versions, and the newest
//! records of every topic for `cdc inspect`.
//!
//! Everything here reads as a consumer of committed records would (`read_committed`), and
//! belongs to no consumer group. The calls block; the `async` functions run them on a
//! thread of their own and end by themselves within a time limit, also when the pipeline
//! has stopped waiting for them.
use crate::{
    config::Config,
    position::Position,
    progress::Recorded,
    sink::{failed, failed_for_listed},
};
use cdc_core::{slot, Error};
use rdkafka::{
    consumer::{BaseConsumer, Consumer, ConsumerContext},
    error::{KafkaError, RDKafkaErrorCode as Code},
    message::{BorrowedMessage, Headers},
    ClientConfig, ClientContext, Message, Offset, TopicPartitionList,
};
use std::{
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::task::spawn_blocking;
use tracing::debug;

/// One question to the broker.
const STEP: Duration = Duration::from_secs(5);
/// Reading the position record or the schema versions. The pipeline gives the start check
/// and the opening 10 s each.
const READ_LIMIT: Duration = Duration::from_secs(8);

/// The client reports the end of a partition as an error. Here it is the expected end.
pub(crate) struct Reading;

impl ClientContext for Reading {
    fn error(&self, error: KafkaError, reason: &str) {
        if !matches!(error.rdkafka_error_code(), Some(Code::PartitionEOF)) {
            debug!("{error}: {reason}");
        }
    }
}

impl ConsumerContext for Reading {}

fn consumer(config: &Config) -> Result<BaseConsumer<Reading>, Error> {
    consumer_of(config, "read_committed")
}

fn consumer_of(config: &Config, isolation: &str) -> Result<BaseConsumer<Reading>, Error> {
    let mut client = ClientConfig::new();
    client
        .set("bootstrap.servers", &config.brokers)
        .set("client.id", "pg-row-cdc-sink-control")
        .set("group.id", "pg-row-cdc-sink-control")
        .set("enable.auto.commit", "false")
        .set("enable.partition.eof", "true")
        .set("isolation.level", isolation);
    for (name, value) in config.connection() {
        client.set(name, value);
    }
    client
        .create_with_context(Reading)
        .map_err(|e| failed("creating a consumer", e))
}

/// Of every partition of `topic`: its first offset, and the offset after the last record a
/// consumer of committed records can read. `None`: the topic does not exist.
fn ends(consumer: &BaseConsumer<Reading>, topic: &str) -> Result<Option<Vec<(i64, i64)>>, Error> {
    let metadata = consumer
        .fetch_metadata(Some(topic), STEP)
        .map_err(|e| failed("asking for a topic", e))?;
    let listed = metadata.topics().iter().find(|t| t.name() == topic);
    // A topic the broker could not answer for is not a topic that is missing: the record of
    // snapshots would be taken for empty, and the tables it names streamed past.
    if let Some(code) = listed.and_then(|t| t.error()).map(Code::from) {
        if !matches!(code, Code::UnknownTopicOrPartition | Code::UnknownTopic) {
            return Err(Error::transient(format!(
                "asking for a topic: {topic}: {code}"
            )));
        }
    }
    let partitions = listed
        .filter(|t| t.error().is_none())
        .map_or(0, |t| t.partitions().len());
    if partitions == 0 {
        return Ok(None);
    }
    (0..partitions as i32)
        .map(|partition| {
            consumer
                .fetch_watermarks(topic, partition, STEP)
                .map_err(|e| failed_for_listed("asking for the end of a partition", e))
        })
        .collect::<Result<_, _>>()
        .map(Some)
}

/// Whether the error only says that a broker cannot be reached now.
fn away(e: &KafkaError) -> bool {
    use rdkafka::types::RDKafkaErrorCode as Code;
    matches!(
        e.rdkafka_error_code(),
        Some(Code::BrokerTransportFailure | Code::AllBrokersDown | Code::Resolve)
    )
}

/// Hands every committed record in `[from, end)` of the given partitions of one topic to
/// `each`, in the order of each partition.
///
/// The consumer is used up: the signal for the end of a partition names the partition
/// only, so one that arrives late must not meet another topic.
fn read(
    consumer: BaseConsumer<Reading>,
    topic: &str,
    ranges: &[(i32, i64, i64)],
    deadline: Instant,
    mut each: impl FnMut(&BorrowedMessage<'_>) -> Result<(), Error>,
) -> Result<(), Error> {
    let mut assignment = TopicPartitionList::new();
    let mut open = 0;
    for (partition, from, end) in ranges {
        if from < end {
            assignment
                .add_partition_offset(topic, *partition, Offset::Offset(*from))
                .map_err(|e| failed("choosing where to read", e))?;
            open += 1;
        }
    }
    if open == 0 {
        return Ok(());
    }
    consumer
        .assign(&assignment)
        .map_err(|e| failed("choosing where to read", e))?;
    let end_of = |partition: i32| ranges.iter().find(|r| r.0 == partition).map(|r| r.2);
    let mut ended = vec![];
    while ended.len() < open {
        if Instant::now() > deadline {
            return Err(Error::transient(format!(
                "reading {topic} took too long: the end of a partition was not reached"
            )));
        }
        let finished = match consumer.poll(Duration::from_millis(100)) {
            None => continue,
            Some(Ok(message)) => {
                let partition = message.partition();
                let Some(end) = end_of(partition) else {
                    continue;
                };
                if message.offset() < end {
                    each(&message)?;
                }
                // The markers of transactions take offsets too, so the last record may come
                // before the end; then the signal below ends the partition.
                (message.offset() + 1 >= end).then_some(partition)
            }
            Some(Err(KafkaError::PartitionEOF(partition))) => Some(partition),
            // The client says so of a connection to one broker and goes on with the
            // others, or connects again. With one of three brokers away every reading
            // was given up on this, and the pipeline did not open its sink until the
            // broker was back (notes/dev-log-v0.9.md, Step 4). The deadline ends a
            // reading that no broker serves.
            Some(Err(e)) if away(&e) => continue,
            Some(Err(e)) => return Err(failed("reading", e)),
        };
        if let Some(partition) = finished {
            if !ended.contains(&partition) {
                ended.push(partition);
            }
        }
    }
    Ok(())
}

/// The last committed position record, looked for from the end of its topic: a few offsets
/// back first, and further each time nothing is there. Records of transactions that were
/// never committed take offsets and are not handed out, and so do the markers that end a
/// transaction, so the record is seldom the very last offset (notes/v0.6-spec.md, P2).
/// `None`: the topic does not exist or holds no position record.
fn last_position(config: &Config) -> Result<Option<Position>, Error> {
    let topic = config.checkpoint_topic();
    let deadline = Instant::now() + READ_LIMIT;
    let mut back = 4;
    loop {
        let consumer = consumer(config)?;
        let Some(ends) = ends(&consumer, &topic)? else {
            return Ok(None);
        };
        let (low, end) = ends[0];
        let from = (end - back).max(low);
        let mut last = None;
        let mut other = None;
        read(consumer, &topic, &[(0, from, end)], deadline, |message| {
            if message.key() == Some(slot().as_bytes()) {
                last = message.payload().map(<[u8]>::to_vec);
            } else if let Some(key) = message.key() {
                other = Some(String::from_utf8_lossy(key).into_owned());
            }
            Ok(())
        })?;
        if let Some(value) = last {
            return Position::from_bytes(&value).map(Some).map_err(|e| {
                Error::fatal(format!(
                    "the position record in {topic} cannot be read: {e:#}"
                ))
            });
        }
        if from <= low {
            // The topics of a prefix carry no slot: a sink belongs to one. A pipeline whose
            // slot was renamed must not take a sink in use for a new one.
            if let Some(other) = other {
                return Err(Error::fatal(format!(
                    "the sink holds the position of the replication slot {other}, and this \
                     pipeline's slot is {}: a sink belongs to one slot. Use the name the sink \
                     was initialised with, or another prefix",
                    slot()
                )));
            }
            return Ok(None);
        }
        back *= 8;
    }
}

/// The state of the sink (S5) and who holds it. `None`: the sink is not initialised.
pub async fn stored(config: Arc<Config>) -> Result<Option<Position>, Error> {
    spawn_blocking(move || last_position(&config))
        .await
        .map_err(|e| Error::transient(format!("reading the position record: {e}")))?
}

/// Whether the topic of the position holds records after the last one a consumer of
/// committed records can read: a transaction that is open, or one whose commit the broker
/// has accepted and whose end it has not written to the partition yet.
///
/// A commit is answered when the coordinator has recorded it; the markers that make the
/// records readable follow, and wait as long as the partition has fewer replicas in sync
/// than `min.insync.replicas` asks for. Until then the position that can be read is the
/// one before, and the pipeline has already told the source the newer one. Seen in CI on
/// three brokers with one killed during a commit (notes/dev-log-v0.9.md).
fn position_unsettled(config: &Config) -> Result<bool, Error> {
    let topic = config.checkpoint_topic();
    let Some(readable) = ends(&consumer(config)?, &topic)? else {
        return Ok(false);
    };
    let Some(written) = ends(&consumer_of(config, "read_uncommitted")?, &topic)? else {
        return Ok(false);
    };
    Ok(written[0].1 > readable[0].1)
}

/// See [`position_unsettled`].
pub async fn unsettled(config: Arc<Config>) -> Result<bool, Error> {
    spawn_blocking(move || position_unsettled(&config))
        .await
        .map_err(|e| Error::transient(format!("reading the end of the position's topic: {e}")))?
}

/// The value of every committed record of the schema topic, oldest first.
pub(crate) async fn schema_records(config: Arc<Config>) -> Result<Vec<Vec<u8>>, Error> {
    let reading = move || {
        let topic = config.schemas_topic();
        let consumer = consumer(&config)?;
        let Some(ends) = ends(&consumer, &topic)? else {
            return Err(Error::fatal(format!(
                "the topic {topic} does not exist; run `cdc setup sink`"
            )));
        };
        let ranges: Vec<_> = (0i32..)
            .zip(&ends)
            .map(|(p, (low, end))| (p, *low, *end))
            .collect();
        let mut values = vec![];
        read(
            consumer,
            &topic,
            &ranges,
            Instant::now() + READ_LIMIT,
            |message| {
                values.extend(message.payload().map(<[u8]>::to_vec));
                Ok(())
            },
        )?;
        Ok(values)
    };
    spawn_blocking(reading)
        .await
        .map_err(|e| Error::transient(format!("reading the schema versions: {e}")))?
}

/// The record of snapshots, by table. A sink that was set up before there were snapshots
/// has no such topic and no snapshot.
pub async fn snapshots(config: Arc<Config>) -> Result<Vec<Recorded>, Error> {
    let reading = move || {
        let topic = config.snapshots_topic();
        let consumer = consumer(&config)?;
        let Some(ends) = ends(&consumer, &topic)? else {
            return Ok(vec![]);
        };
        let ranges: Vec<_> = (0i32..)
            .zip(&ends)
            .map(|(p, (low, end))| (p, *low, *end))
            .collect();
        // The newest record of each table holds.
        let mut newest: std::collections::BTreeMap<u32, Recorded> = Default::default();
        read(
            consumer,
            &topic,
            &ranges,
            Instant::now() + READ_LIMIT,
            |message| {
                let Some(value) = message.payload() else {
                    return Ok(());
                };
                // The markers of snapshots are here too, with the Debezium format; their
                // keys are not a number.
                let of_table = |key: &[u8]| key.iter().all(u8::is_ascii_digit);
                if !message.key().is_some_and(of_table) {
                    return Ok(());
                }
                let record = Recorded::from_bytes(value).map_err(|e| {
                    Error::fatal(format!(
                        "a record of {topic} cannot be read (offset {}): {e:#}",
                        message.offset()
                    ))
                })?;
                newest.insert(record.table.table.oid, record);
                Ok(())
            },
        )?;
        Ok(newest.into_values().collect())
    };
    spawn_blocking(reading)
        .await
        .map_err(|e| Error::transient(format!("reading the record of snapshots: {e}")))?
}

/// One committed record of one of the sink's topics.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Record {
    pub topic: String,
    pub partition: i32,
    pub offset: i64,
    pub key: Option<Vec<u8>>,
    pub value: Option<Vec<u8>>,
    /// Name and value of each header, in the order they were written.
    pub headers: Vec<(String, Vec<u8>)>,
}

/// The newest committed records of every topic of this sink: of each partition the last
/// `last`, or all of them when `last` is 0. Ordered by topic, partition and offset.
pub async fn tail(config: Arc<Config>, last: usize) -> Result<Vec<Record>, Error> {
    let reading = move || {
        let lister = consumer(&config)?;
        let metadata = lister
            .fetch_metadata(None, STEP)
            .map_err(|e| failed("asking for the topics", e))?;
        let prefix = format!("{}.", config.prefix);
        let mut topics: Vec<String> = metadata
            .topics()
            .iter()
            .filter(|t| t.name().starts_with(&prefix) && t.error().is_none())
            .map(|t| t.name().to_owned())
            .collect();
        topics.sort();
        let mut out = vec![];
        for topic in topics {
            let consumer = consumer(&config)?;
            let Some(ends) = ends(&consumer, &topic)? else {
                continue;
            };
            // A transaction of one record takes two offsets: the record and its marker.
            let reach = |end: i64, low: i64| match last {
                0 => low,
                n => (end - 2 * n as i64 - 2).max(low),
            };
            let ranges: Vec<_> = (0i32..)
                .zip(&ends)
                .map(|(p, (low, end))| (p, reach(*end, *low), *end))
                .collect();
            let mut records = vec![];
            let deadline = Instant::now() + Duration::from_secs(120);
            read(consumer, &topic, &ranges, deadline, |message| {
                records.push(Record {
                    topic: topic.clone(),
                    partition: message.partition(),
                    offset: message.offset(),
                    key: message.key().map(<[u8]>::to_vec),
                    value: message.payload().map(<[u8]>::to_vec),
                    headers: message.headers().map_or(vec![], |headers| {
                        headers
                            .iter()
                            .map(|h| (h.key.to_owned(), h.value.unwrap_or_default().to_vec()))
                            .collect()
                    }),
                });
                Ok(())
            })?;
            records.sort_by_key(|r| (r.partition, r.offset));
            for partition in 0..ends.len() as i32 {
                let of: Vec<_> = records
                    .iter()
                    .filter(|r| r.partition == partition)
                    .collect();
                let skip = match last {
                    0 => 0,
                    n => of.len().saturating_sub(n),
                };
                out.extend(of.into_iter().skip(skip).cloned());
            }
        }
        Ok(out)
    };
    spawn_blocking(reading)
        .await
        .map_err(|e| Error::transient(format!("reading the topics: {e}")))?
}
