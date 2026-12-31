//! The sink: one commit of the pipeline is one Kafka transaction.
//!
//! - The events of the commit, the schema versions they use for the first time and the
//!   position record become visible together or not at all (S1, S3). A consumer that reads
//!   committed records only never sees an event twice.
//! - One writer (S6) has two parts. The broker turns down every producer that was opened
//!   before the newest one with the same `transactional.id`, so two sinks never both
//!   commit. What the turned-down producer is told depends on the moment, though, and a
//!   transaction the broker aborted for being open too long is reported in the same words
//!   (notes/kafka-contract-report.md). So every opening also writes who holds the sink into
//!   the position record, and a sink that fails looks there before it calls the failure a
//!   passing one.
//! - The position is read again after this sink became the only writer, and compared with
//!   the one the pipeline starts from: nothing here drops an event that arrives twice, so
//!   the pipeline must not start before what is already committed.
use crate::{
    config::Config,
    names,
    partition::partition_of,
    position::Position,
    progress::{self, Recorded},
    reader::{schema_records, snapshots, stored},
};
use cdc_core::{
    lsn, slot, superseded, Advance, Claim, Encoder, Error, Lsn, Op, Place, Point, Probe, Relation,
    RowEvent, Sink, SourceId, TableProgress, Versions,
};
use rdkafka::{
    admin::{AdminClient, AdminOptions, NewTopic, TopicReplication},
    client::DefaultClientContext,
    error::{KafkaError, KafkaResult, RDKafkaErrorCode as Code},
    message::{Header, OwnedHeaders},
    producer::{BaseRecord, DeliveryResult, Producer, ProducerContext, ThreadedProducer},
    ClientConfig, ClientContext, Message,
};
use std::{
    collections::HashMap,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Mutex,
    },
    time::{Duration, Instant},
};
use tokio::{sync::Notify, task::spawn_blocking};
use tracing::{debug, info, trace, warn};

/// One question to the broker about topics.
const STEP: Duration = Duration::from_secs(5);

/// Text of an error with what the client says about it.
fn describe(e: &KafkaError) -> String {
    match e {
        KafkaError::Transaction(r) => format!(
            "{} [{} fatal={} retriable={} requires_abort={}]",
            r.string(),
            r.name(),
            r.is_fatal(),
            r.is_retriable(),
            r.txn_requires_abort()
        ),
        other => format!("{other} [{:?}]", other.rdkafka_error_code()),
    }
}

fn code(e: &KafkaError) -> Option<Code> {
    match e {
        KafkaError::Transaction(r) => Some(r.code()),
        other => other.rdkafka_error_code(),
    }
}

/// The same request fails the same way every time.
fn permanent(code: Code) -> bool {
    matches!(
        code,
        Code::MessageSizeTooLarge
            | Code::InvalidMessageSize
            | Code::UnknownTopic
            | Code::UnknownTopicOrPartition
            | Code::UnknownPartition
            | Code::TopicAuthorizationFailed
            | Code::TransactionalIdAuthorizationFailed
            | Code::ClusterAuthorizationFailed
            | Code::InvalidTransactionTimeout
            | Code::UnsupportedVersion
            | Code::InvalidTopic
            | Code::InvalidPartitions
            | Code::InvalidReplicationFactor
            | Code::InvalidConfig
            | Code::PolicyViolation
    )
}

/// Whether starting again can help, as far as the error alone can say.
///
/// - The client's own "fatal" only says that this producer cannot be used any more; a new
///   one is opened on every start, so that alone is no reason to end the pipeline.
/// - "Fenced" does not mean that another pipeline took over: the broker reports a
///   transaction it aborted after `transaction.timeout.ms` the same way. Who holds the sink
///   is decided by [`KafkaSink::failure`], not here.
pub(crate) fn failed(what: &str, e: KafkaError) -> Error {
    let text = format!("{what}: {}", describe(&e));
    match code(&e) {
        Some(code) if permanent(code) => Error::fatal(text),
        _ => Error::transient(text),
    }
}

/// As [`failed`], for a question about a partition the broker itself listed a moment ago.
///
/// "Unknown partition" is then not a verdict on the request: the client says it of a
/// partition whose leader it has not learnt yet, as it does right after a broker that was
/// away answers again. Seen in CI: the pipeline started again while the broker was frozen,
/// was told the topic's partitions when the broker woke up, and ended for good on this
/// answer half a second later.
pub(crate) fn failed_for_listed(what: &str, e: KafkaError) -> Error {
    match code(&e) {
        Some(Code::UnknownPartition | Code::UnknownTopic | Code::UnknownTopicOrPartition) => {
            Error::transient(format!("{what}: {}", describe(&e)))
        }
        _ => failed(what, e),
    }
}

async fn blocking<T: Send + 'static>(
    what: &str,
    call: impl FnOnce() -> KafkaResult<T> + Send + 'static,
) -> Result<T, Error> {
    blocking_as(what, failed, call).await
}

/// As [`blocking`], with the errors classified by `classify`.
async fn blocking_as<T: Send + 'static>(
    what: &str,
    classify: fn(&str, KafkaError) -> Error,
    call: impl FnOnce() -> KafkaResult<T> + Send + 'static,
) -> Result<T, Error> {
    match spawn_blocking(call).await {
        Ok(result) => result.map_err(|e| classify(what, e)),
        Err(e) => Err(Error::transient(format!("{what}: {e}"))),
    }
}

/// Receives the result of every record. Only the first failure is kept: it is the cause,
/// what follows it in the same transaction fails because of it.
#[derive(Default)]
struct Deliveries {
    failed: Mutex<Option<KafkaError>>,
    /// Records the client reported as delivered without an offset. The broker gives every
    /// record it stores one; without it the client only concluded that the record was
    /// stored, from the success of a later request, and that conclusion was seen to be
    /// wrong (notes/dev-log-v0.7.md). Such a record is not taken for delivered.
    unconfirmed: AtomicU64,
    /// Records handed to the client, and records whose result has come back.
    sent: AtomicU64,
    done: AtomicU64,
    progress: Notify,
}

impl ClientContext for Deliveries {}

impl ProducerContext for Deliveries {
    type DeliveryOpaque = ();

    fn delivery(&self, result: &DeliveryResult<'_>, _: ()) {
        match result {
            Ok(message) if message.offset() < 0 => {
                self.unconfirmed.fetch_add(1, Ordering::Release);
            }
            Ok(_) => {}
            // What an abort takes out of the queue was not refused by anyone.
            Err((e, _))
                if matches!(
                    e.rdkafka_error_code(),
                    Some(Code::PurgeQueue | Code::PurgeInflight)
                ) => {}
            Err((e, _)) => {
                let mut failed = self.failed.lock().unwrap();
                if failed.is_none() {
                    *failed = Some(e.clone());
                }
            }
        }
        // Last: whoever waits for the count finds the outcome already recorded.
        self.done.fetch_add(1, Ordering::Release);
        self.progress.notify_one();
    }
}

/// The producing client and the transaction that is open on it.
struct Writer {
    producer: ThreadedProducer<Deliveries>,
    open: bool,
}

impl Writer {
    /// A producer that no other producer of this sink outlives: when this returns, what an
    /// earlier one left open is aborted, and nothing it sends is committed any more.
    async fn connect(config: &Config, limit: Duration) -> Result<Self, Error> {
        let mut client = ClientConfig::new();
        client
            .set("bootstrap.servers", &config.brokers)
            .set("client.id", "pg-row-cdc-sink")
            .set("transactional.id", config.transactional_id())
            .set(
                "transaction.timeout.ms",
                config.transaction_timeout_ms.to_string(),
            )
            .set(
                "queue.buffering.max.kbytes",
                config.queue_kbytes.to_string(),
            )
            // A commit waits for every record anyway; holding records back to fill a
            // request only delays a small transaction.
            .set("linger.ms", "0")
            // One request at a time. With more, a record was lost without an error
            // (notes/dev-log-v0.7.md): the first request to a partition the broker had
            // listed but not opened yet was turned down ("not leader"), the request after
            // it, already on its way, was accepted a moment later, and the client took the
            // first for stored because a later one was. The broker cannot notice: of a
            // producer it has no record of in a partition it accepts any first sequence
            // number. With one request the next is not sent before the first has an answer.
            .set("max.in.flight.requests.per.connection", "1")
            // How long the client waits for a topic it does not know before it says so
            // (default 30 s). Shorter than the pipeline's limit for one call of the sink,
            // or the pipeline gives the call up first and never learns that the failure
            // cannot be mended by starting again.
            .set("topic.metadata.propagation.max.ms", "10000");
        for (name, value) in &config.client {
            client.set(name, value);
        }
        let producer: ThreadedProducer<Deliveries> = client
            .create_with_context(Deliveries::default())
            .map_err(|e| failed("creating the producer", e))?;
        let opening = producer.clone();
        blocking("opening the sink", move || opening.init_transactions(limit)).await?;
        Ok(Self {
            producer,
            open: false,
        })
    }

    fn deliveries(&self) -> &Deliveries {
        self.producer.context()
    }

    fn begin(&mut self) -> Result<(), KafkaError> {
        if !self.open {
            self.producer.begin_transaction()?;
            self.open = true;
        }
        Ok(())
    }

    /// Hands one record to the client. Waits while the client's queue is full: that is what
    /// keeps the memory bounded when the broker is slow.
    async fn send(
        &mut self,
        topic: &str,
        partition: i32,
        key: Option<&[u8]>,
        value: Option<&[u8]>,
        headers: &[(&str, &str)],
    ) -> Result<(), KafkaError> {
        let mut record = BaseRecord::<[u8], [u8]>::to(topic).partition(partition);
        if let Some(value) = value {
            record = record.payload(value);
        }
        if let Some(key) = key {
            record = record.key(key);
        }
        if !headers.is_empty() {
            let mut owned = OwnedHeaders::new_with_capacity(headers.len());
            for (name, text) in headers {
                owned = owned.insert(Header {
                    key: name,
                    value: Some(*text),
                });
            }
            record = record.headers(owned);
        }
        loop {
            match self.producer.send(record) {
                Ok(()) => {
                    self.deliveries().sent.fetch_add(1, Ordering::Release);
                    return Ok(());
                }
                Err((KafkaError::MessageProduction(Code::QueueFull), back)) => record = back,
                Err((e, _)) => return Err(e),
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }

    /// Waits until the result of every record has come back, or one has failed.
    ///
    /// The client's commit would wait for them as well, but in steps of 100 ms: with one
    /// record outstanding a commit took 100 ms, and after this wait 6 ms
    /// (notes/v0.6-spec.md 3.4).
    async fn delivered(&self) {
        let deliveries = self.deliveries();
        loop {
            let progress = deliveries.progress.notified();
            if deliveries.done.load(Ordering::Acquire) >= deliveries.sent.load(Ordering::Acquire)
                || deliveries.failed.lock().unwrap().is_some()
            {
                break;
            }
            progress.await;
        }
        // The client still counts a result while its callback returns.
        for _ in 0..200 {
            if self.producer.in_flight_count() == 0 {
                break;
            }
            tokio::time::sleep(Duration::from_micros(50)).await;
        }
    }

    /// Commits the open transaction, unless a record of it was not delivered: that record's
    /// error is the cause, and it is the one that is returned.
    async fn commit(&mut self, limit: Duration) -> Result<(), Error> {
        self.delivered().await;
        // Every topic of the transaction was listed or created by this sink before it
        // wrote to it: an unknown topic is no verdict here (see `KafkaSink::failure`).
        if let Some(first) = self.deliveries().failed.lock().unwrap().take() {
            return Err(failed_for_listed("a record was not delivered", first));
        }
        let unconfirmed = self.deliveries().unconfirmed.swap(0, Ordering::AcqRel);
        if unconfirmed > 0 {
            return Err(Error::transient(format!(
                "{unconfirmed} record(s) were reported as delivered without an offset from \
                 the broker; the transaction is not committed"
            )));
        }
        let producer = self.producer.clone();
        let committing = move || producer.commit_transaction(limit);
        blocking_as("committing", failed_for_listed, committing).await?;
        self.open = false;
        Ok(())
    }

    async fn abort(&mut self, limit: Duration) -> Result<(), Error> {
        if self.open {
            let producer = self.producer.clone();
            blocking("aborting the transaction", move || {
                producer.abort_transaction(limit)
            })
            .await?;
            self.open = false;
        }
        // Whatever failed belonged to the transaction that is gone.
        self.deliveries().failed.lock().unwrap().take();
        self.deliveries().unconfirmed.store(0, Ordering::Release);
        Ok(())
    }
}

fn admin(config: &Config) -> Result<AdminClient<DefaultClientContext>, Error> {
    let mut client = ClientConfig::new();
    client
        .set("bootstrap.servers", &config.brokers)
        .set("client.id", "pg-row-cdc-sink-admin");
    for (name, value) in config.connection() {
        client.set(name, value);
    }
    client
        .create()
        .map_err(|e| failed("creating the admin client", e))
}

/// Whether a topic that the broker refused to create can never be created.
///
/// `in_use`: the sink's own topics exist, and they were created with the same number of
/// replicas. "Invalid replication factor" then says that fewer brokers are registered now
/// than the topic is to have replicas, which ends when a broker comes back. Seen with
/// three brokers: one was being restarted when a table was new to the sink, and the
/// pipeline ended for good. For `cdc setup sink` the answer stays a verdict on the setting.
fn refused_for_good(code: Code, in_use: bool) -> bool {
    match code {
        Code::InvalidReplicationFactor if in_use => false,
        other => permanent(other),
    }
}

/// Creates a topic unless it exists. `true`: it was created. `in_use`: see
/// [`refused_for_good`].
async fn create(
    admin: &AdminClient<DefaultClientContext>,
    topic: &str,
    partitions: i32,
    replication: i32,
    settings: &[(&str, &str)],
    in_use: bool,
) -> Result<bool, Error> {
    let mut new = NewTopic::new(topic, partitions, TopicReplication::Fixed(replication));
    for (name, value) in settings {
        new = new.set(name, value);
    }
    let options = AdminOptions::new()
        .request_timeout(Some(STEP))
        .operation_timeout(Some(STEP));
    let what = "creating a topic";
    let results = admin
        .create_topics([&new], &options)
        .await
        .map_err(|e| failed(what, e))?;
    match results.into_iter().next() {
        Some(Ok(_)) => Ok(true),
        Some(Err((_, Code::TopicAlreadyExists))) => Ok(false),
        Some(Err((_, code))) => {
            let text = match code {
                Code::InvalidReplicationFactor => format!(
                    "{what}: {topic}: {code}: {replication} replicas need that many brokers"
                ),
                _ => format!("{what}: {topic}: {code}"),
            };
            Err(match refused_for_good(code, in_use) {
                true => Error::fatal(text),
                false => Error::transient(text),
            })
        }
        None => Err(Error::transient(format!("{what}: {topic}: no answer"))),
    }
}

/// One source transaction inside the open Kafka transaction.
struct Source {
    /// `None`: the events did not come from a transaction of the stream.
    xid: Option<u32>,
    commit_lsn: Lsn,
    events: usize,
    /// Of `events`, those that were not committed before this sink was opened.
    written: usize,
}

/// The columns of a key, for a message.
fn said(columns: Option<&[String]>) -> String {
    columns.map_or("no key".to_owned(), |columns| {
        format!("({})", columns.join(", "))
    })
}

fn op_name(op: Op) -> &'static str {
    match op {
        Op::Insert => "INSERT",
        Op::Update => "UPDATE",
        Op::Delete => "DELETE",
        Op::Truncate { .. } => "TRUNCATE",
        Op::Read => "READ",
        Op::SnapshotBegin => "SNAPSHOT_BEGIN",
        Op::SnapshotEnd => "SNAPSHOT_END",
    }
}

pub struct KafkaSink {
    config: Arc<Config>,
    writer: Writer,
    admin: AdminClient<DefaultClientContext>,
    encoder: Box<dyn Encoder>,
    probe: Arc<dyn Probe>,
    /// What this sink writes as the position record: the source the sink belongs to, this
    /// sink's owner and number, and the position of its last commit.
    record: Position,
    /// The position when this sink was opened. A transaction that committed before it is in
    /// the topics already. The source does not send one again, and nothing here would drop
    /// it by its key, so it is left out, as the PostgreSQL sink leaves it out.
    floor: Lsn,
    versions: Versions,
    /// The partitions of every topic this sink has made sure of.
    topics: HashMap<String, i32>,
    /// The table each topic belongs to.
    tables: HashMap<String, (String, String)>,
    /// The table of the event before, with its topic: most events follow one of their table.
    last: Option<(Arc<Relation>, Arc<str>, i32)>,
    /// Source transactions in the open Kafka transaction, in arrival order.
    sources: Vec<Source>,
    /// The producer aborted a transaction and is replaced before the next one. With one
    /// request at a time a request can wait for the answer to the one before it; an abort
    /// takes it away without taking back the sequence numbers it was given, and the next
    /// transaction of the same producer is refused for skipping them (librdkafka 2.16.0,
    /// notes/dev-log-v0.7.md).
    spent: bool,
    /// The record of snapshots as the topic holds it, and the position the sink had when
    /// each table was asked for.
    snapshots: Vec<TableProgress>,
    requested: HashMap<u32, Lsn>,
    /// The topic of that record is there: a sink that was set up before there were
    /// snapshots gets it with the first record.
    recording: bool,
    stages: cdc_core::Stages,
}

/// What a topic the sink keeps for itself is created with: the newest record of a key is
/// kept for good. The newest segment of a topic is never compacted, so a topic that grows
/// by a record with every commit, or with every chunk of a snapshot, gets small ones.
const COMPACT: [(&str, &str); 2] = [("cleanup.policy", "compact"), ("segment.bytes", "16777216")];

impl KafkaSink {
    /// Opens the sink and makes it the only one that may commit. If the sink has an owner
    /// the claim does not allow, a different pipeline has opened it since this one did;
    /// this one is superseded and leaves the position record as it is, so the other
    /// pipeline finds itself still named and goes on with a new producer.
    ///
    /// `start`: the position the pipeline is about to start from. It was read while another
    /// writer could still move it. It is compared with the position read here, after no
    /// other writer can; if they differ the opening fails as a passing failure, and the
    /// next run starts from the position that is true.
    pub async fn open(
        config: Arc<Config>,
        encoder: Box<dyn Encoder>,
        probe: Arc<dyn Probe>,
        claim: &Claim,
        start: Lsn,
    ) -> Result<Self, Error> {
        let mut writer = Writer::connect(&config, config.open_step).await?;
        // After the producer above: no other writer can change what is read here.
        let (found, versions, recorded) = tokio::join!(
            stored(config.clone()),
            schema_records(config.clone()),
            snapshots(config.clone())
        );
        let recorded = recorded?;
        let Some(found) = found? else {
            return Err(Error::fatal("the sink is not initialised; run `cdc setup`"));
        };
        claim.check(&found.owner)?;
        found.check_format(&config.format)?;
        if found.lsn != start {
            return Err(Error::transient(format!(
                "the sink's position moved from {} to {} before this sink was opened",
                lsn(start),
                lsn(found.lsn)
            )));
        }
        // The newest version of each table, and every name a table ever had: its topic
        // belongs to it.
        let mut newest: HashMap<u32, (Relation, i32)> = HashMap::new();
        let mut tables = HashMap::new();
        for value in versions? {
            let (relation, number) = encoder.schema_from(&value)?;
            let topic = names::table_topic(&config.prefix, &relation.schema, &relation.name)
                .map_err(Error::fatal)?;
            tables.insert(topic, (relation.schema.clone(), relation.name.clone()));
            if newest.get(&relation.oid).is_none_or(|(_, n)| *n < number) {
                newest.insert(relation.oid, (relation, number));
            }
        }
        // A table the sink knows keeps the key it has: with another one, or one more or less,
        // the changes of a row would be in two partitions and in no order.
        for (schema, name) in tables.values() {
            let (was, is) = (found.keys.of(schema, name), config.keys.of(schema, name));
            if was != is {
                return Err(Error::fatal(format!(
                    "the records of {schema}.{name} are in this sink with the key {}, and are \
                     to have {} now: the key of a table a sink has events of cannot be changed",
                    said(was),
                    said(is)
                )));
            }
        }
        let versions = Versions::new(newest.into_values());
        let record = Position {
            owner: claim.owner().to_owned(),
            generation: found.generation + 1,
            keys: config.keys.clone(),
            ..found
        };
        // The position stays; the record says who holds the sink from now on.
        let what = "recording who holds the sink";
        writer.begin().map_err(|e| failed(what, e))?;
        writer
            .send(
                &config.checkpoint_topic(),
                0,
                Some(slot().as_bytes()),
                Some(&record.to_bytes()),
                &[],
            )
            .await
            .map_err(|e| failed(what, e))?;
        // Not `failure`: until this is committed the record names the holder before.
        writer.commit(config.open_step).await?;
        debug!(
            generation = record.generation,
            floor = %lsn(record.lsn),
            tables = versions.tables(),
            "sink opened"
        );
        Ok(Self {
            admin: admin(&config)?,
            config,
            writer,
            encoder,
            probe,
            floor: record.lsn,
            record,
            versions,
            topics: HashMap::new(),
            tables,
            last: None,
            sources: vec![],
            spent: false,
            requested: recorded
                .iter()
                .filter_map(|r| Some((r.table.table.oid, r.requested?)))
                .collect(),
            snapshots: recorded.into_iter().map(|r| r.table).collect(),
            recording: false,
            stages: cdc_core::Stages::default(),
        })
    }

    /// The times of encoding, of handing records to the client and waiting for the broker
    /// to have them, and of committing are told to `stages` (`cdc_core::Stage`).
    pub fn measured(mut self, stages: cdc_core::Stages) -> Self {
        self.stages = stages;
        self
    }

    /// The record of snapshots as it was when this sink became the only writer, and as
    /// this sink has changed it since.
    pub fn snapshots(&self) -> &[TableProgress] {
        &self.snapshots
    }

    /// The error to report for a failed call.
    ///
    /// A record that was not delivered is the cause of what the call says afterwards, so
    /// its error is the one that is classified.
    ///
    /// Whether this sink was superseded (S6) is not taken from the error. When a newer
    /// producer took over, the client was seen to report, depending on the moment: a fatal
    /// `_FENCED`, a record that failed with `InvalidProducerEpoch`, or a commit that failed
    /// with "Unknown broker error". And a fatal `_FENCED` is also what it reports when the
    /// broker aborted a transaction that was open for too long, with no other producer
    /// anywhere. So the position record is read: if it names another owner, this sink was
    /// superseded; if it still names this one, a new producer can go on.
    ///
    /// Every topic of a transaction is one this sink asked the broker for or created
    /// before it wrote to it, so "unknown topic or partition" is not a verdict here
    /// ([`failed_for_listed`]). Seen with three brokers: a topic was created, and 300 ms
    /// later the transaction coordinator, a broker that had just come back, refused to add
    /// its partition to the transaction with that answer; the pipeline ended for good.
    async fn failure(&self, what: &str, e: KafkaError) -> Error {
        let error = match self.writer.deliveries().failed.lock().unwrap().take() {
            Some(first) => {
                warn!(then = %describe(&e), "a record was not delivered");
                failed_for_listed("a record was not delivered", first)
            }
            None => failed_for_listed(what, e),
        };
        self.held(error).await
    }

    /// `error`, or that this sink was superseded if the position record says so.
    async fn held(&self, error: Error) -> Error {
        if !error.is_transient() {
            return error;
        }
        match stored(self.config.clone()).await {
            Ok(Some(now)) if now.owner != self.record.owner => Error::fatal(format!(
                "{}: {error}",
                superseded(&now.owner, &self.record.owner)
            )),
            _ => error,
        }
    }

    async fn begin(&mut self) -> Result<(), Error> {
        if self.spent {
            // The newest producer of this sink is still this pipeline's: who holds the
            // sink is in the position record, which this does not write.
            self.writer = Writer::connect(&self.config, self.config.open_step).await?;
            self.spent = false;
            debug!("a new producer after an aborted transaction");
        }
        self.writer
            .begin()
            .map_err(|e| failed("beginning a transaction", e))
    }

    async fn send(
        &mut self,
        topic: &str,
        partition: i32,
        key: Option<&[u8]>,
        value: Option<&[u8]>,
        headers: &[(&str, &str)],
    ) -> Result<(), Error> {
        let began = self.stages.begin();
        let sent = self
            .writer
            .send(topic, partition, key, value, headers)
            .await;
        self.stages.end(cdc_core::Stage::Exchange, began);
        match sent {
            Ok(()) => Ok(()),
            Err(e) => Err(self.failure("handing a record to the client", e).await),
        }
    }

    /// The partitions of a topic, which is created with `wanted` of them and `settings` if
    /// it does not exist.
    async fn ensure(
        &self,
        topic: &str,
        wanted: i32,
        settings: &[(&str, &str)],
    ) -> Result<i32, Error> {
        if create(
            &self.admin,
            topic,
            wanted,
            self.config.replication,
            settings,
            true,
        )
        .await?
        {
            info!(%topic, partitions = wanted, "topic created");
        }
        // A topic that was there is used as it is. One that was just created may not be
        // known to the client yet.
        let producer = self.writer.producer.clone();
        let name = topic.to_owned();
        let partitions = blocking("asking for a topic", move || {
            let deadline = Instant::now() + STEP;
            loop {
                let metadata = producer.client().fetch_metadata(Some(&name), STEP)?;
                let known = metadata
                    .topics()
                    .iter()
                    .find(|t| t.name() == name && t.error().is_none())
                    .map_or(0, |t| t.partitions().len() as i32);
                if known > 0 || Instant::now() > deadline {
                    return Ok(known);
                }
                std::thread::sleep(Duration::from_millis(50));
            }
        })
        .await?;
        if partitions == 0 {
            return Err(Error::transient(format!(
                "the topic {topic} is not known to the broker yet"
            )));
        }
        if partitions != wanted {
            debug!(%topic, partitions, wanted, "the topic existed; used with the partitions it has");
        }
        Ok(partitions)
    }

    /// The topic of a table and its partitions.
    async fn table(&mut self, relation: &Arc<Relation>) -> Result<(Arc<str>, i32), Error> {
        if let Some((seen, topic, partitions)) = &self.last {
            if Arc::ptr_eq(seen, relation) {
                return Ok((topic.clone(), *partitions));
            }
        }
        let topic = names::table_topic(&self.config.prefix, &relation.schema, &relation.name)
            .map_err(Error::fatal)?;
        // Two tables in one topic could not be told apart by a consumer of that topic.
        let name = (relation.schema.clone(), relation.name.clone());
        match self.tables.get(&topic) {
            Some(other) if *other != name => {
                return Err(Error::fatal(format!(
                    "the tables {}.{} and {}.{} would both be written to the topic {topic}; \
                     rename one of them or take it out of the publication",
                    other.0, other.1, name.0, name.1
                )));
            }
            Some(_) => {}
            None => {
                self.tables.insert(topic.clone(), name);
            }
        }
        let partitions = match self.topics.get(&topic) {
            Some(partitions) => *partitions,
            None => {
                let partitions = self.ensure(&topic, self.config.partitions, &[]).await?;
                self.topics.insert(topic.clone(), partitions);
                partitions
            }
        };
        let topic: Arc<str> = topic.into();
        self.last = Some((relation.clone(), topic.clone(), partitions));
        Ok((topic, partitions))
    }

    async fn take(&mut self, row: RowEvent) -> Result<(), Error> {
        self.probe.reached(Point::BeforeSink);
        if self
            .sources
            .last()
            .is_none_or(|s| s.commit_lsn != row.position)
        {
            self.sources.push(Source {
                xid: row.tx.map(|tx| tx.xid),
                commit_lsn: row.position,
                events: 0,
                written: 0,
            });
        }
        if let Some(source) = self.sources.last_mut() {
            source.events += 1;
        }
        // `position` is where the commit record starts and `floor` where one ended: a
        // transaction that committed before the floor starts before it. The events of a
        // snapshot are not sent again by anyone, and a table that is asked for again is
        // read at a position that can be before the floor.
        let of_snapshot = matches!(row.op, Op::Read | Op::SnapshotBegin | Op::SnapshotEnd);
        if !of_snapshot && row.position < self.floor {
            trace!(commit = %lsn(row.position), index = row.index, "committed before this sink was opened");
            return Ok(());
        }
        self.begin().await?;
        let version = self.versions.number(&row.relation, row.position);
        // In the transaction of the first event that uses it: when the event can be read,
        // so can its schema.
        for new in self.versions.take_unsent() {
            let record = self.encoder.schema(&new)?;
            let topic = self.config.schemas_topic();
            self.send(
                &topic,
                0,
                record.key.as_deref(),
                record.value.as_deref(),
                &[],
            )
            .await?;
            let r = &new.relation;
            info!(
                table = %format_args!("{}.{}", r.schema, r.name),
                relation = r.oid,
                version = new.number,
                first = %lsn(new.first),
                "schema version"
            );
        }
        let (topic, partitions) = self.table(&row.relation).await?;
        let began = self.stages.begin();
        let records = self.encoder.encode(&row, version)?;
        self.stages.end(cdc_core::Stage::Encode, began);
        // The key of the event, by which a consumer recognises one it has seen (S4), for
        // those that do not read the value.
        let (position, index) = (lsn(row.position), row.index.to_string());
        let mut partition = -1;
        for (part, record) in records.iter().enumerate() {
            let (key, value) = (record.key.as_deref(), record.value.as_deref());
            let part = part.to_string();
            let mut headers = vec![("lsn", position.as_str()), ("index", index.as_str())];
            // Which record of the event it is, when it is not the first.
            if part != "0" {
                headers.push(("part", &part));
            }
            headers.extend(record.headers.iter().map(|(name, v)| (*name, v.as_str())));
            let headers = &headers[..];
            if record.place == Place::Snapshots {
                let topic = self.config.snapshots_topic();
                self.send(&topic, 0, key, value, headers).await?;
                continue;
            }
            // Every partition gets one: whichever a consumer reads, the table was emptied
            // between the changes before and the changes after, or what it holds of the
            // table is to be dropped (`SNAPSHOT_BEGIN`) and is complete (`SNAPSHOT_END`).
            if matches!(
                row.op,
                Op::Truncate { .. } | Op::SnapshotBegin | Op::SnapshotEnd
            ) {
                for partition in 0..partitions {
                    self.send(&topic, partition, None, value, headers).await?;
                }
                continue;
            }
            // Without a key nothing names the row, so nothing keeps its changes together
            // but one partition.
            partition = key.map_or(0, |key| partition_of(key, partitions));
            self.send(&topic, partition, key, value, headers).await?;
        }
        if let Some(source) = self.sources.last_mut() {
            source.written += 1;
        }
        // One line per row: for following single rows by eye, not for normal runs.
        debug!(
            op = %op_name(row.op),
            table = %format_args!("{}.{}", row.relation.schema, row.relation.name),
            commit = %position,
            index = row.index,
            %topic,
            partition,
            "event"
        );
        Ok(())
    }

    /// Writes the position and commits the Kafka transaction.
    async fn store(&mut self, position: Lsn) -> Result<(), Error> {
        let with_events = !self.sources.is_empty();
        self.begin().await?;
        // It never moves back (S3).
        let record = Position {
            lsn: position.max(self.record.lsn),
            ..self.record.clone()
        };
        let topic = self.config.checkpoint_topic();
        self.send(
            &topic,
            0,
            Some(slot().as_bytes()),
            Some(&record.to_bytes()),
            &[],
        )
        .await?;
        let began = self.stages.begin();
        self.writer.delivered().await;
        self.stages.end(cdc_core::Stage::Exchange, began);
        if with_events {
            self.probe.reached(Point::MidSink);
        }
        let began = self.stages.begin();
        let committed = self.writer.commit(self.config.commit_limit).await;
        self.stages.end(cdc_core::Stage::Finish, began);
        if let Err(error) = committed {
            return Err(self.held(error).await);
        }
        self.record = record;
        self.versions.committed();
        for source in self.sources.drain(..) {
            info!(
                commit = %lsn(source.commit_lsn),
                xid = source.xid.map_or(0, i64::from),
                events = source.events,
                written = source.written,
                "stored"
            );
        }
        if with_events {
            self.probe.reached(Point::AfterSink);
        }
        Ok(())
    }

    /// Writes the change of the record of snapshots and commits it with the events written
    /// so far. The position stays.
    async fn record(&mut self, advance: Advance) -> Result<(), Error> {
        let mut after = self.snapshots.clone();
        cdc_core::advance(&mut after, &advance)?;
        let topic = self.config.snapshots_topic();
        if !self.recording {
            self.ensure(&topic, 1, &COMPACT).await?;
            self.recording = true;
        }
        self.begin().await?;
        let mut requested = self.requested.clone();
        // The position the sink has when a table is asked for is recorded with it, also
        // for a table that was asked for before and is not read yet.
        let asked: Vec<u32> = match &advance {
            Advance::Requested { tables } => tables.iter().map(|t| t.oid).collect(),
            _ => vec![],
        };
        let changed: Vec<TableProgress> = after
            .iter()
            .filter(|t| asked.contains(&t.table.oid) || !self.snapshots.contains(t))
            .cloned()
            .collect();
        for table in &changed {
            let oid = table.table.oid;
            if asked.contains(&oid) {
                requested.insert(oid, self.record.lsn);
            }
            let record = Recorded {
                table: table.clone(),
                requested: requested.get(&oid).copied(),
            };
            self.send(
                &topic,
                0,
                Some(&progress::key(oid)),
                Some(&record.to_bytes()),
                &[],
            )
            .await?;
        }
        self.store(self.record.lsn).await?;
        self.snapshots = after;
        self.requested = requested;
        Ok(())
    }

    async fn roll_back(&mut self) -> Result<(), Error> {
        self.sources.clear();
        self.versions.rolled_back();
        self.spent |= self.writer.open;
        self.writer.abort(self.config.abort_limit).await
    }
}

impl Sink for KafkaSink {
    async fn write(&mut self, event: RowEvent) -> Result<(), Error> {
        self.take(event).await
    }

    async fn commit(&mut self, position: Lsn) -> Result<(), Error> {
        self.store(position).await
    }

    async fn discard(&mut self) -> Result<(), Error> {
        self.roll_back().await
    }

    /// The position record names the owner: a producer that was fenced learns of it only
    /// when it sends something.
    async fn check(&mut self) -> Result<(), Error> {
        match stored(self.config.clone()).await? {
            Some(now) if now.owner != self.record.owner => {
                Err(Error::fatal(superseded(&now.owner, &self.record.owner)))
            }
            _ => Ok(()),
        }
    }

    async fn advance(&mut self, advance: Advance) -> Result<(), Error> {
        self.record(advance).await
    }

    async fn close(mut self) -> Result<(), Error> {
        self.roll_back().await
    }
}

/// What `cdc setup sink` does: creates the three topics the sink keeps for itself and
/// records which source it belongs to and where it starts. A sink that is initialised is
/// left as it is, whatever it says: only the start check decides whether it fits the
/// source. `true`: it was initialised now.
///
/// The topics are compacted. The position record always has the same key, so the topic
/// keeps the newest one, and so does the record of a table's snapshot; a schema version
/// has a key of its own and is kept for good. With
/// the broker's default, records older than a week would be deleted: a pipeline that was
/// stopped for longer would find its sink not initialised, and events would point to
/// schema versions that are gone.
pub async fn initialise(
    config: Arc<Config>,
    source: &SourceId,
    timeline: u32,
    position: Lsn,
) -> Result<bool, Error> {
    // A reader first. When the brokers cannot be reached (a certificate that is not
    // accepted, a wrong password) its client says why in the log; the admin client's
    // lines are not delivered, and it only reports that it waited in vain.
    stored(config.clone()).await?;
    let admin = admin(&config)?;
    let (checkpoint, schemas) = (config.checkpoint_topic(), config.schemas_topic());
    let snapshots = config.snapshots_topic();
    for (topic, settings) in [
        (&checkpoint, &COMPACT[..]),
        (&schemas, &COMPACT[..1]),
        (&snapshots, &COMPACT[..]),
    ] {
        if create(&admin, topic, 1, config.replication, settings, false).await? {
            info!(%topic, "topic created");
        }
    }
    // Before a producer is opened: that would turn down a pipeline that is running.
    if stored(config.clone()).await?.is_some() {
        return Ok(false);
    }
    let mut writer = Writer::connect(&config, Duration::from_secs(30)).await?;
    // And once more now that nobody else can write.
    if stored(config.clone()).await?.is_some() {
        return Ok(false);
    }
    let what = "writing the first position record";
    let record = Position::first(source, timeline, position, &config.format);
    writer.begin().map_err(|e| failed(what, e))?;
    writer
        .send(
            &checkpoint,
            0,
            Some(slot().as_bytes()),
            Some(&record.to_bytes()),
            &[],
        )
        .await
        .map_err(|e| failed(what, e))?;
    writer.commit(Duration::from_secs(30)).await?;
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_unknown_partition_of_a_listed_topic_is_worth_another_try() {
        let unknown = || KafkaError::MetadataFetch(Code::UnknownPartition);
        // By itself the error says that the request can never succeed,
        assert!(!failed("asking", unknown()).is_transient());
        // but not about a partition the broker listed a moment ago.
        assert!(failed_for_listed("asking", unknown()).is_transient());
        // What is permanent for other reasons stays so.
        let refused = KafkaError::MetadataFetch(Code::TopicAuthorizationFailed);
        assert!(!failed_for_listed("asking", refused).is_transient());
        let slow = KafkaError::MetadataFetch(Code::OperationTimedOut);
        assert!(failed_for_listed("asking", slow).is_transient());
    }

    #[test]
    fn too_few_brokers_for_a_new_topic_end_a_setup_and_not_a_sink_in_use() {
        assert!(refused_for_good(Code::InvalidReplicationFactor, false));
        assert!(!refused_for_good(Code::InvalidReplicationFactor, true));
        // What is wrong with the topic itself stays so.
        assert!(refused_for_good(Code::InvalidPartitions, true));
        assert!(!refused_for_good(Code::RequestTimedOut, false));
    }
}
