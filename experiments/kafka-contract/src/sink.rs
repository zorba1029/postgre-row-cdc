//! The sink contract (S1-S6 of `cdc_core::Sink`) on Kafka, as small as it can be.
//!
//! - One `commit` of the pipeline is one Kafka transaction: the events of the batch go to the
//!   event topic and the position goes to `<topic>.checkpoint`, and both become visible
//!   together (S1, S3).
//! - The state of S5 is the last committed record of the checkpoint topic.
//! - One writer (S6) has two parts. The broker turns down every producer that was opened
//!   before the newest one with the same `transactional.id`, so two writers never both
//!   commit. What the turned-down producer is told depends on the moment, though, and is
//!   not always something that can be told from a failure worth a restart. So every opening
//!   also writes who holds the sink into the position record, and a sink that fails looks
//!   there before it calls the failure transient.
use crate::{
    config::Config,
    generator::{Shape, ORIGIN},
};
use cdc_core::{
    lsn, parse_lsn, Error, Lsn, Old, RowEvent, Sink, SinkState, SourceId, TxInfo, Value as Cell,
    DEFAULT_SLOT,
};
use rdkafka::{
    consumer::{BaseConsumer, Consumer, ConsumerContext},
    error::{KafkaError, KafkaResult, RDKafkaErrorCode as Code},
    message::{Header, OwnedHeaders},
    producer::{BaseRecord, DeliveryResult, Producer, ProducerContext, ThreadedProducer},
    util::Timeout,
    ClientConfig, ClientContext, Message, Offset, TopicPartitionList,
};
use serde_json::{json, Value};
use std::{
    fs::OpenOptions,
    io::Write,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Mutex,
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tokio::{
    sync::Notify,
    task::{spawn_blocking, JoinHandle},
};
use tracing::{info, warn};

/// What the generator calls itself. A sink set up for it is refused by any other source.
pub fn source_id() -> SourceId {
    SourceId::new("generator", "kc")
}

/// Text of an error with what the client says about it.
pub fn describe(e: &KafkaError) -> String {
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

/// Whether starting again can help, as far as the error alone can say.
///
/// - The client's own "fatal" only says that this producer cannot be used any more; a new
///   one is opened on every start, so that alone is no reason to end the pipeline.
/// - "Fenced" does not mean that another pipeline took over: the broker reports a
///   transaction it aborted after `transaction.timeout.ms` the same way (measured). Who
///   holds the sink is decided by [`KafkaSink::failure`], not here.
pub fn classify(e: KafkaError) -> Error {
    let text = describe(&e);
    match code(&e) {
        // The same event fails the same way every time.
        Some(
            Code::MessageSizeTooLarge
            | Code::InvalidMessageSize
            | Code::UnknownTopic
            | Code::UnknownTopicOrPartition
            | Code::UnknownPartition
            | Code::TopicAuthorizationFailed
            | Code::TransactionalIdAuthorizationFailed
            | Code::ClusterAuthorizationFailed
            | Code::InvalidTransactionTimeout
            | Code::UnsupportedVersion,
        ) => Error::fatal(text),
        _ => Error::transient(text),
    }
}

/// Receives the result of every message. Only the first failure is kept: it is the cause,
/// what follows it in the same transaction fails because of it.
#[derive(Default)]
pub struct Deliveries {
    failed: Mutex<Option<KafkaError>>,
    /// Messages handed to the client, and messages whose result has come back.
    sent: AtomicU64,
    done: AtomicU64,
    progress: Notify,
}

impl ClientContext for Deliveries {}

impl ProducerContext for Deliveries {
    type DeliveryOpaque = ();

    fn delivery(&self, result: &DeliveryResult<'_>, _: ()) {
        self.done.fetch_add(1, Ordering::Release);
        self.progress.notify_one();
        let Err((e, _)) = result else { return };
        if matches!(
            e.rdkafka_error_code(),
            Some(Code::PurgeQueue | Code::PurgeInflight)
        ) {
            return;
        }
        let mut failed = self.failed.lock().unwrap();
        if failed.is_none() {
            *failed = Some(e.clone());
        }
    }
}

/// Numbers of a run, shared with `main` which prints them.
#[derive(Default)]
pub struct Stats {
    pub events: AtomicU64,
    pub commits: AtomicU64,
    /// Position of the last commit the sink confirmed.
    pub committed: AtomicU64,
    /// Times a `write` had to wait because the client's queue was full.
    pub queue_full: AtomicU64,
    /// Duration of each commit in microseconds.
    pub commit_micros: Mutex<Vec<u64>>,
    /// When the first event was written and when the last commit returned.
    pub span: Mutex<Option<(Instant, Instant)>>,
}

/// Who holds the sink: the number of the opening, and a value only that opening knows, so
/// that two openings that took the same number can still be told apart.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Holder {
    pub generation: u64,
    pub owner: String,
}

impl Holder {
    fn after(previous: Option<&Holder>) -> Self {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |since| since.as_nanos());
        Self {
            generation: previous.map_or(0, |holder| holder.generation) + 1,
            owner: format!("{:x}-{now:x}", std::process::id()),
        }
    }
}

/// What the checkpoint topic says.
pub struct Stored {
    pub state: SinkState,
    /// `None` when the sink is not initialised.
    pub holder: Option<Holder>,
    /// Position records read to find the last one.
    pub records: u64,
}

pub struct KafkaSink {
    config: Arc<Config>,
    stats: Arc<Stats>,
    producer: ThreadedProducer<Deliveries>,
    holder: Holder,
    in_transaction: bool,
}

fn client(config: &Config) -> ClientConfig {
    let mut client = ClientConfig::new();
    client.set("bootstrap.servers", &config.brokers);
    client
}

impl KafkaSink {
    /// Opens the sink, makes it the only one that may commit, and records that it holds the
    /// sink now. Returns the position found after no other producer could move it any more;
    /// `None`: the sink is not initialised.
    ///
    /// `held`: what the sink this pipeline opened before wrote as its holder. If the record
    /// names someone else, this pipeline was superseded: it ends without writing the record,
    /// so the other pipeline finds itself still named and goes on with a new producer.
    pub async fn open(
        config: Arc<Config>,
        stats: Arc<Stats>,
        held: Option<&Holder>,
    ) -> Result<(Self, Option<Lsn>), Error> {
        let mut client = client(&config);
        client
            .set("transactional.id", config.transactional_id())
            // How long the client waits for a topic it does not know before it says so
            // (default 30 s). It has to be shorter than the pipeline's limit for one call
            // of the sink (30 s), or the pipeline gives the call up first and never learns
            // that the failure cannot be mended by starting again.
            .set("topic.metadata.propagation.max.ms", "10000")
            .set(
                "transaction.timeout.ms",
                config.transaction_timeout_ms.to_string(),
            );
        if let Some(kbytes) = config.queue_kbytes {
            client.set("queue.buffering.max.kbytes", kbytes.to_string());
        }
        if let Some(bytes) = config.message_max_bytes {
            client.set("message.max.bytes", bytes.to_string());
        }
        for (name, value) in &config.client_settings {
            client.set(name, value);
        }
        let producer: ThreadedProducer<Deliveries> = client
            .create_with_context(Deliveries::default())
            .map_err(classify)?;
        let opening = producer.clone();
        spawn_blocking(move || opening.init_transactions(Duration::from_secs(30)))
            .await
            .expect("init task")
            .map_err(classify)?;
        let found = stored(config.clone()).await?;
        if let (Some(held), Some(holder)) = (held, &found.holder) {
            if held != holder {
                return Err(Error::fatal(format!(
                    "superseded: the sink is held by generation {} now, this pipeline held generation {}",
                    holder.generation, held.generation
                )));
            }
        }
        let mut sink = Self {
            holder: Holder::after(found.holder.as_ref()),
            config,
            stats,
            producer,
            in_transaction: false,
        };
        let position = match found.state {
            SinkState::Initialised { checkpoint, .. } => {
                // The position stays; the record says who holds the sink from now on.
                sink.begin()?;
                sink.send_position(checkpoint).await?;
                sink.delivered().await;
                if let Err(e) = sink.end_transaction().await.expect("commit task") {
                    // Not `failure`: the record still names the previous holder.
                    return Err(classify(e));
                }
                sink.in_transaction = false;
                Some(checkpoint)
            }
            SinkState::Uninitialised => None,
        };
        info!(generation = sink.holder.generation, "sink opened");
        Ok((sink, position))
    }

    pub fn holder(&self) -> &Holder {
        &self.holder
    }

    fn end_transaction(&self) -> JoinHandle<KafkaResult<()>> {
        let producer = self.producer.clone();
        spawn_blocking(move || producer.commit_transaction(Timeout::After(Duration::from_secs(60))))
    }

    fn begin(&mut self) -> Result<(), Error> {
        if !self.in_transaction {
            self.producer.begin_transaction().map_err(classify)?;
            self.in_transaction = true;
        }
        Ok(())
    }

    /// The error to report for a failed call.
    ///
    /// A message that was not delivered is the cause of what the call says afterwards, so
    /// its error is the one that is classified.
    ///
    /// Whether this sink was superseded (S6) is not taken from the error. When a newer
    /// producer took over, the client was seen to report, depending on the moment: a fatal
    /// `_FENCED`, a message that failed with `InvalidProducerEpoch`, or an `EndTxn` that
    /// failed with "Unknown broker error". And a fatal `_FENCED` is also what it reports
    /// when the broker aborted a transaction that was open for too long, with no other
    /// producer anywhere. So the record of who holds the sink is read: if it names someone
    /// else, this sink was superseded; if it still names this sink, a new producer can go on.
    async fn failure(&self, e: KafkaError) -> Error {
        let error = match self.producer.context().failed.lock().unwrap().take() {
            Some(first) => {
                warn!(then = %describe(&e), "a message was not delivered");
                classify(first)
            }
            None => classify(e),
        };
        if !error.is_transient() {
            return error;
        }
        match stored(self.config.clone()).await {
            Ok(Stored {
                holder: Some(holder),
                ..
            }) if holder != self.holder => Error::fatal(format!(
                "superseded: the sink is held by generation {} now, this is generation {}: {error}",
                holder.generation, self.holder.generation
            )),
            _ => error,
        }
    }

    /// Hands one record to the client. Waits while the client's queue is full: that is what
    /// keeps the memory bounded when the broker is slow.
    async fn send(
        &mut self,
        topic: &str,
        partition: i32,
        key: &str,
        value: &str,
        headers: &[(&str, String)],
    ) -> Result<(), Error> {
        loop {
            let mut owned = OwnedHeaders::new();
            for (name, text) in headers {
                owned = owned.insert(Header {
                    key: name,
                    value: Some(text),
                });
            }
            let record = BaseRecord::to(topic)
                .partition(partition)
                .key(key)
                .payload(value)
                .headers(owned);
            match self.producer.send(record) {
                Ok(()) => {
                    self.producer.context().sent.fetch_add(1, Ordering::Release);
                    return Ok(());
                }
                Err((KafkaError::MessageProduction(Code::QueueFull), _)) => {
                    self.stats.queue_full.fetch_add(1, Ordering::Relaxed);
                }
                Err((e, _)) => return Err(self.failure(e).await),
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }

    /// Waits until the result of every message has come back, or one has failed.
    ///
    /// `commit_transaction` would wait for them as well, but in rdkafka 0.40 it does so in
    /// steps of 100 ms: with one message outstanding a commit takes 100 ms (measured; see
    /// notes/kafka-contract-report.md). After this wait it finds nothing to wait for.
    async fn delivered(&self) {
        let deliveries = self.producer.context();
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

    /// Writes the position record of `position` into the open transaction.
    async fn send_position(&mut self, position: Lsn) -> Result<(), Error> {
        let value = json!({
            "system": "generator",
            "database": "kc",
            "timeline": 1,
            "end_lsn": lsn(position),
            "generation": self.holder.generation,
            "owner": self.holder.owner,
        })
        .to_string();
        let topic = self.config.checkpoint_topic();
        self.send(&topic, 0, DEFAULT_SLOT, &value, &[]).await
    }
}

impl Sink for KafkaSink {
    async fn write(&mut self, event: RowEvent) -> Result<(), Error> {
        self.begin()?;
        let written = self.stats.events.load(Ordering::Relaxed);
        if written == 0 {
            // `run.sh` (i6) stops the broker at this line: the engine reads the start state
            // once more between the opening of the sink and the stream, so "sink opened"
            // is too early for a broker that is to be away while events are written.
            info!("the first event is being written");
        }
        if self.config.faults.crash_after_writes == Some(written) {
            warn!(written, "injected crash");
            std::process::exit(86);
        }
        let value = cdc_json::to_json(
            &event.relation,
            event.op,
            &event.old,
            event.new.as_ref(),
        )
        .map_err(Error::fatal)?
        .to_string();
        let xid = event
            .tx
            .ok_or_else(|| Error::fatal("an event without its transaction"))?
            .xid;
        let id = match event.new.as_ref().or(event.old.tuple()) {
            Some(tuple) => match tuple.first() {
                Some(Cell::Text(id)) => id.clone(),
                _ => return Err(Error::fatal("row without an id")),
            },
            None => return Err(Error::fatal("row without a tuple")),
        };
        let ordinal: u64 = id.parse().map_err(Error::fatal)?;
        let partition = (ordinal % self.config.partitions as u64) as i32;
        let topic = self.config.topic.clone();
        // The key of the event, by which a consumer recognises one it has seen (S4).
        let headers = [
            ("lsn", lsn(event.position)),
            ("idx", event.index.to_string()),
            ("xid", xid.to_string()),
        ];
        self.send(&topic, partition, &id, &value, &headers).await?;
        self.stats.events.fetch_add(1, Ordering::Relaxed);
        self.stats
            .span
            .lock()
            .unwrap()
            .get_or_insert_with(|| (Instant::now(), Instant::now()));
        Ok(())
    }

    async fn commit(&mut self, position: Lsn) -> Result<(), Error> {
        let started = Instant::now();
        self.begin()?;
        let number = self.stats.commits.fetch_add(1, Ordering::Relaxed) + 1;
        let config = self.config.clone();
        let faults = &config.faults;
        if number == 1 && !faults.stall_first_commit.is_zero() {
            warn!(time = ?faults.stall_first_commit, "injected stall before the commit");
            tokio::time::sleep(faults.stall_first_commit).await;
        }
        self.send_position(position).await?;
        if !faults.no_delivery_wait {
            self.delivered().await;
        }
        let call = self.end_transaction();
        if faults.abandon_commits.contains(&number) {
            // The call goes on in its thread; nobody waits for it.
            warn!(number, position = %lsn(position), "injected: commit given up");
            return Err(Error::transient("commit given up after a time limit"));
        }
        if let Err(e) = call.await.expect("commit task") {
            return Err(self.failure(e).await);
        }
        self.in_transaction = false;
        self.stats.committed.store(position, Ordering::Relaxed);
        if let Some((_, last)) = self.stats.span.lock().unwrap().as_mut() {
            *last = Instant::now();
        }
        self.stats
            .commit_micros
            .lock()
            .unwrap()
            .push(started.elapsed().as_micros() as u64);
        if let Some(path) = &self.config.ack_log {
            let mut file = OpenOptions::new()
                .create(true)
                .append(true)
                .open(path)
                .map_err(Error::fatal)?;
            writeln!(file, "{}", lsn(position)).map_err(Error::fatal)?;
        }
        Ok(())
    }

    async fn discard(&mut self) -> Result<(), Error> {
        if self.in_transaction {
            let producer = self.producer.clone();
            spawn_blocking(move || producer.abort_transaction(Duration::from_secs(30)))
                .await
                .expect("abort task")
                .map_err(classify)?;
            self.in_transaction = false;
        }
        Ok(())
    }

    async fn close(mut self) -> Result<(), Error> {
        self.discard().await
    }
}

/// The client reports the end of a partition as an error. Here it is the expected end.
pub struct Reading;

impl ClientContext for Reading {
    fn error(&self, error: KafkaError, reason: &str) {
        if !matches!(error.rdkafka_error_code(), Some(Code::PartitionEOF)) {
            warn!("{error}: {reason}");
        }
    }
}

impl ConsumerContext for Reading {}

/// A consumer that reads topics from their beginning and belongs to no group.
pub fn reader(config: &Config, committed_only: bool) -> Result<BaseConsumer<Reading>, Error> {
    client(config)
        .set("group.id", "kc-reader")
        .set("enable.auto.commit", "false")
        .set("enable.partition.eof", "true")
        .set(
            "isolation.level",
            if committed_only {
                "read_committed"
            } else {
                "read_uncommitted"
            },
        )
        .create_with_context(Reading)
        .map_err(classify)
}

/// Partitions of `topic`; 0 when it does not exist.
pub fn partitions(consumer: &BaseConsumer<Reading>, topic: &str) -> Result<i32, Error> {
    let metadata = consumer
        .fetch_metadata(Some(topic), Duration::from_secs(10))
        .map_err(classify)?;
    Ok(metadata
        .topics()
        .iter()
        .find(|t| t.name() == topic && t.error().is_none())
        .map_or(0, |t| t.partitions().len() as i32))
}

/// Reads every partition of `topic` up to where it ended when the call began, and hands each
/// message to `each`. With `committed_only` that end is the last message of a finished
/// transaction. `Ok(false)`: the topic does not exist.
///
/// The end is asked for first. Waiting for the client's end-of-partition signal alone is not
/// enough: while another producer keeps writing, that signal never comes.
pub fn read_all(
    config: &Config,
    topic: &str,
    committed_only: bool,
    mut each: impl FnMut(&rdkafka::message::BorrowedMessage<'_>),
) -> Result<bool, Error> {
    let consumer = reader(config, committed_only)?;
    let count = partitions(&consumer, topic)?;
    if count == 0 {
        return Ok(false);
    }
    let mut assignment = TopicPartitionList::new();
    let mut ends = vec![];
    for partition in 0..count {
        let (_, end) = consumer
            .fetch_watermarks(topic, partition, Duration::from_secs(10))
            .map_err(classify)?;
        ends.push(end);
        assignment
            .add_partition_offset(topic, partition, Offset::Beginning)
            .map_err(classify)?;
    }
    consumer.assign(&assignment).map_err(classify)?;
    let mut ended: Vec<bool> = ends.iter().map(|end| *end == 0).collect();
    let mut quiet_since = Instant::now();
    while ended.iter().any(|done| !done) {
        match consumer.poll(Duration::from_millis(200)) {
            None => {
                if quiet_since.elapsed() > Duration::from_secs(20) {
                    return Err(Error::transient(format!(
                        "{topic}: the end of a partition was not reached"
                    )));
                }
                continue;
            }
            Some(Ok(message)) => {
                let partition = message.partition() as usize;
                if message.offset() < ends[partition] {
                    each(&message);
                }
                // Markers of transactions take offsets too, so the last message may come
                // before the end; then the end-of-partition signal finishes the partition.
                if message.offset() + 1 >= ends[partition] {
                    ended[partition] = true;
                }
            }
            Some(Err(KafkaError::PartitionEOF(partition))) => ended[partition as usize] = true,
            Some(Err(e)) => return Err(classify(e)),
        }
        quiet_since = Instant::now();
    }
    Ok(true)
}

/// The state of the sink (S5) and who holds it: the last committed position record.
pub async fn stored(config: Arc<Config>) -> Result<Stored, Error> {
    spawn_blocking(move || {
        let mut last: Option<Vec<u8>> = None;
        let mut records = 0;
        read_all(&config, &config.checkpoint_topic(), true, |message| {
            if message.key() == Some(DEFAULT_SLOT.as_bytes()) {
                last = message.payload().map(<[u8]>::to_vec);
                records += 1;
            }
        })?;
        let Some(last) = last else {
            return Ok(Stored {
                state: SinkState::Uninitialised,
                holder: None,
                records,
            });
        };
        let bad = || Error::fatal("position record cannot be read");
        let record: Value = serde_json::from_slice(&last).map_err(Error::fatal)?;
        let text = |name: &str| record[name].as_str().ok_or_else(bad);
        Ok(Stored {
            state: SinkState::Initialised {
                source: SourceId::new(text("system")?, text("database")?),
                timeline: record["timeline"].as_u64().ok_or_else(bad)? as u32,
                checkpoint: parse_lsn(text("end_lsn")?).ok_or_else(bad)?,
                snapshots: vec![],
            },
            holder: Some(Holder {
                generation: record["generation"].as_u64().ok_or_else(bad)?,
                owner: text("owner")?.to_string(),
            }),
            records,
        })
    })
    .await
    .expect("state task")
}

/// What `cdc setup` does for the PostgreSQL sink: records which source the sink belongs to
/// and where it starts. A sink that is initialised is left as it is.
pub async fn initialise(config: Arc<Config>) -> Result<(), Error> {
    if let SinkState::Initialised { checkpoint, .. } = stored(config.clone()).await?.state {
        info!(position = %lsn(checkpoint), "the sink was initialised before; left unchanged");
        return Ok(());
    }
    let (mut sink, _) = KafkaSink::open(config, Arc::default(), None).await?;
    sink.commit(ORIGIN).await?;
    info!(position = %lsn(ORIGIN), source = %source_id(), "sink initialised");
    sink.close().await
}

/// The row event the generator's source would lead to, for uses without the pipeline.
pub fn event(shape: &Shape, transaction: u64, row: u64) -> RowEvent {
    RowEvent {
        position: Shape::commit_lsn(transaction),
        index: row,
        lsn: Shape::commit_lsn(transaction),
        tx: Some(TxInfo {
            xid: 1000 + transaction as u32,
            commit_time: Shape::commit_time(transaction),
        }),
        relation: crate::generator::relation(),
        op: cdc_core::Op::Insert,
        old: Old::None,
        new: Some(shape.tuple(shape.ordinal(transaction, row))),
    }
}
