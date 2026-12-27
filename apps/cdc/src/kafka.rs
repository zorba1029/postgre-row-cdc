//! The PostgreSQL source with the Kafka sink (notes/v0.6-spec.md): the connector of the
//! pipeline, and what `setup sink` and `inspect` do when the sink is Kafka.
use crate::connector::{asked, may_ask, publication, report_kept, say_publication};
use anyhow::{anyhow, ensure, Context, Result};
use cdc_core::{
    Advance, Claim, Connector, Encoder, Error, Keys, Lsn, Opened, Probe, Sink, SinkState, SourceId,
    StartState, TableId,
};
use cdc_debezium::DebeziumEncoder;
use cdc_json::{JsonEncoder, Options};
use sink_kafka::{Config, KafkaSink};
use source_postgres::{PgSnapshot, PgSource};
use std::{sync::Arc, time::Duration};
use tokio_postgres::Client;
use tracing::{debug, info};

/// How often `cdc snapshot` opens the sink before it gives up: the pipeline it takes the
/// sink from can move the position once more, and start again once.
const REQUEST_ATTEMPTS: u32 = 5;

use crate::config::var;

/// The sink `CDC_SINK_URL` names, with the settings of the environment.
pub fn config(url: &str) -> Result<Config> {
    let mut config = Config::parse(url)?;
    if let Some(partitions) = var("CDC_KAFKA_PARTITIONS")? {
        config.partitions = partitions;
    }
    if let Some(replication) = var("CDC_KAFKA_REPLICATION")? {
        config.replication = replication;
    }
    if let Some(timeout) = var("CDC_KAFKA_TXN_TIMEOUT_MS")? {
        config.transaction_timeout_ms = timeout;
    }
    if let Some(kbytes) = var("CDC_KAFKA_QUEUE_KBYTES")? {
        config.queue_kbytes = kbytes;
    }
    // The limits of the client follow those of the pipeline, in the proportion of the
    // defaults (30 s a call of the sink: 20 s to commit, 10 s to abort; 10 s to open: 6 s a
    // step), so that a call the pipeline gives up has given up its own work first.
    if let Some(secs) = var::<u64>("CDC_SINK_CALL_SECS")? {
        config.commit_limit = Duration::from_millis(secs * 2000 / 3);
        config.abort_limit = Duration::from_millis(secs * 1000 / 3);
    }
    if let Some(secs) = var::<u64>("CDC_CONNECT_SECS")? {
        config.open_step = Duration::from_millis(secs * 600);
    }
    ensure!(
        config.partitions >= 1 && config.replication >= 1,
        "CDC_KAFKA_PARTITIONS and CDC_KAFKA_REPLICATION are 1 or more"
    );
    // `name=value,name=value`: settings of the producing client.
    let client = var::<String>("CDC_KAFKA_CLIENT")?.unwrap_or_default();
    for (n, setting) in client.split(',').enumerate() {
        if setting.is_empty() {
            continue;
        }
        let (name, value) = setting
            .split_once('=')
            // Its text is not shown: it can be the rest of a password with a `,` in it.
            .with_context(|| {
                let n = n + 1;
                format!(
                    "CDC_KAFKA_CLIENT: part {n} is not name=value (a value cannot hold a comma)"
                )
            })?;
        config.client.push((name.to_owned(), value.to_owned()));
    }
    config.keys = keys(&var::<String>("CDC_KAFKA_KEYS")?.unwrap_or_default())?;
    if let Some(format) = var::<String>("CDC_KAFKA_FORMAT")? {
        ensure!(
            [sink_kafka::NATIVE, DEBEZIUM].contains(&format.as_str()),
            "CDC_KAFKA_FORMAT={format} is neither native nor debezium"
        );
        config.format = format;
    }
    Ok(config)
}

/// `schema.table=column+column,...`
fn keys(text: &str) -> Result<Keys> {
    let mut keys = Keys::default();
    for one in text.split(',').filter(|one| !one.is_empty()) {
        let form = || format!("CDC_KAFKA_KEYS: {one:?} is not schema.table=column+column");
        let (table, columns) = one.split_once('=').with_context(form)?;
        let (schema, table) = table.split_once('.').with_context(form)?;
        let columns: Vec<String> = columns.split('+').map(str::to_owned).collect();
        ensure!(
            !schema.is_empty() && !table.is_empty() && columns.iter().all(|c| !c.is_empty()),
            form()
        );
        ensure!(
            keys.insert(schema, table, columns),
            "CDC_KAFKA_KEYS: {schema}.{table} is named twice"
        );
    }
    Ok(keys)
}

/// The form the events of a sink have, by its name in the position record.
const DEBEZIUM: &str = "debezium";

/// Makes the records of the events, as `CDC_KAFKA_FORMAT` says.
fn encoder(config: &Config, source_url: &str) -> Result<Arc<dyn Encoder>> {
    let int8_as_text = var::<u8>("CDC_KAFKA_INT8_AS_TEXT")? == Some(1);
    let tombstones = var::<u8>("CDC_KAFKA_TOMBSTONES")?.map(|on| on == 1);
    // Events as a consumer of the topics gets them: with `source`.
    let native = JsonEncoder {
        options: Options {
            source: true,
            int8_as_text,
        },
        tombstones: tombstones.unwrap_or(false),
        keys: config.keys.clone(),
    };
    if config.format != DEBEZIUM {
        return Ok(Arc::new(native));
    }
    ensure!(
        !int8_as_text,
        "CDC_KAFKA_INT8_AS_TEXT belongs to the native format: the Debezium format is that of \
         one fixed set of settings"
    );
    Ok(Arc::new(DebeziumEncoder {
        name: config.prefix.clone(),
        database: source_postgres::database(source_url)?,
        tombstones: tombstones.unwrap_or(true),
        keys: config.keys.clone(),
        own: native,
    }))
}

pub struct KafkaConnector {
    source_url: String,
    config: Arc<Config>,
    encoder: Arc<dyn Encoder>,
    probe: Arc<dyn Probe>,
    /// SQL connection to the source for the start check. It only reads.
    source: Option<Client>,
    /// The name of this process in the sink, and whom it may take the sink from: the same
    /// rule as with the PostgreSQL sink (`PgConnector`).
    claim: Claim,
    /// The owner the last start check found in the position record.
    seen: String,
    /// What the publication publishes and how many tables it has, as the start check saw it.
    publication: Option<(String, i64)>,
    /// The position the last start check found in the position record.
    checkpoint: Lsn,
    /// How a snapshot is read: see `PgConnector`.
    chunk_blocks: u32,
    snapshot_workers: u32,
    snapshot_pause: std::time::Duration,
    snapshot_lock_pause: std::time::Duration,
    stages: cdc_core::Stages,
}

impl KafkaConnector {
    /// `owner` must differ from the name of every other process.
    pub fn new(
        source_url: String,
        config: Config,
        probe: Arc<dyn Probe>,
        owner: String,
    ) -> Result<Self> {
        Ok(Self {
            encoder: encoder(&config, &source_url)?,
            source_url,
            config: Arc::new(config),
            probe,
            source: None,
            claim: Claim::new(owner),
            seen: String::new(),
            publication: None,
            checkpoint: 0,
            chunk_blocks: source_postgres::CHUNK_BLOCKS,
            snapshot_workers: source_postgres::WORKERS,
            snapshot_pause: std::time::Duration::ZERO,
            snapshot_lock_pause: std::time::Duration::ZERO,
            stages: cdc_core::Stages::default(),
        })
    }

    /// The source and the sink this connector opens tell `stages` the times of their work.
    pub fn measured(mut self, stages: cdc_core::Stages) -> Self {
        self.stages = stages;
        self
    }

    /// Blocks of a table a snapshot reads as one chunk, and the connections that read.
    pub fn snapshot(mut self, chunk_blocks: u32, workers: u32) -> Self {
        self.chunk_blocks = chunk_blocks;
        self.snapshot_workers = workers;
        self
    }

    /// For tests: see `PgSnapshot::pause_before_lock` and `pause_between_locks`.
    pub fn snapshot_pauses(
        mut self,
        before_lock: std::time::Duration,
        between_locks: std::time::Duration,
    ) -> Self {
        self.snapshot_pause = before_lock;
        self.snapshot_lock_pause = between_locks;
        self
    }

    /// Opens the sink for this process at the position the start check found. From then
    /// on nobody else may have it.
    async fn open_sink(&mut self, start: Lsn) -> Result<KafkaSink, Error> {
        // Before the sink is opened: the opening may succeed without this process learning
        // it, and must then not be taken for another pipeline's.
        self.claim.attempting(&self.seen);
        say_publication(self.publication.as_ref());
        let sink = KafkaSink::open(
            self.config.clone(),
            Box::new(self.encoder.clone()),
            self.probe.clone(),
            &self.claim,
            start,
        )
        .await?;
        // The sink is opened even if what is opened after it fails.
        self.claim.opened();
        Ok(sink.measured(self.stages.clone()))
    }

    /// `cdc snapshot`: as `PgConnector::request`.
    pub async fn request(&mut self, wanted: Option<&[String]>) -> Result<Vec<TableId>> {
        let state = self.inspect().await?;
        may_ask(&state)?;
        let tables = asked(&self.source_url, wanted).await?;
        // The pipeline that runs may commit between the reading of the position and the
        // opening, which then finds another position. That opening has taken the producer
        // from it already, so the position read next is the one that stays. The pipeline
        // still finds its own name in the sink until the request is committed, so it starts
        // again and may take the producer back before that: the opening and the request
        // are tried again together.
        let mut attempt = 1;
        loop {
            let asking = async {
                let mut sink = self.open_sink(self.checkpoint).await?;
                let asked = Advance::Requested {
                    tables: tables.clone(),
                };
                sink.advance(asked).await?;
                Ok::<_, Error>(sink)
            };
            match asking.await {
                Ok(sink) => {
                    sink.close().await?;
                    return Ok(tables);
                }
                Err(e) if e.is_transient() && attempt < REQUEST_ATTEMPTS => {
                    info!(error = %e, attempt, "the sink could not be opened for the request; once more");
                    attempt += 1;
                    self.inspect().await?;
                }
                Err(e) => return Err(e.into()),
            }
        }
    }
}

impl Connector for KafkaConnector {
    type Source = PgSource;
    type Sink = KafkaSink;
    type Snapshot = PgSnapshot;

    async fn inspect(&mut self) -> Result<StartState, Error> {
        // The sink before the source: a pipeline that was superseded must end, also while
        // it cannot reach its source (notes/failover-report.md 6.3).
        // The sink first: what it recorded is then never newer than the WAL end read after it.
        // Two reads, not one: the opening compares the position again, and takes the
        // record of snapshots as it is when nobody else can write.
        let read = async {
            let (found, recorded) = tokio::join!(
                sink_kafka::stored(self.config.clone()),
                sink_kafka::snapshots(self.config.clone())
            );
            Ok::<_, Error>((found?, recorded?))
        };
        let (mut found, recorded) = match read.await {
            Ok(found) => found,
            Err(e) => {
                if e.is_transient() {
                    // Says what the source keeps meanwhile, if the source can be asked.
                    if self.source.as_ref().is_none_or(Client::is_closed) {
                        self.source = source_postgres::connect(&self.source_url).await.ok();
                    }
                    report_kept(self.source.as_ref()).await;
                }
                return Err(e);
            }
        };
        // A commit of a superseded sink fails by itself. This is for the pipeline that is
        // starting again for another reason, before it opens a producer and by that turns
        // the newer pipeline's down.
        if let Some(record) = &found {
            self.claim.check(&record.owner)?;
            // Before the sink is opened, which would take it from a pipeline that is running.
            record.check_format(&self.config.format)?;
        }
        if self.source.as_ref().is_none_or(Client::is_closed) {
            self.source = Some(source_postgres::connect(&self.source_url).await?);
            debug!("control connection to the source opened");
        }
        let source = self.source.as_ref().expect("set above");
        let (id, timeline) = source_postgres::identity(source).await?;
        self.publication = Some(publication(source).await?);
        let slot = source_postgres::slot_state(source).await?;
        // A slot ahead of the sink ends the pipeline for good, and two things look like it.
        // A pipeline that runs commits between the reading of the sink above and that of
        // the slot: the position is read again, now after the slot. And the brokers can hold
        // a commit they have answered and not made readable (the markers wait for
        // `min.insync.replicas`): the position that can be read is then the one before,
        // for as long as that lasts, and the start is given up to be tried again. The end
        // of the topic is asked for before the last reading: what was settled then can be
        // read now.
        let confirmed = slot.as_ref().and_then(|s| s.confirmed);
        if let Some(confirmed) = confirmed {
            let behind = |found: &Option<sink_kafka::Position>| {
                found.as_ref().filter(|r| confirmed > r.lsn).map(|r| r.lsn)
            };
            let mut readings = 0;
            while let Some(read) = behind(&found) {
                readings += 1;
                if readings > 3 {
                    if sink_kafka::unsettled(self.config.clone()).await? {
                        return Err(Error::transient(format!(
                            "replication slot {} is at {}, ahead of the position {} that can \
                             be read from the sink, and a transaction of the sink has not \
                             ended: the brokers have not made its records readable yet",
                            cdc_core::slot(),
                            cdc_core::lsn(confirmed),
                            cdc_core::lsn(read)
                        )));
                    }
                    found = sink_kafka::stored(self.config.clone()).await?;
                    break;
                }
                if readings > 1 {
                    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
                }
                found = sink_kafka::stored(self.config.clone()).await?;
            }
            if let Some(record) = &found {
                self.claim.check(&record.owner)?;
            }
        }
        let sink = match &found {
            None => SinkState::Uninitialised,
            Some(record) => {
                self.seen = record.owner.clone();
                self.checkpoint = record.lsn;
                let snapshots = recorded.into_iter().map(|r| r.table).collect();
                record.state(snapshots).map_err(Error::fatal)?
            }
        };
        Ok(StartState {
            source: id,
            timeline,
            slot,
            wal_end: source_postgres::wal_end(source).await?,
            sink,
        })
    }

    async fn open(&mut self, start: Lsn) -> Result<(PgSource, KafkaSink), Error> {
        let Some(source) = &self.source else {
            return Err(Error::transient(anyhow!("`open` before `inspect`")));
        };
        let server_timeout = source_postgres::wal_sender_timeout(source).await?;
        let sink = self.open_sink(start).await?;
        let source =
            PgSource::connect(&self.source_url, start, self.probe.clone(), server_timeout).await?;
        Ok((source.measured(self.stages.clone()), sink))
    }

    async fn open_snapshot(&mut self) -> Result<Opened<PgSnapshot, KafkaSink>, Error> {
        let sink = self.open_sink(self.checkpoint).await?;
        // As the sink holds it now that no other pipeline can commit.
        let tables = sink.snapshots().to_vec();
        Ok(Opened {
            snapshot: PgSnapshot::new(&self.source_url, self.chunk_blocks, self.snapshot_workers)
                .pause_before_lock(self.snapshot_pause)
                .pause_between_locks(self.snapshot_lock_pause)
                .probe(self.probe.clone()),
            sink,
            tables,
        })
    }
}

fn runtime() -> Result<tokio::runtime::Runtime> {
    Ok(tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?)
}

/// Creates the sink's own topics and records which source it belongs to and where it starts.
pub fn setup(
    config: Config,
    system: &str,
    database: &str,
    timeline: u32,
    position: &str,
) -> Result<()> {
    let start = cdc_core::parse_lsn(position).with_context(|| format!("position {position}"))?;
    let source = SourceId::new(system, database);
    let (brokers, prefix) = (config.brokers.clone(), config.prefix.clone());
    let config = Arc::new(config);
    let runtime = runtime()?;
    let initialised = runtime
        .block_on(sink_kafka::initialise(
            config.clone(),
            &source,
            timeline,
            start,
        ))
        .with_context(|| format!("setting up the Kafka sink {prefix} at {brokers}"))?;
    if initialised {
        info!(%source, %position, "sink initialised");
    } else {
        if let Some(found) = runtime.block_on(sink_kafka::stored(config.clone()))? {
            found.check_format(&config.format)?;
        }
        info!("the sink was initialised before; left unchanged");
    }
    Ok(())
}

/// Prints the newest committed records of every topic of the sink, one per line: topic,
/// partition, offset, key (`-` if there is none) and value, separated by tabs.
pub fn inspect(config: Config, last: usize) -> Result<()> {
    let records = runtime()?.block_on(sink_kafka::tail(Arc::new(config), last))?;
    let text = |bytes: &Option<Vec<u8>>| match bytes {
        Some(bytes) => String::from_utf8_lossy(bytes).into_owned(),
        None => "-".into(),
    };
    for record in records {
        println!(
            "{}\t{}\t{}\t{}\t{}",
            record.topic,
            record.partition,
            record.offset,
            text(&record.key),
            text(&record.value)
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_key_of_a_table_is_a_list_of_its_columns() {
        let keys = keys("public.orders=id,shop.lines=order_id+line").unwrap();
        assert_eq!(keys.of("public", "orders"), Some(&["id".to_owned()][..]));
        assert_eq!(keys.of("shop", "lines").unwrap().len(), 2);
        assert_eq!(keys.of("public", "lines"), None);
        assert!(super::keys("").unwrap().is_empty());
        for wrong in [
            "orders=id",
            "public.orders",
            "public.orders=",
            "a.b=c+",
            "a.b=c,a.b=d",
        ] {
            assert!(super::keys(wrong).is_err(), "{wrong}");
        }
    }
}
