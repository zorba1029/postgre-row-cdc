//! The PostgreSQL source with the Kafka sink (notes/v0.6-spec.md): the connector of the
//! pipeline, and what `setup sink` and `inspect` do when the sink is Kafka.
use anyhow::{anyhow, ensure, Context, Result};
use cdc_core::{lsn, Connector, Error, Lsn, Probe, SinkState, SourceId, StartState};
use cdc_json::{JsonEncoder, Options};
use sink_kafka::{Claim, Config, KafkaSink};
use source_postgres::PgSource;
use std::{env, str::FromStr, sync::Arc};
use tokio_postgres::Client;
use tracing::{debug, info, warn};

fn var<T: FromStr>(name: &str) -> Result<Option<T>> {
    match env::var(name) {
        Ok(text) => match text.parse() {
            Ok(value) => Ok(Some(value)),
            Err(_) => Err(anyhow!("{name}={text} cannot be read")),
        },
        Err(_) => Ok(None),
    }
}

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
    ensure!(
        config.partitions >= 1 && config.replication >= 1,
        "CDC_KAFKA_PARTITIONS and CDC_KAFKA_REPLICATION are 1 or more"
    );
    // `name=value,name=value`: settings of the producing client.
    for setting in var::<String>("CDC_KAFKA_CLIENT")?
        .unwrap_or_default()
        .split(',')
        .filter(|setting| !setting.is_empty())
    {
        let (name, value) = setting
            .split_once('=')
            .with_context(|| format!("CDC_KAFKA_CLIENT: {setting:?} is not name=value"))?;
        config.client.push((name.to_owned(), value.to_owned()));
    }
    Ok(config)
}

/// Events as a consumer of the topics gets them: with `source`.
fn encoder() -> Result<JsonEncoder> {
    Ok(JsonEncoder {
        options: Options {
            source: true,
            int8_as_text: var::<u8>("CDC_KAFKA_INT8_AS_TEXT")? == Some(1),
        },
    })
}

pub struct KafkaConnector {
    source_url: String,
    config: Arc<Config>,
    encoder: JsonEncoder,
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
            source_url,
            config: Arc::new(config),
            encoder: encoder()?,
            probe,
            source: None,
            claim: Claim { owner, from: None },
            seen: String::new(),
            publication: None,
        })
    }

    /// While the sink is away the pipeline cannot say where its position is, but the
    /// source can say what the wait costs it: the WAL after the position its slot has
    /// confirmed, which is the last position the pipeline reported.
    async fn report_kept(&self) {
        let Some(source) = &self.source else { return };
        let (Ok(Some(slot)), Ok(wal_end)) = (
            source_postgres::slot_state(source).await,
            source_postgres::wal_end(source).await,
        ) else {
            return;
        };
        if let Some(confirmed) = slot.confirmed {
            warn!(
                confirmed = %lsn(confirmed),
                wal_end = %lsn(wal_end),
                behind_bytes = wal_end.saturating_sub(confirmed),
                "the sink cannot be reached; the source keeps the WAL after the slot's confirmed position"
            );
        }
    }
}

impl Connector for KafkaConnector {
    type Source = PgSource;
    type Sink = KafkaSink;

    async fn inspect(&mut self) -> Result<StartState, Error> {
        if self.source.as_ref().is_none_or(Client::is_closed) {
            self.source = Some(source_postgres::connect(&self.source_url).await?);
            debug!("control connection to the source opened");
        }
        // The sink first: what it recorded is then never newer than the WAL end read after it.
        let found = match sink_kafka::stored(self.config.clone()).await {
            Ok(found) => found,
            Err(e) => {
                if e.is_transient() {
                    self.report_kept().await;
                }
                return Err(e);
            }
        };
        let source = self.source.as_ref().expect("set above");
        let (id, timeline) = source_postgres::identity(source).await?;
        // Without the publication the stream starts and fails at the first change.
        let Some((publishes, tables)) = source_postgres::publication(source).await? else {
            return Err(Error::fatal(anyhow!(
                "the publication {} does not exist on the source; run `cdc setup source`",
                source_postgres::streaming::PUBLICATION
            )));
        };
        self.publication = Some((publishes, tables));
        let sink = match &found {
            None => SinkState::Uninitialised,
            Some(record) => {
                // A commit of a superseded sink fails by itself. This is for the pipeline
                // that is starting again for another reason, before it opens a producer
                // and by that turns the newer pipeline's down.
                if let Some(from) = &self.claim.from {
                    if !from.contains(&record.owner) {
                        return Err(Error::fatal(anyhow!(
                            "superseded: another pipeline ({}) opened this sink after this one \
                             ({}). Only one pipeline may write to a sink",
                            record.owner,
                            self.claim.owner
                        )));
                    }
                }
                self.seen = record.owner.clone();
                record.state().map_err(Error::fatal)?
            }
        };
        Ok(StartState {
            source: id,
            timeline,
            slot: source_postgres::slot_state(source).await?,
            wal_end: source_postgres::wal_end(source).await?,
            sink,
        })
    }

    async fn open(&mut self, start: Lsn) -> Result<(PgSource, KafkaSink), Error> {
        let Some(source) = &self.source else {
            return Err(Error::transient(anyhow!("`open` before `inspect`")));
        };
        let server_timeout = source_postgres::wal_sender_timeout(source).await?;
        if self.claim.from.is_none() {
            // Set before the sink is opened: the opening may succeed without this process
            // learning it, and must then not be taken for another pipeline's.
            self.claim.from = Some(vec![self.claim.owner.clone(), self.seen.clone()]);
        }
        if let Some((publishes, tables)) = &self.publication {
            // A publication without TRUNCATE, or without tables yet, is the operator's choice.
            info!(publication = %source_postgres::streaming::PUBLICATION, %publishes, tables,
                "collecting what the publication publishes");
        }
        let sink = KafkaSink::open(
            self.config.clone(),
            Box::new(self.encoder),
            self.probe.clone(),
            &self.claim,
            start,
        )
        .await?;
        // From here on nobody else may have it. The sink is opened even if the source fails.
        self.claim.from = Some(vec![self.claim.owner.clone()]);
        let source =
            PgSource::connect(&self.source_url, start, self.probe.clone(), server_timeout).await?;
        Ok((source, sink))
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
    let initialised = runtime()?
        .block_on(sink_kafka::initialise(
            Arc::new(config),
            &source,
            timeline,
            start,
        ))
        .with_context(|| format!("setting up the Kafka sink {prefix} at {brokers}"))?;
    if initialised {
        info!(%source, %position, "sink initialised");
    } else {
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
