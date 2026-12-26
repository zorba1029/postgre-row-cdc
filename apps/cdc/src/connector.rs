//! Puts the PostgreSQL source and the PostgreSQL sink together. They are different
//! databases: nothing is written to the source (notes/v0.4-spec.md).
use anyhow::anyhow;
use cdc_core::{
    Advance, Claim, Connector, Error, Lsn, Opened, Probe, Sink, SinkState, Snapshot, StartState,
    TableId,
};
use sink_postgres::PgSink;
use source_postgres::{PgSnapshot, PgSource};
use std::sync::Arc;
use tokio_postgres::Client;
use tracing::{debug, info, warn};

/// `cdc snapshot`: whether tables of this sink can be asked for again.
pub fn may_ask(state: &StartState) -> anyhow::Result<()> {
    use anyhow::{bail, ensure};
    let SinkState::Initialised {
        source,
        timeline,
        checkpoint,
        ..
    } = &state.sink
    else {
        bail!("the sink is not initialised; a new sink is initialised by `cdc setup`");
    };
    ensure!(
        *source == state.source && *timeline == state.timeline,
        "the sink belongs to another source ({source:?}, timeline {timeline}) than the one \
         that is asked for a snapshot ({:?}, timeline {})",
        state.source,
        state.timeline
    );
    // A first start decides for itself what it reads; a request that is there before it
    // would make it read these tables only.
    ensure!(
        *checkpoint != 0,
        "no pipeline has started on this sink yet: its first start takes the snapshot \
         (CDC_SNAPSHOT), and tables can be asked for again afterwards"
    );
    // A sink that was in use: what is missing is the slot, and a snapshot does not bring
    // back the changes between the sink's position and a slot that is created now.
    ensure!(
        state.slot.is_some(),
        "replication slot {} does not exist, and the sink has a position: the pipeline \
         cannot go on from it, with or without a snapshot. A source that lost its slot \
         needs a new sink",
        cdc_core::slot()
    );
    Ok(())
}

/// `cdc snapshot`: the tables that are asked for. `wanted`: names as `schema.table`
/// (`table`: in `public`); `None`: every table of the publication.
pub async fn asked(source_url: &str, wanted: Option<&[String]>) -> anyhow::Result<Vec<TableId>> {
    use anyhow::{ensure, Context};
    // The tables the publication has, refused as a start would refuse them.
    let mut published = PgSnapshot::new(source_url, source_postgres::CHUNK_BLOCKS, 1);
    let published = published.tables().await?;
    let tables = match wanted {
        None => published,
        Some(names) => {
            let mut tables: Vec<TableId> = vec![];
            for name in names {
                let (schema, table) = name.split_once('.').unwrap_or(("public", name));
                let found = published
                    .iter()
                    .find(|t| t.schema == schema && t.name == table)
                    .with_context(|| {
                        format!(
                            "{schema}.{table} is not a table of the publication {} (names \
                             are taken as the catalog has them)",
                            cdc_core::publication()
                        )
                    })?;
                if !tables.contains(found) {
                    tables.push(found.clone());
                }
            }
            tables
        }
    };
    ensure!(!tables.is_empty(), "the publication has no table");
    Ok(tables)
}

/// What the publication publishes and how many tables it has. Without the publication the
/// stream would start and fail at the first change.
pub async fn publication(source: &Client) -> Result<(String, i64), Error> {
    match source_postgres::publication(source).await? {
        Some(found) => Ok(found),
        None => Err(Error::fatal(anyhow!(
            "the publication {} does not exist on the source; run `cdc setup source`",
            cdc_core::publication()
        ))),
    }
}

/// A publication without TRUNCATE, or without tables yet, is the operator's choice: it is
/// said, not refused.
pub fn say_publication(publication: Option<&(String, i64)>) {
    if let Some((publishes, tables)) = publication {
        info!(publication = %cdc_core::publication(), %publishes, tables,
            "collecting what the publication publishes");
    }
}

/// While the sink is away the pipeline cannot say where its checkpoint is, but the source
/// can say what the wait costs it: the WAL after the position its slot has confirmed, which
/// is the last checkpoint the pipeline reported.
pub async fn report_kept(source: Option<&Client>) {
    let Some(source) = source else { return };
    let (Ok(Some(slot)), Ok(wal_end)) = (
        source_postgres::slot_state(source).await,
        source_postgres::wal_end(source).await,
    ) else {
        return;
    };
    if let Some(confirmed) = slot.confirmed {
        warn!(
            confirmed = %cdc_core::lsn(confirmed),
            wal_end = %cdc_core::lsn(wal_end),
            behind_bytes = wal_end.saturating_sub(confirmed),
            "the sink cannot be reached; the source keeps the WAL after the slot's confirmed position"
        );
    }
}

pub struct PgConnector {
    source_url: String,
    sink_url: String,
    probe: Arc<dyn Probe>,
    /// SQL connection to the source for the start check. It only reads.
    source: Option<Client>,
    /// SQL connection to the sink for the start check.
    sink: Option<Client>,
    /// The name of this process in the sink, and whom it may take the sink from (S6).
    claim: Claim,
    /// What the publication publishes and how many tables it has, as the start check saw it.
    publication: Option<(String, i64)>,
    /// Blocks of a table that a snapshot reads as one chunk.
    chunk_blocks: u32,
    /// For tests: see `PgSnapshot::pause_before_lock`.
    snapshot_pause: std::time::Duration,
    /// Connections that read a snapshot.
    snapshot_workers: u32,
    /// For tests: see `PgSnapshot::pause_between_locks`.
    snapshot_lock_pause: std::time::Duration,
    /// Rows the sink sends as one INSERT.
    insert_rows: usize,
    stages: cdc_core::Stages,
}

impl PgConnector {
    /// `owner` must differ from the name of every other process.
    pub fn new(
        source_url: String,
        sink_url: String,
        probe: Arc<dyn Probe>,
        owner: String,
        chunk_blocks: u32,
    ) -> Self {
        Self {
            source_url,
            sink_url,
            probe,
            source: None,
            sink: None,
            claim: Claim::new(owner),
            publication: None,
            chunk_blocks,
            snapshot_pause: std::time::Duration::ZERO,
            snapshot_workers: source_postgres::WORKERS,
            snapshot_lock_pause: std::time::Duration::ZERO,
            insert_rows: sink_postgres::INSERT_ROWS,
            stages: cdc_core::Stages::default(),
        }
    }

    /// The source and the sink this connector opens tell `stages` the times of their work.
    pub fn measured(mut self, stages: cdc_core::Stages) -> Self {
        self.stages = stages;
        self
    }

    pub fn insert_rows(mut self, rows: usize) -> Self {
        self.insert_rows = rows;
        self
    }

    pub fn snapshot_workers(mut self, workers: u32) -> Self {
        self.snapshot_workers = workers;
        self
    }

    /// For tests: see `PgSnapshot::pause_between_locks`.
    pub fn snapshot_lock_pause(mut self, pause: std::time::Duration) -> Self {
        self.snapshot_lock_pause = pause;
        self
    }

    /// For tests: see `PgSnapshot::pause_before_lock`.
    pub fn snapshot_pause(mut self, pause: std::time::Duration) -> Self {
        self.snapshot_pause = pause;
        self
    }
}

impl PgConnector {
    /// Opens the sink for this process. From then on nobody else may have it.
    async fn open_sink(&mut self) -> Result<PgSink, Error> {
        let Some(sink) = &self.sink else {
            return Err(Error::transient(anyhow!("`open` before `inspect`")));
        };
        if self.claim.from().is_none() {
            // Before the sink is opened: the opening may succeed without this process
            // learning it, and must then not be taken for another pipeline's.
            let found = sink_postgres::owner(sink).await?.unwrap_or_default();
            self.claim.attempting(&found);
        }
        let sink = PgSink::connect(&self.sink_url, self.probe.clone(), &self.claim)
            .await?
            .insert_rows(self.insert_rows)
            .measured(self.stages.clone());
        // The sink is opened even if what is opened after it fails.
        self.claim.opened();
        Ok(sink)
    }
}

impl PgConnector {
    /// `cdc snapshot`: asks for a snapshot of tables of a sink that is in use, and says
    /// which. `wanted`: names as `schema.table` (`table`: in `public`); `None`: every table
    /// of the publication. Opening the sink ends the pipeline that runs on it; the next one
    /// that is started reads the tables before it goes on with the stream.
    pub async fn request(&mut self, wanted: Option<&[String]>) -> anyhow::Result<Vec<TableId>> {
        let state = self.inspect().await?;
        may_ask(&state)?;
        let tables = asked(&self.source_url, wanted).await?;
        let mut sink = self.open_sink().await?;
        let asked = Advance::Requested {
            tables: tables.clone(),
        };
        sink.advance(asked).await?;
        sink.close().await?;
        Ok(tables)
    }
}

impl Connector for PgConnector {
    type Source = PgSource;
    type Sink = PgSink;
    type Snapshot = PgSnapshot;

    async fn inspect(&mut self) -> Result<StartState, Error> {
        // The sink before the source: a pipeline that was superseded must end, also while
        // it cannot reach its source (notes/failover-report.md 6.3).
        if self.sink.as_ref().is_none_or(Client::is_closed) {
            match sink_postgres::connect(&self.sink_url).await {
                Ok(sink) => self.sink = Some(sink),
                Err(e) => {
                    // Says what the source keeps meanwhile, if the source can be asked.
                    if self.source.as_ref().is_none_or(Client::is_closed) {
                        self.source = source_postgres::connect(&self.source_url).await.ok();
                    }
                    report_kept(self.source.as_ref()).await;
                    return Err(e);
                }
            }
            debug!("control connection to the sink opened");
        }
        let sink = self.sink.as_ref().expect("set above");
        // A commit of a superseded sink fails by itself. This is for the pipeline that was
        // superseded while it had nothing to commit and is starting again for another reason.
        // `PgSink::connect` compares once more, in the statement that opens the sink.
        if let Some(now) = sink_postgres::owner(sink).await? {
            self.claim.check(&now)?;
        }
        if self.source.as_ref().is_none_or(Client::is_closed) {
            self.source = Some(source_postgres::connect(&self.source_url).await?);
            debug!("control connection to the source opened");
        }
        let source = self.source.as_ref().expect("set above");
        let (id, timeline) = source_postgres::identity(source).await?;
        // The URLs can name one database in two ways; what the two servers say cannot.
        if source_postgres::identity(sink).await?.0 == id {
            return Err(Error::fatal(anyhow!(
                "source and sink are the same database ({id}); the sink must be a different one"
            )));
        }
        self.publication = Some(publication(source).await?);
        // The sink first: what it recorded is then never newer than the WAL end read after it.
        let sink = sink_postgres::state(sink).await?;
        Ok(StartState {
            source: id,
            timeline,
            slot: source_postgres::slot_state(source).await?,
            wal_end: source_postgres::wal_end(source).await?,
            sink,
        })
    }

    async fn open(&mut self, start: Lsn) -> Result<(PgSource, PgSink), Error> {
        let Some(source) = &self.source else {
            return Err(Error::transient(anyhow!("`open` before `inspect`")));
        };
        let server_timeout = source_postgres::wal_sender_timeout(source).await?;
        say_publication(self.publication.as_ref());
        let sink = self.open_sink().await?;
        let source =
            PgSource::connect(&self.source_url, start, self.probe.clone(), server_timeout).await?;
        Ok((source.measured(self.stages.clone()), sink))
    }

    async fn open_snapshot(&mut self) -> Result<Opened<PgSnapshot, PgSink>, Error> {
        say_publication(self.publication.as_ref());
        let sink = self.open_sink().await?;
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

#[cfg(test)]
mod tests {
    use super::*;
    use cdc_core::{SlotState, SourceId};

    fn state(checkpoint: Lsn, slot: bool) -> StartState {
        let source = SourceId::new("7", "lab");
        StartState {
            source: source.clone(),
            timeline: 1,
            slot: slot.then_some(SlotState {
                confirmed: Some(checkpoint),
                lost: false,
                active_pid: None,
            }),
            wal_end: checkpoint,
            sink: SinkState::Initialised {
                source,
                timeline: 1,
                checkpoint,
                snapshots: vec![],
            },
        }
    }

    #[test]
    fn a_request_is_refused_for_what_is_missing() {
        assert!(may_ask(&state(100, true)).is_ok());
        let never = may_ask(&state(0, false)).unwrap_err().to_string();
        assert!(never.contains("no pipeline has started on this sink yet"));
        // The sink was in use and the slot is gone: not "never started".
        let gone = may_ask(&state(100, false)).unwrap_err().to_string();
        assert!(gone.contains("does not exist") && !gone.contains("no pipeline has started"));
    }
}
