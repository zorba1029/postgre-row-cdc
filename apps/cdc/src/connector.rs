//! Puts the PostgreSQL source and the PostgreSQL sink together. They are different
//! databases: nothing is written to the source (notes/v0.4-spec.md).
use anyhow::anyhow;
use cdc_core::{Connector, Error, Lsn, Probe, StartState};
use sink_postgres::PgSink;
use source_postgres::PgSource;
use std::sync::Arc;
use tokio_postgres::Client;
use tracing::debug;

pub struct PgConnector {
    source_url: String,
    sink_url: String,
    probe: Arc<dyn Probe>,
    /// SQL connection to the source for the start check. It only reads.
    source: Option<Client>,
    /// SQL connection to the sink for the start check.
    sink: Option<Client>,
}

impl PgConnector {
    pub fn new(source_url: String, sink_url: String, probe: Arc<dyn Probe>) -> Self {
        Self {
            source_url,
            sink_url,
            probe,
            source: None,
            sink: None,
        }
    }
}

impl Connector for PgConnector {
    type Source = PgSource;
    type Sink = PgSink;

    async fn inspect(&mut self) -> Result<StartState, Error> {
        if self.source.as_ref().is_none_or(Client::is_closed) {
            self.source = Some(source_postgres::connect(&self.source_url).await?);
            debug!("control connection to the source opened");
        }
        if self.sink.as_ref().is_none_or(Client::is_closed) {
            self.sink = Some(sink_postgres::connect(&self.sink_url).await?);
            debug!("control connection to the sink opened");
        }
        let source = self.source.as_ref().expect("set above");
        let sink = self.sink.as_ref().expect("set above");
        let (id, timeline) = source_postgres::identity(source).await?;
        // The URLs can name one database in two ways; what the two servers say cannot.
        if source_postgres::identity(sink).await?.0 == id {
            return Err(Error::fatal(anyhow!(
                "source and sink are the same database ({id}); the sink must be a different one"
            )));
        }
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
        let sink = PgSink::connect(&self.sink_url, self.probe.clone()).await?;
        let source = PgSource::connect(&self.source_url, start, self.probe.clone()).await?;
        Ok((source, sink))
    }
}
