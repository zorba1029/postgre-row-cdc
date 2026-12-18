//! Puts the PostgreSQL source and the PostgreSQL sink together. Both use the same database
//! for now (notes/pg-row-dev-plan-spec.md, Phase 4 separates them).
use cdc_core::{Connector, CrashAt, Error, Lsn, StartState};
use sink_postgres::PgSink;
use source_postgres::PgSource;
use tokio_postgres::Client;
use tracing::debug;

pub struct PgConnector {
    url: String,
    crash_at: Option<CrashAt>,
    /// SQL connection for the start check. It holds the advisory lock that allows one
    /// pipeline per slot; if it is lost, both are taken again before the next run.
    control: Option<Client>,
}

impl PgConnector {
    pub fn new(url: String, crash_at: Option<CrashAt>) -> Self {
        Self {
            url,
            crash_at,
            control: None,
        }
    }

    async fn control(&mut self) -> Result<&Client, Error> {
        if self.control.as_ref().is_none_or(Client::is_closed) {
            self.control = Some(source_postgres::connect(&self.url).await?);
            debug!("control connection opened");
        }
        Ok(self.control.as_ref().expect("set above"))
    }
}

impl Connector for PgConnector {
    type Source = PgSource;
    type Sink = PgSink;

    async fn inspect(&mut self) -> Result<StartState, Error> {
        let db = self.control().await?;
        Ok(StartState {
            checkpoint: sink_postgres::checkpoint(db).await?,
            slot: source_postgres::slot_state(db).await?,
            wal_end: source_postgres::wal_end(db).await?,
        })
    }

    async fn open(&mut self, start: Lsn) -> Result<(PgSource, PgSink), Error> {
        let sink = PgSink::connect(&self.url, self.crash_at).await?;
        let source = PgSource::connect(&self.url, start, self.crash_at).await?;
        Ok((source, sink))
    }
}
