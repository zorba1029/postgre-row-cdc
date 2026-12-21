//! Opens the generator source and the Kafka sink for the pipeline.
use crate::{
    config::Config,
    generator::{GenSource, Shape, ORIGIN},
    sink::{self, source_id, Holder, KafkaSink, Stats},
};
use cdc_core::{lsn, Connector, Error, Lsn, SlotState, StartState};
use std::sync::Arc;
use tracing::warn;

pub struct KafkaConnector {
    pub config: Arc<Config>,
    pub shape: Shape,
    pub stats: Arc<Stats>,
    /// What the sink of the last run wrote as its holder. The connector lives across the
    /// runs of one process, so it can tell when someone else opened the sink in between.
    pub held: Option<Holder>,
}

impl Connector for KafkaConnector {
    type Source = GenSource;
    type Sink = KafkaSink;
    type Snapshot = cdc_core::NoSnapshot;

    async fn inspect(&mut self) -> Result<StartState, Error> {
        let found = sink::stored(self.config.clone()).await?;
        // Before this pipeline opens the sink again, and by that turns the newer one down.
        if let (Some(held), Some(holder)) = (&self.held, &found.holder) {
            if held != holder {
                return Err(Error::fatal(format!(
                    "superseded: the sink is held by generation {} now, this pipeline held generation {}",
                    holder.generation, held.generation
                )));
            }
        }
        let sink = found.state;
        Ok(StartState {
            source: source_id(),
            timeline: 1,
            // The generator keeps everything: its "slot" never moves and is never lost.
            slot: Some(SlotState {
                confirmed: Some(ORIGIN),
                lost: false,
                active_pid: None,
            }),
            wal_end: self.shape.wal_end(),
            sink,
        })
    }

    async fn open(&mut self, start: Lsn) -> Result<(GenSource, KafkaSink), Error> {
        let faults = self.config.faults.clone();
        if !faults.pause_before_open.is_zero() {
            warn!(time = ?faults.pause_before_open, "injected pause before the sink is opened");
            tokio::time::sleep(faults.pause_before_open).await;
        }
        let (sink, position) =
            KafkaSink::open(self.config.clone(), self.stats.clone(), self.held.as_ref()).await?;
        self.held = Some(sink.holder().clone());
        // `start` was read before this sink became the only writer. Until then another
        // pipeline, or a commit this pipeline gave up waiting for, could move the position.
        // What `open` returned was read after that, so one comparison is enough.
        if !faults.no_recheck && position != Some(start) {
            return Err(Error::transient(format!(
                "the sink's position moved from {} to {} before this sink was opened",
                lsn(start),
                lsn(position.unwrap_or(0))
            )));
        }
        Ok((GenSource::new(self.shape, start), sink))
    }
}
