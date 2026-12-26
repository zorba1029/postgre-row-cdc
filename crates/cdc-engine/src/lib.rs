//! The pipeline: Receiver Actor, Sink Actor and the Supervisor that runs and restarts them.
//!
//! It knows the outside only through the interfaces of `cdc-core`, so the same code runs
//! against PostgreSQL and against the in-memory implementations of `cdc-testkit`.
//!
//! Rules that keep a run repeatable under Tokio's paused clock (notes/v0.3-spec.md 3.4):
//! - time is read and awaited through `tokio::time` only (`clippy.toml` forbids the std clock);
//! - every `select!` is `biased`, in the order stop, durable position, input;
//! - randomness comes from the seed given to the Supervisor;
//! - no threads are started here.
pub mod receiver_actor;
pub mod sink_actor;
mod snapshot;
pub mod supervisor;

use cdc_core::{Measured, Meter, Stage};
use std::{sync::Arc, time::Duration};
use tokio::time::Instant;

/// What every part of a running pipeline is handed: its settings and who counts its work.
#[derive(Clone)]
pub(crate) struct Env {
    pub settings: Settings,
    pub meter: Arc<dyn Meter>,
}

impl Env {
    /// The time now, if the stages are measured (`Settings::stage_times`).
    pub fn begin(&self) -> Option<Instant> {
        self.settings.stage_times.then(Instant::now)
    }

    /// Records the time since `began` for `stage`.
    pub fn end(&self, stage: Stage, began: Option<Instant>) {
        if let Some(began) = began {
            let took = began.elapsed();
            self.meter.record(Measured::Stage { stage, took });
        }
    }
}

/// What a pipeline does when it finds neither a replication slot nor anything in the sink
/// that says it ran before (notes/v0.7-spec.md 3.4).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SnapshotMode {
    /// It asks for a snapshot of every table of the publication, creates the slot and
    /// delivers the rows that are there before it starts the stream.
    Initial,
    /// It creates the slot and delivers the changes from then on.
    Never,
}

/// What the pipeline is given when it is built.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Settings {
    /// The Sink Actor commits at the end of a source transaction once it has handed this
    /// many rows to the sink since the last commit. It also commits when nothing else is
    /// waiting or the rows have waited for 50 ms, so this limit matters only while the
    /// source is faster than the sink. A source transaction is never split: one that is
    /// larger than the limit is one commit. 0 is taken as 1.
    pub batch_rows: usize,
    pub snapshot: SnapshotMode,
    /// How long creating the slot or a snapshot may take. The server waits for every
    /// transaction that is open at that moment, so this is longer than other calls get.
    /// Beyond it the call is given up and tried again.
    pub snapshot_start: Duration,
    /// A batch that has been open this long is committed at the next end of a source
    /// transaction.
    pub batch_age: Duration,
    /// How long one call of the sink may take. A sink that is connected but does not
    /// answer would otherwise stop the pipeline without an error. Starting again can help,
    /// and what the given-up call did or will still do is covered by the contract (S2).
    pub sink_call: Duration,
    /// How long reading the start state and opening both ends may take. A server that
    /// accepts the connection and then says nothing would otherwise stop the pipeline
    /// without an error.
    pub connect: Duration,
    /// The wait before the first restart, doubled for each one that follows,
    pub backoff_min: Duration,
    /// up to this.
    pub backoff_max: Duration,
    /// An idle marker costs the sink one commit, so they are this far apart at least.
    pub idle_interval: Duration,
    /// A Sink Actor that has committed nothing for this long asks the sink whether it is
    /// still the one that may commit: a pipeline whose source is quiet would otherwise
    /// never learn that it was superseded, and keep the slot (notes/v0.8-spec.md 3.4).
    /// Zero: it does not ask.
    pub idle_check: Duration,
    /// The two actors tell the meter how long they waited for the source, for the mailbox
    /// and for the sink (`cdc_core::Stage`, notes/v0.9-spec.md 3.2). Off unless asked for:
    /// it reads the clock a few times for every row.
    pub stage_times: bool,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            batch_rows: 1000,
            snapshot: SnapshotMode::Initial,
            snapshot_start: Duration::from_secs(300),
            batch_age: Duration::from_millis(50),
            sink_call: Duration::from_secs(30),
            connect: Duration::from_secs(10),
            backoff_min: Duration::from_secs(1),
            backoff_max: Duration::from_secs(30),
            idle_interval: Duration::from_secs(10),
            idle_check: Duration::from_secs(10),
            stage_times: false,
        }
    }
}
