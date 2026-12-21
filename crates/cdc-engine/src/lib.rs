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

use std::time::Duration;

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
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            batch_rows: 1000,
            snapshot: SnapshotMode::Initial,
            snapshot_start: Duration::from_secs(300),
        }
    }
}
