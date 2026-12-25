//! What the pipeline tells about its own work, for whoever counts it (notes/v0.8-spec.md
//! 3.2). The pipeline knows no metrics library and no wall clock: it says what happened and
//! how long it took by its own clock, and the implementation keeps the sums.
use crate::Lsn;
use std::time::Duration;

/// What the pipeline is doing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Phase {
    /// Reading the start state, opening the source and the sink.
    Starting,
    /// Creating the slot or reading tables, before the stream.
    Snapshot,
    /// Both actors run.
    Streaming,
    /// A run ended with an error that may pass; the next one starts after a wait.
    Waiting,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Measured {
    Phase(Phase),
    /// A row change (or the TRUNCATE of one table) was received from the source.
    Row,
    /// A source transaction was received to its end; when it committed on the source (its
    /// clock, microseconds since 1970).
    Transaction {
        commit_time: i64,
    },
    /// The Receiver Actor waited this long for room in the Sink Actor's mailbox.
    Waited(Duration),
    /// The source said where its WAL ends, or sent a transaction that ends there.
    WalEnd(Lsn),
    /// The sink made a batch durable.
    Committed {
        /// Events handed to the sink since the commit before,
        rows: u64,
        /// source transactions that ended in it,
        transactions: u64,
        /// how long the commit took,
        took: Duration,
        /// the position it recorded,
        end: Lsn,
        /// and when the last of its transactions committed on the source (its clock,
        /// microseconds since 1970). `None`: the batch held no transaction (an idle advance).
        commit_time: Option<i64>,
    },
    /// A chunk of a table's snapshot was stored.
    Chunk {
        table: u32,
        rows: u64,
        took: Duration,
    },
    /// The snapshot of a table is complete.
    TableDone {
        table: u32,
    },
    /// A run of the pipeline failed and is tried again: which attempt in a row.
    Restart {
        attempt: u32,
    },
}

pub trait Meter: Send + Sync + 'static {
    fn record(&self, measured: Measured);
}

/// For a pipeline nobody measures.
#[derive(Debug, Clone, Copy, Default)]
pub struct NoMeter;

impl Meter for NoMeter {
    fn record(&self, _: Measured) {}
}
