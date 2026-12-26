//! What the pipeline tells about its own work, for whoever counts it (notes/v0.8-spec.md
//! 3.2). The pipeline knows no metrics library and no wall clock: it says what happened and
//! how long it took by its own clock, and the implementation keeps the sums.
use crate::Lsn;
use std::sync::Arc;
use std::time::{Duration, Instant};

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

/// A part of the pipeline's work whose time is summed when the pipeline is asked to
/// (notes/v0.9-spec.md 3.2). The first eight are measured by the pipeline's two actors and
/// make up their time: an actor is in one of its own at any moment, apart from its
/// bookkeeping (the receiver also waits for room in the mailbox, `Measured::Waited`). The
/// others are measured inside the source or the sink, and each is a part of the one named.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Stage {
    /// The receiver waited for the source's next message, the time the source took to
    /// make a change of it included. While reading tables: for the next piece of a snapshot.
    Source,
    /// The Sink Actor waited for the next change in its mailbox.
    Mailbox,
    /// The Sink Actor waited for the sink to take an event.
    Write,
    /// The Sink Actor waited for a commit of the sink.
    Commit,
    /// The receiver has stopped reading and waited for the Sink Actor to store what it
    /// was given.
    Drain,
    /// The receiver closed the source: the last position is reported to the server, which
    /// the client does at its own interval, and the connection is ended.
    Close,
    /// Before tables are read: the sink was opened for a snapshot, the slot created, the
    /// snapshot taken.
    Prepare,
    /// The sink was closed (and, after tables were read, the connections of the snapshot).
    Shut,
    /// Part of `Source`: a message of the source was made a change.
    Decode,
    /// Part of `Write`: an event was made the record the sink stores.
    Encode,
    /// Part of `Write` and of `Commit`: the sink handed records to its store and waited
    /// until the store had them.
    Exchange,
    /// Part of `Commit`: the store made the transaction durable.
    Finish,
}

impl Stage {
    pub const ALL: [Self; 12] = [
        Self::Source,
        Self::Mailbox,
        Self::Write,
        Self::Commit,
        Self::Drain,
        Self::Close,
        Self::Prepare,
        Self::Shut,
        Self::Decode,
        Self::Encode,
        Self::Exchange,
        Self::Finish,
    ];

    pub fn name(self) -> &'static str {
        match self {
            Self::Source => "source",
            Self::Mailbox => "mailbox",
            Self::Write => "write",
            Self::Commit => "commit",
            Self::Drain => "drain",
            Self::Close => "close",
            Self::Prepare => "prepare",
            Self::Shut => "shut",
            Self::Decode => "decode",
            Self::Encode => "encode",
            Self::Exchange => "exchange",
            Self::Finish => "finish",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Measured {
    Phase(Phase),
    /// Time spent in a stage, when stages are measured.
    Stage {
        stage: Stage,
        took: Duration,
    },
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

/// For a source or a sink: the times of its stages, by the machine's clock, if anybody
/// asked for them. A source and a sink are not the pipeline's logic and may read that
/// clock; an in-memory one measures nothing.
#[derive(Clone, Default)]
pub struct Stages(Option<Arc<dyn Meter>>);

impl Stages {
    pub fn to(meter: Arc<dyn Meter>) -> Self {
        Self(Some(meter))
    }

    /// The time now, if stages are measured.
    pub fn begin(&self) -> Option<Instant> {
        self.0.as_ref().map(|_| Instant::now())
    }

    /// Records the time since `began` for `stage`.
    pub fn end(&self, stage: Stage, began: Option<Instant>) {
        if let (Some(meter), Some(began)) = (&self.0, began) {
            meter.record(Measured::Stage {
                stage,
                took: began.elapsed(),
            });
        }
    }
}
