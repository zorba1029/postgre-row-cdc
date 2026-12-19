//! The interfaces between the pipeline and the outside: where changes come from, where
//! events go, and how both are opened again after a failure. The pipeline (`cdc-engine`)
//! depends on these only; `cdc-testkit` implements them without a database.
use crate::{Change, Error, Lsn, Op, Relation, Tuple};
use std::{future::Future, sync::Arc};

/// What the sink has made durable. Every change at or before `lsn` is stored.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Durable {
    pub lsn: Lsn,
    /// The commit that reached `lsn` stored row events (not only an idle advance).
    pub with_events: bool,
}

/// One row change with its key. `(commit_lsn, index)` is the same every time the source
/// sends the transaction again, so a sink can recognise a repeated event.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RowEvent {
    pub commit_lsn: Lsn,
    /// Position of the row inside its transaction, from 0.
    pub index: u32,
    pub xid: u32,
    pub relation: Arc<Relation>,
    pub op: Op,
    pub before: Option<Tuple>,
    pub after: Option<Tuple>,
}

#[derive(Debug, PartialEq, Eq)]
pub enum SourceEvent {
    Change(Change),
    /// The server's WAL position while it has nothing to send.
    KeepAlive {
        wal_end: Lsn,
    },
}

/// One replication stream. It lives for one run of the pipeline, between two restarts.
pub trait Source: Send + 'static {
    /// The next event, or `None` when the server ended the stream. Transactions arrive in
    /// commit order, each as `Begin`, rows, `Commit`. Must be cancel-safe: the pipeline
    /// drops this future when something else needs attention and calls `next` again.
    fn next(&mut self) -> impl Future<Output = Result<Option<SourceEvent>, Error>> + Send;

    /// Hands over the position the sink has made durable. Does not wait: the implementation
    /// sends it to the server within its own interval. The pipeline calls it once right after
    /// opening, with the position it starts from, and then after every commit of the sink.
    fn report(&mut self, durable: Durable);

    /// Waits until `durable` has reached the server, then closes the stream.
    fn close(self, durable: Durable) -> impl Future<Output = Result<(), Error>> + Send;
}

/// Where events are stored. The pipeline decides when to commit; how many events travel
/// together inside one commit is the implementation's business.
pub trait Sink: Send + 'static {
    /// Takes one event. The implementation may hold it back until `commit`.
    fn write(&mut self, event: RowEvent) -> impl Future<Output = Result<(), Error>> + Send;

    /// Makes everything written so far durable. When it returns, every change that ends at
    /// or before `position` is stored. Called only between two source transactions.
    fn commit(&mut self, position: Lsn) -> impl Future<Output = Result<(), Error>> + Send;

    /// Drops what was written since the last `commit`. A sink that cannot take events back
    /// may keep them: they arrive again with the same key on the next run.
    fn discard(&mut self) -> impl Future<Output = Result<(), Error>> + Send;

    fn close(self) -> impl Future<Output = Result<(), Error>> + Send;
}

/// State of the replication slot, as far as the start check needs it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SlotState {
    /// Position the server regards as confirmed. `None` before the slot was first used.
    pub confirmed: Option<Lsn>,
    /// The server removed WAL the slot still needed.
    pub lost: bool,
}

/// What is read before each run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StartState {
    /// The position the sink recorded; `None` when nothing was stored yet.
    pub checkpoint: Option<Lsn>,
    /// `None` when the slot does not exist.
    pub slot: Option<SlotState>,
    /// End of the server's WAL right now.
    pub wal_end: Lsn,
}

/// Opens the source and the sink, once per run.
pub trait Connector {
    type Source: Source;
    type Sink: Sink;

    fn inspect(&mut self) -> impl Future<Output = Result<StartState, Error>> + Send;

    /// `start` is where the source starts sending; 0 means the slot's own position.
    fn open(
        &mut self,
        start: Lsn,
    ) -> impl Future<Output = Result<(Self::Source, Self::Sink), Error>> + Send;
}
