//! The interfaces between the pipeline and the outside: where changes come from, where
//! events go, and how both are opened again after a failure. The pipeline (`cdc-engine`)
//! depends on these only; `cdc-testkit` implements them without a database.
use crate::{
    Advance, Change, Error, Lsn, Old, Op, Relation, Snapshot, TableProgress, Tuple, TxInfo,
};
use std::{fmt, future::Future, sync::Arc, time::Duration};

/// What the sink has made durable. Every change at or before `lsn` is stored.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Durable {
    pub lsn: Lsn,
    /// The commit that reached `lsn` stored row events (not only an idle advance).
    pub with_events: bool,
}

/// One event with its key. `(position, index)` is the same every time the source sends the
/// transaction again, so a sink can recognise a repeated event.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RowEvent {
    /// Of an event from the stream: the LSN of its transaction's commit record. Of an event
    /// of a snapshot: [`crate::snapshot_position`] of the position the snapshot was made at.
    pub position: Lsn,
    /// Of an event from the stream: its place inside its transaction, from 0. Of an event
    /// of a snapshot: a serial number over all events of that snapshot, from
    /// [`crate::SNAPSHOT_INDEX`], in the order they were written.
    pub index: u64,
    /// Where the change itself is in the source's WAL. Not part of the key. Of an event of
    /// a snapshot: the position the snapshot was made at.
    pub lsn: Lsn,
    /// The source transaction. Every event from the stream has one; `None` is for the
    /// events of a snapshot.
    pub tx: Option<TxInfo>,
    pub relation: Arc<Relation>,
    pub op: Op,
    pub old: Old,
    pub new: Option<Tuple>,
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

    /// The longest a healthy stream leaves `next` waiting, or `None` if it cannot say.
    /// A source with nothing to send is silent, so silence alone is no fault: the
    /// implementation names a time within which its server must have sent something, a
    /// keepalive at least. The pipeline counts only the time it spends waiting in `next`,
    /// not the time it does not read because the sink is slow; after the limit it treats
    /// the connection as dead and starts again.
    fn silence_limit(&self) -> Option<Duration>;
}

/// Where events are stored. The pipeline decides when to commit; how many events travel
/// together inside one commit is the implementation's business.
///
/// Two implementations stand behind this wording (notes/v0.6-spec.md 3.12): a database that
/// stores events and position in one transaction and ignores a repeated key, and Kafka,
/// which stores both in one transaction and keeps whatever is written. Neither needed
/// another method. What they share beyond the methods is in this crate: who may open a
/// sink ([`crate::Claim`]) and how schema versions are numbered ([`crate::Versions`]).
///
/// The contract (notes/v0.4-spec.md 3.2), written for a sink that cannot store events and
/// position in one transaction:
///
/// - S1. When `commit(p)` returns `Ok`, every event written since the last commit and the
///   position `p` are durable.
/// - S2. When `commit` fails or its future is dropped, any front part of those events may
///   have been stored, and the position may or may not have been. This includes a call that
///   completes on the server after the pipeline has given it up.
/// - S3. The stored position is recorded only after every event at or before it is stored,
///   and it never moves back.
/// - S4. An event that arrives again with the same key `(commit_lsn, index)` either changes
///   nothing or can be recognised by a consumer through that key. A sink that stores events
///   and position together and cannot ignore a repeated key leaves out by itself what it
///   has stored: see [`Connector::open`].
/// - S5. Before a run the sink's state can be read: [`SinkState`], through
///   [`Connector::inspect`].
/// - S6. One writer. [`Connector::open`] makes the sink it returns the only one that may
///   commit: nothing a sink opened earlier writes is committed any more. A pipeline whose
///   sink was superseded ends, and does not take the sink back by opening it again. Its
///   `commit` fails with an error that is not transient; where the store cannot say at that
///   moment why a commit failed, the connector finds out before the sink is opened again
///   and fails then, not transiently.
///
/// S6 was worded more strictly before the experiment with Kafka
/// (notes/kafka-contract-report.md): there the broker stops the older writer reliably, but
/// what it tells that writer depends on the moment and can look like a passing failure,
/// and it reports a transaction that was open for too long in the words of a takeover.
///
/// A sink that returned an error from `write` or `commit` is not used again: what it held
/// may be gone, and a later `commit` could store a position without the events before it.
/// The engine drops it and opens another one from the checkpoint.
pub trait Sink: Send + 'static {
    /// Takes one event. The implementation may hold it back until `commit`.
    fn write(&mut self, event: RowEvent) -> impl Future<Output = Result<(), Error>> + Send;

    /// Makes everything written so far durable (S1). Called only between two source
    /// transactions. Fails when another sink was opened since (S6).
    fn commit(&mut self, position: Lsn) -> impl Future<Output = Result<(), Error>> + Send;

    /// Drops what was written since the last `commit`. A sink that cannot take events back
    /// may keep them: they arrive again with the same key on the next run (S4).
    fn discard(&mut self) -> impl Future<Output = Result<(), Error>> + Send;

    /// Makes everything written so far durable together with a change of the record of
    /// snapshots (notes/v0.7-spec.md 3.7): both or neither, with what S1, S2 and S6 say of
    /// `commit`. The position does not move. The change follows [`crate::advance`].
    ///
    /// Only the events of a snapshot are stored this way, and their keys are not those of a
    /// repeated delivery: rows that are read again get the numbers of the first time only
    /// when nothing of the first time was stored. A sink that cannot store events and
    /// record in one transaction therefore cannot take a snapshot, and refuses, which is
    /// what this default does.
    fn advance(&mut self, advance: Advance) -> impl Future<Output = Result<(), Error>> + Send {
        async move {
            Err(Error::fatal(format!(
                "this sink cannot store the progress of a snapshot ({advance:?})"
            )))
        }
    }

    /// Whether this sink is still the one that may commit (S6), asked while there is
    /// nothing to commit: a pipeline whose source is quiet learns here that another one
    /// opened the sink, for instance to ask for a snapshot (notes/v0.8-spec.md 3.4). It
    /// fails as `commit` would. Nothing is written. A sink that cannot say answers `Ok`.
    fn check(&mut self) -> impl Future<Output = Result<(), Error>> + Send {
        async { Ok(()) }
    }

    fn close(self) -> impl Future<Output = Result<(), Error>> + Send;
}

/// State of the replication slot, as far as the start check needs it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SlotState {
    /// Position the server regards as confirmed. `None` before the slot was first used.
    pub confirmed: Option<Lsn>,
    /// The server removed WAL the slot still needed.
    pub lost: bool,
    /// A connection is reading the slot: the server process that serves it.
    pub active_pid: Option<u32>,
}

/// Which source a stream of changes comes from. The pipeline only compares two of them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SourceId(String);

impl SourceId {
    /// `system` identifies the server's data, `database` the database in it.
    pub fn new(system: &str, database: &str) -> Self {
        Self(format!("{system}/{database}"))
    }
}

impl fmt::Display for SourceId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// What the sink says about itself before a run (S5).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SinkState {
    /// Nothing says that this sink was ever set up for a source: it is new, or it was lost
    /// and replaced.
    Uninitialised,
    Initialised {
        /// The source this sink was set up for,
        source: SourceId,
        /// and the timeline that source was on.
        timeline: u32,
        /// Every change that ends at or before it is stored. 0: the sink has not recorded
        /// a position yet.
        checkpoint: Lsn,
        /// The record of snapshots, one entry for each table a snapshot was ever asked
        /// for. A table without one is delivered from the start of the stream.
        snapshots: Vec<TableProgress>,
    },
}

/// What is read before each run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StartState {
    /// The source that is about to be read,
    pub source: SourceId,
    /// and the timeline it is on. It changes when a standby is promoted or the server is
    /// restored to a point in time: positions of the old timeline mean nothing on the new one.
    pub timeline: u32,
    /// `None` when the slot does not exist.
    pub slot: Option<SlotState>,
    /// End of the server's WAL right now.
    pub wal_end: Lsn,
    pub sink: SinkState,
}

/// What [`Connector::open_snapshot`] opens.
pub struct Opened<P, K> {
    pub snapshot: P,
    pub sink: K,
    /// The record of snapshots as the sink holds it now that it is the only writer.
    pub tables: Vec<TableProgress>,
}

/// Opens the source and the sink, once per run. One connector serves every run of a process,
/// so it can remember what it opened before.
pub trait Connector {
    type Source: Source;
    type Sink: Sink;
    /// [`crate::NoSnapshot`] for a connector that cannot take one.
    type Snapshot: Snapshot;

    /// Reads the state the start check works on. May already fail, not transiently, when
    /// the sink this connector opened before was superseded (S6); `open` decides.
    fn inspect(&mut self) -> impl Future<Output = Result<StartState, Error>> + Send;

    /// `start` is where the source starts sending; 0 means the slot's own position.
    /// The sink it returns is from now on the only one that may commit (S6).
    ///
    /// A connector that opened the sink before opens it again only while that sink is still
    /// the newest: comparing and opening are one step, or the comparison comes after no
    /// other writer can commit any more. Otherwise it fails, not transiently (S6). The
    /// first `open` of a process has nothing to compare: a new process is the newest.
    ///
    /// The pipeline gives up an `open` that takes too long, and an answer can be lost: the
    /// sink may have been opened without the connector learning it. The connector must
    /// recognise that opening as its own the next time, for example by a name it chose
    /// before the call, and must not take it for another pipeline's. [`crate::Claim`] is
    /// this rule and the one before.
    ///
    /// `start` comes from an `inspect` made while another writer could still move the
    /// sink's position: an older pipeline, or a commit this pipeline stopped waiting for
    /// (S2). A sink that drops repeated events by their key does not care. Any other sink
    /// compares its position with `start` once it is the only writer, and fails transiently
    /// when it moved; the next run then starts from the position that is true. It also
    /// writes no event of a transaction that ended at or before the position it opened
    /// with. Either of the two keeps an event from being stored twice; a sink that does
    /// neither stores one twice, which the simulation shows (`cdc-testkit`).
    fn open(
        &mut self,
        start: Lsn,
    ) -> impl Future<Output = Result<(Self::Source, Self::Sink), Error>> + Send;

    /// Opens the sink and what reads the tables, for the part of a run that comes before
    /// the stream: creating the slot and taking snapshots. What `open` says about the sink
    /// holds here too. The pipeline works on the record of snapshots that comes with them,
    /// read once the sink is the only writer, and not on the one `inspect` read: a commit
    /// that was given up may have changed that since (S2), and rows would be stored twice
    /// or under numbers that are taken (the simulation of `cdc-testkit` shows both).
    fn open_snapshot(
        &mut self,
    ) -> impl Future<Output = Result<Opened<Self::Snapshot, Self::Sink>, Error>> + Send {
        async { Err(Error::fatal("this connector cannot take a snapshot")) }
    }
}
