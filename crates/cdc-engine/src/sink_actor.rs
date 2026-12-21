//! Sink Actor: owns the sink and decides when it commits.
//!
//! Mailbox: the bounded `Change` channel. Sends: `Durable` on a watch channel, after each
//! commit of the sink. It gives every row its key `(commit_lsn, index)` and commits only
//! between two source transactions. It leaves out what a snapshot of the table already
//! showed (notes/v0.7-spec.md 3.2).
use anyhow::{ensure, Context, Result};
use cdc_core::{
    lsn, Change, Durable, Error, Lsn, Old, Op, Relation, RowEvent, Sink, Tuple, TxInfo,
};
use std::{
    collections::{HashMap, HashSet},
    future::Future,
    sync::Arc,
    time::Duration,
};
use tokio::{
    sync::{mpsc, watch},
    time::Instant,
};
use tracing::{debug, trace, warn};

/// A batch is committed at a source transaction boundary once it holds as many rows as the
/// settings say, or has been open this long, or the mailbox is empty.
const BATCH_AGE: Duration = Duration::from_millis(50);

/// How long one call of the sink may take. A sink that is connected but does not answer
/// would otherwise stop the pipeline without an error. Starting again can help, and what
/// the given-up call did or will still do is covered by the contract (S2).
pub const SINK_CALL_TIMEOUT: Duration = Duration::from_secs(30);

pub(crate) async fn bounded<T>(
    what: &str,
    call: impl Future<Output = Result<T, Error>>,
) -> Result<T, Error> {
    match tokio::time::timeout(SINK_CALL_TIMEOUT, call).await {
        Ok(result) => result,
        Err(_) => Err(Error::transient(format!(
            "the sink did not answer `{what}` within {} s",
            SINK_CALL_TIMEOUT.as_secs()
        ))),
    }
}

/// The source transaction being received.
struct Current {
    tx: TxInfo,
    commit_lsn: Lsn,
    /// Events received so far, delivered or not: the index of the next one.
    rows: u64,
}

struct SinkActor<K> {
    sink: K,
    durable: watch::Sender<Durable>,
    current: Option<Current>,
    /// Position the next commit will record.
    pending: Option<Lsn>,
    /// When the first row of the open batch arrived.
    since: Option<Instant>,
    /// Rows written since the last commit,
    rows: usize,
    /// and how many of them close the batch at the next transaction boundary.
    batch_rows: usize,
    /// Source transactions completed since the last commit.
    transactions: usize,
    /// For each table whose snapshot is done, the position it was made at: an event of the
    /// table that committed before it is in the snapshot's rows and is not delivered.
    from: HashMap<u32, Lsn>,
    /// Tables without a snapshot that were told about.
    unrecorded: HashSet<u32>,
}

impl<K: Sink> SinkActor<K> {
    /// Commits the open batch and reports the new position.
    async fn close(&mut self) -> Result<()> {
        let Some(end) = self.pending.take() else {
            return Ok(());
        };
        let with_events = self.rows > 0;
        bounded("commit", self.sink.commit(end)).await?;
        debug!(
            checkpoint = %lsn(end),
            rows = self.rows,
            transactions = self.transactions,
            "sink transaction committed"
        );
        self.since = None;
        self.rows = 0;
        self.transactions = 0;
        // A closed watch means the Receiver Actor is gone; the Supervisor handles that.
        let _ = self.durable.send(Durable {
            lsn: end,
            with_events,
        });
        Ok(())
    }

    /// Gives the event its key and hands it to the sink.
    async fn write(
        &mut self,
        relation: Arc<Relation>,
        op: Op,
        old: Old,
        new: Option<Tuple>,
    ) -> Result<()> {
        let current = self.current.as_mut().context("row outside transaction")?;
        // The index counts what is left out too: an event has the same key whether or not
        // others of its transaction are delivered.
        let index = current.rows;
        current.rows += 1;
        match self.from.get(&relation.oid) {
            // A transaction that committed exactly there is not in the snapshot.
            Some(from) if current.commit_lsn < *from => {
                trace!(
                    commit = %lsn(current.commit_lsn),
                    index,
                    relation = relation.oid,
                    "in the snapshot of its table; not delivered"
                );
                return Ok(());
            }
            Some(_) => {}
            None => {
                if !self.from.is_empty() && self.unrecorded.insert(relation.oid) {
                    warn!(
                        table = %format_args!("{}.{}", relation.schema, relation.name),
                        relation = relation.oid,
                        "no snapshot is recorded for this table: its events are delivered, the \
                         rows it held before the stream are not"
                    );
                }
            }
        }
        let event = RowEvent {
            position: current.commit_lsn,
            index,
            tx: Some(current.tx),
            relation,
            op,
            old,
            new,
        };
        bounded("write", self.sink.write(event)).await?;
        self.rows += 1;
        self.since.get_or_insert_with(Instant::now);
        Ok(())
    }

    async fn handle(&mut self, change: Change, mailbox_empty: bool) -> Result<()> {
        match change {
            Change::Begin {
                xid,
                final_lsn,
                commit_time,
            } => {
                ensure!(self.current.is_none(), "BEGIN inside a transaction");
                self.current = Some(Current {
                    tx: TxInfo { xid, commit_time },
                    commit_lsn: final_lsn,
                    rows: 0,
                });
            }
            Change::Row {
                relation,
                op,
                old,
                new,
            } => self.write(relation, op.into(), old, new).await?,
            // One event per table, in the order the server named them.
            Change::Truncate {
                relations,
                cascade,
                restart_identity,
            } => {
                let op = Op::Truncate {
                    cascade,
                    restart_identity,
                };
                for relation in relations {
                    self.write(relation, op, Old::None, None).await?;
                }
            }
            Change::Commit {
                commit_lsn,
                end_lsn,
            } => {
                let current = self.current.take().context("COMMIT without BEGIN")?;
                ensure!(
                    current.commit_lsn == commit_lsn,
                    "COMMIT at {} does not match BEGIN at {}",
                    lsn(commit_lsn),
                    lsn(current.commit_lsn)
                );
                self.transactions += 1;
                self.pending = Some(end_lsn);
                let aged = self.since.is_some_and(|t| t.elapsed() >= BATCH_AGE);
                if mailbox_empty || aged || self.rows >= self.batch_rows {
                    self.close().await?;
                }
            }
            Change::Idle { wal_end } => {
                ensure!(self.current.is_none(), "idle marker inside a transaction");
                debug!(wal_end = %lsn(wal_end), "idle advance");
                // Never move the position backwards within a batch.
                self.pending = Some(self.pending.map_or(wal_end, |p| p.max(wal_end)));
                self.close().await?;
            }
        }
        Ok(())
    }
}

/// Runs until the mailbox is closed. Then commits what ended at a transaction boundary, or
/// discards the batch if a source transaction is unfinished; that part is received again on
/// the next start.
///
/// `from`: for each table whose snapshot is done, the position the snapshot was made at.
pub async fn run<K: Sink>(
    sink: K,
    batch_rows: usize,
    from: HashMap<u32, Lsn>,
    mut mailbox: mpsc::Receiver<Change>,
    durable: watch::Sender<Durable>,
) -> Result<()> {
    let mut me = SinkActor {
        sink,
        durable,
        current: None,
        pending: None,
        since: None,
        rows: 0,
        batch_rows,
        transactions: 0,
        from,
        unrecorded: HashSet::new(),
    };

    while let Some(change) = mailbox.recv().await {
        let empty = mailbox.is_empty();
        me.handle(change, empty).await?;
    }

    if me.current.is_some() {
        // The rows of the unfinished source transaction share the batch with completed
        // ones, so the whole batch goes.
        bounded("discard", me.sink.discard()).await?;
        debug!("mailbox closed inside a transaction; batch discarded");
    } else {
        me.close().await?;
    }
    let SinkActor { sink, durable, .. } = me;
    bounded("close", sink.close()).await?;
    // The Receiver Actor waits for this watch to close before it closes the source.
    drop(durable);
    debug!("sink stopped");
    Ok(())
}
