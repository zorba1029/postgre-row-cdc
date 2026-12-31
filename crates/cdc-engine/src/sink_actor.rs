//! Sink Actor: owns the sink and decides when it commits.
//!
//! Mailbox: the bounded `Change` channel. Sends: `Durable` on a watch channel, after each
//! commit of the sink. It gives every row its key `(commit_lsn, index)` and commits only
//! between two source transactions. It leaves out what a snapshot of the table already
//! showed (notes/v0.7-spec.md 3.2).
use crate::Env;
use anyhow::{ensure, Context, Result};
use cdc_core::{
    lsn, Change, Durable, Error, Lsn, Measured, Old, Op, Relation, RowEvent, Sink, Tuple, TxInfo,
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

/// A call of the sink, given up after `limit` (`Settings::sink_call`).
pub(crate) async fn bounded<T>(
    limit: Duration,
    what: &str,
    call: impl Future<Output = Result<T, Error>>,
) -> Result<T, Error> {
    match tokio::time::timeout(limit, call).await {
        Ok(result) => result,
        Err(_) => Err(Error::transient(format!(
            "the sink did not answer `{what}` within {} s",
            limit.as_secs()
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
    /// and how many of them close the batch at the next transaction boundary
    /// (`Settings::batch_rows`), with the other limits.
    env: Env,
    /// When the last of the transactions of the open batch committed on the source.
    commit_time: Option<i64>,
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
        let (began, stage) = (Instant::now(), self.env.begin());
        bounded(self.env.settings.sink_call, "commit", self.sink.commit(end)).await?;
        self.env.end(cdc_core::Stage::Commit, stage);
        self.env.meter.record(Measured::Committed {
            rows: self.rows as u64,
            transactions: self.transactions as u64,
            took: began.elapsed(),
            end,
            commit_time: self.commit_time.take(),
        });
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
        at: Lsn,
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
            lsn: at,
            tx: Some(current.tx),
            relation,
            op,
            old,
            new,
        };
        let began = self.env.begin();
        bounded(self.env.settings.sink_call, "write", self.sink.write(event)).await?;
        self.env.end(cdc_core::Stage::Write, began);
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
                lsn: at,
                relation,
                op,
                old,
                new,
            } => self.write(at, relation, op.into(), old, new).await?,
            // One event per table, in the order the server named them.
            Change::Truncate {
                lsn: at,
                relations,
                cascade,
                restart_identity,
            } => {
                let op = Op::Truncate {
                    cascade,
                    restart_identity,
                };
                for relation in relations {
                    self.write(at, relation, op, Old::None, None).await?;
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
                self.commit_time = Some(current.tx.commit_time);
                self.pending = Some(end_lsn);
                let settings = &self.env.settings;
                let aged = self
                    .since
                    .is_some_and(|t| t.elapsed() >= settings.batch_age);
                if mailbox_empty || aged || self.rows >= settings.batch_rows {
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
pub(crate) async fn run<K: Sink>(
    sink: K,
    env: Env,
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
        env,
        commit_time: None,
        transactions: 0,
        from,
        unrecorded: HashSet::new(),
    };

    let (call, idle_check) = (me.env.settings.sink_call, me.env.settings.idle_check);
    // When the sink was last asked something that would have failed had it been taken.
    let mut asked = Instant::now();
    loop {
        let began = me.env.begin();
        let change = tokio::select! {
            biased;
            change = mailbox.recv() => {
                me.env.end(cdc_core::Stage::Mailbox, began);
                change
            }
            // Only between batches: inside one, the next commit says it.
            _ = tokio::time::sleep_until(asked + idle_check),
                if !idle_check.is_zero() && me.pending.is_none() && me.rows == 0 =>
            {
                bounded(call, "check", me.sink.check()).await?;
                trace!("the sink is still this pipeline's");
                asked = Instant::now();
                continue;
            }
        };
        let Some(change) = change else { break };
        let empty = mailbox.is_empty();
        me.handle(change, empty).await?;
        if me.pending.is_none() && me.rows == 0 {
            asked = Instant::now();
        }
    }

    if me.current.is_some() {
        // The rows of the unfinished source transaction share the batch with completed
        // ones, so the whole batch goes.
        bounded(call, "discard", me.sink.discard()).await?;
        debug!("mailbox closed inside a transaction; batch discarded");
    } else {
        me.close().await?;
    }
    let SinkActor {
        sink, durable, env, ..
    } = me;
    let began = env.begin();
    bounded(call, "close", sink.close()).await?;
    env.end(cdc_core::Stage::Shut, began);
    // The Receiver Actor waits for this watch to close before it closes the source.
    drop(durable);
    debug!("sink stopped");
    Ok(())
}
