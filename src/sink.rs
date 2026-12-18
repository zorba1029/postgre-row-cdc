//! Sink Actor: owns the SQL connection, the open sink transaction and the checkpoint.
//!
//! Mailbox: the bounded `Change` channel. Sends: `Durable` on a watch channel, after each
//! committed sink transaction. Events and checkpoint are stored in one transaction, so the
//! checkpoint never points past what is stored. Rows are sent in multi-row INSERTs: one
//! round trip per row limited the Sink to about 10,000 rows/s (notes/measurement.md).
use crate::{
    event, lsn,
    pgoutput::{Change, Lsn},
    CrashAt, SLOT,
};
use anyhow::{bail, ensure, Context, Result};
use serde_json::Value;
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, watch};
use tokio_postgres::{Client, NoTls, Statement};
use tracing::{debug, info, trace, warn};

/// A sink transaction is closed at a source transaction boundary once it holds this many rows,
const BATCH_ROWS: usize = 1000;
/// or has been open this long, or the mailbox is empty.
const BATCH_AGE: Duration = Duration::from_millis(50);
/// Rows held in memory before they are sent as one INSERT.
const INSERT_ROWS: usize = 500;

/// What the Sink has made durable. Every change at or before `lsn` is stored.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Durable {
    pub lsn: Lsn,
    /// The sink transaction that reached `lsn` stored row events (not only an idle advance).
    pub with_events: bool,
}

/// One source transaction inside the open sink transaction.
struct Source {
    xid: u32,
    commit_lsn: Lsn,
    events: usize,
    inserted: i64,
}

/// Rows received but not yet sent, one column per vector as the INSERT takes them.
#[derive(Default)]
struct Buffer {
    commit_lsn: Vec<String>,
    index: Vec<i32>,
    xid: Vec<i64>,
    event: Vec<Value>,
}

struct Sink {
    db: Client,
    insert: Statement,
    checkpoint: Statement,
    durable: watch::Sender<Durable>,
    crash_at: Option<CrashAt>,
    /// The source transaction being received, if any.
    current: Option<Source>,
    /// Source transactions completed in the open sink transaction.
    done: Vec<Source>,
    /// Checkpoint the open sink transaction will store.
    pending: Option<Lsn>,
    /// When the first row of the open batch arrived.
    since: Option<Instant>,
    /// The sink transaction has been started on the server.
    begun: bool,
    /// Rows received for the open sink transaction, sent or not.
    rows: usize,
    buffer: Buffer,
}

impl Sink {
    fn crash(&self, point: CrashAt) {
        if self.crash_at == Some(point) {
            warn!(?point, "crash injected; exiting with code 86");
            std::process::exit(86)
        }
    }

    async fn open(&mut self) -> Result<()> {
        if !self.begun {
            self.db.batch_execute("BEGIN").await?;
            trace!("sink transaction opened");
            self.begun = true;
        }
        Ok(())
    }

    /// Sends the buffered rows and credits each source transaction with what was new.
    async fn flush(&mut self) -> Result<()> {
        if self.buffer.event.is_empty() {
            return Ok(());
        }
        self.open().await?;
        let b = std::mem::take(&mut self.buffer);
        let stored = self
            .db
            .query(&self.insert, &[&b.commit_lsn, &b.index, &b.xid, &b.event])
            .await?;
        for row in stored {
            let (at, count): (i64, i64) = (row.try_get(0)?, row.try_get(1)?);
            let source = self
                .done
                .iter_mut()
                .chain(self.current.as_mut())
                .find(|s| i64::try_from(s.commit_lsn).is_ok_and(|l| l == at))
                .context("stored a row of an unknown transaction")?;
            source.inserted += count;
        }
        debug!(rows = b.event.len(), "rows sent");
        for ((pos, index), json) in b.commit_lsn.iter().zip(&b.index).zip(&b.event) {
            info!(
                op = %json["op"].as_str().unwrap_or("?"),
                commit = %pos,
                index,
                before = %json["before"],
                after = %json["after"],
                "event"
            );
        }
        Ok(())
    }

    /// Stores the checkpoint, commits the sink transaction and reports the new position.
    async fn close(&mut self) -> Result<()> {
        let Some(end) = self.pending.take() else {
            return Ok(());
        };
        let (with_events, rows) = (self.rows > 0, self.rows);
        self.flush().await?;
        self.open().await?;
        self.db
            .execute(&self.checkpoint, &[&SLOT, &lsn(end)])
            .await?;
        if with_events {
            self.crash(CrashAt::MidSink);
        }
        self.db.batch_execute("COMMIT").await?;
        self.begun = false;
        self.since = None;
        self.rows = 0;
        debug!(
            checkpoint = %lsn(end),
            rows,
            transactions = self.done.len(),
            "sink transaction committed"
        );
        for source in self.done.drain(..) {
            info!(
                commit = %lsn(source.commit_lsn),
                xid = source.xid,
                events = source.events,
                inserted = source.inserted,
                "stored"
            );
        }
        if with_events {
            self.crash(CrashAt::AfterSink);
        }
        // A closed watch means the Receiver is gone; the Supervisor handles that.
        let _ = self.durable.send(Durable {
            lsn: end,
            with_events,
        });
        Ok(())
    }

    async fn handle(&mut self, change: Change, mailbox_empty: bool) -> Result<()> {
        match change {
            Change::Begin { xid, final_lsn } => {
                ensure!(self.current.is_none(), "BEGIN inside a transaction");
                self.current = Some(Source {
                    xid,
                    commit_lsn: final_lsn,
                    events: 0,
                    inserted: 0,
                });
            }
            Change::Row {
                relation,
                op,
                before,
                after,
            } => {
                let json = event::to_json(&relation, op, before.as_ref(), after.as_ref())?;
                self.crash(CrashAt::BeforeSink);
                let source = self.current.as_mut().context("row outside transaction")?;
                self.buffer.commit_lsn.push(lsn(source.commit_lsn));
                self.buffer.index.push(i32::try_from(source.events)?);
                self.buffer.xid.push(i64::from(source.xid));
                self.buffer.event.push(json);
                source.events += 1;
                self.rows += 1;
                self.since.get_or_insert_with(Instant::now);
                if self.buffer.event.len() >= INSERT_ROWS {
                    self.flush().await?;
                }
            }
            Change::Commit {
                commit_lsn,
                end_lsn,
            } => {
                let source = self.current.take().context("COMMIT without BEGIN")?;
                ensure!(
                    source.commit_lsn == commit_lsn,
                    "COMMIT at {} does not match BEGIN at {}",
                    lsn(commit_lsn),
                    lsn(source.commit_lsn)
                );
                self.done.push(source);
                self.pending = Some(end_lsn);
                let aged = self.since.is_some_and(|t| t.elapsed() >= BATCH_AGE);
                if mailbox_empty || aged || self.rows >= BATCH_ROWS {
                    self.close().await?;
                }
            }
            Change::Idle { wal_end } => {
                ensure!(self.current.is_none(), "idle marker inside a transaction");
                debug!(wal_end = %lsn(wal_end), "idle advance");
                // Never move the checkpoint backwards within a sink transaction.
                self.pending = Some(self.pending.map_or(wal_end, |p| p.max(wal_end)));
                self.close().await?;
            }
        }
        Ok(())
    }
}

/// Runs until the mailbox is closed. Then stores what ended at a transaction boundary and
/// rolls back an unfinished source transaction; that part is received again on the next start.
pub async fn run(
    url: String,
    mut mailbox: mpsc::Receiver<Change>,
    durable: watch::Sender<Durable>,
    crash_at: Option<CrashAt>,
) -> Result<()> {
    let mut config: tokio_postgres::Config = url.parse()?;
    config.application_name("pg-row-cdc-sink");
    let (db, connection) = config.connect(NoTls).await?;
    let connection = tokio::spawn(connection);
    debug!("sink connected");
    let insert = db
        .prepare(
            "WITH stored AS (
 INSERT INTO public.row_events(commit_lsn,event_index,xid,event)
 SELECT * FROM unnest($1::text[]::pg_lsn[],$2::int4[],$3::int8[],$4::jsonb[])
 ON CONFLICT (commit_lsn,event_index) DO NOTHING RETURNING commit_lsn)
 SELECT (commit_lsn - '0/0')::int8, count(*) FROM stored GROUP BY 1",
        )
        .await?;
    let checkpoint = db
        .prepare(
            "INSERT INTO public.row_checkpoint VALUES ($1,$2::text::pg_lsn)
 ON CONFLICT(slot_name) DO UPDATE SET end_lsn=greatest(row_checkpoint.end_lsn,excluded.end_lsn)",
        )
        .await?;
    let mut sink = Sink {
        db,
        insert,
        checkpoint,
        durable,
        crash_at,
        current: None,
        done: vec![],
        pending: None,
        since: None,
        begun: false,
        rows: 0,
        buffer: Buffer::default(),
    };

    while let Some(change) = mailbox.recv().await {
        let empty = mailbox.is_empty();
        sink.handle(change, empty).await?;
    }

    if sink.current.is_some() {
        // The rows of the unfinished source transaction share the sink transaction with
        // completed ones, so the whole sink transaction goes.
        if sink.begun {
            sink.db.batch_execute("ROLLBACK").await?;
        }
        debug!("mailbox closed inside a transaction; rolled back");
    } else {
        sink.close().await?;
    }
    drop(sink);
    debug!("sink stopped");
    match connection.await {
        Ok(Ok(())) => Ok(()),
        Ok(Err(e)) => Err(anyhow::Error::from(e).context("sink connection")),
        Err(e) => bail!("sink connection task: {e}"),
    }
}
