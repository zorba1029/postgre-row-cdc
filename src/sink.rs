//! Sink Actor: owns the SQL connection, the open sink transaction and the checkpoint.
//!
//! Mailbox: the bounded `Change` channel. Sends: `Durable` on a watch channel, after each
//! committed sink transaction. Events and checkpoint are stored in one transaction, so the
//! checkpoint never points past what is stored.
use crate::{
    event, lsn, now_ms,
    pgoutput::{Change, Lsn},
    CrashAt, SLOT,
};
use anyhow::{bail, ensure, Context, Result};
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, watch};
use tokio_postgres::{Client, NoTls, Statement};

/// A sink transaction is closed at a source transaction boundary once it holds this many rows,
const BATCH_ROWS: usize = 1000;
/// or has been open this long, or the mailbox is empty.
const BATCH_AGE: Duration = Duration::from_millis(50);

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
    inserted: u64,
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
    opened: Option<Instant>,
    rows: usize,
}

impl Sink {
    fn crash(&self, point: CrashAt) {
        if self.crash_at == Some(point) {
            std::process::exit(86)
        }
    }

    async fn open(&mut self) -> Result<()> {
        if self.opened.is_none() {
            self.db.batch_execute("BEGIN").await?;
            self.opened = Some(Instant::now());
        }
        Ok(())
    }

    /// Stores the checkpoint, commits the sink transaction and reports the new position.
    async fn close(&mut self) -> Result<()> {
        let Some(end) = self.pending.take() else {
            return Ok(());
        };
        let with_events = self.rows > 0;
        self.open().await?;
        self.db
            .execute(&self.checkpoint, &[&SLOT, &lsn(end)])
            .await?;
        if with_events {
            self.crash(CrashAt::MidSink);
        }
        self.db.batch_execute("COMMIT").await?;
        self.opened = None;
        self.rows = 0;
        for source in self.done.drain(..) {
            println!(
                "commit={} events={} inserted={}",
                lsn(source.commit_lsn),
                source.events,
                source.inserted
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
                self.open().await?;
                let source = self.current.as_mut().context("row outside transaction")?;
                let pos = lsn(source.commit_lsn);
                let index = i32::try_from(source.events)?;
                source.inserted += self
                    .db
                    .execute(&self.insert, &[&pos, &index, &i64::from(source.xid), &json])
                    .await?;
                println!(
                    "{} consumer {} commit={pos} #{index} before={} after={}",
                    now_ms(),
                    json["op"].as_str().unwrap_or("?"),
                    json["before"],
                    json["after"]
                );
                source.events += 1;
                self.rows += 1;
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
                let aged = self.opened.is_some_and(|t| t.elapsed() >= BATCH_AGE);
                if mailbox_empty || aged || self.rows >= BATCH_ROWS {
                    self.close().await?;
                }
            }
            Change::Idle { wal_end } => {
                ensure!(self.current.is_none(), "idle marker inside a transaction");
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
    let insert = db
        .prepare(
            "INSERT INTO public.row_events(commit_lsn,event_index,xid,event)
 VALUES ($1::text::pg_lsn,$2,$3,$4) ON CONFLICT (commit_lsn,event_index) DO NOTHING",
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
        opened: None,
        rows: 0,
    };

    while let Some(change) = mailbox.recv().await {
        let empty = mailbox.is_empty();
        sink.handle(change, empty).await?;
    }

    if sink.current.is_some() {
        // The rows of the unfinished source transaction share the sink transaction with
        // completed ones, so the whole sink transaction goes.
        sink.db.batch_execute("ROLLBACK").await?;
    } else {
        sink.close().await?;
    }
    drop(sink);
    match connection.await {
        Ok(Ok(())) => Ok(()),
        Ok(Err(e)) => Err(anyhow::Error::from(e).context("sink connection")),
        Err(e) => bail!("sink connection task: {e}"),
    }
}
