//! The PostgreSQL sink: owns the SQL connection, the open sink transaction and the checkpoint.
//!
//! Events and checkpoint are stored in one transaction, so the checkpoint never points past
//! what is stored. Rows are sent in multi-row INSERTs: one round trip per row limited the
//! sink to about 10,000 rows/s (notes/measurement.md).
use crate::event;
use anyhow::{bail, Context, Result};
use cdc_core::{lsn, parse_lsn, Error, Lsn, Point, Probe, RowEvent, Sink, SLOT};
use serde_json::Value;
use std::sync::Arc;
use tokio::task::JoinHandle;
use tokio_postgres::{Client, NoTls, Statement};
use tracing::{debug, info, trace};

/// Rows held in memory before they are sent as one INSERT.
const INSERT_ROWS: usize = 500;

/// Connection-level SQLSTATEs: connection exceptions (class 08), server shutting down or
/// starting, too many connections.
fn transient_state(code: &str) -> bool {
    code.starts_with("08") || matches!(code, "57P01" | "57P02" | "57P03" | "53300")
}

fn classify(error: anyhow::Error) -> Error {
    let transient = error.chain().any(|cause| {
        if let Some(e) = cause.downcast_ref::<tokio_postgres::Error>() {
            return match e.code() {
                Some(state) => transient_state(state.code()),
                None => e.is_closed(),
            };
        }
        cause.downcast_ref::<std::io::Error>().is_some()
    });
    if transient {
        Error::transient(error)
    } else {
        Error::fatal(error)
    }
}

/// SQL connection for the start check.
pub async fn connect(url: &str) -> Result<Client, Error> {
    let opened = async {
        let mut config: tokio_postgres::Config = url.parse()?;
        config.application_name("pg-row-cdc-sink-control");
        let (db, connection) = config.connect(NoTls).await?;
        tokio::spawn(connection);
        Ok(db)
    };
    opened.await.map_err(classify)
}

/// The position the sink recorded: every transaction ending at or before it is stored.
/// `None` when nothing was stored yet.
pub async fn checkpoint(db: &Client) -> Result<Option<Lsn>, Error> {
    let read = async {
        let row = db
            .query_opt(
                "SELECT end_lsn::text FROM public.row_checkpoint WHERE slot_name=$1",
                &[&SLOT],
            )
            .await?;
        row.map(|row| {
            let text: &str = row.get(0);
            parse_lsn(text).with_context(|| format!("checkpoint: {text}"))
        })
        .transpose()
    };
    read.await.map_err(classify)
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

pub struct PgSink {
    db: Client,
    connection: JoinHandle<Result<(), tokio_postgres::Error>>,
    insert: Statement,
    checkpoint: Statement,
    probe: Arc<dyn Probe>,
    /// Source transactions with rows in the open sink transaction, in arrival order.
    sources: Vec<Source>,
    /// The sink transaction has been started on the server.
    begun: bool,
    buffer: Buffer,
}

impl PgSink {
    pub async fn connect(url: &str, probe: Arc<dyn Probe>) -> Result<Self, Error> {
        Self::start(url, probe).await.map_err(classify)
    }

    async fn start(url: &str, probe: Arc<dyn Probe>) -> Result<Self> {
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
        Ok(Self {
            db,
            connection,
            insert,
            checkpoint,
            probe,
            sources: vec![],
            begun: false,
            buffer: Buffer::default(),
        })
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
                .sources
                .iter_mut()
                .find(|s| i64::try_from(s.commit_lsn).is_ok_and(|l| l == at))
                .context("stored a row of an unknown transaction")?;
            source.inserted += count;
        }
        debug!(rows = b.event.len(), "rows sent");
        for ((pos, index), json) in b.commit_lsn.iter().zip(&b.index).zip(&b.event) {
            // One line per row: for following single rows by eye, not for normal runs.
            debug!(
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

    async fn take(&mut self, row: RowEvent) -> Result<()> {
        let json = event::to_json(
            &row.relation,
            row.op,
            row.before.as_ref(),
            row.after.as_ref(),
        )?;
        self.probe.reached(Point::BeforeSink);
        if self
            .sources
            .last()
            .is_none_or(|s| s.commit_lsn != row.commit_lsn)
        {
            self.sources.push(Source {
                xid: row.xid,
                commit_lsn: row.commit_lsn,
                events: 0,
                inserted: 0,
            });
        }
        if let Some(source) = self.sources.last_mut() {
            source.events += 1;
        }
        self.buffer.commit_lsn.push(lsn(row.commit_lsn));
        self.buffer.index.push(i32::try_from(row.index)?);
        self.buffer.xid.push(i64::from(row.xid));
        self.buffer.event.push(json);
        if self.buffer.event.len() >= INSERT_ROWS {
            self.flush().await?;
        }
        Ok(())
    }

    /// Stores the checkpoint and commits the sink transaction.
    async fn store(&mut self, position: Lsn) -> Result<()> {
        let with_events = !self.sources.is_empty();
        self.flush().await?;
        self.open().await?;
        self.db
            .execute(&self.checkpoint, &[&SLOT, &lsn(position)])
            .await?;
        if with_events {
            self.probe.reached(Point::MidSink);
        }
        self.db.batch_execute("COMMIT").await?;
        self.begun = false;
        for source in self.sources.drain(..) {
            info!(
                commit = %lsn(source.commit_lsn),
                xid = source.xid,
                events = source.events,
                inserted = source.inserted,
                "stored"
            );
        }
        if with_events {
            self.probe.reached(Point::AfterSink);
        }
        Ok(())
    }

    async fn roll_back(&mut self) -> Result<()> {
        self.buffer = Buffer::default();
        self.sources.clear();
        if self.begun {
            self.db.batch_execute("ROLLBACK").await?;
            self.begun = false;
        }
        Ok(())
    }
}

impl Sink for PgSink {
    async fn write(&mut self, event: RowEvent) -> Result<(), Error> {
        self.take(event).await.map_err(classify)
    }

    async fn commit(&mut self, position: Lsn) -> Result<(), Error> {
        self.store(position).await.map_err(classify)
    }

    async fn discard(&mut self) -> Result<(), Error> {
        self.roll_back().await.map_err(classify)
    }

    async fn close(self) -> Result<(), Error> {
        let Self { db, connection, .. } = self;
        drop(db);
        let ended = async {
            match connection.await {
                Ok(Ok(())) => Ok(()),
                Ok(Err(e)) => Err(anyhow::Error::from(e).context("sink connection")),
                Err(e) => bail!("sink connection task: {e}"),
            }
        };
        ended.await.map_err(classify)
    }
}
