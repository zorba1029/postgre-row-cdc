//! The PostgreSQL sink: owns the SQL connection, the open sink transaction and the checkpoint.
//!
//! Events and checkpoint are stored in one transaction, so the checkpoint never points past
//! what is stored. The checkpoint row also carries a generation: opening the sink raises it,
//! and a commit goes through only while it is unchanged, so of two pipelines only the one
//! that opened the sink last can write (`cdc_core::Sink`, S6). Rows are sent in multi-row INSERTs: one round trip per row limited the
//! sink to about 10,000 rows/s (notes/measurement.md).
use crate::event;
use anyhow::{bail, Context, Result};
use cdc_core::{
    lsn, parse_lsn, Error, Lsn, Point, Probe, RowEvent, Sink, SinkState, SourceId, SLOT,
};
use serde_json::Value;
use std::sync::Arc;
use tokio::task::JoinHandle;
use tokio_postgres::{error::SqlState, Client, NoTls, Statement};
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

/// Who opens the sink.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Claim {
    /// The name this process chose for itself. It is written into the sink, so an opening
    /// whose answer was lost is recognised as this process's own afterwards.
    pub owner: String,
    /// The owners the sink may be taken from; `None`: from anyone, which is what the first
    /// opening of a process does. If the sink has another owner, a different pipeline has
    /// opened it since, and this one is superseded (S6).
    pub from: Option<Vec<String>>,
}

/// The name of the pipeline that opened the sink last ("" if none has); `None` when the
/// sink is not initialised.
pub async fn owner(db: &Client) -> Result<Option<String>, Error> {
    let row = db
        .query_opt(
            "SELECT owner FROM public.row_checkpoint WHERE slot_name=$1",
            &[&SLOT],
        )
        .await;
    match row {
        Ok(row) => Ok(row.map(|row| row.get(0))),
        Err(e) if e.code() == Some(&SqlState::UNDEFINED_TABLE) => Ok(None),
        Err(e) => Err(classify(e.into())),
    }
}

/// What the sink says about itself: the source it was set up for and the position up to
/// which every transaction is stored. A sink without that record, or without the table that
/// holds it, is not initialised.
pub async fn state(db: &Client) -> Result<SinkState, Error> {
    let read = async {
        let row = db
            .query_opt(
                "SELECT system_identifier, database, timeline, end_lsn::text
                 FROM public.row_checkpoint WHERE slot_name=$1",
                &[&SLOT],
            )
            .await;
        let row = match row {
            Ok(Some(row)) => row,
            Ok(None) => return Ok(SinkState::Uninitialised),
            Err(e) if e.code() == Some(&SqlState::UNDEFINED_TABLE) => {
                return Ok(SinkState::Uninitialised)
            }
            Err(e) => return Err(e.into()),
        };
        let (system, database): (&str, &str) = (row.get(0), row.get(1));
        let text: &str = row.get(3);
        Ok(SinkState::Initialised {
            source: SourceId::new(system, database),
            timeline: u32::try_from(row.get::<_, i32>(2)).context("timeline")?,
            checkpoint: parse_lsn(text).with_context(|| format!("checkpoint: {text}"))?,
        })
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
    /// The number this sink was opened with. It may commit while it is the newest.
    generation: i64,
    /// Source transactions with rows in the open sink transaction, in arrival order.
    sources: Vec<Source>,
    /// The sink transaction has been started on the server.
    begun: bool,
    buffer: Buffer,
}

impl PgSink {
    /// Opens the sink and makes it the only one that may commit. If the sink has an owner
    /// the claim does not allow, a different pipeline has opened it since this one did;
    /// this one is superseded and leaves the sink as it is.
    pub async fn connect(url: &str, probe: Arc<dyn Probe>, claim: &Claim) -> Result<Self, Error> {
        Self::start(url, probe, claim).await.map_err(classify)
    }

    async fn start(url: &str, probe: Arc<dyn Probe>, claim: &Claim) -> Result<Self> {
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
        // Only the sink that was opened last may commit: the position moves only where the
        // generation is still this one's.
        let checkpoint = db
            .prepare(
                "UPDATE public.row_checkpoint SET end_lsn=greatest(end_lsn,$2::text::pg_lsn)
 WHERE slot_name=$1 AND generation=$3",
            )
            .await?;
        // In one statement, so that no other pipeline can open the sink between the
        // comparison and the change.
        let opened = db
            .query_opt(
                "UPDATE public.row_checkpoint SET generation=generation+1, owner=$2
 WHERE slot_name=$1 AND ($3::text[] IS NULL OR owner = ANY($3)) RETURNING generation",
                &[&SLOT, &claim.owner, &claim.from],
            )
            .await?;
        let generation: i64 = match opened {
            Some(row) => row.get(0),
            None => match owner(&db).await? {
                Some(now) => bail!(
                    "superseded: another pipeline ({now}) opened this sink after this one \
                     ({}). Only one pipeline may write to a sink",
                    claim.owner
                ),
                None => bail!("the sink is not initialised; run `cdc setup`"),
            },
        };
        debug!(generation, "sink opened");
        Ok(Self {
            db,
            connection,
            insert,
            checkpoint,
            probe,
            generation,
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
        event::ensure_supported(&row.relation)?;
        let json = event::to_json(&row.relation, row.op, &row.old, row.new.as_ref())?;
        let xid = row.tx.context("an event without its transaction")?.xid;
        self.probe.reached(Point::BeforeSink);
        if self
            .sources
            .last()
            .is_none_or(|s| s.commit_lsn != row.position)
        {
            self.sources.push(Source {
                xid,
                commit_lsn: row.position,
                events: 0,
                inserted: 0,
            });
        }
        if let Some(source) = self.sources.last_mut() {
            source.events += 1;
        }
        self.buffer.commit_lsn.push(lsn(row.position));
        self.buffer.index.push(i32::try_from(row.index)?);
        self.buffer.xid.push(i64::from(xid));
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
        let moved = self
            .db
            .execute(&self.checkpoint, &[&SLOT, &lsn(position), &self.generation])
            .await?;
        if moved == 0 {
            // Nothing of this transaction is kept: the events go with the rollback.
            self.db.batch_execute("ROLLBACK").await?;
            self.begun = false;
            self.sources.clear();
            bail!(
                "superseded: another pipeline opened this sink after this one (generation {}), \
                 or the sink was initialised again. Only one pipeline may write to a sink",
                self.generation
            );
        }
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
