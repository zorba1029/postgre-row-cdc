//! The PostgreSQL sink: owns the SQL connection, the open sink transaction and the checkpoint.
//!
//! Events and checkpoint are stored in one transaction, so the checkpoint never points past
//! what is stored. The checkpoint row also carries a generation: opening the sink raises it,
//! and a commit goes through only while it is unchanged, so of two pipelines only the one
//! that opened the sink last can write (`cdc_core::Sink`, S6). Rows are sent in multi-row
//! INSERTs: one round trip per row limited the sink to about 10,000 rows/s
//! (notes/measurement.md).
//!
//! An event points to a version of its table's schema (`row_schemas`). This sink numbers the
//! versions: it reads the newest one of each table when it opens and compares in memory from
//! then on. A new version is stored in the sink transaction of the first event that uses it,
//! so a transaction that is sent again after a restart finds the version it made, or none.
use crate::{event, versions::Versions};
use anyhow::{bail, Context, Result};
use cdc_core::{
    lsn, parse_lsn, Error, Lsn, Point, Probe, Relation, RowEvent, Sink, SinkState, SourceId, SLOT,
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
    /// `None`: the events did not come from a transaction of the stream.
    xid: Option<u32>,
    commit_lsn: Lsn,
    events: usize,
    inserted: i64,
}

/// Rows received but not yet sent, one column per vector as the INSERT takes them.
#[derive(Default)]
struct Buffer {
    commit_lsn: Vec<String>,
    index: Vec<i32>,
    xid: Vec<Option<i64>>,
    relation_oid: Vec<u32>,
    schema_version: Vec<i32>,
    /// Microseconds since 1970-01-01 UTC.
    commit_time: Vec<Option<i64>>,
    event: Vec<Value>,
    /// Not sent: for the log line of each row.
    relation: Vec<Arc<Relation>>,
}

pub struct PgSink {
    db: Client,
    connection: JoinHandle<Result<(), tokio_postgres::Error>>,
    insert: Statement,
    insert_schema: Statement,
    checkpoint: Statement,
    probe: Arc<dyn Probe>,
    /// The number this sink was opened with. It may commit while it is the newest.
    generation: i64,
    /// Source transactions with rows in the open sink transaction, in arrival order.
    sources: Vec<Source>,
    /// The sink transaction has been started on the server.
    begun: bool,
    buffer: Buffer,
    /// The checkpoint when this sink was opened. A transaction that committed before it is
    /// stored already, with the schema versions it used: if the source sends it again, its
    /// events are not written and make no version. The key of an event would keep it from
    /// being stored twice, but nothing keeps a version from being numbered twice.
    floor: Lsn,
    versions: Versions,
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
 INSERT INTO public.row_events(commit_lsn,event_index,xid,relation_oid,schema_version,commit_time,event)
 SELECT l, i, x, r, v, 'epoch'::timestamptz + t * interval '1 microsecond', e
 FROM unnest($1::text[]::pg_lsn[],$2::int4[],$3::int8[],$4::oid[],$5::int4[],$6::int8[],$7::jsonb[])
      AS u(l,i,x,r,v,t,e)
 ON CONFLICT (commit_lsn,event_index) DO NOTHING RETURNING commit_lsn)
 SELECT (commit_lsn - '0/0')::int8, count(*) FROM stored GROUP BY 1",
            )
            .await
            .context(
                "the sink's tables are not those of this version; `cdc setup sink` creates \
                 them, and says so if the sink holds events of an earlier format",
            )?;
        let insert_schema = db
            .prepare(
                "INSERT INTO public.row_schemas
 (relation_oid,version,schema_name,table_name,replica_identity,columns,first_commit_lsn)
 SELECT o, v, s, t, i::\"char\", c, f
 FROM unnest($1::oid[],$2::int4[],$3::text[],$4::text[],$5::text[],$6::jsonb[],$7::text[]::pg_lsn[])
      AS u(o,v,s,t,i,c,f)",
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
 WHERE slot_name=$1 AND ($3::text[] IS NULL OR owner = ANY($3))
 RETURNING generation, end_lsn::text",
                &[&SLOT, &claim.owner, &claim.from],
            )
            .await?;
        let (generation, floor): (i64, String) = match opened {
            Some(row) => (row.get(0), row.get(1)),
            None => match owner(&db).await? {
                Some(now) => bail!(
                    "superseded: another pipeline ({now}) opened this sink after this one \
                     ({}). Only one pipeline may write to a sink",
                    claim.owner
                ),
                None => bail!("the sink is not initialised; run `cdc setup`"),
            },
        };
        let floor = parse_lsn(&floor).with_context(|| format!("checkpoint: {floor}"))?;
        // Read after the generation was raised: raising it waits for a transaction of an
        // earlier pipeline that has moved the checkpoint and not committed yet, and one that
        // has not moved it yet can no longer commit.
        let mut newest = vec![];
        for row in db
            .query(
                "SELECT DISTINCT ON (relation_oid) relation_oid, version, schema_name, table_name,
                        replica_identity::text, columns
                 FROM public.row_schemas ORDER BY relation_oid, version DESC",
                &[],
            )
            .await?
        {
            let oid: u32 = row.get(0);
            let identity: &str = row.get(4);
            let relation = event::relation_from(
                oid,
                row.get(2),
                row.get(3),
                *identity.as_bytes().first().context("replica identity")?,
                &row.get::<_, Value>(5),
            )?;
            newest.push((relation, row.get(1)));
        }
        let versions = Versions::new(newest);
        // From here on this connection writes only inside a transaction it has begun
        // itself (`BEGIN READ WRITE`). The statements of a sink transaction are sent
        // without waiting for the answer to the one before; should the transaction not
        // have begun, none of them may take effect alone, and this makes the server refuse
        // them.
        db.batch_execute("SET default_transaction_read_only = on")
            .await?;
        debug!(generation, floor = %lsn(floor), tables = versions.tables(), "sink opened");
        Ok(Self {
            db,
            connection,
            insert,
            insert_schema,
            checkpoint,
            probe,
            generation,
            sources: vec![],
            begun: false,
            buffer: Buffer::default(),
            floor,
            versions,
        })
    }

    /// One exchange with the server: the start of the sink transaction if it has not
    /// begun, the schema versions and rows that are buffered, and, with `checkpoint`, the
    /// new position. All of it is sent before the first answer is read, so it costs one
    /// round trip (notes/v0.5-spec.md 3.13). Returns how many checkpoint rows moved.
    ///
    /// A statement that fails makes the server refuse the ones after it, so the first
    /// error in the order of sending is the one that says what happened.
    async fn send(&mut self, checkpoint: Option<Lsn>) -> Result<u64> {
        let begin = !self.begun;
        if !begin && self.buffer.event.is_empty() && checkpoint.is_none() {
            return Ok(0);
        }
        // Taken only when they are sent. After an error they are gone, and this sink is
        // not used again (see `cdc_core::Sink`).
        let new = self.versions.take_unsent();
        let b = std::mem::take(&mut self.buffer);
        let position = checkpoint.map(lsn);
        let (began, versions, stored, moved) = {
            let schemas = (
                new.iter().map(|n| n.relation.oid).collect::<Vec<_>>(),
                new.iter().map(|n| n.number).collect::<Vec<_>>(),
                new.iter()
                    .map(|n| n.relation.schema.as_str())
                    .collect::<Vec<_>>(),
                new.iter()
                    .map(|n| n.relation.name.as_str())
                    .collect::<Vec<_>>(),
                new.iter()
                    .map(|n| char::from(n.relation.identity).to_string())
                    .collect::<Vec<_>>(),
                new.iter()
                    .map(|n| event::columns_json(&n.relation))
                    .collect::<Vec<_>>(),
                new.iter().map(|n| lsn(n.first)).collect::<Vec<_>>(),
            );
            let db = &self.db;
            // The driver sends a statement when its future is first polled and gives the
            // answers in the order of sending. `biased` polls in the order written.
            tokio::join!(
                biased;
                async {
                    match begin {
                        true => db.batch_execute("BEGIN READ WRITE").await,
                        false => Ok(()),
                    }
                },
                async {
                    match new.is_empty() {
                        true => Ok(0),
                        false => {
                            db.execute(
                                &self.insert_schema,
                                &[
                                    &schemas.0, &schemas.1, &schemas.2, &schemas.3, &schemas.4,
                                    &schemas.5, &schemas.6,
                                ],
                            )
                            .await
                        }
                    }
                },
                async {
                    match b.event.is_empty() {
                        true => Ok(vec![]),
                        false => {
                            db.query(
                                &self.insert,
                                &[
                                    &b.commit_lsn,
                                    &b.index,
                                    &b.xid,
                                    &b.relation_oid,
                                    &b.schema_version,
                                    &b.commit_time,
                                    &b.event,
                                ],
                            )
                            .await
                        }
                    }
                },
                async {
                    match &position {
                        Some(position) => {
                            db.execute(&self.checkpoint, &[&SLOT, position, &self.generation])
                                .await
                        }
                        None => Ok(0),
                    }
                },
            )
        };
        if begin && began.is_ok() {
            trace!("sink transaction opened");
            self.begun = true;
        }
        began?;
        versions.with_context(|| {
            let names: Vec<String> = new
                .iter()
                .map(|n| format!("{} of {}.{}", n.number, n.relation.schema, n.relation.name))
                .collect();
            format!("schema version {}", names.join(", "))
        })?;
        let stored = stored?;
        let moved = moved?;
        for new in &new {
            let r = &new.relation;
            info!(
                table = %format_args!("{}.{}", r.schema, r.name),
                relation = r.oid,
                version = new.number,
                first = %lsn(new.first),
                "schema version"
            );
        }
        for row in stored {
            let (at, count): (i64, i64) = (row.try_get(0)?, row.try_get(1)?);
            let source = self
                .sources
                .iter_mut()
                .find(|s| i64::try_from(s.commit_lsn).is_ok_and(|l| l == at))
                .context("stored a row of an unknown transaction")?;
            source.inserted += count;
        }
        if !b.event.is_empty() {
            debug!(rows = b.event.len(), "rows sent");
        }
        for (((pos, index), json), relation) in b
            .commit_lsn
            .iter()
            .zip(&b.index)
            .zip(&b.event)
            .zip(&b.relation)
        {
            // One line per row: for following single rows by eye, not for normal runs.
            debug!(
                op = %json["op"].as_str().unwrap_or("?"),
                table = %format_args!("{}.{}", relation.schema, relation.name),
                commit = %pos,
                index,
                key = %json["key"],
                before = %json["before"],
                after = %json["after"],
                "event"
            );
        }
        Ok(moved)
    }

    async fn take(&mut self, row: RowEvent) -> Result<()> {
        let json = event::to_json(&row.relation, row.op, &row.old, row.new.as_ref())?;
        self.probe.reached(Point::BeforeSink);
        if self
            .sources
            .last()
            .is_none_or(|s| s.commit_lsn != row.position)
        {
            self.sources.push(Source {
                xid: row.tx.map(|tx| tx.xid),
                commit_lsn: row.position,
                events: 0,
                inserted: 0,
            });
        }
        if let Some(source) = self.sources.last_mut() {
            source.events += 1;
        }
        // `position` is where the commit record starts and `floor` where one ended: a
        // transaction that committed before the floor starts before it.
        if row.position < self.floor {
            trace!(commit = %lsn(row.position), index = row.index, "stored before this sink was opened");
            return Ok(());
        }
        let version = self.versions.number(&row.relation, row.position);
        self.buffer.commit_lsn.push(lsn(row.position));
        self.buffer.index.push(i32::try_from(row.index)?);
        self.buffer.xid.push(row.tx.map(|tx| i64::from(tx.xid)));
        self.buffer.relation_oid.push(row.relation.oid);
        self.buffer.schema_version.push(version);
        self.buffer
            .commit_time
            .push(row.tx.map(|tx| tx.commit_time));
        self.buffer.event.push(json);
        self.buffer.relation.push(row.relation);
        if self.buffer.event.len() >= INSERT_ROWS {
            // Answered before more is sent: what is held stays bounded, and an error is
            // known after 500 rows at most.
            self.send(None).await?;
        }
        Ok(())
    }

    /// Stores the checkpoint and commits the sink transaction.
    async fn store(&mut self, position: Lsn) -> Result<()> {
        let with_events = !self.sources.is_empty();
        let moved = self.send(Some(position)).await?;
        if moved == 0 {
            // Nothing of this transaction is kept: the events go with the rollback.
            self.db.batch_execute("ROLLBACK").await?;
            self.begun = false;
            self.sources.clear();
            self.versions.rolled_back();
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
        self.versions.committed();
        for source in self.sources.drain(..) {
            info!(
                commit = %lsn(source.commit_lsn),
                xid = source.xid.map_or(0, i64::from),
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
        self.versions.rolled_back();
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
