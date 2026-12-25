//! The rows that were in the tables before the stream: a [`cdc_core::Snapshot`].
//!
//! A table is read under the snapshot a temporary replication slot exports
//! (notes/v0.7-spec.md 3.1). The server builds that snapshot in the order of the WAL: it
//! shows the transactions whose commit record lies before the slot's consistent point `S`,
//! and no other. The stream then delivers what committed at `S` or later.
//!
//! - Tables are locked `ACCESS SHARE` while they are read, by the transaction that has the
//!   snapshot. A statement that rewrites a table (TRUNCATE, `ALTER TABLE ... TYPE`) and
//!   commits after the snapshot was made leaves the table empty to this snapshot, and
//!   nothing says so. The lock keeps such statements away from then on; what committed
//!   between the snapshot and the lock is found by comparing the definition of each table
//!   as the snapshot sees it with the one it has now, and then another snapshot is taken.
//!   The lock is not taken before the snapshot: the server makes a snapshot only once the
//!   transactions that are running have ended, and one of them that waits for this lock
//!   would never end.
//! - The description of a table (its [`Relation`]) is made from the catalog, in the way the
//!   server makes the one it sends in the stream, so that both are the same schema version.
//! - Rows are read as `COPY` text in chunks of blocks (`ctid` ranges), under the session
//!   settings of the stream: the text of a value is then what the stream would send.
//!
//! Several connections read, each in a transaction that has the same snapshot and holds the
//! same locks. They take the chunks of one table in turn, a table at a time, and hand the
//! rows over through a channel that holds one chunk: when the pipeline is slow they wait,
//! and what is in memory is a chunk for each of them and one more. A run that is
//! interrupted starts its tables again under a new snapshot.
use crate::{
    classify,
    streaming::{self, replication_config, SESSION_OPTIONS},
    types::{self, Kind},
};
use anyhow::{ensure, Context, Result};
use cdc_core::{
    lsn, parse_lsn, Column, Error, Lsn, NoProbe, Piece, Point, Probe, Relation, Snapshot, TableId,
    TableProgress, Tuple, Value,
};
use cdc_core::{publication, slot};
use futures_util::StreamExt;
use pgwire_replication::{Lsn as WireLsn, ReplicationClient};
use std::{
    collections::{HashMap, VecDeque},
    sync::{
        atomic::{AtomicU32, Ordering},
        Arc,
    },
    time::Duration,
};
use tokio::{sync::mpsc, task::JoinHandle};
use tokio_postgres::{error::SqlState, Client};
use tracing::{debug, info, warn};

/// The types the server names in the stream: those it does not have from its own
/// installation (`FirstGenbkiObjectId`). The others are named by the table in `types`.
const FIRST_NAMED_TYPE: u32 = 10_000;

/// Blocks of a table that are read as one chunk, unless the pipeline is told otherwise.
pub const CHUNK_BLOCKS: u32 = 512;

/// What may not be read as a snapshot, because the stream applies rules to it that a plain
/// read of the table does not: the rows of a partitioned table and of a table with children
/// are in other tables, and a row filter or a column list would have to be applied here in
/// exactly the server's way.
const REFUSED: &str = "
SELECT c.oid::regclass::text,
       CASE WHEN c.relkind <> 'r' THEN 'it is not an ordinary table (relkind ' || c.relkind::text || ')'
            WHEN EXISTS (SELECT FROM pg_inherits i WHERE i.inhparent = c.oid) THEN 'other tables inherit from it'
            WHEN EXISTS (SELECT FROM pg_publication_rel r JOIN pg_publication p ON p.oid = r.prpubid
                         WHERE p.pubname = $2 AND r.prrelid = c.oid AND r.prqual IS NOT NULL)
              THEN 'the publication has a row filter for it'
            WHEN EXISTS (SELECT FROM pg_publication_rel r JOIN pg_publication p ON p.oid = r.prpubid
                         WHERE p.pubname = $2 AND r.prrelid = c.oid AND r.prattrs IS NOT NULL)
              THEN 'the publication has a column list for it'
       END
FROM pg_class c WHERE c.oid = ANY ($1) ORDER BY 1";

/// The columns of a table as the stream describes them: not the dropped and not the
/// generated ones, and marked as part of the key by the replica identity (the primary key
/// or the chosen index, all of them for FULL, none for NOTHING). With the type the server
/// would name: for a domain its base type.
const COLUMNS: &str = "
WITH RECURSIVE base AS (
  SELECT t.oid AS type, t.oid AS at, t.typtype, t.typbasetype FROM pg_type t
  UNION ALL
  SELECT b.type, t.oid, t.typtype, t.typbasetype
  FROM base b JOIN pg_type t ON t.oid = b.typbasetype WHERE b.typtype = 'd')
SELECT a.attname::text, quote_ident(a.attname), a.atttypid, a.atttypmod,
       CASE c.relreplident WHEN 'f' THEN true WHEN 'n' THEN false
            ELSE coalesce(a.attnum = ANY (i.indkey::int2[]), false) END,
       bn.nspname::text, bt.typname::text
FROM pg_class c
JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped AND a.attgenerated = ''
JOIN base b ON b.type = a.atttypid AND b.typtype <> 'd'
JOIN pg_type bt ON bt.oid = b.at
JOIN pg_namespace bn ON bn.oid = bt.typnamespace
LEFT JOIN pg_index i ON i.indrelid = c.oid AND
     CASE c.relreplident WHEN 'd' THEN i.indisprimary WHEN 'i' THEN i.indisreplident ELSE false END
WHERE c.oid = $1
ORDER BY a.attnum";

/// How often a snapshot is taken again because a table was changed while it was made.
const ATTEMPTS: u32 = 5;

/// The connections that read, unless the caller says otherwise.
pub const WORKERS: u32 = 4;

/// What decides how the rows of a table are read: where they are stored, the columns, and
/// how a row is identified. The same query gives the state at the snapshot in the
/// transaction that has it, and the state now in any other session.
const DEFINITION: &str = "
SELECT c.oid,
       c.relfilenode::text || ' ' || c.relkind::text || ' ' || c.relreplident::text || ' ' ||
       quote_ident(n.nspname) || '.' || quote_ident(c.relname) || ' ' ||
       coalesce((SELECT string_agg(a.attnum::text || ':' || quote_ident(a.attname) || ':' || a.atttypid::text || ':' ||
                                   a.atttypmod::text || ':' || a.attisdropped::text || ':' || a.attgenerated::text,
                                   ',' ORDER BY a.attnum)
                 FROM pg_attribute a WHERE a.attrelid = c.oid AND a.attnum > 0), '') || ' ' ||
       coalesce((SELECT string_agg(i.indexrelid::text || ':' || i.indkey::text || ':' || i.indisprimary::text || ':' ||
                                   i.indisreplident::text, ',' ORDER BY i.indexrelid)
                 FROM pg_index i WHERE i.indrelid = c.oid AND (i.indisprimary OR i.indisreplident)), '')
FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE c.oid = ANY ($1)";

/// A table whose snapshot is asked for was dropped a moment ago. Trying again helps: the
/// pipeline then learns that the publication does not have it.
#[derive(Debug)]
struct Gone(String);

impl std::fmt::Display for Gone {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "the table {}, for which a snapshot is asked, does not exist on the source any more",
            self.0
        )
    }
}

impl std::error::Error for Gone {}

/// Tables were changed each time a snapshot was made. Trying again later can help.
#[derive(Debug)]
struct Changed(String);

impl std::fmt::Display for Changed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "these tables were changed (DDL or TRUNCATE) each of the {ATTEMPTS} times a \
             snapshot was made: {}",
            self.0
        )
    }
}

impl std::error::Error for Changed {}

/// A table that is to be read.
struct Table {
    relation: Arc<Relation>,
    kinds: Vec<Kind>,
    /// `SELECT <columns> FROM ONLY <table>`, with the names quoted by the server.
    select: String,
    /// Chunks of `chunk_blocks` blocks; the last one has no upper end.
    chunks: u32,
}

enum Step {
    Begin,
    /// The readers are at work on the first table.
    Chunks,
}

/// A connection whose transaction has the snapshot and the locks, and its task.
struct Reader {
    db: Arc<Client>,
    _connection: JoinHandle<()>,
}

/// The readers at work on one table. Dropping it stops them.
struct Reading {
    chunks: mpsc::Receiver<Result<(u32, Vec<Tuple>)>>,
    /// Chunks handed over so far.
    handed: u32,
    tasks: Vec<JoinHandle<()>>,
}

impl Drop for Reading {
    fn drop(&mut self) {
        for task in &self.tasks {
            task.abort();
        }
    }
}

pub struct PgSnapshot {
    url: String,
    chunk_blocks: u32,
    workers: u32,
    /// Declared before the connections, so that the tasks stop first.
    reading: Option<Reading>,
    readers: Vec<Reader>,
    /// The consistent point of the snapshot.
    at: Lsn,
    tables: VecDeque<Arc<Table>>,
    step: Step,
    /// For tests: how long to wait between making a snapshot and locking the tables.
    pause: Duration,
    /// For tests: how long to wait between the locks of the first reader and the next.
    pause_between: Duration,
    probe: Arc<dyn Probe>,
}

impl PgSnapshot {
    /// Nothing is connected until it is needed. `url`: the source, as the role of the
    /// pipeline, which must be allowed to read the published tables.
    pub fn new(url: &str, chunk_blocks: u32, workers: u32) -> Self {
        Self {
            url: url.to_owned(),
            chunk_blocks: chunk_blocks.max(1),
            workers: workers.max(1),
            reading: None,
            readers: vec![],
            at: 0,
            tables: VecDeque::new(),
            step: Step::Begin,
            pause: Duration::ZERO,
            pause_between: Duration::ZERO,
            probe: Arc::new(NoProbe),
        }
    }

    /// Is told when the slot of the pipeline was created.
    pub fn probe(mut self, probe: Arc<dyn Probe>) -> Self {
        self.probe = probe;
        self
    }

    /// For tests: waits this long after the first reader has its locks, so that a
    /// statement can be made to wait for them before the next reader asks.
    pub fn pause_between_locks(mut self, pause: Duration) -> Self {
        self.pause_between = pause;
        self
    }

    /// For tests: waits this long between making a snapshot and locking the tables, so that
    /// a statement can be made to change a table exactly then.
    pub fn pause_before_lock(mut self, pause: Duration) -> Self {
        self.pause = pause;
        self
    }

    /// An SQL connection with the session settings of the stream.
    async fn session(&self, name: &str) -> Result<(Client, JoinHandle<()>)> {
        let (mut config, tls) = pg_connect::open(&self.url)?;
        config.options(SESSION_OPTIONS).application_name(name);
        let (db, connection) = config.connect(tls).await?;
        let task = tokio::spawn(async move {
            let _ = connection.await;
        });
        let row = db.query_one(streaming::SESSION_CHECK, &[]).await?;
        for (i, (name, expected)) in streaming::SESSION_EXPECTED.iter().enumerate() {
            let value: Option<&str> = row.get(i);
            ensure!(
                value == Some(expected),
                "the session that reads the snapshot has {name}={} instead of {expected}: the \
                 options given at the start of the connection were not applied",
                value.unwrap_or("NULL")
            );
        }
        Ok((db, task))
    }

    /// A replication session that waits for commands.
    async fn commands(&self) -> Result<ReplicationClient> {
        let config = replication_config(&self.url, WireLsn(0))?;
        Ok(ReplicationClient::connect_gated(config).await?)
    }

    /// Creates a slot in a replication session. The server waits for every transaction that
    /// is open, and it goes on waiting when the session is closed: a creation that the
    /// caller gives up (by dropping this future) would be finished later by a server
    /// process nobody listens to, and the slot would be in use until then. So that process
    /// is ended.
    async fn create(
        &self,
        session: &mut ReplicationClient,
        command: &str,
    ) -> Result<(Lsn, Option<String>)> {
        let rows = session.simple_query("SELECT pg_backend_pid()").await?;
        let pid = rows
            .first()
            .and_then(|row| row.first())
            .and_then(|value| value.as_ref())
            .and_then(|value| {
                std::str::from_utf8(value.as_ref())
                    .ok()?
                    .parse::<i32>()
                    .ok()
            })
            .context("the server did not say which process serves the session")?;
        let mut given_up = GivenUp {
            url: self.url.clone(),
            pid: Some(pid),
        };
        let rows = session.simple_query(command).await;
        given_up.pid = None;
        created(&rows?)
    }

    async fn published(&self) -> Result<Vec<TableId>> {
        let (db, _task) = self.session("pg-row-cdc-snapshot").await?;
        let rows = db
            .query(
                "SELECT c.oid, n.nspname::text, c.relname::text
                 FROM pg_publication_tables p
                 JOIN pg_namespace n ON n.nspname = p.schemaname
                 JOIN pg_class c ON c.relnamespace = n.oid AND c.relname = p.tablename
                 WHERE p.pubname = $1 ORDER BY c.oid",
                &[&publication()],
            )
            .await?;
        let tables: Vec<TableId> = rows
            .iter()
            .map(|row| TableId {
                oid: row.get(0),
                schema: row.get(1),
                name: row.get(2),
            })
            .collect();
        refuse(&db, &tables.iter().map(|t| t.oid).collect::<Vec<_>>()).await?;
        Ok(tables)
    }

    async fn main_slot(&self) -> Result<Lsn> {
        let mut session = self.commands().await?;
        // Nothing is exported: the snapshots of the tables come from slots of their own.
        let command = format!(
            "CREATE_REPLICATION_SLOT {} LOGICAL pgoutput (SNAPSHOT 'nothing')",
            slot()
        );
        let (at, _) = self.create(&mut session, &command).await?;
        self.probe.reached(Point::AfterSlot);
        Ok(at)
    }

    async fn begin(&mut self, wanted: Vec<TableProgress>) -> Result<()> {
        self.reading = None;
        self.readers.clear();
        self.tables.clear();
        self.step = Step::Begin;
        let oids: Vec<u32> = wanted.iter().map(|t| t.table.oid).collect();
        // Sees the tables as they are now.
        let (now, _now_task) = self.session("pg-row-cdc-snapshot-check").await?;
        refuse(&now, &oids).await?;
        let mut changed = vec![];
        for attempt in 1..=ATTEMPTS {
            // The names as the server writes them. A table that is gone has none.
            let mut names = vec![];
            for table in &wanted {
                let row = now
                    .query_opt(
                        "SELECT c.oid::regclass::text FROM pg_class c WHERE c.oid = $1",
                        &[&table.table.oid],
                    )
                    .await?;
                // The pipeline asked which tables the publication has just before; the next
                // start finds this one gone and withdraws its request.
                let Some(row) = row else {
                    return Err(Gone(format!("{} (oid {})", table.table, table.table.oid)).into());
                };
                names.push(row.get::<_, String>(0));
            }

            let mut session = self.commands().await?;
            // The server drops the slot when the session ends.
            // A name of its own within the process: the slot of a creation that was given up
            // may still be there for a moment.
            let slot = format!(
                "{}_snapshot_{}_{}",
                slot(),
                std::process::id(),
                SLOTS.fetch_add(1, Ordering::Relaxed)
            );
            let command = format!(
                "CREATE_REPLICATION_SLOT {slot} TEMPORARY LOGICAL pgoutput (SNAPSHOT 'export')"
            );
            let (at, snapshot) = self.create(&mut session, &command).await?;
            let snapshot = snapshot.context("the server exported no snapshot")?;
            ensure!(
                snapshot
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'-'),
                "unexpected name of a snapshot: {snapshot:?}"
            );

            if !self.pause.is_zero() {
                info!(
                    at = %lsn(at),
                    pause_ms = self.pause.as_millis() as u64,
                    "test: the snapshot is made, waiting before the tables are locked"
                );
                tokio::time::sleep(self.pause).await;
            }
            // Every reader takes the snapshot while the session that exported it is there.
            let mut readers: Vec<Reader> = vec![];
            for _ in 0..self.workers {
                let (db, connection) = self.session("pg-row-cdc-snapshot").await?;
                db.batch_execute(&format!(
                    "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY; \
                     SET TRANSACTION SNAPSHOT '{snapshot}'"
                ))
                .await?;
                readers.push(Reader {
                    db: Arc::new(db),
                    _connection: connection,
                });
            }
            // The first reader waits for its locks: a statement that changes a table may
            // be at work, and ends.
            let lock = format!("LOCK TABLE {} IN ACCESS SHARE MODE", names.join(", "));
            readers[0].db.batch_execute(&lock).await?;
            if readers.len() > 1 && !self.pause_between.is_zero() {
                info!(
                    pause_ms = self.pause_between.as_millis() as u64,
                    "test: the first reader has its locks, waiting before the next asks"
                );
                tokio::time::sleep(self.pause_between).await;
            }
            // The others do not wait. The first one holds the locks, so they could wait only
            // behind a statement that itself waits for the first (`ALTER TABLE`, TRUNCATE):
            // a request queues behind a waiting one. That statement would wait for as long
            // as this snapshot is kept, and the server sees no deadlock in it, because what
            // the first reader waits for is this process. So the snapshot is let go, the
            // statement goes through, and another snapshot is taken. All ask at once, right
            // after the first has its locks: there is one round trip for such a statement
            // to arrive in.
            let nowait = format!("{lock} NOWAIT");
            let asked: Vec<_> = readers[1..]
                .iter()
                .map(|reader| {
                    let (db, nowait) = (reader.db.clone(), nowait.clone());
                    tokio::spawn(async move { db.batch_execute(&nowait).await })
                })
                .collect();
            let mut waited = false;
            for locked in asked {
                match locked
                    .await
                    .context("a reader ended while it locked the tables")?
                {
                    Ok(()) => {}
                    Err(e) if e.code() == Some(&SqlState::LOCK_NOT_AVAILABLE) => waited = true,
                    Err(e) => return Err(e.into()),
                }
            }
            // The readers have the snapshot now. The slot is not needed any more, and with
            // its session it stops holding back the WAL.
            drop(session);
            if waited {
                changed = names.clone();
                info!(
                    at = %lsn(at),
                    tables = %names.join(", "),
                    attempt,
                    "a statement waits for the tables of the snapshot (DDL or TRUNCATE); \
                     another one is taken"
                );
                continue;
            }
            // One snapshot, so every reader sees the same catalog: the first one is asked.
            let reader = &readers[0].db;

            // Nothing changes the tables from here on. What did since the snapshot?
            let then = definitions(reader, &oids).await?;
            let today = definitions(&now, &oids).await?;
            changed = wanted
                .iter()
                .zip(&names)
                .filter(|(table, _)| {
                    let oid = table.table.oid;
                    !then.contains_key(&oid) || then.get(&oid) != today.get(&oid)
                })
                .map(|(_, name)| name.clone())
                .collect();
            if !changed.is_empty() {
                info!(
                    at = %lsn(at),
                    tables = %changed.join(", "),
                    attempt,
                    "tables were changed while the snapshot was made; another one is taken"
                );
                continue;
            }

            for (table, name) in wanted.iter().zip(&names) {
                let table = describe(reader, table.table.oid, name, self.chunk_blocks).await?;
                debug!(
                    table = %name,
                    columns = table.relation.columns.len(),
                    chunks = table.chunks,
                    "table of the snapshot"
                );
                self.tables.push_back(Arc::new(table));
            }
            info!(
                at = %lsn(at),
                %snapshot,
                tables = self.tables.len(),
                readers = readers.len(),
                "snapshot taken"
            );
            self.at = at;
            self.readers = readers;
            return Ok(());
        }
        Err(Changed(changed.join(", ")).into())
    }

    /// Sets the readers to work on a table. Each takes the next chunk nobody has taken.
    fn spread(&self, table: Arc<Table>) -> Reading {
        let (sender, chunks) = mpsc::channel(1);
        let next = Arc::new(AtomicU32::new(0));
        let blocks = self.chunk_blocks;
        let tasks = self.readers.iter().map(|reader| {
            let (db, table) = (reader.db.clone(), table.clone());
            let (next, sender) = (next.clone(), sender.clone());
            tokio::spawn(async move {
                loop {
                    let chunk = next.fetch_add(1, Ordering::Relaxed);
                    if chunk >= table.chunks {
                        return;
                    }
                    let rows = chunk_rows(&db, &table, chunk, blocks).await;
                    let failed = rows.is_err();
                    // Nobody listens any more, or this reader cannot go on.
                    if sender.send(rows.map(|rows| (chunk, rows))).await.is_err() || failed {
                        return;
                    }
                }
            })
        });
        Reading {
            chunks,
            handed: 0,
            tasks: tasks.collect(),
        }
    }

    async fn read(&mut self) -> Result<Option<Piece>> {
        let Some(table) = self.tables.front() else {
            return Ok(None);
        };
        let oid = table.relation.oid;
        Ok(Some(match self.step {
            Step::Begin => {
                ensure!(!self.readers.is_empty(), "`next` before `start`");
                let begin = Piece::Begin {
                    relation: table.relation.clone(),
                    at: self.at,
                    resumed: false,
                };
                self.reading = Some(self.spread(table.clone()));
                self.step = Step::Chunks;
                begin
            }
            Step::Chunks => {
                let reading = self.reading.as_mut().context("no reader is at work")?;
                // `None`: every reader has ended, and what they read was handed over.
                match reading.chunks.recv().await {
                    Some(read) => {
                        let (chunk, rows) = read?;
                        reading.handed += 1;
                        Piece::Chunk { oid, chunk, rows }
                    }
                    None => {
                        // A reader that ended without a word (it panicked) took a chunk
                        // with it: the table must not be called complete.
                        ensure!(
                            reading.handed == table.chunks,
                            "the readers ended after {} of the {} chunks of {}.{}",
                            reading.handed,
                            table.chunks,
                            table.relation.schema,
                            table.relation.name
                        );
                        self.reading = None;
                        self.tables.pop_front();
                        self.step = Step::Begin;
                        Piece::End { oid }
                    }
                }
            }
        }))
    }
}

/// Ends the server process of a slot's creation that was given up (see `PgSnapshot::create`).
struct GivenUp {
    url: String,
    /// `None` once the server has answered.
    pid: Option<i32>,
}

impl Drop for GivenUp {
    fn drop(&mut self) {
        let (Some(pid), Ok(runtime)) = (self.pid, tokio::runtime::Handle::try_current()) else {
            return;
        };
        let url = std::mem::take(&mut self.url);
        runtime.spawn(async move {
            let end = async {
                let (config, tls) = pg_connect::open(&url)?;
                let (db, connection) = config.connect(tls).await?;
                tokio::spawn(async move {
                    let _ = connection.await;
                });
                // Only a process of this role that still serves a replication session.
                let ended = db
                    .query(
                        "SELECT pg_terminate_backend(pid) FROM pg_stat_activity
                         WHERE pid = $1 AND backend_type = 'walsender' AND usename = current_user",
                        &[&pid],
                    )
                    .await?;
                anyhow::Ok(ended.len())
            };
            match tokio::time::timeout(Duration::from_secs(10), end).await {
                Ok(Ok(ended)) => info!(
                    pid,
                    ended, "the creation of a slot was given up; its server process is ended"
                ),
                Ok(Err(e)) => warn!(
                    pid,
                    error = %format!("{e:#}"),
                    "the creation of a slot was given up; its server process could not be ended"
                ),
                Err(_) => warn!(
                    pid,
                    "the creation of a slot was given up; ending its server process took too long"
                ),
            }
        });
    }
}

/// Numbers the temporary slots of this process.
static SLOTS: AtomicU32 = AtomicU32::new(1);

/// The answer to `CREATE_REPLICATION_SLOT`: slot name, consistent point, snapshot name,
/// output plugin.
fn created(rows: &[Vec<Option<impl AsRef<[u8]>>>]) -> Result<(Lsn, Option<String>)> {
    let row = rows
        .first()
        .context("the server did not answer the creation of the slot")?;
    ensure!(
        row.len() >= 3,
        "unexpected answer to the creation of a slot"
    );
    let text = |i: usize| -> Option<String> {
        row[i]
            .as_ref()
            .map(|value| String::from_utf8_lossy(value.as_ref()).into_owned())
    };
    let point = text(1).context("the slot has no consistent point")?;
    let at = parse_lsn(&point).with_context(|| format!("consistent point: {point}"))?;
    Ok((at, text(2)))
}

async fn definitions(db: &Client, oids: &[u32]) -> Result<HashMap<u32, String>> {
    let rows = db.query(DEFINITION, &[&oids]).await?;
    Ok(rows.iter().map(|row| (row.get(0), row.get(1))).collect())
}

async fn refuse(db: &Client, oids: &[u32]) -> Result<()> {
    // From PostgreSQL 18 a publication may publish generated columns; a snapshot leaves
    // them out, as the stream does without that option.
    let version = db
        .query_one("SELECT current_setting('server_version_num')::int4", &[])
        .await?;
    if version.get::<_, i32>(0) >= 180_000 {
        let generated = db
            .query_opt(
                "SELECT pubgencols::text FROM pg_publication WHERE pubname = $1",
                &[&publication()],
            )
            .await?;
        if let Some(row) = generated {
            let option: &str = row.get(0);
            ensure!(
                option == "n",
                "the publication {} publishes generated columns \
                 (publish_generated_columns), which a snapshot does not read. Take the option \
                 away, or start without a snapshot (CDC_SNAPSHOT=never)",
                publication()
            );
        }
    }
    let refused: Vec<String> = db
        .query(REFUSED, &[&oids, &publication()])
        .await?
        .iter()
        .filter_map(|row| {
            let reason: Option<String> = row.get(1);
            reason.map(|reason| format!("{}: {reason}", row.get::<_, String>(0)))
        })
        .collect();
    ensure!(
        refused.is_empty(),
        "a snapshot cannot be taken of these tables of the publication {} ({}). \
         Take them out of the publication, or start without a snapshot (CDC_SNAPSHOT=never)",
        publication(),
        refused.join("; ")
    );
    Ok(())
}

/// The table as the snapshot's transaction sees it.
async fn describe(reader: &Client, oid: u32, name: &str, chunk_blocks: u32) -> Result<Table> {
    let head = reader
        .query_one(
            "SELECT n.nspname::text, c.relname::text, c.relreplident::text,
                    pg_relation_size(c.oid) / current_setting('block_size')::int8
             FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE c.oid = $1",
            &[&oid],
        )
        .await
        .with_context(|| format!("reading the definition of {name}"))?;
    let identity: &str = head.get(2);
    let blocks = u64::try_from(head.get::<_, i64>(3)).context("size of the table")?;
    let (mut columns, mut kinds, mut quoted) = (vec![], vec![], vec![]);
    for row in reader.query(COLUMNS, &[&oid]).await? {
        let type_oid: u32 = row.get(2);
        let (type_schema, type_base): (&str, &str) = (row.get(5), row.get(6));
        let (type_name, kind) = named(type_oid, type_schema, type_base);
        columns.push(Column {
            name: row.get(0),
            type_oid,
            type_name,
            type_mod: row.get(3),
            is_key: row.get(4),
        });
        kinds.push(kind);
        quoted.push(row.get::<_, String>(1));
    }
    ensure!(!columns.is_empty(), "{name} has no column to read");
    let chunks = blocks.div_ceil(u64::from(chunk_blocks)).max(1);
    Ok(Table {
        relation: Arc::new(Relation {
            oid,
            schema: head.get(0),
            name: head.get(1),
            identity: *identity.as_bytes().first().context("replica identity")?,
            columns,
        }),
        kinds,
        select: format!("SELECT {} FROM ONLY {name}", quoted.join(", ")),
        chunks: u32::try_from(chunks).context("too many chunks")?,
    })
}

/// The name and the kind of a type as the decoder of the stream has them: from its table
/// for a type the server has from its installation, and from what the server would send for
/// any other, which is the type itself or the base type of a domain.
fn named(oid: u32, base_schema: &str, base_name: &str) -> (String, Kind) {
    if let Some(name) = types::built_in(oid) {
        return (name, types::kind(oid));
    }
    if oid < FIRST_NAMED_TYPE {
        return (types::unknown(oid), Kind::Text);
    }
    match base_schema {
        "pg_catalog" => (base_name.to_owned(), types::kind_by_name(base_name)),
        _ => (format!("{base_schema}.{base_name}"), Kind::Text),
    }
}

async fn chunk_rows(reader: &Client, table: &Table, chunk: u32, blocks: u32) -> Result<Vec<Tuple>> {
    let first = u64::from(chunk) * u64::from(blocks);
    // What was appended after the size was read is not in the snapshot; the last chunk
    // has no upper end all the same.
    let range = match chunk + 1 < table.chunks {
        true => format!(
            "ctid >= '({first},0)'::tid AND ctid < '({},0)'::tid",
            first + u64::from(blocks)
        ),
        false => format!("ctid >= '({first},0)'::tid"),
    };
    let copy = format!("COPY ({} WHERE {range}) TO STDOUT", table.select);
    let stream = reader.copy_out(copy.as_str()).await?;
    let mut stream = std::pin::pin!(stream);
    let mut rows = vec![];
    // A message of the server is one row, but nothing here relies on it.
    let mut pending: Vec<u8> = vec![];
    while let Some(bytes) = stream.next().await {
        pending.extend_from_slice(&bytes?);
        let mut start = 0;
        while let Some(end) = pending[start..].iter().position(|b| *b == b'\n') {
            rows.push(row_of(&pending[start..start + end], &table.kinds)?);
            start += end + 1;
        }
        pending.drain(..start);
    }
    ensure!(pending.is_empty(), "the copy ended in the middle of a row");
    Ok(rows)
}

/// One line of `COPY` text as the values of a row.
fn row_of(line: &[u8], kinds: &[Kind]) -> Result<Tuple> {
    let mut row = Vec::with_capacity(kinds.len());
    let mut fields = line.split(|b| *b == b'\t');
    for kind in kinds {
        let field = fields.next().context("a row with too few values")?;
        row.push(match field {
            b"\\N" => Value::Null,
            _ => types::convert(*kind, String::from_utf8(unescape(field)?)?)?,
        });
    }
    ensure!(fields.next().is_none(), "a row with too many values");
    Ok(row)
}

/// A field of `COPY` text without its escapes. A tab or a newline inside a value is always
/// escaped, which is why a line can be cut at them before this.
fn unescape(field: &[u8]) -> Result<Vec<u8>> {
    let mut out = Vec::with_capacity(field.len());
    let mut bytes = field.iter().copied().peekable();
    while let Some(byte) = bytes.next() {
        if byte != b'\\' {
            out.push(byte);
            continue;
        }
        let next = bytes.next().context("a value that ends in a backslash")?;
        out.push(match next {
            b'b' => 8,
            b'f' => 12,
            b'n' => b'\n',
            b'r' => b'\r',
            b't' => b'\t',
            b'v' => 11,
            b'0'..=b'7' => {
                let mut value = u32::from(next - b'0');
                for _ in 0..2 {
                    match bytes.peek() {
                        Some(digit @ b'0'..=b'7') => {
                            value = value * 8 + u32::from(digit - b'0');
                            bytes.next();
                        }
                        _ => break,
                    }
                }
                value as u8
            }
            b'x' => {
                let mut value = None;
                for _ in 0..2 {
                    match bytes.peek().and_then(|b| char::from(*b).to_digit(16)) {
                        Some(digit) => {
                            value = Some(value.unwrap_or(0) * 16 + digit);
                            bytes.next();
                        }
                        None => break,
                    }
                }
                match value {
                    Some(value) => value as u8,
                    // Not followed by a hex digit: the character itself.
                    None => b'x',
                }
            }
            other => other,
        });
    }
    Ok(out)
}

impl Snapshot for PgSnapshot {
    async fn tables(&mut self) -> Result<Vec<TableId>, Error> {
        self.published()
            .await
            .context("reading the tables of the publication")
            .map_err(classify)
    }

    async fn create_slot(&mut self) -> Result<Lsn, Error> {
        self.main_slot()
            .await
            .context("creating the replication slot")
            .map_err(classify)
    }

    async fn start(&mut self, tables: Vec<TableProgress>) -> Result<(), Error> {
        let begun = self.begin(tables).await.context("taking the snapshot");
        begun.map_err(
            |e| match e.chain().any(|c| c.is::<Changed>() || c.is::<Gone>()) {
                true => Error::transient(e),
                false => classify(e),
            },
        )
    }

    async fn next(&mut self) -> Result<Option<Piece>, Error> {
        self.read()
            .await
            .context("reading the snapshot")
            .map_err(classify)
    }

    async fn close(self) -> Result<(), Error> {
        // The transactions end with their connections.
        drop(self);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_line_of_copy_text_is_a_row() {
        let kinds = [Kind::Int, Kind::Text, Kind::Bool, Kind::Text, Kind::Float];
        let row = row_of(b"7\ta\\tb\\nc\\\\d\tt\t\\N\t1.5", &kinds).unwrap();
        assert_eq!(
            row,
            vec![
                Value::Int(7),
                Value::Text("a\tb\nc\\d".into()),
                Value::Bool(true),
                Value::Null,
                Value::Float(1.5),
            ]
        );
        // An empty text is not NULL.
        assert_eq!(
            row_of(b"\t", &[Kind::Text, Kind::Text]).unwrap(),
            vec![Value::Text(String::new()), Value::Text(String::new())]
        );
        assert!(row_of(b"1", &[Kind::Int, Kind::Int]).is_err());
        assert!(row_of(b"1\t2", &[Kind::Int]).is_err());
        assert!(row_of(b"x", &[Kind::Int]).is_err());
    }

    #[test]
    fn escapes_of_copy_text() {
        let text = |field: &[u8]| String::from_utf8(unescape(field).unwrap()).unwrap();
        assert_eq!(text(b"plain"), "plain");
        assert_eq!(text(b"\\b\\f\\n\\r\\t\\v"), "\u{8}\u{c}\n\r\t\u{b}");
        assert_eq!(text(b"\\101\\x41\\x4a\\7"), "AAJ\u{7}");
        // The backslash before anything else stands for that character.
        assert_eq!(text(b"\\\\N \\q \\xg"), "\\N q xg");
        // Bytes of one character may be written apart.
        assert_eq!(text(b"\\355\\225\\234"), "한");
        assert!(unescape(b"end\\").is_err());
    }

    #[test]
    fn types_are_named_as_the_stream_names_them() {
        assert_eq!(named(20, "pg_catalog", "int8"), ("int8".into(), Kind::Int));
        // A domain over bigint, and an enum.
        assert_eq!(
            named(16390, "pg_catalog", "int8"),
            ("int8".into(), Kind::Int)
        );
        assert_eq!(
            named(16385, "public", "mood"),
            ("public.mood".into(), Kind::Text)
        );
        // An enum of the user's that is called `bool` is not a boolean.
        assert_eq!(
            named(16400, "public", "bool"),
            ("public.bool".into(), Kind::Text)
        );
        // A type of the installation that the table does not list.
        assert_eq!(
            named(1033, "pg_catalog", "aclitem"),
            ("oid:1033".into(), Kind::Text)
        );
    }

    #[test]
    fn the_answer_to_the_creation_of_a_slot() {
        let row = |point: &str, snapshot: Option<&str>| {
            vec![vec![
                Some("s".as_bytes().to_vec()),
                Some(point.as_bytes().to_vec()),
                snapshot.map(|s| s.as_bytes().to_vec()),
                Some("pgoutput".as_bytes().to_vec()),
            ]]
        };
        assert_eq!(
            created(&row("0/19D46C8", Some("00000003-00000002-1"))).unwrap(),
            (0x19D_46C8, Some("00000003-00000002-1".into()))
        );
        assert_eq!(created(&row("1/0", None)).unwrap(), (1 << 32, None));
        assert!(created(&row("nowhere", None)).is_err());
        assert!(created(&Vec::<Vec<Option<Vec<u8>>>>::new()).is_err());
    }
}
