//! Runs the planned workload: one connection per session, every transaction's SQL written to
//! a file before it is sent, and its outcome written to the journal afterwards.
//!
//! The journal is what the verifier compares the sink with (notes/v0.4-spec.md 3.7): a
//! transaction recorded as committed must be in the sink, one recorded as rolled back must
//! not, and neither may a statement inside a savepoint that was rolled back. A transaction
//! whose connection was lost while it committed has an unknown outcome and says so.
use crate::plan::{
    own_tables, own_tables_sql, Again, Body, End, Session, Settings, Statement, Transaction,
};
use anyhow::{Context, Result};
use postgres::Client;
use serde_json::{json, Value};
use std::{
    fs::{self, File},
    io::{BufWriter, Write},
    path::PathBuf,
    sync::Mutex,
    thread,
    time::{Duration, Instant},
};
use tracing::{info, warn};

pub struct Options {
    pub settings: Settings,
    /// One JSON line per transaction.
    pub journal: Option<PathBuf>,
    /// Directory for `session-N.sql`.
    pub sql_log: Option<PathBuf>,
    /// Write the SQL and send nothing.
    pub plan_only: bool,
    /// Wait of each session between two transactions.
    pub pause: Duration,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Outcome {
    Committed,
    RolledBack,
    /// The connection was lost while the transaction was being committed.
    Unknown,
}

impl Outcome {
    fn name(self) -> &'static str {
        match self {
            Self::Committed => "committed",
            Self::RolledBack => "rolled_back",
            Self::Unknown => "unknown",
        }
    }
}

#[derive(Default, Clone, Copy)]
struct Totals {
    committed: u64,
    rolled_back: u64,
    unknown: u64,
    /// Rolled back because a statement failed, not because the plan said so.
    failed: u64,
    /// DDL statements that were carried out.
    ddl: u64,
    reconnects: u64,
}

/// The publication the pipeline collects, and the role the verifier reads the source with.
/// The publication the tables of the load are added to: `CDC_PUBLICATION`, or the lab's.
fn publication() -> String {
    std::env::var("CDC_PUBLICATION").unwrap_or_else(|_| "row_lab_pub".into())
}
const VERIFIER: &str = "cdc_verifier";
/// The role of the pipeline, which reads a table when it takes a snapshot of it.
const REPLICATOR: &str = "cdc_replicator";

/// How long a session keeps trying to reach the server again.
const RECONNECT_FOR: Duration = Duration::from_secs(180);
/// How long a transaction the plan relies on is sent again before the load gives up.
const INSIST_FOR: Duration = Duration::from_secs(180);

fn connect(url: &str) -> Result<Client> {
    pg_connect::client(url).context("connecting to the source")
}

fn reconnect(url: &str, session: u64) -> Result<Client> {
    let started = Instant::now();
    loop {
        match connect(url) {
            Ok(db) => return Ok(db),
            Err(e) if started.elapsed() < RECONNECT_FOR => {
                warn!(session, error = %format_args!("{e:#}"), "no connection; trying again");
                thread::sleep(Duration::from_secs(1));
            }
            Err(e) => return Err(e),
        }
    }
}

fn code(e: &postgres::Error) -> String {
    e.code()
        .map_or_else(|| e.to_string(), |code| code.code().to_string())
}

/// Runs one statement and returns the rows it changed, or the SQLSTATE (or the text) of
/// the error.
fn send(db: &mut Client, statement: &Statement) -> Result<u64, String> {
    let sent = match &statement.body {
        // SAVEPOINT and the like, and the pause, which returns a row.
        Body::Sql(sql) if statement.n == 0 => db.batch_execute(sql).map(|()| 0),
        Body::Sql(sql) => db.execute(sql.as_str(), &[]),
        Body::Copy { sql, data } => {
            let mut writer = db.copy_in(sql.as_str()).map_err(|e| code(&e))?;
            writer
                .write_all(data.as_bytes())
                .map_err(|e| e.to_string())?;
            writer.finish()
        }
    };
    sent.map_err(|e| code(&e))
}

/// Whether the answer to a statement was lost with the connection, so that the server may
/// have carried the statement out all the same. The client learns that the connection is
/// closed a moment after the error, hence the look at the error itself: no SQLSTATE, a
/// connection failure (08), or the server going down (57).
fn lost(db: &Client, e: &postgres::Error) -> bool {
    db.is_closed()
        || e.code().is_none_or(|code| {
            let code = code.code();
            code.starts_with("08") || code.starts_with("57")
        })
}

/// Sends one transaction. Returns its outcome, the rows each numbered statement changed,
/// and the error that ended it, if one did.
fn execute(
    db: &mut Client,
    transaction: &Transaction,
    run: u64,
) -> (Outcome, Vec<u64>, Option<String>) {
    let mut rows = vec![];
    if let Err(e) = db.batch_execute("BEGIN") {
        return (Outcome::RolledBack, rows, Some(code(&e)));
    }
    for statement in &transaction.statements {
        match send(db, statement) {
            Ok(changed) if statement.n > 0 => rows.push(changed),
            Ok(_) => {}
            Err(e) => {
                // A deadlock, a key another session took first, a lost connection: the
                // transaction cannot commit any more.
                if !db.is_closed() {
                    let _ = db.batch_execute("ROLLBACK");
                }
                return (Outcome::RolledBack, rows, Some(e));
            }
        }
    }
    let gid = transaction.gid(run);
    let prepare = format!("PREPARE TRANSACTION '{gid}'");
    let (last, done) = match transaction.end {
        End::Commit => ("COMMIT".to_string(), Outcome::Committed),
        End::Rollback => ("ROLLBACK".to_string(), Outcome::RolledBack),
        End::PrepareCommit => (format!("COMMIT PREPARED '{gid}'"), Outcome::Committed),
        End::PrepareRollback => (format!("ROLLBACK PREPARED '{gid}'"), Outcome::RolledBack),
    };
    if matches!(transaction.end, End::PrepareCommit | End::PrepareRollback) {
        if let Err(e) = db.batch_execute(&prepare) {
            if lost(db, &e) {
                // Prepared or not: this connection will not finish it.
                return (Outcome::Unknown, rows, Some(code(&e)));
            }
            let _ = db.batch_execute("ROLLBACK");
            return (Outcome::RolledBack, rows, Some(code(&e)));
        }
    }
    match db.batch_execute(&last) {
        Ok(()) => (done, rows, None),
        // The server may have carried it out before the connection went.
        Err(e) if lost(db, &e) && done == Outcome::Committed => {
            (Outcome::Unknown, rows, Some(code(&e)))
        }
        Err(e) if lost(db, &e) && transaction.end == End::PrepareRollback => {
            (Outcome::Unknown, rows, Some(code(&e)))
        }
        Err(e) => {
            if !db.is_closed() {
                let _ = db.batch_execute("ROLLBACK");
            }
            (Outcome::RolledBack, rows, Some(code(&e)))
        }
    }
}

/// A transaction that was prepared when the connection went stays prepared: it keeps its
/// locks, and the WAL from its start on, until somebody ends it. Rolls it back if it is
/// there; then its outcome is known after all.
fn abandon_prepared(db: &mut Client, gid: &str) -> Result<bool> {
    let prepared = db
        .query_opt("SELECT 1 FROM pg_prepared_xacts WHERE gid = $1", &[&gid])?
        .is_some();
    if prepared {
        db.batch_execute(&format!("ROLLBACK PREPARED '{gid}'"))?;
        warn!(%gid, "rolled back a transaction that was left prepared");
    }
    Ok(prepared)
}

/// A table as a schema version of the sink describes it: schema, name, replica identity,
/// and of each column the name, the type and whether the server marks it as part of the
/// identity. Read for the journal only; the plan does not look at it.
fn describe(db: &mut Client, table: &str) -> Result<Value, postgres::Error> {
    let row = db.query_one(
        "SELECT jsonb_build_array(n.nspname, c.relname, c.relreplident::text,
                  (SELECT jsonb_agg(jsonb_build_object(
                            'name', a.attname, 'type_oid', a.atttypid::int8, 'type_mod', a.atttypmod,
                            'key', CASE c.relreplident
                                     WHEN 'f' THEN true
                                     WHEN 'n' THEN false
                                     ELSE EXISTS (SELECT FROM pg_index i
                                                  WHERE i.indrelid = c.oid AND a.attnum = ANY (i.indkey)
                                                    AND CASE c.relreplident WHEN 'i' THEN i.indisreplident
                                                                            ELSE i.indisprimary END)
                                   END) ORDER BY a.attnum)
                   FROM pg_attribute a
                   WHERE a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped))::text
         FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
         WHERE c.oid = to_regclass($1)",
        &[&table],
    )?;
    Ok(serde_json::from_str(row.get(0)).unwrap_or(Value::Null))
}

/// Sends a transaction of the kind the plan relies on until it is committed. Returns the
/// rows of its statements and, for DDL, what the journal records of it: the table, whether
/// its schema is another one now, and the schema.
fn insist(
    db: &mut Client,
    url: &str,
    transaction: &Transaction,
    again: &Again,
    run: u64,
    reconnects: &mut u64,
) -> Result<(Vec<u64>, Option<Value>)> {
    let started = Instant::now();
    let mut before: Option<Value> = None;
    let mut last = String::new();
    while started.elapsed() < INSIST_FOR {
        if db.is_closed() {
            *db = reconnect(url, transaction.session)?;
            *reconnects += 1;
        }
        if let (Again::Ddl { table }, None) = (again, &before) {
            // Before the first attempt: a later one may find the statement carried out.
            match describe(db, table) {
                Ok(schema) => before = Some(schema),
                Err(e) => {
                    last = code(&e);
                    thread::sleep(Duration::from_millis(200));
                    continue;
                }
            }
        }
        let (outcome, rows, error) = execute(db, transaction, run);
        let committed = match (outcome, again) {
            (Outcome::Committed, _) => true,
            // Carried out or not: the statement can be sent again.
            (_, Again::Ddl { .. }) => false,
            (Outcome::RolledBack, Again::Write { .. }) => false,
            (Outcome::Unknown, Again::Write { committed }) => {
                *db = reconnect(url, transaction.session)?;
                *reconnects += 1;
                match db.query_opt(committed.as_str(), &[]) {
                    Ok(found) => found.is_some(),
                    Err(e) => {
                        // Not known yet; sending it again would be refused if it is there.
                        warn!(error = %code(&e), "could not see whether the transaction is committed; again");
                        thread::sleep(Duration::from_millis(200));
                        let found = reconnect(url, transaction.session)?
                            .query_opt(committed.as_str(), &[])
                            .with_context(|| format!("looking for {}", transaction.gid(run)))?;
                        found.is_some()
                    }
                }
            }
        };
        if committed {
            let Again::Ddl { table } = again else {
                return Ok((rows, None));
            };
            // The schema the DDL left. Nothing else changes this table.
            loop {
                if db.is_closed() {
                    *db = reconnect(url, transaction.session)?;
                    *reconnects += 1;
                }
                match describe(db, table) {
                    Ok(schema) => {
                        let changed = before.as_ref() != Some(&schema);
                        let ddl = json!({"table": table, "changed": changed, "schema": schema});
                        return Ok((rows, Some(ddl)));
                    }
                    Err(e) if started.elapsed() < INSIST_FOR => {
                        warn!(error = %code(&e), "could not read the schema after DDL; again");
                        thread::sleep(Duration::from_millis(200));
                    }
                    Err(e) => return Err(e).context("reading the schema after DDL"),
                }
            }
        }
        last = error.unwrap_or_default();
        thread::sleep(Duration::from_millis(200));
    }
    anyhow::bail!(
        "{} was not committed within {} s: {last}",
        transaction.gid(run),
        INSIST_FOR.as_secs()
    )
}

fn journal_line(
    settings: &Settings,
    transaction: &Transaction,
    outcome: Outcome,
    rows: &[u64],
    error: Option<&str>,
    ddl: Option<&Value>,
) -> String {
    let statements: Vec<_> = transaction
        .statements
        .iter()
        .filter(|s| s.n > 0)
        .map(|s| {
            json!({
                "n": s.n,
                "kind": s.kind,
                "undone": s.undone,
                // Missing: the transaction ended before this statement was sent.
                "rows": rows.get(s.n as usize - 1),
            })
        })
        .collect();
    json!({
        "run": settings.run,
        "session": transaction.session,
        "seq": transaction.seq,
        "marker": transaction.marker,
        "planned": format!("{:?}", transaction.end),
        "outcome": outcome.name(),
        "error": error,
        "statements": statements,
        // Of a DDL transaction: the table, whether its schema changed, and the schema.
        "ddl": ddl,
    })
    .to_string()
}

fn session(
    options: &Options,
    url: &str,
    number: u64,
    journal: &Mutex<Option<BufWriter<File>>>,
) -> Result<Totals> {
    let settings = options.settings;
    let mut plan = Session::new(settings, number);
    let mut sql = match &options.sql_log {
        Some(dir) => Some(BufWriter::new(File::create(
            dir.join(format!("session-{number}.sql")),
        )?)),
        None => None,
    };
    let mut db = if options.plan_only {
        None
    } else {
        Some(reconnect(url, number)?)
    };
    let mut totals = Totals::default();
    for _ in 0..settings.transactions {
        let transaction = plan.next();
        if let Some(sql) = &mut sql {
            // Before it is sent: the file shows what the session meant to do even if the
            // process is killed in the middle.
            sql.write_all(transaction.script(settings.run).as_bytes())?;
        }
        let Some(connection) = &mut db else {
            continue;
        };
        thread::sleep(options.pause);
        if connection.is_closed() {
            *connection = reconnect(url, number)?;
            totals.reconnects += 1;
        }
        let mut ddl = None;
        let (mut outcome, rows, error) = match &transaction.again {
            None => execute(connection, &transaction, settings.run),
            Some(again) => {
                let (rows, record) = insist(
                    connection,
                    url,
                    &transaction,
                    again,
                    settings.run,
                    &mut totals.reconnects,
                )?;
                totals.ddl += u64::from(record.is_some());
                ddl = record;
                (Outcome::Committed, rows, None)
            }
        };
        if outcome == Outcome::Unknown {
            // The old connection may not have noticed yet that it is dead.
            *connection = reconnect(url, number)?;
            totals.reconnects += 1;
            if abandon_prepared(connection, &transaction.gid(settings.run))? {
                outcome = Outcome::RolledBack;
            }
        }
        match outcome {
            Outcome::Committed => totals.committed += 1,
            Outcome::Unknown => totals.unknown += 1,
            Outcome::RolledBack => {
                totals.rolled_back += 1;
                totals.failed += u64::from(error.is_some());
            }
        }
        if let Some(journal) = journal.lock().unwrap_or_else(|p| p.into_inner()).as_mut() {
            let line = journal_line(
                &settings,
                &transaction,
                outcome,
                &rows,
                error.as_deref(),
                ddl.as_ref(),
            );
            writeln!(journal, "{line}")?;
            if outcome != Outcome::RolledBack {
                // A committed transaction that the journal does not know would be reported
                // as one the sink should not have.
                journal.flush()?;
            }
        }
    }
    if let Some(sql) = &mut sql {
        sql.flush()?;
    }
    Ok(totals)
}

/// The table the unpublished transactions write to, and prepared transactions a run that was
/// killed left behind: they would hold back the WAL and the oldest transaction id for ever.
///
/// And the tables of the sessions: all of them before the first session starts, published
/// in the transaction that creates them, so that every change of theirs is collected and the
/// publication does not change while the load runs (notes/v0.5-spec.md 3.11).
///
/// Everything here can be done twice, and is, if the connection is lost in the middle.
fn prepare(url: &str, settings: &Settings) -> Result<()> {
    let started = Instant::now();
    loop {
        match prepare_once(url, settings) {
            Ok(()) => return Ok(()),
            Err(e)
                if started.elapsed() < RECONNECT_FOR
                    && e.downcast_ref::<postgres::Error>().is_some_and(|e| {
                        e.is_closed()
                            || e.code().is_none_or(|code| {
                                code.code().starts_with("08") || code.code().starts_with("57")
                            })
                    }) =>
            {
                warn!(error = %format_args!("{e:#}"), "the connection was lost while preparing; again");
                thread::sleep(Duration::from_secs(1));
            }
            Err(e) => return Err(e),
        }
    }
}

fn prepare_once(url: &str, settings: &Settings) -> Result<()> {
    let run = settings.run;
    let mut db = reconnect(url, 0)?;
    db.batch_execute("CREATE TABLE IF NOT EXISTS public.load_other(x int, pad text)")?;
    let mut tx = db.transaction()?;
    let mut names = vec![];
    for session in 0..settings.sessions {
        tx.batch_execute(&own_tables_sql(run, session))?;
        let (table, log) = own_tables(run, session);
        names.extend([table, log]);
    }
    // Who makes a published table lets the verifier and the pipeline read it. Without the
    // publication or the roles (a database `cdc setup source` has not seen) the load still
    // runs.
    let unpublished: Vec<String> = tx
        .query(
            "SELECT name FROM unnest($1::text[]) AS name
             WHERE EXISTS (SELECT FROM pg_publication WHERE pubname = $2)
               AND NOT EXISTS (SELECT FROM pg_publication_rel r JOIN pg_publication p ON p.oid = r.prpubid
                               WHERE p.pubname = $2 AND r.prrelid = name::regclass)",
            &[&names, &publication()],
        )?
        .iter()
        .map(|row| row.get(0))
        .collect();
    if !unpublished.is_empty() {
        tx.batch_execute(&format!(
            "ALTER PUBLICATION {} ADD TABLE {}",
            publication(),
            unpublished.join(", ")
        ))?;
    }
    for role in [VERIFIER, REPLICATOR] {
        if tx
            .query_opt("SELECT 1 FROM pg_roles WHERE rolname = $1", &[&role])?
            .is_some()
        {
            tx.batch_execute(&format!("GRANT SELECT ON {} TO {role}", names.join(", ")))?;
        }
    }
    tx.commit()?;
    let left = db.query(
        "SELECT gid FROM pg_prepared_xacts WHERE gid LIKE $1",
        &[&format!("load-r{run}-%")],
    )?;
    for row in left {
        let gid: String = row.get(0);
        warn!(%gid, "rolling back a prepared transaction of an earlier run");
        db.batch_execute(&format!("ROLLBACK PREPARED '{gid}'"))?;
    }
    Ok(())
}

/// Runs the load and prints one line with what happened.
pub fn run(options: &Options, url: &str) -> Result<()> {
    let settings = options.settings;
    if let Some(dir) = &options.sql_log {
        fs::create_dir_all(dir)?;
    }
    let journal = match (&options.journal, options.plan_only) {
        (Some(path), false) => Some(BufWriter::new(
            File::create(path).with_context(|| format!("journal {}", path.display()))?,
        )),
        _ => None,
    };
    let journal = Mutex::new(journal);
    if !options.plan_only {
        prepare(url, &settings)?;
    }
    info!(?settings, plan_only = options.plan_only, "load starts");
    let started = Instant::now();
    let results: Vec<Result<Totals>> = thread::scope(|scope| {
        let handles: Vec<_> = (0..settings.sessions)
            .map(|number| {
                let journal = &journal;
                scope.spawn(move || session(options, url, number, journal))
            })
            .collect();
        handles
            .into_iter()
            .map(|h| h.join().expect("session thread"))
            .collect()
    });
    if let Some(journal) = journal.lock().unwrap_or_else(|p| p.into_inner()).as_mut() {
        journal.flush()?;
    }
    let mut totals = Totals::default();
    for result in results {
        let one = result?;
        totals.committed += one.committed;
        totals.rolled_back += one.rolled_back;
        totals.unknown += one.unknown;
        totals.failed += one.failed;
        totals.ddl += one.ddl;
        totals.reconnects += one.reconnects;
    }
    println!(
        "load seed={} run={} sessions={} transactions={} committed={} rolled_back={} \
         failed={} unknown={} reconnects={} ddl={} seconds={:.1}",
        settings.seed,
        settings.run,
        settings.sessions,
        settings.sessions * settings.transactions,
        totals.committed,
        totals.rolled_back,
        totals.failed,
        totals.unknown,
        totals.reconnects,
        totals.ddl,
        started.elapsed().as_secs_f32()
    );
    Ok(())
}
