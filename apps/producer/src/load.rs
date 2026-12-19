//! Runs the planned workload: one connection per session, every transaction's SQL written to
//! a file before it is sent, and its outcome written to the journal afterwards.
//!
//! The journal is what the verifier compares the sink with (notes/v0.4-spec.md 3.7): a
//! transaction recorded as committed must be in the sink, one recorded as rolled back must
//! not, and neither may a statement inside a savepoint that was rolled back. A transaction
//! whose connection was lost while it committed has an unknown outcome and says so.
use crate::plan::{
    own_tables, own_tables_sql, Body, End, Session, Settings, Statement, Transaction,
};
use anyhow::{Context, Result};
use postgres::{Client, NoTls};
use serde_json::json;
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
    reconnects: u64,
}

/// The publication the pipeline collects, and the role the verifier reads the source with.
const PUBLICATION: &str = "row_lab_pub";
const VERIFIER: &str = "cdc_verifier";

/// How long a session keeps trying to reach the server again.
const RECONNECT_FOR: Duration = Duration::from_secs(180);

fn connect(url: &str) -> Result<Client> {
    Client::connect(url, NoTls).context("connecting to the source")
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

fn journal_line(
    settings: &Settings,
    transaction: &Transaction,
    outcome: Outcome,
    rows: &[u64],
    error: Option<&str>,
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
        let (mut outcome, rows, error) = execute(connection, &transaction, settings.run);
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
            let line = journal_line(&settings, &transaction, outcome, &rows, error.as_deref());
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
    // Who makes a published table lets the verifier read it. Without the publication or
    // the role (a database `cdc setup source` has not seen) the load still runs.
    let unpublished: Vec<String> = tx
        .query(
            "SELECT name FROM unnest($1::text[]) AS name
             WHERE EXISTS (SELECT FROM pg_publication WHERE pubname = $2)
               AND NOT EXISTS (SELECT FROM pg_publication_rel r JOIN pg_publication p ON p.oid = r.prpubid
                               WHERE p.pubname = $2 AND r.prrelid = name::regclass)",
            &[&names, &PUBLICATION],
        )?
        .iter()
        .map(|row| row.get(0))
        .collect();
    if !unpublished.is_empty() {
        tx.batch_execute(&format!(
            "ALTER PUBLICATION {PUBLICATION} ADD TABLE {}",
            unpublished.join(", ")
        ))?;
    }
    if tx
        .query_opt("SELECT 1 FROM pg_roles WHERE rolname = $1", &[&VERIFIER])?
        .is_some()
    {
        tx.batch_execute(&format!(
            "GRANT SELECT ON {} TO {VERIFIER}",
            names.join(", ")
        ))?;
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
        totals.reconnects += one.reconnects;
    }
    println!(
        "load seed={} run={} sessions={} transactions={} committed={} rolled_back={} \
         failed={} unknown={} reconnects={} seconds={:.1}",
        settings.seed,
        settings.run,
        settings.sessions,
        settings.sessions * settings.transactions,
        totals.committed,
        totals.rolled_back,
        totals.failed,
        totals.unknown,
        totals.reconnects,
        started.elapsed().as_secs_f32()
    );
    Ok(())
}
