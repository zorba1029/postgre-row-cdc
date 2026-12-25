mod connector;
mod kafka;
mod tap;

use anyhow::{bail, ensure, Context, Result};
use cdc_core::{NoProbe, Point, Probe, SLOT};
use cdc_engine::{supervisor, Settings, SnapshotMode};
use cdc_telemetry as logging;
use postgres::{config::Host, Client, NoTls};
use std::sync::{
    atomic::{AtomicU32, Ordering},
    Arc,
};
use std::{
    env,
    process::ExitCode,
    str::FromStr,
    time::{SystemTime, UNIX_EPOCH},
};
use tracing::{error, info, warn};

const USAGE: &str = "cdc setup             both of the following
cdc setup source      create the table, publication, slot and the two roles on the source
cdc setup sink        create the tables on the sink and initialise it for the source
cdc setup [source] --no-slot
                      without the slot: the pipeline creates it at its first start and
                      delivers the rows that are in the tables then (a snapshot) before
                      the changes
cdc snapshot SCHEMA.TABLE...
                      ask for a new snapshot of these tables of the publication, in a sink
                      that is in use. The pipeline that is running ends (superseded); the
                      next one that is started reads the tables, then goes on with the stream
cdc snapshot --all    the same for every table of the publication
cdc inspect           print the events stored in the sink
cdc inspect --last N  a Kafka sink: the newest N records of each partition (default 20; 0: all)
cdc tap [--once]      print the replication stream, store nothing
cdc [--once] [--crash-at before-sink|mid-sink|after-sink|after-feedback|after-slot[:N]]

  CDC_SOURCE_URL        the database changes are read from, as a role that may replicate
                        and nothing else (`setup source` creates cdc_replicator)
  CDC_SINK_URL          the database events and the checkpoint are stored in, or a Kafka
                        sink: kafka://<host:port>[,<host:port>...]/<prefix>
  CDC_BATCH_ROWS        rows after which the pipeline commits at the end of the source
                        transaction it is in (default 1000); it also commits when nothing
                        is waiting, so this matters only while the source is faster
  CDC_SNAPSHOT          initial (default): a first start without a slot delivers the rows the
                        tables have; never: it creates the slot and delivers changes only
  CDC_SNAPSHOT_CHUNK_BLOCKS
                        blocks of a table a snapshot reads and stores at a time (default 512)
  CDC_SNAPSHOT_WORKERS  connections to the source that read a snapshot (default 4)
  CDC_SNAPSHOT_START_SECS  how long creating the slot or a snapshot may wait for the
                        transactions that are open (default 300); then it is tried again
  CDC_SNAPSHOT_TEST_PAUSE_MS
                        for tests: wait this long between making a snapshot and locking the tables
  CDC_SNAPSHOT_TEST_LOCK_PAUSE_MS
                        for tests: wait this long between the locks of the first reader and the next
  CDC_KAFKA_PARTITIONS, CDC_KAFKA_REPLICATION
                        a Kafka sink: of the topics it creates for tables (default 1, 1)
  CDC_KAFKA_TXN_TIMEOUT_MS
                        a Kafka sink: the longest one source transaction may take to send
                        (default 900000, the broker's own limit unless that was changed)
  CDC_KAFKA_QUEUE_KBYTES, CDC_KAFKA_INT8_AS_TEXT=1, CDC_KAFKA_CLIENT=name=value,...
                        a Kafka sink: memory of the client, int8 as text, client settings
  CDC_SOURCE_ADMIN_URL  used by `setup source` only: creates objects and roles on the source
  CDC_REPLICATOR_PASSWORD, CDC_VERIFIER_PASSWORD
                        used by `setup source` only, for a role it creates
Without them the lab databases of compose.yaml and the lab password are used.";

const LAB_SOURCE: &str = "postgresql://cdc_replicator:local_only@127.0.0.1:55432/row_lab";
const LAB_SOURCE_ADMIN: &str = "postgresql://postgres:local_only@127.0.0.1:55432/row_lab";
const LAB_PASSWORD: &str = "local_only";
/// The roles `setup source` creates: the pipeline's, and the verifier's, which may also read
/// the published table. Neither may write anything.
const REPLICATOR: (&str, &str) = ("cdc_replicator", "CDC_REPLICATOR_PASSWORD");
const VERIFIER: (&str, &str) = ("cdc_verifier", "CDC_VERIFIER_PASSWORD");
const LAB_SINK: &str = "postgresql://postgres:local_only@127.0.0.1:55436/row_sink";

/// Where changes are read from.
pub fn source_url() -> String {
    env::var("CDC_SOURCE_URL").unwrap_or_else(|_| LAB_SOURCE.into())
}

/// Where events and the checkpoint are stored.
fn sink_url() -> String {
    env::var("CDC_SINK_URL").unwrap_or_else(|_| LAB_SINK.into())
}

/// The connection `setup source` creates the source's objects with.
fn source_admin_url() -> String {
    env::var("CDC_SOURCE_ADMIN_URL").unwrap_or_else(|_| LAB_SOURCE_ADMIN.into())
}

fn connect(url: &str, what: &str) -> Result<Client> {
    Client::connect(url, NoTls).with_context(|| format!("connecting to the {what}"))
}

/// Host, port and database a URL points at.
fn target(url: &str) -> Result<(Vec<Host>, Vec<u16>, Option<String>)> {
    let config: postgres::Config = url.parse().context("invalid connection URL")?;
    Ok((
        config.get_hosts().to_vec(),
        config.get_ports().to_vec(),
        config.get_dbname().map(String::from),
    ))
}

/// The pipeline exists to take changes out of the source. Storing them in the database
/// they came from would put the write load, and a feedback loop through the WAL, back on it.
fn ensure_separate(source: &str, sink: &str) -> Result<()> {
    ensure!(
        target(source)? != target(sink)?,
        "CDC_SOURCE_URL and CDC_SINK_URL point at the same database; the sink must be a different one"
    );
    Ok(())
}

/// Ctrl+C or SIGTERM.
async fn stop_requested() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        if let Ok(mut term) = signal(SignalKind::terminate()) {
            tokio::select! {
                _ = tokio::signal::ctrl_c() => {}
                _ = term.recv() => {}
            }
            return;
        }
    }
    let _ = tokio::signal::ctrl_c().await;
}

/// `--crash-at`: ends the process with code 86 at one point, to test replay.
struct CrashProbe {
    point: Point,
    /// How many times the point is still passed before the process ends there.
    left: AtomicU32,
}

impl CrashProbe {
    fn new(at: CrashAt) -> Self {
        Self {
            point: at.point,
            left: AtomicU32::new(at.nth - 1),
        }
    }

    /// True when the process is to end at this point now.
    fn due(&self, point: Point) -> bool {
        if point != self.point {
            return false;
        }
        // The count only goes down, so what was read may be stale by one at most when two
        // threads pass the point at once; they do not: a sink is used by one task.
        let left = self.left.load(Ordering::SeqCst);
        if left == 0 {
            return true;
        }
        self.left.store(left - 1, Ordering::SeqCst);
        false
    }
}

impl Probe for CrashProbe {
    fn reached(&self, point: Point) {
        if self.due(point) {
            tracing::warn!(?point, "crash injected; exiting with code 86");
            std::process::exit(86)
        }
    }
}

/// `--crash-at POINT[:N]`: the point, and which time it is reached (from 1).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct CrashAt {
    point: Point,
    nth: u32,
}

impl FromStr for CrashAt {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, String> {
        let (point, nth) = match s.split_once(':') {
            Some((point, nth)) => (point, nth.parse::<u32>().ok().filter(|n| *n > 0)),
            None => (s, Some(1)),
        };
        let point: Point = point.parse()?;
        let nth = nth.ok_or("a point and, after a colon, which time it is reached (1 or more)")?;
        Ok(Self { point, nth })
    }
}

/// What the environment says about the pipeline itself, whatever the sink is.
fn settings() -> Result<Settings> {
    let mut settings = Settings::default();
    if let Some(rows) = kafka::var::<usize>("CDC_BATCH_ROWS")? {
        ensure!(rows > 0, "CDC_BATCH_ROWS must be at least 1");
        settings.batch_rows = rows;
    }
    settings.snapshot = match env::var("CDC_SNAPSHOT").ok().as_deref() {
        None | Some("initial") => SnapshotMode::Initial,
        Some("never") => SnapshotMode::Never,
        Some(other) => bail!("CDC_SNAPSHOT={other}: initial or never"),
    };
    if let Some(secs) = kafka::var::<u64>("CDC_SNAPSHOT_START_SECS")? {
        ensure!(secs > 0, "CDC_SNAPSHOT_START_SECS must be at least 1");
        settings.snapshot_start = std::time::Duration::from_secs(secs);
    }
    Ok(settings)
}

/// Blocks of a table that a snapshot reads as one chunk.
fn chunk_blocks() -> Result<u32> {
    let blocks = kafka::var::<u32>("CDC_SNAPSHOT_CHUNK_BLOCKS")?;
    ensure!(
        blocks != Some(0),
        "CDC_SNAPSHOT_CHUNK_BLOCKS must be at least 1"
    );
    Ok(blocks.unwrap_or(source_postgres::CHUNK_BLOCKS))
}

/// Connections that read a snapshot.
fn snapshot_workers() -> Result<u32> {
    let workers = kafka::var::<u32>("CDC_SNAPSHOT_WORKERS")?;
    ensure!(
        workers != Some(0),
        "CDC_SNAPSHOT_WORKERS must be at least 1"
    );
    Ok(workers.unwrap_or(source_postgres::WORKERS))
}

fn stream(once: bool, crash_at: Option<CrashAt>) -> Result<()> {
    let seed = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos() as u64;
    let probe: Arc<dyn Probe> = match crash_at {
        Some(at) => Arc::new(CrashProbe::new(at)),
        None => Arc::new(NoProbe),
    };
    let (source, sink) = (source_url(), sink_url());
    let settings = settings()?;
    // One name per process: start time and process id.
    let owner = format!("{seed:x}-{}", std::process::id());
    // Several threads: the readers of a snapshot turn the text of the rows into values at
    // the same time (notes/v0.7-spec.md 3.8). The engine itself does not rely on it; in the
    // simulation it runs on one thread.
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    let pause = kafka::var::<u64>("CDC_SNAPSHOT_TEST_PAUSE_MS")?.unwrap_or(0);
    let lock_pause = kafka::var::<u64>("CDC_SNAPSHOT_TEST_LOCK_PAUSE_MS")?.unwrap_or(0);
    let pause = std::time::Duration::from_millis(pause);
    let lock_pause = std::time::Duration::from_millis(lock_pause);
    if sink.starts_with(sink_kafka::SCHEME) {
        let mut connector =
            kafka::KafkaConnector::new(source, kafka::config(&sink)?, probe, owner)?
                .snapshot(chunk_blocks()?, snapshot_workers()?)
                .snapshot_pauses(pause, lock_pause);
        return runtime.block_on(supervisor::run(
            &mut connector,
            settings,
            once,
            seed,
            stop_requested(),
        ));
    }
    ensure_separate(&source, &sink)?;
    let mut connector = connector::PgConnector::new(source, sink, probe, owner, chunk_blocks()?)
        .snapshot_pause(pause)
        .snapshot_workers(snapshot_workers()?)
        .snapshot_lock_pause(lock_pause);
    runtime.block_on(supervisor::run(
        &mut connector,
        settings,
        once,
        seed,
        stop_requested(),
    ))
}

/// A role that may log in and replicate. One that exists is left as it is.
fn role(db: &mut Client, (name, variable): (&str, &str)) -> Result<()> {
    let exists = db
        .query_opt("SELECT 1 FROM pg_roles WHERE rolname=$1", &[&name])?
        .is_some();
    if exists {
        info!(role = %name, "the role exists; left unchanged");
        return Ok(());
    }
    let password = env::var(variable).unwrap_or_else(|_| LAB_PASSWORD.into());
    // CREATE ROLE takes no parameters; the server quotes the values.
    let create: String = db
        .query_one(
            "SELECT format('CREATE ROLE %I LOGIN REPLICATION PASSWORD %L', $1::text, $2::text)",
            &[&name, &password],
        )?
        .get(0);
    db.batch_execute(&create)?;
    info!(role = %name, "role created: may log in and replicate");
    Ok(())
}

/// Everything that is created on the source, with the administrator's connection. The
/// pipeline itself creates nothing there but its slot, and only when it is started without
/// one (`slot` unset here).
fn setup_source(slot: bool) -> Result<()> {
    let mut db = connect(&source_admin_url(), "source")?;
    db.batch_execute(include_str!("../../../sql/source.sql"))?;
    role(&mut db, REPLICATOR)?;
    role(&mut db, VERIFIER)?;
    // The verifier compares the tables with what the sink holds, and the pipeline reads a
    // table when it takes a snapshot of it. Whoever makes a published table lets both read
    // it: here the tables of the lab, in `producer load` the tables of its sessions.
    db.batch_execute(&format!(
        "GRANT SELECT ON public.orders, public.type_lab, public.order_items, public.accounts TO {}, {}",
        VERIFIER.0, REPLICATOR.0
    ))?;
    let existed = db
        .query_opt(
            "SELECT 1 FROM pg_replication_slots WHERE slot_name=$1",
            &[&SLOT],
        )?
        .is_some();
    if existed {
        // Whatever an earlier sink held of this slot is not in a sink initialised now.
        warn!(slot = %SLOT, "the slot exists; left unchanged");
    } else if !slot {
        info!(slot = %SLOT, "no slot created: the pipeline creates it at its first start");
    } else {
        db.query_one(
            "SELECT slot_name FROM pg_create_logical_replication_slot($1,'pgoutput')",
            &[&SLOT],
        )?;
        info!(slot = %SLOT, "slot created");
    }
    // The verifier's reference slot is dropped when its comparison ends. One that is left
    // (the verifier was killed) is read by nobody and keeps the source's WAL for ever.
    for row in db.query(
        "SELECT slot_name::text, pg_size_pretty(pg_current_wal_lsn() - restart_lsn)
         FROM pg_replication_slots WHERE slot_name LIKE 'verifier\\_%' AND NOT active",
        &[],
    )? {
        let (slot, kept): (String, Option<String>) = (row.get(0), row.get(1));
        warn!(%slot, wal_kept = %kept.unwrap_or_default(),
            "a slot of the verifier is left on the source and holds back its WAL; \
             `verifier reference stop` drops it");
    }
    Ok(())
}

/// Creates the sink's tables and records which source and which position it starts with.
/// It reads the source with the pipeline's own connection: what the pipeline may not see,
/// `setup sink` does not need.
fn setup_sink() -> Result<()> {
    let (source, sink) = (source_url(), sink_url());
    let kafka = match sink.starts_with(sink_kafka::SCHEME) {
        true => Some(kafka::config(&sink)?),
        false => None,
    };
    if kafka.is_none() {
        ensure_separate(&source, &sink)?;
    }
    let mut db = connect(&source, "source")?;
    // What the sink is initialised with: the source it belongs to and the slot's position.
    // Without a slot the position is 0/0, which says that none is recorded: the pipeline
    // creates the slot at its first start and records where it begins.
    let home = db.query_one(
        "SELECT (SELECT system_identifier::text FROM pg_control_system()),
                current_database()::text,
                (SELECT timeline_id FROM pg_control_checkpoint()),
                (SELECT count(*) FROM pg_replication_slots WHERE slot_name=$1),
                (SELECT confirmed_flush_lsn::text FROM pg_replication_slots WHERE slot_name=$1)",
        &[&SLOT],
    )?;
    let (system, database, timeline): (String, String, i32) =
        (home.get(0), home.get(1), home.get(2));
    let position = match home.get::<_, i64>(3) {
        0 => {
            info!(slot = %SLOT, "the source has no slot: the sink starts without a position");
            "0/0".to_owned()
        }
        _ => home
            .get::<_, Option<String>>(4)
            .context("the slot has no confirmed position")?,
    };
    if let Some(config) = kafka {
        let timeline = u32::try_from(timeline).context("timeline")?;
        return kafka::setup(config, &system, &database, timeline, &position);
    }

    let mut db = connect(&sink, "sink")?;
    // Events of the first format are not converted (notes/v0.5-spec.md, decision 8).
    let old_format = db
        .query_opt(
            "SELECT 1 FROM pg_attribute WHERE attrelid = to_regclass('public.row_events')
             AND attname = 'event' AND NOT attisdropped
             AND NOT EXISTS (SELECT FROM pg_attribute WHERE attrelid = to_regclass('public.row_events')
                             AND attname = 'schema_version' AND NOT attisdropped)",
            &[],
        )?
        .is_some();
    if old_format {
        bail!(
            "the sink holds events in the format of an earlier version, which this version \
             does not read or convert. Start over: drop public.row_events and \
             public.row_checkpoint in the sink and the slot {SLOT} on the source, then run \
             `cdc setup`"
        );
    }
    db.batch_execute(include_str!("../../../sql/sink.sql"))?;
    // An initialised sink is left as it is, whatever it says: only the start check decides
    // whether it fits this source.
    let initialised = db.execute(
        "INSERT INTO public.row_checkpoint(slot_name,system_identifier,database,timeline,generation,end_lsn)
         VALUES ($1,$2,$3,$4,0,$5::text::pg_lsn) ON CONFLICT (slot_name) DO NOTHING",
        &[&SLOT, &system, &database, &timeline, &position],
    )? == 1;
    if initialised {
        info!(source = %format_args!("{system}/{database}"), %position, "sink initialised");
    } else {
        info!("the sink was initialised before; left unchanged");
    }
    Ok(())
}

fn inspect(db: &mut Client) -> Result<()> {
    let rows = db.query(
        "SELECT e.commit_lsn::text, e.event_index, s.schema_name || '.' || s.table_name,
                e.schema_version, e.event::text
         FROM public.row_events e
         JOIN public.row_schemas s ON s.relation_oid = e.relation_oid AND s.version = e.schema_version
         ORDER BY e.commit_lsn, e.event_index",
        &[],
    )?;
    for row in rows {
        println!(
            "{} #{} {} v{} {}",
            row.get::<_, String>(0),
            row.get::<_, i64>(1),
            row.get::<_, String>(2),
            row.get::<_, i32>(3),
            row.get::<_, String>(4)
        );
    }
    Ok(())
}

#[derive(Debug, PartialEq)]
struct Options {
    once: bool,
    crash_at: Option<CrashAt>,
}

fn parse(args: &[String]) -> Result<Options> {
    let mut options = Options {
        once: false,
        crash_at: None,
    };
    let mut args = args.iter();
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--once" => options.once = true,
            "--crash-at" => {
                let point = args.next().context(USAGE)?;
                options.crash_at = Some(
                    point
                        .parse()
                        .map_err(|e: String| anyhow::anyhow!("--crash-at takes {e}"))?,
                )
            }
            _ => bail!(USAGE),
        }
    }
    Ok(options)
}

#[derive(Debug, PartialEq, Clone, Copy)]
enum Part {
    Both,
    Source,
    Sink,
}

enum Command {
    /// `slot`: the source gets its slot now.
    Setup {
        part: Part,
        slot: bool,
    },
    /// `last`: of a Kafka sink, how many records of each partition; `None`: not given.
    Inspect {
        last: Option<usize>,
    },
    Tap {
        once: bool,
    },
    /// `None`: every table of the publication.
    Snapshot {
        tables: Option<Vec<String>>,
    },
    Run(Options),
}

fn command(args: &[String]) -> Result<Command> {
    Ok(match args {
        [cmd, rest @ ..] if cmd == "setup" => {
            let words: Vec<&str> = rest.iter().map(String::as_str).collect();
            let (part, slot) = match words.as_slice() {
                [] => (Part::Both, true),
                ["--no-slot"] => (Part::Both, false),
                ["source"] => (Part::Source, true),
                ["source", "--no-slot"] => (Part::Source, false),
                ["sink"] => (Part::Sink, true),
                _ => bail!(USAGE),
            };
            Command::Setup { part, slot }
        }
        [cmd] if cmd == "inspect" => Command::Inspect { last: None },
        [cmd, flag, n] if cmd == "inspect" && flag == "--last" => Command::Inspect {
            last: Some(n.parse().ok().context(USAGE)?),
        },
        [cmd, rest @ ..] if cmd == "snapshot" => Command::Snapshot {
            tables: match rest {
                [flag] if flag == "--all" => None,
                // No table is not all tables: copying everything must be asked for.
                [_, ..] if rest.iter().all(|name| !name.starts_with('-')) => Some(rest.to_vec()),
                _ => bail!(USAGE),
            },
        },
        [cmd, rest @ ..] if cmd == "tap" => Command::Tap {
            once: match rest {
                [] => false,
                [flag] if flag == "--once" => true,
                _ => bail!(USAGE),
            },
        },
        _ => Command::Run(parse(args)?),
    })
}

fn execute(command: Command) -> Result<()> {
    match command {
        Command::Setup { part, slot } => {
            if part != Part::Sink {
                setup_source(slot)?;
                match slot {
                    true => info!("setup done on the source: table, publication, slot, roles"),
                    false => info!("setup done on the source: table, publication, roles"),
                }
            }
            if part != Part::Source {
                setup_sink()?;
                info!("setup done on the sink: tables and checkpoint");
            }
            Ok(())
        }
        Command::Inspect { last } => {
            let sink = sink_url();
            if sink.starts_with(sink_kafka::SCHEME) {
                return kafka::inspect(kafka::config(&sink)?, last.unwrap_or(20));
            }
            ensure!(last.is_none(), "--last is for a Kafka sink\n{USAGE}");
            inspect(&mut connect(&sink, "sink")?)
        }
        Command::Tap { once } => tap::run(&mut connect(&source_url(), "source")?, once),
        Command::Snapshot { tables } => request(tables.as_deref()),
        Command::Run(options) => stream(options.once, options.crash_at),
    }
}

/// `cdc snapshot`: records the request in the sink and prints the tables.
fn request(tables: Option<&[String]>) -> Result<()> {
    let (source, sink) = (source_url(), sink_url());
    let started = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos() as u64;
    let owner = format!("{started:x}-{}-snapshot", std::process::id());
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let probe: Arc<dyn Probe> = Arc::new(NoProbe);
    let tables = if sink.starts_with(sink_kafka::SCHEME) {
        let mut connector =
            kafka::KafkaConnector::new(source, kafka::config(&sink)?, probe, owner)?;
        runtime.block_on(connector.request(tables))?
    } else {
        ensure_separate(&source, &sink)?;
        let mut connector =
            connector::PgConnector::new(source, sink, probe, owner, chunk_blocks()?);
        runtime.block_on(connector.request(tables))?
    };
    for table in &tables {
        println!("{table}");
    }
    info!(
        tables = tables.len(),
        "a snapshot is asked for; the pipeline that runs on this sink ends, and the next one \
         that is started reads the tables before the stream"
    );
    Ok(())
}

fn main() -> ExitCode {
    let args = env::args().skip(1).collect::<Vec<_>>();
    // A wrong command line is answered with the usage text, not with a log line.
    let command = match command(&args) {
        Ok(command) => command,
        Err(e) => {
            eprintln!("{e}");
            return ExitCode::FAILURE;
        }
    };
    logging::init();
    match execute(command) {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            error!("{e:#}");
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(s: &str) -> Vec<String> {
        s.split_whitespace().map(String::from).collect()
    }

    #[test]
    fn setup_takes_one_side_or_both() {
        let part = |s: &str| match command(&args(s)) {
            Ok(Command::Setup { part, slot }) => Some((part, slot)),
            _ => None,
        };
        assert_eq!(part("setup"), Some((Part::Both, true)));
        assert_eq!(part("setup source"), Some((Part::Source, true)));
        assert_eq!(part("setup sink"), Some((Part::Sink, true)));
        assert_eq!(part("setup --no-slot"), Some((Part::Both, false)));
        assert_eq!(part("setup source --no-slot"), Some((Part::Source, false)));
        // The sink has no slot to leave out.
        assert_eq!(part("setup sink --no-slot"), None);
        assert_eq!(part("setup both"), None);
        assert_eq!(part("setup source sink"), None);
    }

    #[test]
    fn snapshot_wants_its_tables_named() {
        let tables = |s: &str| match command(&args(s)) {
            Ok(Command::Snapshot { tables }) => Some(tables),
            _ => None,
        };
        let named = vec!["public.orders".to_string(), "accounts".to_string()];
        assert_eq!(tables("snapshot public.orders accounts"), Some(Some(named)));
        assert_eq!(tables("snapshot --all"), Some(None));
        // No table is not every table, and a flag is not a table.
        for wrong in [
            "snapshot",
            "snapshot --all orders",
            "snapshot orders --all",
            "snapshot --every",
        ] {
            assert!(tables(wrong).is_none(), "{wrong}");
        }
    }

    #[test]
    fn parses_flags() {
        assert_eq!(
            parse(&args("")).unwrap(),
            Options {
                once: false,
                crash_at: None
            }
        );
        assert_eq!(
            parse(&args("--once --crash-at mid-sink")).unwrap(),
            Options {
                once: true,
                crash_at: Some(CrashAt {
                    point: Point::MidSink,
                    nth: 1
                })
            }
        );
        assert_eq!(
            parse(&args("--crash-at after-sink:3")).unwrap().crash_at,
            Some(CrashAt {
                point: Point::AfterSink,
                nth: 3
            })
        );
    }

    #[test]
    fn a_crash_point_is_due_at_its_turn_only() {
        let probe = CrashProbe::new("mid-sink:3".parse().unwrap());
        assert!(!probe.due(Point::MidSink));
        assert!(!probe.due(Point::AfterSink));
        assert!(!probe.due(Point::MidSink));
        assert!(probe.due(Point::MidSink));
        assert!(CrashProbe::new("after-slot".parse().unwrap()).due(Point::AfterSlot));
    }

    #[test]
    fn source_and_sink_must_differ() {
        let lab = "postgresql://postgres:local_only@127.0.0.1:55432/row_lab";
        assert!(ensure_separate(LAB_SOURCE, LAB_SINK).is_ok());
        assert!(ensure_separate(lab, lab).is_err());
        // Another user of the same database is still the same database.
        assert!(ensure_separate(lab, "postgresql://other:x@127.0.0.1:55432/row_lab").is_err());
        // Another database of the same server is allowed.
        assert!(ensure_separate(
            lab,
            "postgresql://postgres:local_only@127.0.0.1:55432/row_sink"
        )
        .is_ok());
        assert!(ensure_separate("not a url", lab).is_err());
    }

    #[test]
    fn rejects_unknown_arguments() {
        for bad in [
            "--mode polling",
            "--crash-after-sink",
            "--crash-at",
            "--crash-at later",
            "--crash-at mid-sink:0",
            "--crash-at mid-sink:x",
            "--fast",
            "setup now",
        ] {
            assert!(parse(&args(bad)).is_err(), "{bad}");
        }
    }

    #[test]
    fn inspect_takes_how_many_records_to_show() {
        let last = |s: &str| match command(&args(s)) {
            Ok(Command::Inspect { last }) => Some(last),
            _ => None,
        };
        assert_eq!(last("inspect"), Some(None));
        assert_eq!(last("inspect --last 0"), Some(Some(0)));
        assert_eq!(last("inspect --last 50"), Some(Some(50)));
        assert_eq!(last("inspect --last"), None);
        assert_eq!(last("inspect --last many"), None);
        assert_eq!(last("inspect --first 3"), None);
    }
}
