mod connector;
mod tap;

use anyhow::{bail, ensure, Context, Result};
use cdc_core::{NoProbe, Point, Probe};
use cdc_engine::supervisor;
use cdc_telemetry as logging;
use postgres::{config::Host, Client, NoTls};
use std::sync::Arc;
use std::{
    env,
    process::ExitCode,
    time::{SystemTime, UNIX_EPOCH},
};
use tracing::{error, info};

const USAGE: &str = "cdc setup             create the table, publication and slot on the source and the tables on the sink
cdc inspect           print the events stored in the sink
cdc tap [--once]      print the replication stream, store nothing
cdc [--once] [--crash-at before-sink|mid-sink|after-sink|after-feedback]

  CDC_SOURCE_URL        the database changes are read from
  CDC_SINK_URL          the database events and the checkpoint are stored in
  CDC_SOURCE_ADMIN_URL  used by `setup` only: creates objects on the source
Without them the lab databases of compose.yaml are used.";

const LAB_SOURCE: &str = "postgresql://postgres:local_only@127.0.0.1:55432/row_lab";
const LAB_SINK: &str = "postgresql://postgres:local_only@127.0.0.1:55436/row_sink";

/// Where changes are read from.
pub fn source_url() -> String {
    env::var("CDC_SOURCE_URL").unwrap_or_else(|_| LAB_SOURCE.into())
}

/// Where events and the checkpoint are stored.
fn sink_url() -> String {
    env::var("CDC_SINK_URL").unwrap_or_else(|_| LAB_SINK.into())
}

/// The connection `setup` creates the source's objects with.
fn source_admin_url() -> String {
    env::var("CDC_SOURCE_ADMIN_URL").unwrap_or_else(|_| LAB_SOURCE.into())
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

/// One consumer per slot: `tap` reads the slot the pipeline reads.
/// The lock lives as long as this connection.
fn lock(db: &mut Client) -> Result<()> {
    ensure!(
        db.query_one("SELECT pg_try_advisory_lock(7042219)", &[])?
            .get::<_, bool>(0),
        "consumer already running"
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

/// The streaming pipeline. Its connector holds the advisory lock on its own connection.
/// `--crash-at`: ends the process with code 86 at one point, to test replay.
struct CrashProbe(Point);

impl Probe for CrashProbe {
    fn reached(&self, point: Point) {
        if point == self.0 {
            tracing::warn!(?point, "crash injected; exiting with code 86");
            std::process::exit(86)
        }
    }
}

fn stream(once: bool, crash_at: Option<Point>) -> Result<()> {
    let seed = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos() as u64;
    let probe: Arc<dyn Probe> = match crash_at {
        Some(point) => Arc::new(CrashProbe(point)),
        None => Arc::new(NoProbe),
    };
    let (source, sink) = (source_url(), sink_url());
    ensure_separate(&source, &sink)?;
    let mut connector = connector::PgConnector::new(source, sink, probe);
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?
        .block_on(supervisor::run(
            &mut connector,
            once,
            seed,
            stop_requested(),
        ))
}

fn setup() -> Result<()> {
    let (source, sink) = (source_admin_url(), sink_url());
    ensure_separate(&source, &sink)?;
    let mut db = connect(&source, "source")?;
    db.batch_execute(include_str!("../../../sql/source.sql"))?;
    if db
        .query_opt(
            "SELECT 1 FROM pg_replication_slots WHERE slot_name='row_lab_slot'",
            &[],
        )?
        .is_none()
    {
        db.query_one(
            "SELECT slot_name FROM pg_create_logical_replication_slot('row_lab_slot','pgoutput')",
            &[],
        )?;
    }
    connect(&sink, "sink")?.batch_execute(include_str!("../../../sql/sink.sql"))?;
    Ok(())
}

fn inspect(db: &mut Client) -> Result<()> {
    let rows = db.query(
        "SELECT commit_lsn::text,event_index,event::text FROM public.row_events ORDER BY commit_lsn,event_index",
        &[],
    )?;
    for row in rows {
        println!(
            "{} #{} {}",
            row.get::<_, String>(0),
            row.get::<_, i32>(1),
            row.get::<_, String>(2)
        );
    }
    Ok(())
}

#[derive(Debug, PartialEq)]
struct Options {
    once: bool,
    crash_at: Option<Point>,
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

enum Command {
    Setup,
    Inspect,
    Tap { once: bool },
    Run(Options),
}

fn command(args: &[String]) -> Result<Command> {
    Ok(match args {
        [cmd] if cmd == "setup" => Command::Setup,
        [cmd] if cmd == "inspect" => Command::Inspect,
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
        Command::Setup => {
            setup()?;
            info!("setup done: table, publication and slot on the source, tables on the sink");
            Ok(())
        }
        Command::Inspect => inspect(&mut connect(&sink_url(), "sink")?),
        Command::Tap { once } => {
            let mut db = connect(&source_url(), "source")?;
            lock(&mut db)?;
            tap::run(&mut db, once)
        }
        Command::Run(options) => stream(options.once, options.crash_at),
    }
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
                crash_at: Some(Point::MidSink)
            }
        );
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
            "--fast",
            "setup now",
        ] {
            assert!(parse(&args(bad)).is_err(), "{bad}");
        }
    }
}
