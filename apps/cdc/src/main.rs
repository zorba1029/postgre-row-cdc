mod connector;
mod polling;
mod tap;

use anyhow::ensure;
use anyhow::{bail, Context, Result};
use cdc_core::{NoProbe, Point, Probe};
use cdc_engine::supervisor;
use cdc_telemetry as logging;
use postgres::{Client, NoTls};
use std::sync::Arc;
use std::{
    env,
    process::ExitCode,
    time::{SystemTime, UNIX_EPOCH},
};
use tracing::{error, info};

const USAGE: &str = "cdc setup | inspect
cdc tap [--once]      print the replication stream, store nothing
cdc [--mode polling|streaming] [--once] [--crash-at before-sink|mid-sink|after-sink|after-feedback]";

pub fn database_url() -> String {
    env::var("DATABASE_URL")
        .unwrap_or_else(|_| "postgresql://postgres:local_only@127.0.0.1:55432/row_lab".into())
}

fn connect() -> Result<Client, postgres::Error> {
    Client::connect(&database_url(), NoTls)
}

/// One consumer per slot: every mode shares the slot and the sink tables.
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
    let mut connector = connector::PgConnector::new(database_url(), probe);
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

fn setup(db: &mut Client) -> Result<()> {
    db.batch_execute(include_str!("../../../sql/source.sql"))?;
    db.batch_execute(include_str!("../../../sql/sink.sql"))?;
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
    streaming: bool,
    once: bool,
    crash_at: Option<Point>,
}

fn parse(args: &[String]) -> Result<Options> {
    let mut options = Options {
        streaming: true,
        once: false,
        crash_at: None,
    };
    let mut args = args.iter();
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--once" => options.once = true,
            "--mode" => {
                options.streaming = match args.next().map(String::as_str) {
                    Some("polling") => false,
                    Some("streaming") => true,
                    _ => bail!("--mode takes polling | streaming"),
                }
            }
            "--crash-at" => {
                let point = args.next().context(USAGE)?;
                options.crash_at = Some(
                    point
                        .parse()
                        .map_err(|e: String| anyhow::anyhow!("--crash-at takes {e}"))?,
                )
            }
            // v0.1 spelling, still used by smoke.sh
            "--crash-after-sink" => options.crash_at = Some(Point::AfterSink),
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
            setup(&mut connect()?)?;
            info!("setup done: schema, publication and replication slot exist");
            Ok(())
        }
        Command::Inspect => inspect(&mut connect()?),
        Command::Tap { once } => {
            let mut db = connect()?;
            lock(&mut db)?;
            tap::run(&mut db, once)
        }
        Command::Run(options) if options.streaming => stream(options.once, options.crash_at),
        Command::Run(options) => {
            let mut db = connect()?;
            lock(&mut db)?;
            polling::run(&mut db, options.once, options.crash_at)
        }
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
                streaming: true,
                once: false,
                crash_at: None
            }
        );
        assert_eq!(
            parse(&args("--mode polling --once --crash-at mid-sink")).unwrap(),
            Options {
                streaming: false,
                once: true,
                crash_at: Some(Point::MidSink)
            }
        );
        assert_eq!(
            parse(&args("--once --crash-after-sink")).unwrap().crash_at,
            Some(Point::AfterSink)
        );
    }

    #[test]
    fn rejects_unknown_arguments() {
        for bad in [
            "--mode",
            "--mode kafka",
            "--crash-at",
            "--crash-at later",
            "--fast",
            "setup now",
        ] {
            assert!(parse(&args(bad)).is_err(), "{bad}");
        }
    }
}
