use anyhow::{bail, Context, Result};
use pg_row_cdc::{connect, lock, logging, polling, streaming, supervisor, CrashAt};
use postgres::Client;
use std::{env, process::ExitCode};
use tracing::{error, info};

const USAGE: &str = "consumer setup | inspect
consumer tap [--once]      print the replication stream, store nothing
consumer [--mode polling|streaming] [--once] [--crash-at before-sink|mid-sink|after-sink|after-feedback]";

fn setup(db: &mut Client) -> Result<()> {
    db.batch_execute(include_str!("../sql/schema.sql"))?;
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
    crash_at: Option<CrashAt>,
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
            "--crash-at" => options.crash_at = Some(args.next().context(USAGE)?.parse()?),
            // v0.1 spelling, still used by smoke.sh
            "--crash-after-sink" => options.crash_at = Some(CrashAt::AfterSink),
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
    let mut db = connect()?;
    match command {
        Command::Setup => {
            setup(&mut db)?;
            info!("setup done: schema, publication and replication slot exist");
            Ok(())
        }
        Command::Inspect => inspect(&mut db),
        Command::Tap { once } => {
            lock(&mut db)?;
            streaming::tap(&mut db, once)
        }
        Command::Run(options) => {
            lock(&mut db)?;
            if options.streaming {
                supervisor::run(&mut db, options.once, options.crash_at)
            } else {
                polling::run(&mut db, options.once, options.crash_at)
            }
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
                crash_at: Some(CrashAt::MidSink)
            }
        );
        assert_eq!(
            parse(&args("--once --crash-after-sink")).unwrap().crash_at,
            Some(CrashAt::AfterSink)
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
