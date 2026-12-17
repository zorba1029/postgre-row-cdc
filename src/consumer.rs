use anyhow::{bail, ensure, Context, Result};
use pg_row_cdc::{connect, polling, streaming, supervisor, CrashAt};
use postgres::Client;
use std::env;

const USAGE: &str = "consumer setup | inspect
consumer tap [--once]      print the replication stream, store nothing
consumer [--mode polling|streaming] [--once] [--crash-at before-sink|mid-sink|after-sink|after-feedback]";

fn setup(db: &mut Client) -> Result<()> {
    db.batch_execute(include_str!("../schema.sql"))?;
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

/// One consumer per slot: every mode shares the slot and the sink tables.
fn lock(db: &mut Client) -> Result<()> {
    ensure!(
        db.query_one("SELECT pg_try_advisory_lock(7042219)", &[])?
            .get::<_, bool>(0),
        "consumer already running"
    );
    Ok(())
}

#[derive(Debug, PartialEq)]
struct Options {
    streaming: bool,
    once: bool,
    crash_at: Option<CrashAt>,
}

fn parse(args: &[String]) -> Result<Options> {
    // Polling stays the default until the streaming mode lands (spec section 7, stage 3).
    let mut options = Options {
        streaming: false,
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

fn main() -> Result<()> {
    let args = env::args().skip(1).collect::<Vec<_>>();
    match args.as_slice() {
        [cmd] if cmd == "setup" => setup(&mut connect()?),
        [cmd] if cmd == "inspect" => inspect(&mut connect()?),
        [cmd, rest @ ..] if cmd == "tap" => {
            let once = match rest {
                [] => false,
                [flag] if flag == "--once" => true,
                _ => bail!(USAGE),
            };
            let mut db = connect()?;
            lock(&mut db)?;
            streaming::tap(&mut db, once)
        }
        _ => {
            let options = parse(&args)?;
            let mut db = connect()?;
            lock(&mut db)?;
            if options.streaming {
                supervisor::run(&mut db, options.once, options.crash_at)
            } else {
                polling::run(&mut db, options.once, options.crash_at)
            }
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
                streaming: false,
                once: false,
                crash_at: None
            }
        );
        assert_eq!(
            parse(&args("--mode streaming --once --crash-at mid-sink")).unwrap(),
            Options {
                streaming: true,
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
