//! Compares what the pipeline delivered with the source. Shares no code with the pipeline:
//! it reads the source table and the stored events through SQL of its own.
mod debezium;
mod decoding;
mod events;
mod journal;
mod kafka;
mod schemas;
mod snapshot;
mod state;

use anyhow::{bail, Context, Result};
use cdc_telemetry as logging;
use postgres::Client;
use std::{env, path::PathBuf, process::ExitCode, time::Duration};
use tracing::{error, info};

const USAGE: &str = "verifier state [--table SCHEMA.TABLE]...
    rebuild every published table from the stored events and compare it with the source,
    after the writes have stopped and the pipeline has caught up
verifier state --online [--wait SECONDS] [--kafka] [--table SCHEMA.TABLE]...
    the same while the source is written to: the tables are read under one snapshot, the
    sink is waited for (60 s) until it is complete up to that snapshot, and the tables are
    rebuilt from the events of the transactions the snapshot saw. The tables are locked
    against TRUNCATE and ALTER TABLE while they are read. With --kafka the sink is the
    Kafka sink of VERIFIER_KAFKA_URL: it is waited for and then copied as `verifier kafka
    --online` does
verifier reference start | stop
    create or drop the reference slot (plugin test_decoding) on the source; start it while
    nothing writes, before the changes that are to be compared
verifier events [--wait SECONDS] [--keep]
    compare every change the reference slot decoded with the stored events, once the sink is
    complete up to the end of the source's WAL (waits 60 s for that; with --wait 0 it compares
    up to where the sink is). Drops the reference slot afterwards unless --keep is given
verifier journal [--before-snapshot] FILE...
    compare the journals of `producer load` with the stored events. With --before-snapshot
    the load ran before or while a snapshot was made: a transaction that committed before it
    is in the sink as the rows it left, if at all
verifier schemas [FILE...]
    check the recorded versions of the tables' schemas: no version repeated, every event with
    the columns of its version, the newest version equal to the source's catalog. With the
    journals of `producer load`: every DDL that changed a table made one version, with the
    schema the journal recorded
verifier snapshot
    check the snapshots of the tables in the sink: the markers of each in pairs, every READ
    between them, no row twice in a snapshot, no change of a table from before its snapshot,
    the record of snapshots saying what the events say, no number of an event missing
verifier kafka
    read the Kafka sink that VERIFIER_KAFKA_URL names (kafka://<host:port>/<prefix>) to its
    end as a consumer of committed records; check that no event is read twice, that every
    partition is in the order of the source, that every event is in the partition of its key
    and nothing is committed beyond the sink's position; and store a copy in the database
    VERIFIER_SINK_URL names, for the comparisons above. That database must hold nothing else
verifier kafka --online [--wait SECONDS]
    the same while the pipeline runs: every partition is read as far as a consumer of
    committed records can read it, and the copy holds what committed up to a position
    record whose transaction is complete in every partition (waits 60 s for that)
verifier kafka position
    print the position the Kafka sink recorded last (position lsn=… generation=… owner=…)

  VERIFIER_SOURCE_URL  where the published tables are; a role that may read them and replicate (cdc_verifier)
  VERIFIER_SINK_URL    where the stored events are
  VERIFIER_WORK_URL    where the verifier keeps its own tables (schemas verifier_work, verifier_ref)
  VERIFIER_PUBLICATION, VERIFIER_SLOT
                       the publication whose tables are compared and the pipeline's slot, which is
                       the key of a Kafka sink's position (default row_lab_pub, row_lab_slot)
Without them the lab databases of compose.yaml are used.
Exit code 0: nothing differs. 1: differences. 2: the comparison could not be made.";

const LAB_SOURCE: &str = "postgresql://cdc_verifier:local_only@127.0.0.1:55432/row_lab";
const LAB_SINK: &str = "postgresql://postgres:local_only@127.0.0.1:55436/row_sink";
/// A database of its own on the sink's server: nothing of the verifier is in the source.
const LAB_WORK: &str = "postgresql://postgres:local_only@127.0.0.1:55436/row_verify";

fn connect(variable: &str, lab: &str) -> Result<Client> {
    let url = env::var(variable).unwrap_or_else(|_| lab.into());
    pg_connect::client(&url).with_context(|| format!("connecting ({variable})"))
}

fn source() -> Result<Client> {
    connect("VERIFIER_SOURCE_URL", LAB_SOURCE)
}

fn sink() -> Result<Client> {
    connect("VERIFIER_SINK_URL", LAB_SINK)
}

/// The Kafka sink to read.
fn kafka_url() -> Result<String> {
    env::var("VERIFIER_KAFKA_URL")
        .context("VERIFIER_KAFKA_URL is not set: kafka://<host:port>/<prefix>")
}

fn work() -> Result<Client> {
    let mut work = connect("VERIFIER_WORK_URL", LAB_WORK)?;
    // "does not exist, skipping" for everything a first run drops.
    work.batch_execute("SET client_min_messages = warning")?;
    Ok(work)
}

#[derive(Debug, PartialEq)]
enum Command {
    State {
        /// While the source is written to: how long to wait for the sink.
        online: Option<Duration>,
        kafka: bool,
        tables: Vec<String>,
    },
    ReferenceStart,
    ReferenceStop,
    Events {
        wait: Duration,
        keep: bool,
    },
    Journal {
        files: Vec<PathBuf>,
        before: bool,
    },
    Schemas(Vec<PathBuf>),
    Snapshot,
    Kafka {
        online: Option<Duration>,
    },
    KafkaPosition,
}

/// How long a comparison waits for the sink unless it is told.
const WAIT: Duration = Duration::from_secs(60);

fn seconds(word: Option<&&str>) -> Result<Duration> {
    let word = word.context("--wait needs a number of seconds")?;
    Ok(Duration::from_secs(word.parse().with_context(|| {
        format!("--wait {word}: not a number of seconds")
    })?))
}

/// Waits until `position()` says that the sink has reached `target`.
fn reach(
    target: &str,
    wait: Duration,
    mut position: impl FnMut() -> Result<(String, bool)>,
) -> Result<()> {
    let started = std::time::Instant::now();
    loop {
        let (at, reached) = position()?;
        if reached {
            return Ok(());
        }
        if started.elapsed() >= wait {
            bail!(
                "the sink is complete up to {at}, the comparison needs {target}: the pipeline \
                 has not come that far within {} s",
                wait.as_secs()
            );
        }
        std::thread::sleep(Duration::from_millis(200));
    }
}

fn parse(args: &[String]) -> Result<Command> {
    let words: Vec<&str> = args.iter().map(String::as_str).collect();
    Ok(match words.as_slice() {
        ["state", rest @ ..] => {
            let (mut online, mut kafka, mut wait, mut tables) = (false, false, None, vec![]);
            let mut rest = rest.iter();
            while let Some(flag) = rest.next() {
                match *flag {
                    "--online" => online = true,
                    "--kafka" => kafka = true,
                    "--wait" => wait = Some(seconds(rest.next())?),
                    "--table" => {
                        tables.push(rest.next().context("--table needs a table")?.to_string())
                    }
                    _ => bail!(USAGE),
                }
            }
            if !online && (kafka || wait.is_some()) {
                bail!("--wait and --kafka belong to --online\n{USAGE}");
            }
            Command::State {
                online: online.then(|| wait.unwrap_or(WAIT)),
                kafka,
                tables,
            }
        }
        ["snapshot"] => Command::Snapshot,
        ["kafka"] => Command::Kafka { online: None },
        ["kafka", "--online"] => Command::Kafka { online: Some(WAIT) },
        ["kafka", "--online", "--wait", time] => Command::Kafka {
            online: Some(seconds(Some(time))?),
        },
        ["kafka", "position"] => Command::KafkaPosition,
        ["schemas", files @ ..] => Command::Schemas(files.iter().map(PathBuf::from).collect()),
        ["reference", "start"] => Command::ReferenceStart,
        ["reference", "stop"] => Command::ReferenceStop,
        ["events", rest @ ..] => {
            let (mut wait, mut keep) = (Duration::from_secs(60), false);
            let mut rest = rest.iter();
            while let Some(flag) = rest.next() {
                match *flag {
                    "--keep" => keep = true,
                    "--wait" => {
                        let seconds = rest.next().context("--wait needs a number of seconds")?;
                        wait = Duration::from_secs(seconds.parse()?);
                    }
                    _ => bail!(USAGE),
                }
            }
            Command::Events { wait, keep }
        }
        ["journal", "--before-snapshot", files @ ..] if !files.is_empty() => Command::Journal {
            files: files.iter().map(PathBuf::from).collect(),
            before: true,
        },
        ["journal", files @ ..] if !files.is_empty() && !files[0].starts_with("--") => {
            Command::Journal {
                files: files.iter().map(PathBuf::from).collect(),
                before: false,
            }
        }
        _ => bail!(USAGE),
    })
}

/// `Ok(true)` when nothing differs.
fn run(command: Command) -> Result<bool> {
    match command {
        Command::State {
            online,
            kafka,
            tables,
        } => {
            let mut kafka_matches = true;
            let mut ready = |target: &str, sink: &mut Client| -> Result<()> {
                let wait = online.unwrap_or(WAIT);
                if kafka {
                    let url = kafka_url()?;
                    reach(target, wait, || kafka::reached(&url, target))?;
                    let outcome = kafka::run(&url, sink, Some(wait))?;
                    print!("{outcome}");
                    kafka_matches = outcome.matches();
                }
                // Of a Kafka sink: the copy, which holds what committed up to its position.
                reach(target, if kafka { Duration::ZERO } else { wait }, || {
                    events::position(sink, target)
                })
            };
            let outcome = state::run(
                &mut source()?,
                &mut sink()?,
                &mut work()?,
                online.map(|_| state::Online { ready: &mut ready }),
                &tables,
            )?;
            print!("{outcome}");
            Ok(outcome.matches() && kafka_matches)
        }
        Command::ReferenceStart => {
            let from = events::start(&mut source()?, &mut work()?)?;
            println!("reference slot={} from={from}", events::SLOT);
            Ok(true)
        }
        Command::ReferenceStop => {
            let dropped = events::stop(&mut source()?)?;
            info!(slot = %events::SLOT, dropped, "reference stopped");
            Ok(true)
        }
        Command::Events { wait, keep } => {
            let outcome = events::run(&mut source()?, &mut sink()?, &mut work()?, wait, keep)?;
            print!("{outcome}");
            Ok(outcome.matches())
        }
        Command::Schemas(journals) => {
            let outcome = schemas::run(&mut source()?, &mut sink()?, &journals)?;
            print!("{outcome}");
            Ok(outcome.matches())
        }
        Command::Snapshot => {
            let outcome = snapshot::run(&mut sink()?)?;
            print!("{outcome}");
            Ok(outcome.matches())
        }
        Command::KafkaPosition => {
            println!("{}", kafka::position_line(&kafka_url()?)?);
            Ok(true)
        }
        Command::Kafka { online } => {
            let outcome = kafka::run(&kafka_url()?, &mut sink()?, online)?;
            print!("{outcome}");
            Ok(outcome.matches())
        }
        Command::Journal { files, before } => {
            let outcome = journal::run(&files, before, &mut sink()?, &mut work()?)?;
            print!("{outcome}");
            Ok(outcome.matches())
        }
    }
}

/// 0: nothing differs. 1: differences found. 2: the comparison could not be made.
fn main() -> ExitCode {
    let args = env::args().skip(1).collect::<Vec<_>>();
    let command = match parse(&args) {
        Ok(command) => command,
        Err(e) => {
            eprintln!("{e:#}");
            return ExitCode::from(2);
        }
    };
    logging::init();
    match run(command) {
        Ok(true) => ExitCode::SUCCESS,
        Ok(false) => ExitCode::from(1),
        Err(e) => {
            error!("{e:#}");
            ExitCode::from(2)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parsed(line: &str) -> Result<Command> {
        parse(
            &line
                .split_whitespace()
                .map(String::from)
                .collect::<Vec<_>>(),
        )
    }

    #[test]
    fn commands() {
        assert_eq!(
            parsed("state").unwrap(),
            Command::State {
                online: None,
                kafka: false,
                tables: vec![]
            }
        );
        assert_eq!(
            parsed("state --online --wait 5 --kafka --table public.orders --table public.a")
                .unwrap(),
            Command::State {
                online: Some(Duration::from_secs(5)),
                kafka: true,
                tables: vec!["public.orders".into(), "public.a".into()]
            }
        );
        assert_eq!(
            parsed("state --online").unwrap(),
            Command::State {
                online: Some(WAIT),
                kafka: false,
                tables: vec![]
            }
        );
        for wrong in [
            "state --wait 5",
            "state --kafka",
            "state --online --wait",
            "state --table",
            "state x",
            "kafka --online --wait x",
        ] {
            assert!(parsed(wrong).is_err(), "{wrong}");
        }
        assert_eq!(
            parsed("kafka --online --wait 9").unwrap(),
            Command::Kafka {
                online: Some(Duration::from_secs(9))
            }
        );
        assert_eq!(parsed("kafka").unwrap(), Command::Kafka { online: None });
        assert_eq!(parsed("kafka position").unwrap(), Command::KafkaPosition);
        assert_eq!(parsed("schemas").unwrap(), Command::Schemas(vec![]));
        assert_eq!(
            parsed("schemas a").unwrap(),
            Command::Schemas(vec!["a".into()])
        );
        assert_eq!(parsed("reference start").unwrap(), Command::ReferenceStart);
        assert_eq!(parsed("reference stop").unwrap(), Command::ReferenceStop);
        assert_eq!(
            parsed("events").unwrap(),
            Command::Events {
                wait: Duration::from_secs(60),
                keep: false
            }
        );
        assert_eq!(
            parsed("events --keep --wait 0").unwrap(),
            Command::Events {
                wait: Duration::ZERO,
                keep: true
            }
        );
        assert_eq!(
            parsed("journal a b").unwrap(),
            Command::Journal {
                files: vec!["a".into(), "b".into()],
                before: false
            }
        );
        assert_eq!(
            parsed("journal --before-snapshot a").unwrap(),
            Command::Journal {
                files: vec!["a".into()],
                before: true
            }
        );
        assert_eq!(parsed("snapshot").unwrap(), Command::Snapshot);
        for wrong in [
            "",
            "state x",
            "kafka x",
            "reference",
            "events --wait",
            "events --wait x",
            "journal",
            "journal --before-snapshot",
            "snapshot x",
            "tap",
        ] {
            assert!(parsed(wrong).is_err(), "{wrong}");
        }
    }
}
