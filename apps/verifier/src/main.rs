//! Compares what the pipeline delivered with the source. Shares no code with the pipeline:
//! it reads the source table and the stored events through SQL of its own.
mod state;

use anyhow::{bail, Context, Result};
use cdc_telemetry as logging;
use postgres::{Client, NoTls};
use std::{env, process::ExitCode};
use tracing::error;

const USAGE: &str = "verifier state    rebuild the table from the stored events and compare it with the source

  VERIFIER_SOURCE_URL  where public.orders is; a role that may read it (cdc_verifier)
  VERIFIER_SINK_URL    where the stored events are
  VERIFIER_WORK_URL    where the verifier keeps its own tables (schema verifier_work, replaced on each run)
Without them the lab databases of compose.yaml are used.";

const LAB_SOURCE: &str = "postgresql://cdc_verifier:local_only@127.0.0.1:55432/row_lab";
const LAB_SINK: &str = "postgresql://postgres:local_only@127.0.0.1:55436/row_sink";
/// A database of its own on the sink's server: nothing of the verifier is in the source.
const LAB_WORK: &str = "postgresql://postgres:local_only@127.0.0.1:55436/row_verify";

fn connect(variable: &str, lab: &str) -> Result<Client> {
    let url = env::var(variable).unwrap_or_else(|_| lab.into());
    Client::connect(&url, NoTls).with_context(|| format!("connecting ({variable})"))
}

/// `Ok(true)` when nothing differs.
fn run(args: &[String]) -> Result<bool> {
    match args {
        [cmd] if cmd == "state" => {
            let outcome = state::run(
                &mut connect("VERIFIER_SOURCE_URL", LAB_SOURCE)?,
                &mut connect("VERIFIER_SINK_URL", LAB_SINK)?,
                &mut connect("VERIFIER_WORK_URL", LAB_WORK)?,
            )?;
            print!("{outcome}");
            Ok(outcome.matches())
        }
        _ => bail!(USAGE),
    }
}

/// 0: nothing differs. 1: differences found. 2: the comparison could not be made.
fn main() -> ExitCode {
    let args = env::args().skip(1).collect::<Vec<_>>();
    if !matches!(args.as_slice(), [cmd] if cmd == "state") {
        eprintln!("{USAGE}");
        return ExitCode::from(2);
    }
    logging::init();
    match run(&args) {
        Ok(true) => ExitCode::SUCCESS,
        Ok(false) => ExitCode::from(1),
        Err(e) => {
            error!("{e:#}");
            ExitCode::from(2)
        }
    }
}
