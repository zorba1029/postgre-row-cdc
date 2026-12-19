mod load;
mod plan;

use postgres::Client;

pub fn create_order(db: &mut Client, customer: &str, cents: i64) -> Result<i64, postgres::Error> {
    let row = db.query_one(
        "INSERT INTO public.orders(customer,total_cents) VALUES ($1,$2) RETURNING id",
        &[&customer, &cents],
    )?;
    Ok(row.get(0))
}

use anyhow::{bail, ensure, Context, Result};
use cdc_telemetry as logging;
use postgres::NoTls;
use std::{env, process::ExitCode, thread::sleep, time::Duration};
use tracing::{error, info};

const USAGE: &str = "producer create CUSTOMER CENTS
producer demo INTERVAL_MS
producer load [--seed N] [--run N] [--sessions N] [--transactions N] [--big-rows N]
              [--two-phase] [--ddl-one-in N] [--pause-ms N] [--journal FILE] [--sql-log DIR]
              [--plan-only]

  load   a workload drawn from the seed: N sessions, each sending its transactions in a
         fixed order. --journal records the outcome of every transaction, --sql-log the SQL
         of every session; --plan-only writes the SQL and sends nothing; --pause-ms makes
         every session wait between two transactions.
  CDC_SOURCE_ADMIN_URL  the database to write to; without it the lab source.";

/// The producer writes to the source; the pipeline's own account must not be able to.
fn url() -> String {
    env::var("CDC_SOURCE_ADMIN_URL")
        .unwrap_or_else(|_| "postgresql://postgres:local_only@127.0.0.1:55432/row_lab".into())
}

fn connect() -> Result<Client, postgres::Error> {
    Client::connect(&url(), NoTls)
}

fn load_options(args: &[String]) -> Result<load::Options> {
    let mut options = load::Options {
        settings: plan::Settings {
            seed: 1,
            run: 1,
            sessions: 4,
            transactions: 200,
            big_rows: 20_000,
            two_phase: false,
            ddl_one_in: 30,
        },
        journal: None,
        sql_log: None,
        plan_only: false,
        pause: Duration::ZERO,
    };
    let mut args = args.iter();
    while let Some(flag) = args.next() {
        let mut value = || args.next().with_context(|| format!("{flag} needs a value"));
        let settings = &mut options.settings;
        match flag.as_str() {
            "--seed" => settings.seed = value()?.parse()?,
            "--run" => settings.run = value()?.parse()?,
            "--sessions" => settings.sessions = value()?.parse()?,
            "--transactions" => settings.transactions = value()?.parse()?,
            "--big-rows" => settings.big_rows = value()?.parse()?,
            "--two-phase" => settings.two_phase = true,
            "--ddl-one-in" => settings.ddl_one_in = value()?.parse()?,
            "--journal" => options.journal = Some(value()?.into()),
            "--sql-log" => options.sql_log = Some(value()?.into()),
            "--plan-only" => options.plan_only = true,
            "--pause-ms" => options.pause = Duration::from_millis(value()?.parse()?),
            _ => bail!(USAGE),
        }
    }
    let settings = options.settings;
    ensure!(
        (1..=plan::MAX_SESSIONS).contains(&settings.sessions),
        "--sessions must be 1..={}",
        plan::MAX_SESSIONS
    );
    ensure!(
        (1..=plan::MAX_RUN).contains(&settings.run),
        "--run must be 1..={}",
        plan::MAX_RUN
    );
    Ok(options)
}

fn demo(db: &mut Client, delay: Duration) -> Result<()> {
    loop {
        let id = create_order(db, "demo", 1200)?;
        info!(op = %"INSERT", id, status = %"created", "order");
        sleep(delay);
        db.query_one(
            "UPDATE public.orders SET status='paid' WHERE id=$1 RETURNING id",
            &[&id],
        )?;
        info!(op = %"UPDATE", id, status = %"paid", "order");
        sleep(delay);
        db.query_one("DELETE FROM public.orders WHERE id=$1 RETURNING id", &[&id])?;
        info!(op = %"DELETE", id, "order");
        sleep(delay);
    }
}

fn run() -> Result<()> {
    let args = env::args().skip(1).collect::<Vec<_>>();
    match args.as_slice() {
        [cmd, customer, cents] if cmd == "create" => println!(
            "{}",
            create_order(&mut connect()?, customer, cents.parse()?)?
        ),
        [cmd, ms] if cmd == "demo" => {
            let ms = ms.parse::<u64>()?;
            ensure!(ms > 0, "interval must be positive");
            info!(interval_ms = ms, "producer ready: public.orders");
            demo(&mut connect()?, Duration::from_millis(ms))?;
        }
        [cmd, rest @ ..] if cmd == "load" => load::run(&load_options(rest)?, &url())?,
        _ => bail!(USAGE),
    }
    Ok(())
}

fn main() -> ExitCode {
    logging::init();
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            error!("{e:#}");
            ExitCode::FAILURE
        }
    }
}
