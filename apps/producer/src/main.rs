use postgres::Client;

pub fn create_order(db: &mut Client, customer: &str, cents: i64) -> Result<i64, postgres::Error> {
    let row = db.query_one(
        "INSERT INTO public.orders(customer,total_cents) VALUES ($1,$2) RETURNING id",
        &[&customer, &cents],
    )?;
    Ok(row.get(0))
}

use anyhow::{bail, ensure, Result};
use cdc_telemetry as logging;
use postgres::NoTls;
use std::{env, process::ExitCode, thread::sleep, time::Duration};
use tracing::{error, info};

fn connect() -> Result<Client, postgres::Error> {
    // The producer writes to the source; the pipeline's own account must not be able to.
    let url = env::var("CDC_SOURCE_ADMIN_URL")
        .unwrap_or_else(|_| "postgresql://postgres:local_only@127.0.0.1:55432/row_lab".into());
    Client::connect(&url, NoTls)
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
        _ => bail!("producer create CUSTOMER CENTS | producer demo INTERVAL_MS"),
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
