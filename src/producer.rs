use postgres::Client;

pub fn create_order(db: &mut Client, customer: &str, cents: i64) -> Result<i64, postgres::Error> {
    let row = db.query_one(
        "INSERT INTO public.orders(customer,total_cents) VALUES ($1,$2) RETURNING id",
        &[&customer, &cents],
    )?;
    Ok(row.get(0))
}

use anyhow::{bail, ensure, Result};
use pg_row_cdc::{connect, now_ms};
use std::{env, thread::sleep, time::Duration};

fn demo(db: &mut Client, delay: Duration) -> Result<()> {
    loop {
        let id = create_order(db, "demo", 1200)?;
        println!("{} producer INSERT id={id} status=created", now_ms());
        sleep(delay);
        db.query_one(
            "UPDATE public.orders SET status='paid' WHERE id=$1 RETURNING id",
            &[&id],
        )?;
        println!("{} producer UPDATE id={id} status=paid", now_ms());
        sleep(delay);
        db.query_one("DELETE FROM public.orders WHERE id=$1 RETURNING id", &[&id])?;
        println!("{} producer DELETE id={id}", now_ms());
        sleep(delay);
    }
}

fn main() -> Result<()> {
    let args = env::args().skip(1).collect::<Vec<_>>();
    match args.as_slice() {
        [cmd, customer, cents] if cmd == "create" => println!(
            "{}",
            create_order(&mut connect()?, customer, cents.parse()?)?
        ),
        [cmd, ms] if cmd == "demo" => {
            let ms = ms.parse::<u64>()?;
            ensure!(ms > 0, "interval must be positive");
            demo(&mut connect()?, Duration::from_millis(ms))?;
        }
        _ => bail!("producer create CUSTOMER CENTS | producer demo INTERVAL_MS"),
    }
    Ok(())
}
