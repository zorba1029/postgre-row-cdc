mod pgoutput;
use anyhow::{ensure, Result};
use pg_row_cdc::{connect, now_ms};
use postgres::Client;
use std::{env, thread, time::Duration};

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

fn lsn(n: u64) -> String {
    format!("{:X}/{:X}", n >> 32, n as u32)
}

fn persist(db: &mut Client, c: pgoutput::Commit, crash: bool) -> Result<()> {
    let pos = lsn(c.lsn);
    let end = lsn(c.end);
    let mut tx = db.transaction()?;
    let mut inserted = 0;
    for (idx, event) in c.events.iter().enumerate() {
        inserted += tx.execute(
            "INSERT INTO public.row_events(commit_lsn,event_index,xid,event)
 VALUES ($1::text::pg_lsn,$2,$3,$4) ON CONFLICT (commit_lsn,event_index) DO NOTHING",
            &[&pos, &i32::try_from(idx)?, &i64::from(c.xid), event],
        )?;
    }
    tx.execute(
        "INSERT INTO public.row_checkpoint VALUES ('row_lab_slot',$1::text::pg_lsn)
 ON CONFLICT(slot_name) DO UPDATE SET end_lsn=greatest(row_checkpoint.end_lsn,excluded.end_lsn)",
        &[&end],
    )?;
    tx.commit()?;
    for (i, event) in c.events.iter().enumerate() {
        println!(
            "{} consumer {} commit={pos} #{i} before={} after={}",
            now_ms(),
            event["op"].as_str().unwrap_or("?"),
            event["before"],
            event["after"]
        );
    }
    println!("commit={pos} events={} inserted={inserted}", c.events.len());
    if crash && !c.events.is_empty() {
        std::process::exit(86)
    }
    // Never acknowledge an uncommitted sink transaction.
    db.query_one(
        "SELECT end_lsn FROM pg_replication_slot_advance('row_lab_slot',$1::text::pg_lsn)",
        &[&end],
    )?;
    Ok(())
}
fn consume(db: &mut Client, once: bool, crash: bool) -> Result<()> {
    ensure!(
        db.query_one("SELECT pg_try_advisory_lock(7042219)", &[])?
            .get::<_, bool>(0),
        "consumer already running"
    );
    println!("consumer ready: public.orders (poll 500 ms)");
    loop {
        let rows = db.query(
            "SELECT data FROM pg_logical_slot_peek_binary_changes(
 'row_lab_slot', NULL, 1000, 'proto_version','1','publication_names','row_lab_pub')",
            &[],
        )?;
        let mut decoder = pgoutput::Decoder::default();
        for row in &rows {
            if let Some(c) = decoder.decode(row.try_get(0)?)? {
                persist(db, c, crash)?;
            }
        }
        if once {
            return Ok(());
        }
        if rows.is_empty() {
            thread::sleep(Duration::from_millis(500));
        }
    }
}

fn main() -> Result<()> {
    let args = env::args().skip(1).collect::<Vec<_>>();
    let mut db = connect()?;
    match args.as_slice(){
        [cmd] if cmd=="setup"=> setup(&mut db)?,
        [cmd] if cmd=="inspect"=>{
            for row in db.query("SELECT commit_lsn::text,event_index,event::text FROM public.row_events ORDER BY commit_lsn,event_index",&[])?{
                println!("{} #{} {}",row.get::<_,String>(0),row.get::<_,i32>(1),row.get::<_,String>(2));
            }
        }
        _=>{
            ensure!(args.iter().all(|s|matches!(s.as_str(),"--once"|"--crash-after-sink")),"consumer [setup | inspect | --once [--crash-after-sink]]");
            consume(&mut db,args.iter().any(|s|s=="--once"),args.iter().any(|s|s=="--crash-after-sink"))?;
        }
    }
    Ok(())
}
