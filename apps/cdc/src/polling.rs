//! v0.1 collection mode, kept as the baseline: peek with a SQL function, store, then advance the slot.
use anyhow::{bail, ensure, Context, Result};
use cdc_core::{lsn, Change, CrashAt, Lsn};
use postgres::Client;
use serde_json::Value;
use sink_postgres::event;
use source_postgres::pgoutput::Decoder;
use std::{thread, time::Duration};
use tracing::{debug, info, trace, warn};

struct Commit {
    xid: u32,
    events: Vec<Value>,
    lsn: Lsn,
    end: Lsn,
}

fn crash(at: Option<CrashAt>, point: CrashAt, c: &Commit) {
    if at == Some(point) && !c.events.is_empty() {
        warn!(?point, commit = %lsn(c.lsn), "crash injected; exiting with code 86");
        std::process::exit(86)
    }
}

fn persist(db: &mut Client, c: Commit, crash_at: Option<CrashAt>) -> Result<()> {
    let pos = lsn(c.lsn);
    let end = lsn(c.end);
    crash(crash_at, CrashAt::BeforeSink, &c);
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

    crash(crash_at, CrashAt::MidSink, &c);
    tx.commit()?;

    for (i, event) in c.events.iter().enumerate() {
        info!(
            op = %event["op"].as_str().unwrap_or("?"),
            commit = %pos,
            index = i,
            before = %event["before"],
            after = %event["after"],
            "event"
        );
    }

    info!(commit = %pos, xid = c.xid, events = c.events.len(), inserted, "stored");
    crash(crash_at, CrashAt::AfterSink, &c);

    // Never acknowledge an uncommitted sink transaction.
    db.query_one(
        "SELECT end_lsn FROM pg_replication_slot_advance('row_lab_slot',$1::text::pg_lsn)",
        &[&end],
    )?;
    debug!(end = %end, "slot advanced");
    crash(crash_at, CrashAt::AfterFeedback, &c);
    Ok(())
}

pub fn run(db: &mut Client, once: bool, crash_at: Option<CrashAt>) -> Result<()> {
    info!(
        mode = %"polling",
        poll_ms = 500,
        "consumer ready: public.orders"
    );
    loop {
        let rows = db.query(
            "SELECT data FROM pg_logical_slot_peek_binary_changes(
 'row_lab_slot', NULL, 1000, 'proto_version','1','publication_names','row_lab_pub')",
            &[],
        )?;

        if rows.is_empty() {
            trace!("peek returned nothing");
        } else {
            debug!(messages = rows.len(), "peeked");
        }

        // Each peek is a fresh decoding session: the server resends Relation messages.
        let mut decoder = Decoder::default();
        let mut active: Option<(u32, Vec<Value>)> = None;
        for row in &rows {
            match decoder.decode(row.try_get(0)?)? {
                None => {}
                Some(Change::Begin { xid, .. }) => active = Some((xid, vec![])),
                Some(Change::Row {
                    relation,
                    op,
                    before,
                    after,
                }) => {
                    let event = event::to_json(&relation, op, before.as_ref(), after.as_ref())?;
                    active
                        .as_mut()
                        .context("row outside transaction")?
                        .1
                        .push(event);
                }
                Some(Change::Commit {
                    commit_lsn,
                    end_lsn,
                }) => {
                    let (xid, events) = active.take().context("COMMIT without BEGIN")?;
                    let commit = Commit {
                        xid,
                        events,
                        lsn: commit_lsn,
                        end: end_lsn,
                    };
                    persist(db, commit, crash_at)?;
                }
                Some(Change::Idle { .. }) => bail!("decoder never produces Idle"),
            }
        }
        ensure!(active.is_none(), "peek batch ended inside a transaction");

        if once {
            return Ok(());
        }

        if rows.is_empty() {
            thread::sleep(Duration::from_millis(500));
        }
    }
}
