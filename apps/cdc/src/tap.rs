//! `cdc tap`: shows what the server sends and stores nothing. It never reports a newer
//! position, so the slot stays where the sink checkpoint is and a later run receives the
//! same transactions again.
use crate::database_url;
use anyhow::{anyhow, bail, Result};
use cdc_core::{lsn, Change, SLOT};
use pgwire_replication::{Lsn, ReplicationClient, ReplicationEvent};
use postgres::Client;
use sink_postgres::event;
use source_postgres::{pgoutput::Decoder, streaming::replication_config};
use tracing::info;

/// The sink checkpoint, or `Lsn::ZERO` when nothing was stored yet; the server then starts
/// at the slot's own position.
fn durable_lsn(db: &mut Client) -> Result<Lsn> {
    let row = db.query_opt(
        "SELECT end_lsn::text FROM public.row_checkpoint WHERE slot_name=$1",
        &[&SLOT],
    )?;
    match row {
        Some(row) => Lsn::parse(row.get(0)).map_err(|e| anyhow!("checkpoint: {e:?}")),
        None => Ok(Lsn::ZERO),
    }
}

/// Prints the replication stream. With `once`, stops when the server reports that it has
/// sent everything that existed when `tap` started.
pub fn run(db: &mut Client, once: bool) -> Result<()> {
    let start = durable_lsn(db)?;
    let target: String = db
        .query_one("SELECT pg_current_wal_lsn()::text", &[])?
        .get(0);
    let target = Lsn::parse(&target).map_err(|e| anyhow!("wal lsn: {e:?}"))?;
    let config = replication_config(&database_url(), start)?;
    info!(slot = %SLOT, %start, server_wal = %target, "tap ready (nothing is stored)");

    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?
        .block_on(async {
            let mut client = ReplicationClient::connect(config).await?;
            client.wait_started().await?;
            let mut decoder = Decoder::default();
            while let Some(received) = client.recv().await? {
                match received {
                    ReplicationEvent::Begin { xid, final_lsn, .. } => {
                        decoder.begin(xid, final_lsn.as_u64())?;
                        info!(xid, final_lsn = %final_lsn, "BEGIN");
                    }
                    ReplicationEvent::Commit {
                        lsn: at, end_lsn, ..
                    } => {
                        decoder.commit(at.as_u64(), end_lsn.as_u64())?;
                        info!(commit = %at, end = %end_lsn, "COMMIT");
                    }
                    ReplicationEvent::XLogData {
                        wal_start, data, ..
                    } => match decoder.decode(&data)? {
                        Some(Change::Row {
                            relation,
                            op,
                            before,
                            after,
                        }) => {
                            let event =
                                event::to_json(&relation, op, before.as_ref(), after.as_ref())?;
                            info!(
                                op = %event["op"].as_str().unwrap_or("?"),
                                wal = %wal_start,
                                before = %event["before"],
                                after = %event["after"],
                                "event"
                            );
                        }
                        None => info!(bytes = data.len(), "RELATION"),
                        Some(other) => bail!("unexpected {other:?}"),
                    },
                    ReplicationEvent::KeepAlive {
                        wal_end,
                        reply_requested,
                        ..
                    } => {
                        info!(%wal_end, reply_requested, "KEEPALIVE");
                        if once && wal_end >= target && !decoder.in_transaction() {
                            break;
                        }
                    }
                    ReplicationEvent::Message { prefix, .. } => {
                        bail!("unexpected logical message {prefix}")
                    }
                    ReplicationEvent::StoppedAt { .. } => break,
                }
            }
            let metrics = client.metrics();
            info!(
                reported_flush = %lsn(metrics.last_applied_lsn().as_u64()),
                feedback_sent = metrics.feedback_sent(),
                "tap done"
            );
            client.shutdown().await?;
            Ok(())
        })
}
