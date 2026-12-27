//! `cdc tap`: shows what the server sends and stores nothing. It starts at the slot's own
//! position and never reports a newer one, so a later run receives the same transactions
//! again. It needs the source only.
use crate::source_url;
use anyhow::{anyhow, bail, Result};
use cdc_core::{lsn, slot, Change};
use cdc_json as event;
use pgwire_replication::{Lsn, ReplicationEvent};
use postgres::Client;
use source_postgres::{
    pgoutput::{from_postgres_time, Decoder},
    streaming::replication_config,
};
use tracing::info;

/// Prints the replication stream. With `once`, stops when the server reports that it has
/// sent everything that existed when `tap` started.
pub fn run(db: &mut Client, once: bool) -> Result<()> {
    // Zero: the server starts at the slot's confirmed position.
    let start = Lsn::ZERO;
    let target: String = db
        .query_one("SELECT pg_current_wal_lsn()::text", &[])?
        .get(0);
    let target = Lsn::parse(&target).map_err(|e| anyhow!("wal lsn: {e:?}"))?;
    let config = replication_config(&source_url()?, start)?;
    info!(slot = %slot(), server_wal = %target, "tap ready (nothing is stored)");

    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?
        .block_on(async {
            let mut client = source_postgres::streaming::open(config).await?;
            let mut decoder = Decoder::default();
            while let Some(received) = client.recv().await? {
                match received {
                    ReplicationEvent::Begin {
                        xid,
                        final_lsn,
                        commit_time_micros,
                    } => {
                        decoder.begin(
                            xid,
                            final_lsn.as_u64(),
                            from_postgres_time(commit_time_micros),
                        )?;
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
                    } => match decoder.decode(wal_start.as_u64(), &data)? {
                        Some(Change::Row {
                            lsn: _,
                            relation,
                            op,
                            old,
                            new,
                        }) => {
                            let event = event::to_json(&relation, op.into(), &old, new.as_ref())?;
                            info!(
                                op = %event["op"].as_str().unwrap_or("?"),
                                table = %format_args!("{}.{}", relation.schema, relation.name),
                                wal = %wal_start,
                                key = %event["key"],
                                before = %event["before"],
                                after = %event["after"],
                                "event"
                            );
                        }
                        Some(Change::Truncate {
                            lsn: _,
                            relations,
                            cascade,
                            restart_identity,
                        }) => {
                            let tables: Vec<String> = relations
                                .iter()
                                .map(|r| format!("{}.{}", r.schema, r.name))
                                .collect();
                            info!(tables = %tables.join(","), cascade, restart_identity, "TRUNCATE");
                        }
                        None => info!(bytes = data.len(), "RELATION, TYPE or ORIGIN"),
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
                        info!(%prefix, "logical message (the pipeline drops it)");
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
