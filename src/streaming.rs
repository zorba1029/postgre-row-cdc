//! Logical streaming replication (`START_REPLICATION`).
//!
//! Stage 2 of the v0.2 plan: `tap` shows what the server sends and stores nothing. It never
//! reports a newer position, so the slot stays where the sink checkpoint is and a later
//! consumer run receives the same transactions again.
use crate::{
    database_url, event, lsn, now_ms,
    pgoutput::{Change, Decoder},
    SLOT,
};
use anyhow::{bail, Context, Result};
use pgwire_replication::{Lsn, ReplicationClient, ReplicationConfig, ReplicationEvent, TlsConfig};
use postgres::{config::Host, Client};

const PUBLICATION: &str = "row_lab_pub";

/// Replication connection settings from the same URL the SQL connection uses.
/// `start` is both where the server starts sending and what is reported as flushed.
pub fn replication_config(url: &str, start: Lsn) -> Result<ReplicationConfig> {
    let pg: postgres::Config = url.parse().context("invalid DATABASE_URL")?;
    let host = match pg.get_hosts().first() {
        Some(Host::Tcp(host)) => host.clone(),
        _ => bail!("DATABASE_URL needs a TCP host"),
    };
    let password = String::from_utf8(pg.get_password().unwrap_or_default().to_vec())?;
    Ok(ReplicationConfig::new(
        host,
        pg.get_user().context("DATABASE_URL needs a user")?,
        password,
        pg.get_dbname().context("DATABASE_URL needs a database")?,
        SLOT,
        PUBLICATION,
    )
    .with_port(pg.get_ports().first().copied().unwrap_or(5432))
    .with_tls(TlsConfig::disabled())
    .with_start_lsn(start)
    .with_application_name("pg-row-cdc"))
}

/// The sink checkpoint: every transaction ending at or before it is already stored.
/// `Lsn::ZERO` when nothing was stored yet; the server then starts at the slot's own position.
pub fn durable_lsn(db: &mut Client) -> Result<Lsn> {
    let row = db.query_opt(
        "SELECT end_lsn::text FROM public.row_checkpoint WHERE slot_name=$1",
        &[&SLOT],
    )?;
    match row {
        Some(row) => Ok(Lsn::parse(row.get(0)).map_err(|e| anyhow::anyhow!("checkpoint: {e:?}"))?),
        None => Ok(Lsn::ZERO),
    }
}

/// Prints the replication stream. With `once`, stops when the server reports that it has
/// sent everything that existed when `tap` started.
pub fn tap(db: &mut Client, once: bool) -> Result<()> {
    let start = durable_lsn(db)?;
    let target: String = db
        .query_one("SELECT pg_current_wal_lsn()::text", &[])?
        .get(0);
    let target = Lsn::parse(&target).map_err(|e| anyhow::anyhow!("wal lsn: {e:?}"))?;
    let config = replication_config(&database_url(), start)?;
    println!("tap ready: slot={SLOT} start={start} server_wal={target} (nothing is stored)");

    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?
        .block_on(async {
            let mut client = ReplicationClient::connect(config).await?;
            client.wait_started().await?;
            let mut decoder = Decoder::default();
            while let Some(received) = client.recv().await? {
                let t = now_ms();
                match received {
                    ReplicationEvent::Begin { xid, final_lsn, .. } => {
                        decoder.begin(xid, final_lsn.as_u64())?;
                        println!("{t} tap BEGIN xid={xid}");
                    }
                    ReplicationEvent::Commit {
                        lsn: at, end_lsn, ..
                    } => {
                        decoder.commit(at.as_u64(), end_lsn.as_u64())?;
                        println!("{t} tap COMMIT commit={at} end={end_lsn}");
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
                            println!(
                                "{t} tap {} wal={wal_start} before={} after={}",
                                event["op"].as_str().unwrap_or("?"),
                                event["before"],
                                event["after"]
                            );
                        }
                        None => println!("{t} tap RELATION bytes={}", data.len()),
                        Some(other) => bail!("unexpected {other:?}"),
                    },
                    ReplicationEvent::KeepAlive {
                        wal_end,
                        reply_requested,
                        ..
                    } => {
                        println!(
                            "{t} tap KEEPALIVE wal_end={wal_end} reply_requested={reply_requested}"
                        );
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
            println!(
                "tap done: reported_flush={} feedback_sent={}",
                lsn(metrics.last_applied_lsn().as_u64()),
                metrics.feedback_sent()
            );
            client.shutdown().await?;
            Ok(())
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn builds_config_from_url() {
        let url = "postgresql://postgres:local_only@127.0.0.1:55432/row_lab";
        let c = replication_config(url, Lsn(0x19D_46C8)).unwrap();
        assert_eq!(
            (c.host.as_str(), c.port, c.user.as_str()),
            ("127.0.0.1", 55432, "postgres")
        );
        assert_eq!(
            (c.password.as_str(), c.database.as_str(), c.slot.as_str()),
            ("local_only", "row_lab", SLOT)
        );
        assert_eq!(c.start_lsn, Lsn(0x19D_46C8));
        // Unset: the client reports `start_lsn` as flushed until told otherwise.
        assert_eq!(c.ack_lsn, None);
        assert!(replication_config("not a url", Lsn::ZERO).is_err());
    }

    #[test]
    fn lsn_text_matches_the_client_library() {
        assert_eq!(Lsn(0x16_B374_D848).to_string(), lsn(0x16_B374_D848));
    }
}
