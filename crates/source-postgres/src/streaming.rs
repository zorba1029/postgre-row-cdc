//! Logical streaming replication (`START_REPLICATION`).
//!
//! Connection settings for the replication stream.
use anyhow::{bail, ensure, Context, Result};
use cdc_core::slot;
use pgwire_replication::{Lsn, ReplicationClient, ReplicationConfig, TlsConfig};
use tokio_postgres::config::Host;

use cdc_core::publication;
/// The server prints values as text, and how it prints them follows the session: the
/// database or the role may have set another date style. These are the settings of
/// PostgreSQL's own subscriber, with the time zone and the form of bytea fixed as well.
pub const SESSION_OPTIONS: &str = "-c datestyle=ISO -c intervalstyle=postgres \
     -c extra_float_digits=3 -c timezone=UTC -c bytea_output=hex";
/// What the session must answer when it is asked for these settings, in this order; of the
/// date style only the output format matters.
pub(crate) const SESSION_CHECK: &str = "SELECT split_part(current_setting('datestyle'), ',', 1), \
     current_setting('intervalstyle'), current_setting('extra_float_digits'), \
     current_setting('timezone'), current_setting('bytea_output')";
pub(crate) const SESSION_EXPECTED: [(&str, &str); 5] = [
    ("datestyle", "ISO"),
    ("intervalstyle", "postgres"),
    ("extra_float_digits", "3"),
    ("timezone", "UTC"),
    ("bytea_output", "hex"),
];

/// Opens the replication session, makes sure that its settings are the ones the values are
/// read with, and starts the stream. Something between this program and the server may drop
/// the startup options; the server would then print dates and numbers in another form, and
/// nothing else would show it.
pub async fn open(config: ReplicationConfig) -> Result<ReplicationClient> {
    let mut client = ReplicationClient::connect_gated(config).await?;
    let rows = client.simple_query(SESSION_CHECK).await?;
    let row = rows
        .first()
        .context("the session did not say its settings")?;
    ensure!(
        row.len() == SESSION_EXPECTED.len(),
        "unexpected answer to the settings"
    );
    for ((name, expected), value) in SESSION_EXPECTED.iter().zip(row) {
        let value = value.as_deref().map(String::from_utf8_lossy);
        ensure!(
            value.as_deref() == Some(expected),
            "the replication session has {name}={} instead of {expected}: the options \
             given at the start of the connection were not applied",
            value.as_deref().unwrap_or("NULL")
        );
    }
    client.start().await?;
    client.wait_started().await?;
    Ok(client)
}

/// Replication connection settings from the same URL the SQL connection uses.
/// `start` is both where the server starts sending and what is reported as flushed.
pub fn replication_config(url: &str, start: Lsn) -> Result<ReplicationConfig> {
    let (url, tls) = pg_connect::split(url)?;
    let pg: tokio_postgres::Config = url
        .parse()
        .map_err(|e: tokio_postgres::Error| anyhow::anyhow!("invalid source URL: {e}"))?;
    let tls = match tls.mode {
        pg_connect::Mode::Disable => TlsConfig::disabled(),
        pg_connect::Mode::Require => TlsConfig::require(),
        pg_connect::Mode::VerifyFull => TlsConfig::verify_full(tls.root),
    };
    let host = match pg.get_hosts().first() {
        Some(Host::Tcp(host)) => host.clone(),
        _ => bail!("the source URL needs a TCP host"),
    };
    let password = String::from_utf8(pg.get_password().unwrap_or_default().to_vec())?;
    Ok(ReplicationConfig::new(
        host,
        pg.get_user().context("the source URL needs a user")?,
        password,
        pg.get_dbname().context("the source URL needs a database")?,
        slot(),
        publication(),
    )
    .with_port(pg.get_ports().first().copied().unwrap_or(5432))
    .with_tls(tls)
    .with_start_lsn(start)
    .with_options(SESSION_OPTIONS)
    .with_application_name("pg-row-cdc"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use cdc_core::lsn;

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
            ("local_only", "row_lab", slot())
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
