//! The PostgreSQL source: the replication stream as a [`cdc_core::Source`], the pgoutput
//! decoder, and the queries the start check needs.
pub mod pgoutput;
#[cfg(test)]
mod pgoutput_properties;
mod source;
pub mod streaming;

pub use source::PgSource;

use anyhow::{anyhow, ensure, Context};
use cdc_core::{parse_lsn, Error, Lsn, SlotState, SLOT};
use pgwire_replication::PgWireError;
use tokio_postgres::{Client, NoTls};

/// Connection-level SQLSTATEs: connection exceptions (class 08), server shutting down or
/// starting, too many connections, and a slot still held by the previous connection.
fn transient_state(code: &str) -> bool {
    code.starts_with("08") || matches!(code, "57P01" | "57P02" | "57P03" | "53300" | "55006")
}

/// Whether starting again can help. Decode errors, permission problems and anything
/// unrecognised are not transient: they would fail the same way again.
fn is_transient(error: &anyhow::Error) -> bool {
    error.chain().any(|cause| {
        if let Some(e) = cause.downcast_ref::<PgWireError>() {
            return match e {
                PgWireError::Server(text) => text
                    .split_once("SQLSTATE ")
                    .and_then(|(_, rest)| rest.get(..5))
                    .is_some_and(transient_state),
                other => other.is_transient(),
            };
        }
        if let Some(e) = cause.downcast_ref::<tokio_postgres::Error>() {
            return match e.code() {
                Some(state) => transient_state(state.code()),
                None => e.is_closed(),
            };
        }
        cause.downcast_ref::<std::io::Error>().is_some()
    })
}

pub(crate) fn classify(error: anyhow::Error) -> Error {
    if is_transient(&error) {
        Error::transient(error)
    } else {
        Error::fatal(error)
    }
}

/// SQL connection for the start check, holding the lock that allows one pipeline per slot.
pub async fn connect(url: &str) -> Result<Client, Error> {
    let (db, connection) = tokio_postgres::connect(url, NoTls)
        .await
        .map_err(|e| classify(e.into()))?;
    tokio::spawn(connection);
    lock(&db).await?;
    Ok(db)
}

/// One pipeline per slot. The lock lives as long as the connection of `db`.
async fn lock(db: &Client) -> Result<(), Error> {
    let locked = async {
        let row = db.query_one("SELECT pg_try_advisory_lock(7042219)", &[]);
        ensure!(row.await?.get::<_, bool>(0), "consumer already running");
        Ok(())
    };
    locked.await.map_err(classify)
}

/// `None` if the slot does not exist.
pub async fn slot_state(db: &Client) -> Result<Option<SlotState>, Error> {
    let state = async {
        let row = db
            .query_opt(
                "SELECT confirmed_flush_lsn::text, wal_status FROM pg_replication_slots WHERE slot_name=$1",
                &[&SLOT],
            )
            .await?;
        let Some(row) = row else { return Ok(None) };
        let confirmed = row
            .get::<_, Option<&str>>(0)
            .map(|text| parse_lsn(text).with_context(|| format!("confirmed_flush_lsn: {text}")))
            .transpose()?;
        Ok(Some(SlotState {
            confirmed,
            lost: row.get::<_, Option<&str>>(1) == Some("lost"),
        }))
    };
    state.await.map_err(classify)
}

/// End of the server's WAL right now.
pub async fn wal_end(db: &Client) -> Result<Lsn, Error> {
    let end = async {
        let row = db
            .query_one("SELECT pg_current_wal_lsn()::text", &[])
            .await?;
        let text: &str = row.get(0);
        parse_lsn(text).ok_or_else(|| anyhow!("wal lsn: {text}"))
    };
    end.await.map_err(classify)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn server(text: &str) -> anyhow::Error {
        anyhow::Error::from(PgWireError::Server(text.into())).context("receiver stopped")
    }

    #[test]
    fn connection_errors_are_retried() {
        let io = std::io::Error::from(std::io::ErrorKind::ConnectionReset);
        assert!(is_transient(&anyhow::Error::from(PgWireError::from(io))));
        assert!(is_transient(&anyhow::Error::from(std::io::Error::from(
            std::io::ErrorKind::ConnectionRefused
        ))));
        assert!(is_transient(&server(
            "terminating connection due to administrator command (SQLSTATE 57P01)"
        )));
        assert!(is_transient(&server(
            "replication slot \"row_lab_slot\" is active for PID 71 (SQLSTATE 55006)"
        )));
    }

    #[test]
    fn other_errors_end_the_process() {
        assert!(!is_transient(&anyhow!("unsupported pgoutput tag 84")));
        assert!(!is_transient(&server(
            "can no longer get changes from replication slot (SQLSTATE 55000)"
        )));
        assert!(!is_transient(&server("no code at all")));
        assert!(!is_transient(&anyhow::Error::from(PgWireError::Auth(
            "password authentication failed".into()
        ))));
    }

    #[test]
    fn the_class_survives_the_conversion() {
        let lost = classify(server("terminating connection (SQLSTATE 57P01)"));
        assert!(lost.is_transient());
        // The text and the chain of causes are those of the original error.
        assert_eq!(
            format!("{:#}", anyhow::Error::from(lost)),
            "receiver stopped: server error: terminating connection (SQLSTATE 57P01)"
        );
        assert!(!classify(anyhow!("unsupported pgoutput tag 84")).is_transient());
    }
}
