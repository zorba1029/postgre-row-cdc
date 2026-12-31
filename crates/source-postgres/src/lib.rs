//! The PostgreSQL source: the replication stream as a [`cdc_core::Source`], the pgoutput
//! decoder, the rows of a snapshot as a [`cdc_core::Snapshot`], and the queries the start
//! check needs.
pub mod pgoutput;
#[cfg(test)]
mod pgoutput_properties;
mod snapshot;
mod source;
pub mod streaming;
mod types;

pub use snapshot::{PgSnapshot, CHUNK_BLOCKS, WORKERS};
pub use source::PgSource;

use anyhow::{anyhow, Context};
use cdc_core::{parse_lsn, slot, Error, Lsn, SlotState, SourceId};
use pgwire_replication::PgWireError;
use tokio_postgres::Client;

/// Connection-level SQLSTATEs: connection exceptions (class 08), server shutting down or
/// starting, too many connections, and a slot still held by the previous connection. And a
/// full disk (53100), which ends when an operator makes space.
fn transient_state(code: &str) -> bool {
    code.starts_with("08")
        || matches!(
            code,
            "57P01" | "57P02" | "57P03" | "53300" | "55006" | "53100"
        )
}

/// Whether starting again can help. Decode errors, permission problems and anything
/// unrecognised are not transient: they would fail the same way again.
fn is_transient(error: &anyhow::Error) -> bool {
    // A certificate that is not accepted comes as an I/O error of the connection.
    if error.chain().any(pg_connect::tls_failure) {
        return false;
    }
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

/// SQL connection for the start check. It only reads: the slot itself allows one reader,
/// and the sink allows one writer.
pub async fn connect(url: &str) -> Result<Client, Error> {
    let opened = async {
        let (config, tls) = pg_connect::open(url)?;
        let (db, connection) = config.connect(tls).await?;
        tokio::spawn(connection);
        Ok(db)
    };
    opened.await.map_err(classify)
}

/// The name of the database `url` connects to; without one it is the user's name.
pub fn database(url: &str) -> Result<String, Error> {
    let named = || {
        let (config, _) = pg_connect::open(url)?;
        let name = config.get_dbname().or(config.get_user());
        Ok(name.context("the URL names no database")?.to_owned())
    };
    named().map_err(classify)
}

/// The timeline the server writes its WAL on, as an SQL expression. Not
/// `pg_control_checkpoint()`: that is the timeline of the last checkpoint, and a server that
/// was promoted names the old one there until the checkpoint that ends its recovery is
/// done, which took 66 s and more (notes/failover-report.md 3.4). In that time the start
/// check let a pipeline go on from a position the new timeline had written other things at.
pub const TIMELINE: &str =
    "('x' || substr(pg_walfile_name(pg_current_wal_lsn()), 1, 8))::bit(32)::int4";

/// Which server and database `db` is connected to, and the timeline the server is on.
/// The system identifier is created with the data directory and survives restarts, so a
/// different value means different data.
pub async fn identity(db: &Client) -> Result<(SourceId, u32), Error> {
    let read = async {
        let row = db
            .query_one(
                &format!(
                    "SELECT (SELECT system_identifier::text FROM pg_control_system()),
                            current_database()::text, {TIMELINE}"
                ),
                &[],
            )
            .await?;
        let (system, database): (&str, &str) = (row.get(0), row.get(1));
        let timeline = u32::try_from(row.get::<_, i32>(2)).context("timeline")?;
        Ok((SourceId::new(system, database), timeline))
    };
    read.await.map_err(classify)
}

/// `None` if the slot does not exist.
pub async fn slot_state(db: &Client) -> Result<Option<SlotState>, Error> {
    let state = async {
        let row = db
            .query_opt(
                "SELECT confirmed_flush_lsn::text, wal_status, active_pid FROM pg_replication_slots WHERE slot_name=$1",
                &[&slot()],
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
            active_pid: row
                .get::<_, Option<i32>>(2)
                .and_then(|pid| u32::try_from(pid).ok()),
        }))
    };
    state.await.map_err(classify)
}

/// What the publication publishes (`insert, update, delete, truncate`, in that order, as
/// far as it does) and how many tables it has now; `None` if there is no such publication.
/// Without the publication the server accepts the start of the stream and fails at the
/// first change, so its absence has to be found here.
pub async fn publication(db: &Client) -> Result<Option<(String, i64)>, Error> {
    let read = async {
        let row = db
            .query_opt(
                "SELECT concat_ws(', ', CASE WHEN pubinsert THEN 'insert' END,
                                  CASE WHEN pubupdate THEN 'update' END,
                                  CASE WHEN pubdelete THEN 'delete' END,
                                  CASE WHEN pubtruncate THEN 'truncate' END),
                        (SELECT count(*) FROM pg_publication_tables t WHERE t.pubname = p.pubname)
                 FROM pg_publication p WHERE p.pubname = $1",
                &[&cdc_core::publication()],
            )
            .await?;
        Ok(row.map(|row| (row.get(0), row.get(1))))
    };
    read.await.map_err(classify)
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

/// The server's `wal_sender_timeout` as this role's sessions get it; `None` when it is
/// switched off. A replication connection of the same role and database gets the same.
pub async fn wal_sender_timeout(db: &Client) -> Result<Option<std::time::Duration>, Error> {
    let read = async {
        let row = db
            .query_one(
                "SELECT setting::int8 FROM pg_settings WHERE name='wal_sender_timeout'",
                &[],
            )
            .await?;
        let ms: i64 = row.get(0);
        Ok(u64::try_from(ms)
            .ok()
            .filter(|ms| *ms > 0)
            .map(std::time::Duration::from_millis))
    };
    read.await.map_err(classify)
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
