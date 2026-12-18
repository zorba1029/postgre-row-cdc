pub mod event;
pub mod logging;
pub mod pgoutput;
pub mod polling;
pub mod receiver;
pub mod sink;
pub mod streaming;
pub mod supervisor;

pub const SLOT: &str = "row_lab_slot";

use anyhow::{bail, ensure, Result};
use postgres::{Client, NoTls};
use std::{
    env,
    str::FromStr,
    time::{SystemTime, UNIX_EPOCH},
};

pub fn database_url() -> String {
    env::var("DATABASE_URL")
        .unwrap_or_else(|_| "postgresql://postgres:local_only@127.0.0.1:55432/row_lab".into())
}

pub fn connect() -> Result<Client, postgres::Error> {
    Client::connect(&database_url(), NoTls)
}

/// One consumer per slot: every mode shares the slot and the sink tables.
/// The lock lives as long as this connection.
pub fn lock(db: &mut Client) -> Result<()> {
    ensure!(
        db.query_one("SELECT pg_try_advisory_lock(7042219)", &[])?
            .get::<_, bool>(0),
        "consumer already running"
    );
    Ok(())
}

pub fn now_ms() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
}

/// PostgreSQL text form of an LSN, e.g. `0/19D46C8`.
pub fn lsn(n: u64) -> String {
    format!("{:X}/{:X}", n >> 32, n as u32)
}

/// Where `--crash-at` makes the consumer exit with code 86, to test replay.
/// It only fires for a transaction that carried events.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CrashAt {
    /// Events received, sink transaction not started.
    BeforeSink,
    /// Events and checkpoint written, sink transaction not committed.
    MidSink,
    /// Sink transaction committed, position not yet reported to the server.
    AfterSink,
    /// Position reported to the server.
    AfterFeedback,
}

impl FromStr for CrashAt {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> Result<Self> {
        Ok(match s {
            "before-sink" => Self::BeforeSink,
            "mid-sink" => Self::MidSink,
            "after-sink" => Self::AfterSink,
            "after-feedback" => Self::AfterFeedback,
            _ => bail!("--crash-at takes before-sink | mid-sink | after-sink | after-feedback"),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn formats_lsn_like_postgres() {
        assert_eq!(lsn(0x19D_46C8), "0/19D46C8");
        assert_eq!(lsn(0x16_B374_D848), "16/B374D848");
    }

    #[test]
    fn parses_crash_points() {
        assert_eq!("mid-sink".parse::<CrashAt>().unwrap(), CrashAt::MidSink);
        assert!("later".parse::<CrashAt>().is_err());
    }
}
