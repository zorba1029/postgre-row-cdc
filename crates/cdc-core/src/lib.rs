//! Types shared by every crate of the pipeline. Depends on the standard library only.
mod error;
mod port;

pub use error::Error;
pub use port::{Connector, Durable, RowEvent, Sink, SlotState, Source, SourceEvent, StartState};
use std::{str::FromStr, sync::Arc};

/// Name of the replication slot; also the key of the sink checkpoint.
pub const SLOT: &str = "row_lab_slot";

pub type Lsn = u64;

#[derive(Debug, PartialEq, Eq)]
pub struct Column {
    pub name: String,
    pub type_oid: u32,
    pub type_mod: i32,
    /// Part of the replica identity key.
    pub is_key: bool,
}

#[derive(Debug, PartialEq, Eq)]
pub struct Relation {
    pub oid: u32,
    pub schema: String,
    pub name: String,
    /// Replica identity setting: b'd' default, b'n' nothing, b'f' full, b'i' index.
    pub identity: u8,
    pub columns: Vec<Column>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Cell {
    Null,
    Text(String),
    /// An unchanged TOAST value the server did not send.
    Unchanged,
}

pub type Tuple = Vec<Cell>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Op {
    Insert,
    Update,
    Delete,
}

#[derive(Debug, PartialEq, Eq)]
pub enum Change {
    Begin {
        xid: u32,
        /// LSN of the commit record; equals `commit_lsn` of the matching `Commit`.
        final_lsn: Lsn,
    },
    Row {
        relation: Arc<Relation>,
        op: Op,
        /// Old tuple ('O') or key tuple ('K'); `relation.identity` says which.
        before: Option<Tuple>,
        after: Option<Tuple>,
    },
    Commit {
        commit_lsn: Lsn,
        end_lsn: Lsn,
    },
    /// Not produced by the decoder: the streaming receiver emits it when the server reports
    /// its WAL position while no transaction is in flight.
    Idle {
        wal_end: Lsn,
    },
}

/// PostgreSQL text form of an LSN, e.g. `0/19D46C8`.
pub fn lsn(n: u64) -> String {
    format!("{:X}/{:X}", n >> 32, n as u32)
}

/// Reads the text form of an LSN.
pub fn parse_lsn(text: &str) -> Option<Lsn> {
    let (high, low) = text.split_once('/')?;
    let high = u32::from_str_radix(high, 16).ok()?;
    let low = u32::from_str_radix(low, 16).ok()?;
    Some(u64::from(high) << 32 | u64::from(low))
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
    type Err = String;

    fn from_str(s: &str) -> Result<Self, String> {
        Ok(match s {
            "before-sink" => Self::BeforeSink,
            "mid-sink" => Self::MidSink,
            "after-sink" => Self::AfterSink,
            "after-feedback" => Self::AfterFeedback,
            _ => {
                return Err(
                    "--crash-at takes before-sink | mid-sink | after-sink | after-feedback".into(),
                )
            }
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
    fn parses_lsn_text() {
        for n in [0, 0x19D_46C8, 0x16_B374_D848, u64::MAX] {
            assert_eq!(parse_lsn(&lsn(n)), Some(n));
        }
        for bad in ["", "19D46C8", "0/", "0/G", "1/2/3", "100000000/0"] {
            assert_eq!(parse_lsn(bad), None, "{bad}");
        }
    }

    #[test]
    fn errors_keep_the_text_and_the_class() {
        let lost = Error::transient("connection lost");
        assert!(lost.is_transient());
        assert_eq!(lost.to_string(), "connection lost");
        assert!(!Error::fatal("bad tag").is_transient());
    }

    #[test]
    fn parses_crash_points() {
        assert_eq!("mid-sink".parse::<CrashAt>().unwrap(), CrashAt::MidSink);
        assert!("later".parse::<CrashAt>().is_err());
    }
}
