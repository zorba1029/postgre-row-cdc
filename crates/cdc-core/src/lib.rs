//! Types shared by every crate of the pipeline. Depends on the standard library only.
mod claim;
mod encode;
mod error;
mod meter;
mod names;
mod port;
mod schema;
mod snapshot;

pub use claim::{superseded, Claim};
pub use encode::{Encoded, Encoder, Keys, Place};
pub use error::Error;
pub use meter::{Measured, Meter, NoMeter, Phase, Stage, Stages};
pub use names::{
    publication, set_names, slot, valid_name, DEFAULT_PUBLICATION, DEFAULT_SLOT, SLOT_NAME_MAX,
};
pub use port::{
    Connector, Durable, Opened, RowEvent, Sink, SinkState, SlotState, Source, SourceEvent,
    SourceId, StartState,
};
pub use schema::{same_schema, NewVersion, Versions};
pub use snapshot::{
    advance, snapshot_position, Advance, Chunks, NoSnapshot, Piece, Progress, Snapshot, TableId,
    TableProgress, SNAPSHOT_INDEX,
};
use std::{str::FromStr, sync::Arc};

pub type Lsn = u64;

#[derive(Debug, PartialEq, Eq)]
pub struct Column {
    pub name: String,
    pub type_oid: u32,
    /// Name of the type: of a built-in type from the source's table, of any other from what
    /// the server said. For a domain it is the base type. `schema.name` outside `pg_catalog`.
    pub type_name: String,
    pub type_mod: i32,
    /// What the server marked as part of the replica identity. With identity FULL that is
    /// every column.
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

/// One column of a row. Booleans and numbers are values; everything else is the text the
/// server printed under the session settings the source fixes.
#[derive(Debug, Clone)]
pub enum Value {
    Null,
    Bool(bool),
    Int(i64),
    /// Finite only: NaN and the infinities stay `Text`.
    Float(f64),
    Text(String),
    /// An unchanged TOAST value the server did not send.
    Unchanged,
}

/// Floats are compared by their bits, so that a value equals itself and `-0.0` differs from
/// `0.0`: equality here means "the same value was delivered".
impl PartialEq for Value {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Null, Self::Null) | (Self::Unchanged, Self::Unchanged) => true,
            (Self::Bool(a), Self::Bool(b)) => a == b,
            (Self::Int(a), Self::Int(b)) => a == b,
            (Self::Float(a), Self::Float(b)) => a.to_bits() == b.to_bits(),
            (Self::Text(a), Self::Text(b)) => a == b,
            _ => false,
        }
    }
}

impl Eq for Value {}

/// As long as the relation's columns, in their order.
pub type Tuple = Vec<Value>;

/// What the server sent of the row before the change.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Old {
    /// Nothing: an INSERT, or an UPDATE that left the replica identity as it was.
    None,
    /// The replica identity only; every other column is `Null`.
    Key(Tuple),
    /// The whole row (replica identity FULL).
    Full(Tuple),
}

impl Old {
    pub fn tuple(&self) -> Option<&Tuple> {
        match self {
            Self::None => None,
            Self::Key(tuple) | Self::Full(tuple) => Some(tuple),
        }
    }
}

/// The operation of a row change in the stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RowOp {
    Insert,
    Update,
    Delete,
}

/// The operation of an event handed to a sink.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Op {
    Insert,
    Update,
    Delete,
    /// The table was emptied. No row is carried.
    Truncate {
        cascade: bool,
        restart_identity: bool,
    },
    /// A row as a snapshot of its table showed it (notes/v0.7-spec.md 3.6): the whole row
    /// as the new one. Not from the stream, so the event has no transaction.
    Read,
    /// The rows of a snapshot of the table follow. What was delivered of the table before
    /// is no longer its content. No row is carried.
    SnapshotBegin,
    /// Every row of the snapshot was delivered. No row is carried.
    SnapshotEnd,
}

impl From<RowOp> for Op {
    fn from(op: RowOp) -> Self {
        match op {
            RowOp::Insert => Self::Insert,
            RowOp::Update => Self::Update,
            RowOp::Delete => Self::Delete,
        }
    }
}

/// The source transaction an event belongs to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TxInfo {
    pub xid: u32,
    /// When it committed: microseconds since 1970-01-01 UTC.
    pub commit_time: i64,
}

#[derive(Debug, PartialEq, Eq)]
pub enum Change {
    Begin {
        xid: u32,
        /// LSN of the commit record; equals `commit_lsn` of the matching `Commit`.
        final_lsn: Lsn,
        /// Microseconds since 1970-01-01 UTC.
        commit_time: i64,
    },
    Row {
        /// Where the change itself is in the WAL, before its transaction's commit record.
        lsn: Lsn,
        relation: Arc<Relation>,
        op: RowOp,
        old: Old,
        new: Option<Tuple>,
    },
    /// One statement emptied these tables.
    Truncate {
        lsn: Lsn,
        relations: Vec<Arc<Relation>>,
        cascade: bool,
        restart_identity: bool,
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

/// A named point on the way of a transaction that carried events, in the order they are
/// passed. A [`Probe`] is told when one is reached.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Point {
    /// Events received, sink transaction not started.
    BeforeSink,
    /// Events and checkpoint written, sink transaction not committed.
    MidSink,
    /// Sink transaction committed, position not yet reported to the server.
    AfterSink,
    /// Position reported to the server.
    AfterFeedback,
    /// The replication slot created by the pipeline, its position not yet in the sink.
    AfterSlot,
}

/// Observes the points a source and a sink pass. Fault injection is an implementation of
/// this; the source and the sink themselves never end the process.
pub trait Probe: Send + Sync + 'static {
    fn reached(&self, point: Point);
}

/// The probe of a normal run.
#[derive(Debug, Clone, Copy, Default)]
pub struct NoProbe;

impl Probe for NoProbe {
    fn reached(&self, _: Point) {}
}

impl FromStr for Point {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, String> {
        Ok(match s {
            "before-sink" => Self::BeforeSink,
            "mid-sink" => Self::MidSink,
            "after-sink" => Self::AfterSink,
            "after-feedback" => Self::AfterFeedback,
            "after-slot" => Self::AfterSlot,
            _ => {
                return Err(
                    "before-sink | mid-sink | after-sink | after-feedback | after-slot".into(),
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
    fn a_float_equals_itself_and_keeps_its_sign() {
        assert_eq!(Value::Float(1.5), Value::Float(1.5));
        assert_ne!(Value::Float(0.0), Value::Float(-0.0));
        assert_ne!(Value::Int(1), Value::Float(1.0));
        assert_ne!(Value::Null, Value::Unchanged);
    }

    #[test]
    fn parses_crash_points() {
        assert_eq!("mid-sink".parse::<Point>().unwrap(), Point::MidSink);
        assert_eq!("after-slot".parse::<Point>().unwrap(), Point::AfterSlot);
        assert!("later".parse::<Point>().is_err());
    }
}
