//! The initial snapshot (notes/v0.7-spec.md): what a sink records of it for each table, the
//! rule by which that record changes, and where the rows come from.
//!
//! The rows that were in a table before the stream are read under a snapshot the server
//! made at a position `S` of its WAL: it shows every transaction whose commit record is
//! before `S`, and nothing else. They become `READ` events between two markers. The stream
//! then leaves out, for that table, what committed before `S`.
use crate::{Error, Lsn, Relation, Tuple};
use std::{fmt, future::Future, sync::Arc};

/// The first index of the events of a snapshot. An event from the stream has the place in
/// its transaction as index, which is less.
pub const SNAPSHOT_INDEX: u64 = 1 << 32;

/// The position of the events of a snapshot made at `at`: the last position the snapshot
/// shows. A transaction can commit exactly at `at`; it is not in the snapshot, the stream
/// delivers it, and its events must come after the rows. No commit record starts at
/// `at - 1`, because records start at multiples of eight.
pub fn snapshot_position(at: Lsn) -> Lsn {
    at.saturating_sub(1)
}

/// A table, by what the source calls it.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct TableId {
    pub oid: u32,
    pub schema: String,
    pub name: String,
}

impl TableId {
    pub fn of(relation: &Relation) -> Self {
        Self {
            oid: relation.oid,
            schema: relation.schema.clone(),
            name: relation.name.clone(),
        }
    }
}

impl fmt::Display for TableId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}.{}", self.schema, self.name)
    }
}

/// A set of chunk numbers, kept as ranges: chunks are read by several connections and
/// arrive in any order, but mostly close to it, so the ranges stay few.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Chunks(Vec<(u32, u32)>);

impl Chunks {
    /// From ranges `(first, end)` with `end` not included, in order and not touching.
    pub fn from_ranges(ranges: Vec<(u32, u32)>) -> Option<Self> {
        let mut last = None;
        for &(first, end) in &ranges {
            if first >= end || last.is_some_and(|last| last >= first) {
                return None;
            }
            last = Some(end);
        }
        Some(Self(ranges))
    }

    pub fn ranges(&self) -> &[(u32, u32)] {
        &self.0
    }

    pub fn contains(&self, chunk: u32) -> bool {
        self.0
            .iter()
            .any(|&(first, end)| first <= chunk && chunk < end)
    }

    /// `false`: it was there already.
    pub fn insert(&mut self, chunk: u32) -> bool {
        let Some(after) = chunk.checked_add(1) else {
            return false;
        };
        if self.contains(chunk) {
            return false;
        }
        // The first range that does not end before the chunk.
        let at = self.0.partition_point(|&(_, end)| end < chunk);
        match self.0.get(at).copied() {
            Some((_, end)) if end == chunk => {
                self.0[at].1 = after;
                if self.0.get(at + 1).is_some_and(|next| next.0 == after) {
                    self.0[at].1 = self.0[at + 1].1;
                    self.0.remove(at + 1);
                }
            }
            Some((first, _)) if first == after => self.0[at].0 = chunk,
            _ => self.0.insert(at, (chunk, after)),
        }
        true
    }

    pub fn len(&self) -> u64 {
        self.0
            .iter()
            .map(|&(first, end)| u64::from(end - first))
            .sum()
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

/// How far the snapshot of one table is, as the sink records it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Progress {
    /// A snapshot was asked for.
    Pending {
        /// Of a table that had a snapshot before: the position it was made at and the
        /// index after its last event. Should the next snapshot be made at the same
        /// position, its events are numbered from there: a number is never used twice.
        last: Option<(Lsn, u64)>,
    },
    /// `SNAPSHOT_BEGIN` is stored.
    Copying {
        /// The position the snapshot was made at.
        at: Lsn,
        /// The chunks whose rows are stored.
        chunks: Chunks,
        /// The index of the next event of this snapshot.
        next_index: u64,
    },
    /// `SNAPSHOT_END` is stored.
    Done {
        /// The stream delivers the events of this table that committed at or after it.
        from: Lsn,
        /// The index after the one of `SNAPSHOT_END`.
        next_index: u64,
    },
    /// A snapshot was asked for and cannot be taken: the publication does not have the
    /// table any more. Its changes, should there be any again, are delivered as those of a
    /// table without a record.
    Withdrawn {
        /// As for [`Progress::Pending`].
        last: Option<(Lsn, u64)>,
    },
}

impl Progress {
    /// Asked for, of a table that had no snapshot before.
    pub const PENDING: Self = Self::Pending { last: None };

    /// The position of the snapshot the table has or had last, and the index after the
    /// last event that was numbered under it.
    pub fn numbered(&self) -> Option<(Lsn, u64)> {
        match self {
            Self::Pending { last } | Self::Withdrawn { last } => *last,
            Self::Copying { at, next_index, .. } => Some((*at, *next_index)),
            Self::Done { from, next_index } => Some((*from, *next_index)),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableProgress {
    pub table: TableId,
    pub progress: Progress,
}

/// One change of the record, stored together with the events written before it
/// ([`crate::Sink::advance`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Advance {
    /// A snapshot of these tables is asked for: each becomes [`Progress::Pending`],
    /// whatever it was, and keeps what [`Progress::numbered`] said.
    Requested { tables: Vec<TableId> },
    /// With `SNAPSHOT_BEGIN`: the table is copied under the snapshot made at `at`. What was
    /// copied of it under another snapshot does not count any more.
    Begun {
        table: TableId,
        at: Lsn,
        next_index: u64,
    },
    /// With the rows of one chunk.
    Chunk {
        oid: u32,
        chunk: u32,
        next_index: u64,
    },
    /// With `SNAPSHOT_END`.
    Finished { oid: u32, next_index: u64 },
    /// The publication does not have these tables any more: what was asked for and is not
    /// done becomes [`Progress::Withdrawn`].
    Withdrawn { tables: Vec<TableId> },
}

/// Applies `advance` to the record: the rule every sink follows, and the pipeline for its
/// own copy. An error means that the change does not follow from the record; it is not
/// transient.
pub fn advance(tables: &mut Vec<TableProgress>, advance: &Advance) -> Result<(), Error> {
    fn of(tables: &mut [TableProgress], oid: u32) -> Result<&mut TableProgress, Error> {
        let found = tables.iter_mut().find(|t| t.table.oid == oid);
        found.ok_or_else(|| Error::fatal(format!("no snapshot is recorded for table {oid}")))
    }
    match advance {
        Advance::Requested { tables: wanted } => {
            for table in wanted {
                let found = tables.iter_mut().find(|t| t.table.oid == table.oid);
                let last = found.as_ref().and_then(|t| t.progress.numbered());
                let pending = TableProgress {
                    table: table.clone(),
                    progress: Progress::Pending { last },
                };
                match found {
                    Some(found) => *found = pending,
                    None => tables.push(pending),
                }
            }
        }
        Advance::Begun {
            table,
            at,
            next_index,
        } => {
            let found = of(tables, table.oid)?;
            if matches!(found.progress, Progress::Done { .. }) {
                return Err(Error::fatal(format!(
                    "the snapshot of {table} begins, but it is recorded as done"
                )));
            }
            *found = TableProgress {
                table: table.clone(),
                progress: Progress::Copying {
                    at: *at,
                    chunks: Chunks::default(),
                    next_index: *next_index,
                },
            };
        }
        Advance::Chunk {
            oid,
            chunk,
            next_index,
        } => {
            let found = of(tables, *oid)?;
            let Progress::Copying {
                chunks,
                next_index: next,
                ..
            } = &mut found.progress
            else {
                return Err(Error::fatal(format!(
                    "a chunk of {}, which is not being copied",
                    found.table
                )));
            };
            if !chunks.insert(*chunk) {
                return Err(Error::fatal(format!(
                    "chunk {chunk} of {} twice",
                    found.table
                )));
            }
            *next = *next_index;
        }
        Advance::Finished { oid, next_index } => {
            let found = of(tables, *oid)?;
            let Progress::Copying { at, .. } = found.progress else {
                return Err(Error::fatal(format!(
                    "the snapshot of {} ends, but it is not being copied",
                    found.table
                )));
            };
            found.progress = Progress::Done {
                from: at,
                next_index: *next_index,
            };
        }
        Advance::Withdrawn { tables: gone } => {
            for table in gone {
                let found = of(tables, table.oid)?;
                if matches!(found.progress, Progress::Done { .. }) {
                    return Err(Error::fatal(format!(
                        "the snapshot of {table} is withdrawn, but it is recorded as done"
                    )));
                }
                found.progress = Progress::Withdrawn {
                    last: found.progress.numbered(),
                };
            }
        }
    }
    Ok(())
}

/// What the snapshot source hands over, one after the other.
#[derive(Debug, PartialEq, Eq)]
pub enum Piece {
    /// The table is read under the snapshot made at `at`; its chunks follow.
    Begin {
        /// The table as the stream would describe it at `at`.
        relation: Arc<Relation>,
        at: Lsn,
        /// The table was recorded as copied under this same snapshot, which the source
        /// still holds: the chunks that are recorded do not come again. Otherwise the copy
        /// starts from its beginning.
        resumed: bool,
    },
    /// All rows of one chunk. Chunks of a table come in any order, and chunks of several
    /// tables may alternate.
    Chunk {
        oid: u32,
        chunk: u32,
        rows: Vec<Tuple>,
    },
    /// Every chunk of the table was handed over.
    End { oid: u32 },
}

/// Where the rows of a snapshot come from, and what creates the replication slot. It is
/// opened by [`crate::Connector::open_snapshot`] and lives for one run of the snapshot
/// phase. How many connections read is its own business: the pipeline takes one piece at a
/// time, and reads no further while the sink is slow.
///
/// The snapshot itself may outlive this value: a connector that still holds the connections
/// of an earlier run hands them to the next one, and [`Piece::Begin`] then says `resumed`.
pub trait Snapshot: Send + 'static {
    /// The tables of the publication.
    fn tables(&mut self) -> impl Future<Output = Result<Vec<TableId>, Error>> + Send;

    /// Creates the replication slot of the stream and returns the position it starts at.
    /// The server waits for the transactions that are open at that moment.
    fn create_slot(&mut self) -> impl Future<Output = Result<Lsn, Error>> + Send;

    /// Makes ready to read these tables, none of them done: the ones the sink records.
    /// Tables that are being copied under a snapshot this source no longer holds, and
    /// tables that are pending, are read under one new snapshot. The server waits here too.
    fn start(
        &mut self,
        tables: Vec<TableProgress>,
    ) -> impl Future<Output = Result<(), Error>> + Send;

    /// The next piece; `None` when every table was handed over to its end. The pipeline
    /// does not call it again after it dropped the future.
    fn next(&mut self) -> impl Future<Output = Result<Option<Piece>, Error>> + Send;

    /// Lets go of the snapshot.
    fn close(self) -> impl Future<Output = Result<(), Error>> + Send;
}

/// For a connector that cannot take a snapshot: there is no such value.
pub enum NoSnapshot {}

impl Snapshot for NoSnapshot {
    async fn tables(&mut self) -> Result<Vec<TableId>, Error> {
        match *self {}
    }

    async fn create_slot(&mut self) -> Result<Lsn, Error> {
        match *self {}
    }

    async fn start(&mut self, _tables: Vec<TableProgress>) -> Result<(), Error> {
        match *self {}
    }

    async fn next(&mut self) -> Result<Option<Piece>, Error> {
        match *self {}
    }

    async fn close(self) -> Result<(), Error> {
        match self {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn chunks_in_any_order_become_ranges() {
        let mut chunks = Chunks::default();
        for chunk in [5, 0, 1, 7, 6, 3] {
            assert!(chunks.insert(chunk));
        }
        assert_eq!(chunks.ranges(), [(0, 2), (3, 4), (5, 8)]);
        assert!(!chunks.insert(6));
        assert!(chunks.insert(2) && chunks.insert(4));
        assert_eq!(chunks.ranges(), [(0, 8)]);
        assert_eq!(chunks.len(), 8);
        assert!(chunks.contains(7) && !chunks.contains(8));
        assert!(!chunks.insert(u32::MAX));
        assert_eq!(Chunks::from_ranges(vec![(0, 8)]), Some(chunks));
        for wrong in [vec![(3, 3)], vec![(0, 2), (2, 4)], vec![(4, 6), (0, 2)]] {
            assert_eq!(Chunks::from_ranges(wrong), None);
        }
    }

    fn table(oid: u32) -> TableId {
        TableId {
            oid,
            schema: "public".into(),
            name: format!("t{oid}"),
        }
    }

    #[test]
    fn the_record_follows_the_snapshot() {
        let mut tables = vec![];
        let requested = Advance::Requested {
            tables: vec![table(1), table(2)],
        };
        advance(&mut tables, &requested).unwrap();
        assert!(tables.iter().all(|t| t.progress == Progress::PENDING));
        let begun = |at| Advance::Begun {
            table: table(1),
            at,
            next_index: SNAPSHOT_INDEX + 1,
        };
        advance(&mut tables, &begun(0x500)).unwrap();
        let chunk = Advance::Chunk {
            oid: 1,
            chunk: 3,
            next_index: SNAPSHOT_INDEX + 9,
        };
        advance(&mut tables, &chunk).unwrap();
        assert!(advance(&mut tables, &chunk).is_err());
        // Under another snapshot the copy starts again.
        advance(&mut tables, &begun(0x700)).unwrap();
        advance(&mut tables, &chunk).unwrap();
        let finished = Advance::Finished {
            oid: 1,
            next_index: SNAPSHOT_INDEX + 10,
        };
        advance(&mut tables, &finished).unwrap();
        let done = Progress::Done {
            from: 0x700,
            next_index: SNAPSHOT_INDEX + 10,
        };
        assert_eq!(tables[0].progress, done);
        assert_eq!(tables[1].progress, Progress::PENDING);
        // What does not follow from the record.
        for wrong in [chunk, finished.clone(), begun(0x900)] {
            assert!(!advance(&mut tables, &wrong).unwrap_err().is_transient());
        }
        let unknown = Advance::Finished {
            oid: 9,
            next_index: 0,
        };
        assert!(advance(&mut tables, &unknown).is_err());
        // Asked for again: the table is read again, and the numbers of its last snapshot
        // are not forgotten, also when it is asked for once more.
        for _ in 0..2 {
            advance(&mut tables, &requested).unwrap();
            let last = Some((0x700, SNAPSHOT_INDEX + 10));
            assert_eq!(tables[0].progress, Progress::Pending { last });
            assert_eq!(tables[1].progress, Progress::PENDING);
        }
        assert_eq!(tables.len(), 2);
        // A table that is gone: its request is withdrawn, a snapshot that is done is not.
        let gone = |oid| Advance::Withdrawn {
            tables: vec![table(oid)],
        };
        advance(&mut tables, &gone(1)).unwrap();
        let last = Some((0x700, SNAPSHOT_INDEX + 10));
        assert_eq!(tables[0].progress, Progress::Withdrawn { last });
        advance(&mut tables, &begun(0x900)).unwrap();
        advance(&mut tables, &finished).unwrap();
        assert!(advance(&mut tables, &gone(1)).is_err());
        assert!(advance(&mut tables, &gone(9)).is_err());
    }

    #[test]
    fn the_rows_of_a_snapshot_come_before_a_commit_at_its_position() {
        assert_eq!(snapshot_position(0x1000), 0xFFF);
        assert!((snapshot_position(0x1000), SNAPSHOT_INDEX) < (0x1000, 0));
    }
}
