//! A snapshot source in memory. The server's snapshot at a position shows what the script
//! committed before it (`Script::table_at`); the chunks of a table come in an order the
//! seed decides, as they do from several connections.
use crate::{world::MAX_CHUNKS, Record, World};
use cdc_core::{Error, Lsn, Piece, Progress, Snapshot, TableId, TableProgress};
use std::{
    collections::VecDeque,
    sync::{Arc, Mutex},
};

/// The position of the snapshot the process holds connections for. It belongs to the
/// connector, which lives as long as the process: a run that ended on the side of the sink
/// leaves the connections open, and the next run reads on under the same snapshot.
pub(crate) type Held = Arc<Mutex<Option<Lsn>>>;

pub struct FakeSnapshot {
    world: World,
    held: Held,
    pieces: VecDeque<Piece>,
    /// The connections are lost when this many pieces are left.
    lost_at: Option<usize>,
}

impl FakeSnapshot {
    pub(crate) fn open(world: World, held: Held) -> Self {
        Self {
            world,
            held,
            pieces: VecDeque::new(),
            lost_at: None,
        }
    }

    fn held(&self) -> std::sync::MutexGuard<'_, Option<Lsn>> {
        self.held.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// A call to the server: it may fail, or never be answered.
    async fn call(&self) -> Result<(), Error> {
        self.world.pause().await;
        let hangs = {
            let mut state = self.world.state();
            state.reach()?;
            let faults = state.faults;
            if state.rng.one_in(faults.connect_fails) {
                state.record.push(Record::ConnectFailed);
                return Err(Error::transient("fake server: connection refused"));
            }
            let hangs = state.rng.one_in(faults.connect_hangs);
            if hangs {
                state.record.push(Record::ConnectHung);
            }
            hangs
        };
        if hangs {
            return std::future::pending().await;
        }
        Ok(())
    }
}

impl Snapshot for FakeSnapshot {
    async fn tables(&mut self) -> Result<Vec<TableId>, Error> {
        self.call().await?;
        let state = self.world.state();
        let listed = state.script.relations.iter();
        let listed = listed
            .filter(|r| Some(r.oid) != state.unlisted || (state.published_late && state.slot));
        Ok(listed.map(|r| TableId::of(r)).collect())
    }

    async fn create_slot(&mut self) -> Result<Lsn, Error> {
        self.call().await?;
        let mut state = self.world.state();
        if state.slot {
            return Err(Error::fatal("fake server: the replication slot exists"));
        }
        let at = state.create_slot();
        // The slot is created and the answer does not arrive.
        let faults = state.faults;
        let told = !state.rng.one_in(faults.open_unconfirmed);
        state.record.push(Record::SlotCreated { at, told });
        if !told {
            return Err(Error::transient("fake server: connection lost"));
        }
        Ok(at)
    }

    async fn start(&mut self, tables: Vec<TableProgress>) -> Result<(), Error> {
        self.call().await?;
        let held = *self.held();
        // The snapshot the process holds serves when nothing was copied under another one.
        let serves = |at: Lsn| {
            tables.iter().all(|t| match &t.progress {
                Progress::Copying { at: copied, .. } => *copied == at,
                Progress::Pending { .. } => true,
                Progress::Done { .. } | Progress::Withdrawn { .. } => false,
            })
        };
        let mut state = self.world.state();
        let at = match held.filter(|at| serves(*at)) {
            Some(at) => at,
            None => state.take_snapshot(),
        };
        state.record.push(Record::SnapshotTaken {
            at,
            held: held == Some(at),
        });
        *self.held() = Some(at);

        // Each table: its beginning, its chunks in any order, its end.
        let mut queues: Vec<VecDeque<Piece>> = vec![];
        for table in &tables {
            let oid = table.table.oid;
            let (relation, rows) = state.script.table_at(oid, at);
            let recorded = match &table.progress {
                Progress::Copying {
                    at: copied, chunks, ..
                } if *copied == at => Some(chunks),
                _ => None,
            };
            let size = state.chunk_rows.max(rows.len().div_ceil(MAX_CHUNKS));
            let mut chunks: Vec<Piece> = rows
                .chunks(size)
                .enumerate()
                .map(|(chunk, rows)| (chunk as u32, rows.to_vec()))
                .filter(|(chunk, _)| !recorded.is_some_and(|done| done.contains(*chunk)))
                .map(|(chunk, rows)| Piece::Chunk { oid, chunk, rows })
                .collect();
            for last in (1..chunks.len()).rev() {
                chunks.swap(last, state.rng.below(last as u64 + 1) as usize);
            }
            let mut queue = VecDeque::from([Piece::Begin {
                relation,
                at,
                resumed: recorded.is_some(),
            }]);
            queue.extend(chunks);
            queue.push_back(Piece::End { oid });
            queues.push(queue);
        }
        // The tables alternate.
        self.pieces.clear();
        while !queues.is_empty() {
            let table = state.rng.below(queues.len() as u64) as usize;
            match queues[table].pop_front() {
                Some(piece) => self.pieces.push_back(piece),
                None => drop(queues.remove(table)),
            }
        }
        let faults = state.faults;
        self.lost_at = state
            .rng
            .one_in(faults.snapshot_lost)
            .then(|| state.rng.below(self.pieces.len() as u64) as usize);
        Ok(())
    }

    async fn next(&mut self) -> Result<Option<Piece>, Error> {
        self.world.pause().await;
        if self.lost_at == Some(self.pieces.len()) {
            self.world.state().record.push(Record::SnapshotLost);
            *self.held() = None;
            return Err(Error::transient(
                "fake server: a reading connection was lost",
            ));
        }
        Ok(self.pieces.pop_front())
    }

    async fn close(self) -> Result<(), Error> {
        self.world.pause().await;
        *self.held() = None;
        Ok(())
    }
}
