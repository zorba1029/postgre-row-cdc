//! A sink in memory, in the modes of [`SinkMode`].
use crate::{world::front, Record, Schema, SinkMode, World};
use cdc_core::{lsn, Advance, Claim, Error, Lsn, Relation, RowEvent, Sink};
use std::{collections::HashMap, sync::Arc};

/// The newest version of each table's schema, and the rule that numbers the next one
/// (notes/v0.5-spec.md 3.4): a definition that differs from the newest version of its table
/// is a new version, also when it equals an older one.
#[derive(Debug, Clone, Default)]
pub(crate) struct Numbering {
    newest: HashMap<u32, (Arc<Relation>, u32)>,
}

impl Numbering {
    /// As a sink reads it when it opens.
    pub(crate) fn of(schemas: &[Schema]) -> Self {
        let mut newest: HashMap<u32, (Arc<Relation>, u32)> = HashMap::new();
        for schema in schemas {
            let oid = schema.relation.oid;
            if newest.get(&oid).is_none_or(|(_, n)| *n < schema.number) {
                newest.insert(oid, (schema.relation.clone(), schema.number));
            }
        }
        Self { newest }
    }

    /// The number of the version `relation` is, and the version itself if it is new.
    /// `first`: the transaction of the event that asks.
    pub(crate) fn number(&mut self, relation: &Arc<Relation>, first: Lsn) -> (u32, Option<Schema>) {
        let number = match self.newest.get(&relation.oid) {
            Some((newest, number)) if newest == relation => return (*number, None),
            Some((_, number)) => number + 1,
            None => 1,
        };
        self.newest.insert(relation.oid, (relation.clone(), number));
        let schema = Schema {
            relation: relation.clone(),
            number,
            first,
        };
        (number, Some(schema))
    }
}

pub struct MemorySink {
    world: World,
    /// Written since the last commit, each with the number of its schema version.
    pending: Vec<(RowEvent, u32)>,
    /// Schema versions made since the last commit.
    made: Vec<Schema>,
    /// The newest versions as of the last commit, read when the sink was opened and kept in
    /// memory from then on,
    stored: Numbering,
    /// and with what was made since.
    numbering: Numbering,
    /// The checkpoint when the sink was opened. A transaction that committed before it is
    /// stored: its events are not written and make no version.
    floor: Lsn,
    /// The number this sink was opened with. It may commit while no later one exists.
    generation: u64,
    /// The change of the source the last event belonged to: its transaction and the index
    /// of its first event.
    change: Option<(Lsn, u64)>,
}

impl MemorySink {
    /// Opening a sink makes every sink opened before it unable to commit. If the sink has a
    /// holder the claim does not allow, a different pipeline opened it after this one,
    /// which was superseded and must not take the sink back.
    ///
    /// `start`: where the pipeline is about to start. A sink that cannot drop a repeated
    /// event compares it with its position, now that nothing else can move it. `None`
    /// before the stream: the pipeline then works on what the sink holds once it is open.
    pub(crate) fn open(world: World, claim: &Claim, start: Option<Lsn>) -> Result<Self, Error> {
        let (generation, stored, floor) = {
            let mut state = world.state();
            claim.check(&state.holder.to_string())?;
            // Read after the generation was raised: nothing of an earlier sink is stored
            // after that.
            let generation = state.sink_opened();
            let position = state.checkpoint;
            let moved = start.filter(|start| *start != position);
            if let Some(start) = moved {
                if state.mode == SinkMode::TransactionalLog && !state.careless {
                    return Err(Error::transient(format!(
                        "memory sink: the position moved from {} to {} before this sink was opened",
                        lsn(start),
                        lsn(position)
                    )));
                }
            }
            (generation, Numbering::of(&state.schemas), position)
        };
        Ok(Self {
            world,
            pending: vec![],
            made: vec![],
            numbering: stored.clone(),
            stored,
            floor,
            generation,
            change: None,
        })
    }

    /// Whether this sink may still commit: it is initialised and no later one was opened.
    fn turned_down(&self) -> Option<Error> {
        let mut state = self.world.state();
        if state.sink_home.is_none() {
            return Some(Error::fatal("memory sink: the sink is not initialised"));
        }
        if state.generation != self.generation {
            state.record.push(Record::Superseded);
            let faults = state.faults;
            if state.rng.one_in(faults.superseded_unclear) {
                return Some(Error::transient(
                    "memory sink: the commit failed, the store does not say why",
                ));
            }
            return Some(Error::fatal(
                "memory sink: superseded by a sink that was opened later",
            ));
        }
        None
    }

    /// What is left of the uncommitted events when they are given up: nothing in a
    /// transaction, any front part in a log. Returns `(events, kept)`.
    fn give_up(&mut self) -> (usize, usize) {
        let events = self.pending.len();
        let mut state = self.world.state();
        let kept = if state.mode.atomic() {
            0
        } else {
            state.rng.between(0, events as u64) as usize
        };
        // The store this sink wrote to was lost and replaced: what it had written went
        // with it, and nothing of it is in the new one.
        let kept = if state.sink_home.is_some() { kept } else { 0 };
        let pending = std::mem::take(&mut self.pending);
        let (pending, made) = front(pending, std::mem::take(&mut self.made), kept);
        state.keep(pending, made);
        // The numbers made for what was not kept are taken back. A transaction leaves
        // nothing, so what the sink remembers of the last commit still holds; a log is
        // read again.
        if state.mode == SinkMode::Append {
            self.stored = Numbering::of(&state.schemas);
        }
        self.numbering = self.stored.clone();
        (events, kept)
    }
}

impl Sink for MemorySink {
    async fn write(&mut self, event: RowEvent) -> Result<(), Error> {
        self.world.pause().await;
        self.world.stall().await;
        let hangs = {
            let mut state = self.world.state();
            // The first event of a change that gets here takes the change off the count.
            // The events of a snapshot never were in the mailbox.
            if event.tx.is_some() {
                let key = (event.position, event.index);
                let first = state.first_of.get(&key).copied().unwrap_or(event.index);
                if self.change != Some((event.position, first)) {
                    self.change = Some((event.position, first));
                    state.in_flight = state.in_flight.saturating_sub(1);
                }
            }
            let faults = state.faults;
            if state.rng.one_in(faults.write_fails) {
                state.record.push(Record::WriteFailed);
                return Err(Error::transient("memory sink: write failed"));
            }
            let hangs = state.rng.one_in(faults.write_hangs);
            if hangs {
                state.record.push(Record::SinkHung { commit: false });
            }
            hangs
        };
        if hangs {
            return std::future::pending().await;
        }
        // `position` is where the commit record starts and the floor where one ended. The
        // events of a snapshot are no transaction of the stream: whether they are stored
        // is in the record of snapshots, and their position can be before the floor.
        let leaves_out = {
            let state = self.world.state();
            state.mode.atomic() && !state.careless && event.tx.is_some()
        };
        if leaves_out && event.position < self.floor {
            return Ok(());
        }
        let (number, made) = self.numbering.number(&event.relation, event.position);
        self.made.extend(made);
        self.pending.push((event, number));
        Ok(())
    }

    async fn commit(&mut self, position: Lsn) -> Result<(), Error> {
        self.world.pause().await;
        {
            let mut state = self.world.state();
            let faults = state.faults;
            if state.rng.one_in(faults.commit_fails) {
                state.record.push(Record::CommitFailed { stored: false });
                return Err(Error::transient("memory sink: commit failed"));
            }
        }
        // Uncommitted events stay pending; dropping the sink decides what is left of them.
        if let Some(refused) = self.turned_down() {
            return Err(refused);
        }
        // The sink stops answering. 0: before it did anything. 1: the commit is still
        // under way and may be stored after the pipeline gave it up. 2: after everything
        // is stored (below).
        let hangs = {
            let mut state = self.world.state();
            let faults = state.faults;
            state.rng.one_in(faults.commit_hangs).then(|| {
                state.record.push(Record::SinkHung { commit: true });
                state.rng.below(3)
            })
        };
        match hangs {
            Some(0) => return std::future::pending().await,
            Some(1) => {
                let events = std::mem::take(&mut self.pending);
                let made = std::mem::take(&mut self.made);
                let late = (Some(position), None, self.generation);
                self.world
                    .state()
                    .hang_late(events, made, late.0, late.1, late.2);
                return std::future::pending().await;
            }
            _ => {}
        }
        let events = self.pending.len();
        let transactional = {
            let mut state = self.world.state();
            state.keep(self.pending.drain(..), self.made.drain(..));
            self.stored = self.numbering.clone();
            let transactional = state.mode.atomic();
            if transactional {
                state.committed(position, events);
            }
            transactional
        };
        if !transactional {
            // A log stores the position in a step of its own. The process may die in
            // between, the step may fail, or a later sink may have been opened meanwhile.
            self.world.step().await;
            if let Some(refused) = self.turned_down() {
                return Err(refused);
            }
            let mut state = self.world.state();
            let faults = state.faults;
            if state.rng.one_in(faults.commit_fails) {
                state.record.push(Record::CommitFailed { stored: true });
                return Err(Error::transient(
                    "memory sink: events stored, position not recorded",
                ));
            }
            state.committed(position, events);
        }
        // The process may die here: stored, but the pipeline never learns it.
        self.world.step().await;
        if hangs.is_some() {
            return std::future::pending().await;
        }
        let mut state = self.world.state();
        let faults = state.faults;
        if state.rng.one_in(faults.commit_unconfirmed) {
            state.record.push(Record::CommitFailed { stored: true });
            return Err(Error::transient(
                "memory sink: connection lost after commit",
            ));
        }
        Ok(())
    }

    /// As `commit`, with a change of the record of snapshots in the place of the position.
    async fn advance(&mut self, advance: Advance) -> Result<(), Error> {
        self.world.pause().await;
        {
            let mut state = self.world.state();
            // Rows that are read again need not get the numbers they had: what a log kept
            // of a call that failed would stay beside them under the same keys.
            if !state.mode.atomic() {
                return Err(Error::fatal(
                    "memory sink: a log cannot store events and the record of snapshots together",
                ));
            }
            let faults = state.faults;
            if state.rng.one_in(faults.commit_fails) {
                state.record.push(Record::CommitFailed { stored: false });
                return Err(Error::transient("memory sink: commit failed"));
            }
        }
        if let Some(refused) = self.turned_down() {
            return Err(refused);
        }
        // A change that does not follow from the record is refused, and nothing is stored:
        // the pipeline worked on a record that is not the one this sink holds.
        {
            let mut record = self.world.state().snapshots.clone();
            cdc_core::advance(&mut record, &advance)?;
        }
        let hangs = {
            let mut state = self.world.state();
            let faults = state.faults;
            state.rng.one_in(faults.commit_hangs).then(|| {
                state.record.push(Record::SinkHung { commit: true });
                state.rng.below(3)
            })
        };
        match hangs {
            Some(0) => return std::future::pending().await,
            Some(1) => {
                let events = std::mem::take(&mut self.pending);
                let made = std::mem::take(&mut self.made);
                self.world
                    .state()
                    .hang_late(events, made, None, Some(advance), self.generation);
                return std::future::pending().await;
            }
            _ => {}
        }
        {
            let mut state = self.world.state();
            let events = self.pending.len();
            state.keep(self.pending.drain(..), self.made.drain(..));
            self.stored = self.numbering.clone();
            state.advanced(&advance, events);
        }
        // The process may die here: stored, but the pipeline never learns it.
        self.world.step().await;
        if hangs.is_some() {
            return std::future::pending().await;
        }
        let mut state = self.world.state();
        let faults = state.faults;
        if state.rng.one_in(faults.commit_unconfirmed) {
            state.record.push(Record::CommitFailed { stored: true });
            return Err(Error::transient(
                "memory sink: connection lost after commit",
            ));
        }
        Ok(())
    }

    async fn check(&mut self) -> Result<(), Error> {
        self.world.pause().await;
        match self.turned_down() {
            Some(refused) => Err(refused),
            None => Ok(()),
        }
    }

    async fn discard(&mut self) -> Result<(), Error> {
        self.world.pause().await;
        let (events, kept) = self.give_up();
        self.world
            .state()
            .record
            .push(Record::Discarded { events, kept });
        Ok(())
    }

    async fn close(self) -> Result<(), Error> {
        Ok(())
    }
}

/// A sink that goes away with uncommitted events: a lost connection or a stopped process.
impl Drop for MemorySink {
    fn drop(&mut self) {
        if !self.pending.is_empty() {
            let (events, kept) = self.give_up();
            self.world
                .state()
                .record
                .push(Record::SinkLost { events, kept });
        }
    }
}
