//! A sink in memory, in the two modes of [`SinkMode`].
use crate::{Record, SinkMode, World};
use cdc_core::{Error, Lsn, RowEvent, Sink};

pub struct MemorySink {
    world: World,
    /// Written since the last commit.
    pending: Vec<RowEvent>,
    /// The number this sink was opened with. It may commit while no later one exists.
    generation: u64,
}

impl MemorySink {
    /// Opening a sink makes every sink opened before it unable to commit. `held`: the
    /// generation of the sink this pipeline opened before; if another one was opened since,
    /// this pipeline was superseded and must not take the sink back.
    pub(crate) fn open(world: World, held: Option<u64>) -> Result<Self, Error> {
        let generation = {
            let mut state = world.state();
            if held.is_some_and(|held| held != state.generation) {
                return Err(Error::fatal(
                    "memory sink: superseded: another sink was opened after the one of this pipeline",
                ));
            }
            state.sink_opened()
        };
        Ok(Self {
            world,
            pending: vec![],
            generation,
        })
    }

    /// The number this sink was opened with.
    pub(crate) fn generation(&self) -> u64 {
        self.generation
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
        let kept = match state.mode {
            SinkMode::Transactional => 0,
            SinkMode::Append => state.rng.between(0, events as u64) as usize,
        };
        state.keep(self.pending.drain(..).take(kept));
        (events, kept)
    }
}

impl Sink for MemorySink {
    async fn write(&mut self, event: RowEvent) -> Result<(), Error> {
        self.world.pause().await;
        self.world.stall().await;
        let mut state = self.world.state();
        state.in_flight = state.in_flight.saturating_sub(1);
        let faults = state.faults;
        if state.rng.one_in(faults.write_fails) {
            state.record.push(Record::WriteFailed);
            return Err(Error::transient("memory sink: write failed"));
        }
        drop(state);
        self.pending.push(event);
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
        let events = self.pending.len();
        let transactional = {
            let mut state = self.world.state();
            state.keep(self.pending.drain(..));
            let transactional = state.mode == SinkMode::Transactional;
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
