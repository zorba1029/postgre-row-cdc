//! The state that outlives a run of the pipeline: the server's script and confirmed
//! position, what the sink has stored, and the record of what happened.
use crate::{Rng, Script};
use cdc_core::{Lsn, RowEvent};
use std::{
    collections::HashSet,
    sync::{Arc, Mutex, MutexGuard},
    time::Duration,
};

/// The two kinds of sink the pipeline must be correct with.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SinkMode {
    /// Events and position are stored in one transaction and a repeated key is ignored,
    /// like the PostgreSQL sink. What was not committed is gone after a failure.
    Transactional,
    /// Events are appended and cannot be taken back, like a log. After a failure any front
    /// part of what was written may have been kept. The sink records no position: a run
    /// starts where the slot is.
    Append,
}

/// How often each fault happens: once in `n` calls on average, never when 0.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Faults {
    /// The source's connection is lost while receiving.
    pub source_lost: u32,
    /// A reported position has not reached the server yet. If the connection is lost
    /// before it does, the report is lost with it.
    pub report_delayed: u32,
    pub write_fails: u32,
    /// `commit` fails and nothing was stored.
    pub commit_fails: u32,
    /// `commit` stored everything but the answer was lost.
    pub commit_unconfirmed: u32,
    /// Reading the start state or opening a connection fails.
    pub connect_fails: u32,
    /// Each call may take up to this long (virtual time).
    pub max_delay_ms: u64,
}

/// What happened, in order. Two runs of one seed leave the same record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Record {
    Inspected,
    ConnectFailed,
    Opened { start: Lsn, from: Lsn },
    SourceLost,
    Reported { lsn: Lsn, with_events: bool },
    Confirmed { lsn: Lsn },
    SourceClosed { lsn: Lsn },
    WriteFailed,
    Committed { position: Lsn, events: usize },
    CommitFailed { stored: bool },
    Discarded { events: usize, kept: usize },
    SinkLost { events: usize, kept: usize },
}

pub struct State {
    pub script: Script,
    pub mode: SinkMode,
    pub rng: Rng,
    pub faults: Faults,
    /// The slot's confirmed position. Never moves back.
    pub confirmed: Lsn,
    pub slot_lost: bool,
    /// What the sink holds, in the order it was stored.
    pub store: Vec<RowEvent>,
    keys: HashSet<(Lsn, u32)>,
    /// Position recorded by a transactional sink.
    pub checkpoint: Option<Lsn>,
    /// Highest position a successful `commit` covered.
    pub durable: Lsn,
    /// Row changes the source sent in this run that the sink has not been given yet.
    pub in_flight: usize,
    pub max_in_flight: usize,
    /// Reports of a position the sink had not made durable: `(reported, durable)`.
    pub reports_ahead: Vec<(Lsn, Lsn)>,
    pub record: Vec<Record>,
}

impl State {
    pub(crate) fn confirm(&mut self, lsn: Lsn) {
        if lsn > self.confirmed {
            self.confirmed = lsn;
            self.record.push(Record::Confirmed { lsn });
        }
    }

    /// Stores events the way the sink's mode does.
    pub(crate) fn keep(&mut self, events: impl IntoIterator<Item = RowEvent>) {
        for event in events {
            let new = self.keys.insert((event.commit_lsn, event.index));
            if new || self.mode == SinkMode::Append {
                self.store.push(event);
            }
        }
    }

    pub(crate) fn committed(&mut self, position: Lsn, events: usize) {
        if self.mode == SinkMode::Transactional {
            self.checkpoint = Some(self.checkpoint.map_or(position, |c| c.max(position)));
        }
        self.durable = self.durable.max(position);
        self.record.push(Record::Committed { position, events });
    }
}

/// A handle to the shared state. Cloning it gives another handle to the same state.
#[derive(Clone)]
pub struct World(Arc<Mutex<State>>);

impl World {
    /// `seed` drives the faults and delays; the script has its own seed.
    pub fn new(script: Script, mode: SinkMode, seed: u64) -> Self {
        let confirmed = script.origin;
        Self(Arc::new(Mutex::new(State {
            script,
            mode,
            rng: Rng::new(seed),
            faults: Faults::default(),
            confirmed,
            slot_lost: false,
            store: vec![],
            keys: HashSet::new(),
            checkpoint: None,
            durable: 0,
            in_flight: 0,
            max_in_flight: 0,
            reports_ahead: vec![],
            record: vec![],
        })))
    }

    /// The guard must not be held across an `await`.
    pub fn state(&self) -> MutexGuard<'_, State> {
        self.0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub fn set_faults(&self, faults: Faults) {
        self.state().faults = faults;
    }

    /// The server was told that everything in the script is stored.
    pub fn caught_up(&self) -> bool {
        let state = self.state();
        state.confirmed >= state.script.last_end()
    }

    /// A point where the runtime may run something else, and where virtual time may pass.
    pub(crate) async fn pause(&self) {
        let (yields, delay) = {
            let mut state = self.state();
            let max = state.faults.max_delay_ms;
            // Most calls are instant; a few take long enough for timers to fire.
            let delay = if max > 0 && state.rng.one_in(4) {
                state.rng.between(1, max)
            } else {
                0
            };
            (state.rng.below(3), delay)
        };
        for _ in 0..yields {
            tokio::task::yield_now().await;
        }
        if delay > 0 {
            tokio::time::sleep(Duration::from_millis(delay)).await;
        }
    }
}
