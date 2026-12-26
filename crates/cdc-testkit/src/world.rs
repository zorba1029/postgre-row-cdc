//! The state that outlives a run of the pipeline: the server's script and confirmed
//! position, what the sink has stored, and the record of what happened.
use crate::{Rng, Script};
use cdc_core::{Advance, Lsn, Measured, Meter, Relation, RowEvent, SourceId, TableProgress};
use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, Mutex, MutexGuard},
    time::Duration,
};
use tokio::sync::Notify;

/// The most chunks a table is read in. Each chunk is a transaction of the sink, and with
/// the densest faults one in twenty of those fails.
pub(crate) const MAX_CHUNKS: usize = 30;

/// The kinds of sink the pipeline must be correct with.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SinkMode {
    /// Events and position are stored in one transaction and a repeated key is ignored,
    /// like the PostgreSQL sink. What was not committed is gone after a failure.
    Transactional,
    /// Events are appended and cannot be taken back, like a log. After a failure any front
    /// part of what was written may have been kept. The position is recorded after the
    /// events, in a step of its own that can fail or be cut off by a crash.
    Append,
    /// Events and position are stored in one transaction, as in `Transactional`, but
    /// nothing recognises a repeated key: an event that is written again is stored again,
    /// like the Kafka sink. Such a sink has to leave out by itself what is stored already.
    /// When it opens it compares its position with the one the pipeline starts from, and
    /// it writes no event of a transaction that ended before its position
    /// (`cdc_core::Connector::open`).
    TransactionalLog,
}

impl SinkMode {
    pub const ALL: [Self; 3] = [Self::Transactional, Self::Append, Self::TransactionalLog];

    /// Events and position are stored in one transaction: what was not committed is gone.
    pub fn atomic(self) -> bool {
        self != Self::Append
    }

    /// The store ignores an event whose key it holds already.
    pub fn drops_repeats(self) -> bool {
        self == Self::Transactional
    }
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
    /// A write to the sink takes seconds. The source keeps sending meanwhile, so the
    /// mailbox between the actors fills up.
    pub sink_stalls: u32,
    /// The server sends a keepalive in the middle of a transaction, with a position that
    /// may be past the end of that transaction.
    pub keepalive_in_transaction: u32,
    /// After a life ended, the server keeps the slot marked as in use for up to this many
    /// seconds (virtual time) of the next life: it has not yet noticed that the connection
    /// is gone.
    pub slot_busy: u32,
    /// One in this many commits of a superseded sink fails in a way that looks transient:
    /// the store cannot tell yet why it failed. The connector then knows before it opens
    /// the sink again. Seen on Kafka (notes/kafka-contract-report.md).
    pub superseded_unclear: u32,
    /// A write to the sink never returns: the connection is open, the sink says nothing.
    pub write_hangs: u32,
    /// A commit never returns. Nothing was stored, or everything was, or it is stored
    /// later, after the pipeline has given the call up (S2).
    pub commit_hangs: u32,
    /// The source stops sending for good, keepalives included, without an error.
    pub source_silent: u32,
    /// Opening the sink succeeded but the answer was lost: the connector does not know
    /// that the sink is its own now.
    pub open_unconfirmed: u32,
    /// Reading the start state or opening a connection never returns.
    pub connect_hangs: u32,
    /// One in this many times that tables are read, the connections that hold the snapshot
    /// are lost on the way: the snapshot is gone with them. Counted per reading and not
    /// per call, because a table is read again from its beginning then, and a fault per
    /// call would keep a table of many chunks from ever being done.
    pub snapshot_lost: u32,
}

/// Something that happens outside the process and that the next start must refuse to run
/// with, because changes were lost or would be stored in the wrong place.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Disaster {
    /// The server removed WAL the slot still needed.
    SlotLost,
    /// The sink was lost and replaced by an empty one.
    SinkReplaced,
    /// The connection settings now lead to another source.
    OtherSource,
    /// A standby was promoted, or the source was restored to a point in time.
    Promoted,
    /// The source was taken back to an earlier state, slot included.
    Rewound,
    /// Another pipeline reads the slot.
    SlotTaken,
}

impl Disaster {
    pub const ALL: [Self; 6] = [
        Self::SlotLost,
        Self::SinkReplaced,
        Self::OtherSource,
        Self::Promoted,
        Self::Rewound,
        Self::SlotTaken,
    ];

    /// Words of the error the pipeline must end with.
    pub fn refusal(self) -> &'static str {
        match self {
            Self::SlotLost => "replication slot",
            Self::SinkReplaced => "not initialised",
            Self::OtherSource => "a different source",
            Self::Promoted => "is on timeline",
            Self::Rewound => "beyond the end of the source's WAL",
            Self::SlotTaken => "in use by another connection",
        }
    }
}

/// What happened, in order. Two runs of one seed leave the same record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Record {
    Inspected,
    ConnectFailed,
    Opened {
        start: Lsn,
        from: Lsn,
    },
    SourceLost,
    Reported {
        lsn: Lsn,
        with_events: bool,
    },
    Confirmed {
        lsn: Lsn,
    },
    SourceClosed {
        lsn: Lsn,
    },
    WriteFailed,
    Committed {
        position: Lsn,
        events: usize,
    },
    CommitFailed {
        stored: bool,
    },
    Discarded {
        events: usize,
        kept: usize,
    },
    SinkLost {
        events: usize,
        kept: usize,
    },
    Crashed {
        call: u64,
    },
    StopRequested {
        call: u64,
    },
    Struck {
        disaster: Disaster,
    },
    /// Another pipeline opened the sink.
    RivalOpened {
        call: u64,
    },
    /// A commit of a sink that is no longer the newest was turned down.
    Superseded,
    /// From here on the source cannot be reached by this process.
    SourceCut {
        call: u64,
    },
    /// A call of the sink that never returns.
    SinkHung {
        commit: bool,
    },
    /// A commit the pipeline had given up was stored after all, or lost for good.
    LateCommit {
        position: Lsn,
        events: usize,
        stored: bool,
    },
    SourceSilent,
    ConnectHung,
    /// The sink was opened and the answer was lost.
    OpenUnconfirmed,
    SlotBusy,
    /// The pipeline created the slot. `told`: it got the answer.
    SlotCreated {
        at: Lsn,
        told: bool,
    },
    /// The tables are read under the snapshot made at `at`. `held`: it is the one the
    /// process already had.
    SnapshotTaken {
        at: Lsn,
        held: bool,
    },
    SnapshotLost,
    /// Events and a change of the record of snapshots were stored together.
    Advanced {
        events: usize,
    },
    /// Someone asked for a snapshot of tables of a sink that was in use (`cdc snapshot`).
    SnapshotRequested {
        tables: usize,
        checkpoint: Lsn,
    },
}

/// What happened to the record of one table's snapshot, in the order it happened.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mark {
    /// A snapshot was asked for when the sink's position was this: the changes of the
    /// table that committed at or after it are not delivered until a snapshot is done,
    Requested(Lsn),
    /// which was made at this position: from here on they are delivered again.
    Done(Lsn),
    /// The request was withdrawn: they are delivered as if it had not been made.
    Withdrawn,
}

/// One version of a table's schema as the sink recorded it (notes/v0.5-spec.md 3.4).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Schema {
    pub relation: Arc<Relation>,
    /// From 1 for each table.
    pub number: u32,
    /// The transaction whose event used it first.
    pub first: Lsn,
}

pub struct State {
    pub script: Script,
    pub mode: SinkMode,
    /// A sink that does not do what `SinkMode::TransactionalLog` asks of it when it opens.
    /// Only to show that the checker notices (tests/simulation.rs).
    pub careless: bool,
    pub rng: Rng,
    pub faults: Faults,
    /// The source the process is connected to, and its timeline.
    pub source: SourceId,
    pub timeline: u32,
    /// The slot exists. Without it the pipeline has to create it.
    pub slot: bool,
    /// Where the slot was created: the server sends what committed after it.
    pub slot_origin: Lsn,
    /// The slot's confirmed position. Never moves back.
    pub confirmed: Lsn,
    pub slot_lost: bool,
    /// The last position a slot or a snapshot was made at. The next one is not before it.
    made_at: Lsn,
    /// A table of the script the publication does not name when the pipeline asks: it is
    /// delivered without a snapshot.
    pub unlisted: Option<u32>,
    /// The table `unlisted` is published by the time the slot exists: whoever lists the
    /// tables only before that does not see it.
    pub published_late: bool,
    /// Rows of a table that are read as one chunk; more for a table that would have more
    /// than `MAX_CHUNKS` chunks otherwise.
    pub chunk_rows: usize,
    /// How long into this life the slot still shows the connection of the previous one,
    slot_busy: Duration,
    /// counted from the first look at the slot in this life.
    slot_busy_from: Option<tokio::time::Instant>,
    /// What struck from outside, once it has.
    pub struck: Option<Disaster>,
    /// The source and timeline the sink was set up for; `None`: not initialised.
    pub sink_home: Option<(SourceId, u32)>,
    /// Number of the newest sink that was opened. Only that one may commit.
    pub generation: u64,
    /// The name of the pipeline that opened the sink last; 0: none has.
    pub holder: u64,
    /// The name of the running process, and the last name given out.
    pub me: u64,
    names: u64,
    /// A commit that hangs and may still be stored.
    late: Option<Late>,
    /// What the sink holds, in the order it was stored.
    pub store: Vec<RowEvent>,
    /// The schema version each stored event points to, in the same order.
    pub versions: Vec<u32>,
    /// The schema versions the sink recorded, in the order it recorded them.
    pub schemas: Vec<Schema>,
    /// The record of snapshots the sink keeps.
    pub snapshots: Vec<TableProgress>,
    /// The requests and the ends of each table's snapshots.
    pub marks: HashMap<u32, Vec<Mark>>,
    keys: HashSet<(Lsn, u64)>,
    /// Position the sink recorded. Starts where the slot was when the sink was set up.
    pub checkpoint: Lsn,
    /// Highest position a successful `commit` covered.
    pub durable: Lsn,
    /// Changes with rows or tables the source sent in this run that the sink has not been
    /// given yet. A TRUNCATE of several tables is one change and several events.
    pub in_flight: usize,
    /// For the events of the script that are not the first of their change: the index of
    /// the first one.
    pub(crate) first_of: HashMap<(Lsn, u64), u64>,
    pub max_in_flight: usize,
    /// Reports of a position the sink had not made durable: `(reported, durable)`.
    pub reports_ahead: Vec<(Lsn, Lsn)>,
    /// This process has opened the sink in its current life,
    holds_sink: bool,
    /// and another pipeline opened the sink after that.
    superseded: bool,
    /// The source cannot be reached for the rest of this life.
    cut: bool,
    /// Times this pipeline opened the sink again after that.
    pub taken_back: u32,
    pub record: Vec<Record>,
    /// What the pipeline said of its own work (`cdc_core::Meter`), in the order it said it.
    pub measured: Vec<Measured>,
    /// Calls into the source, the sink and the connector since `arm`.
    calls: u64,
    plan: Plan,
    /// The process has stopped: no call returns any more.
    pub crashed: bool,
    pub stop_requested: bool,
}

/// The first `kept` events of what a sink had written, and of the schema versions it made
/// those the events point to.
pub(crate) fn front(
    mut events: Vec<(RowEvent, u32)>,
    mut schemas: Vec<Schema>,
    kept: usize,
) -> (Vec<(RowEvent, u32)>, Vec<Schema>) {
    events.truncate(kept);
    schemas.retain(|s| {
        let points = |(e, n): &(RowEvent, u32)| e.relation.oid == s.relation.oid && *n == s.number;
        events.iter().any(points)
    });
    (events, schemas)
}

struct Late {
    events: Vec<(RowEvent, u32)>,
    schemas: Vec<Schema>,
    /// `None`: the call stores a change of the record of snapshots, not a position.
    position: Option<Lsn>,
    advance: Option<Advance>,
    generation: u64,
    /// It ends only when the next sink is opened, which waits for it: after the pipeline
    /// has read where to start. The source then sends again what this commit stored.
    at_open: bool,
}

/// What happens to the process during one life, counted in calls so that it can land
/// between any two steps of the pipeline.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Plan {
    /// The process dies at this call; the call never returns.
    pub crash_at: Option<u64>,
    /// A stop is requested at this call (Ctrl+C).
    pub stop_at: Option<u64>,
    /// At this call something happens that the next start must refuse to run with.
    pub disaster_at: Option<(u64, Disaster)>,
    /// At this call another pipeline opens the sink.
    pub rival_at: Option<u64>,
    /// What opens the sink then is `cdc snapshot`: it asks for a snapshot of the tables
    /// whose place among the script's relations is set in this mask. 0: of none.
    pub rival_requests: u64,
    /// From this call on the process cannot reach the source (the network between the two
    /// is cut); the sink still answers.
    pub cut_at: Option<u64>,
}

impl State {
    /// `Err` while the source cannot be reached.
    pub(crate) fn reach(&self) -> Result<(), cdc_core::Error> {
        match self.cut {
            true => Err(cdc_core::Error::transient(
                "fake source: no route to the server",
            )),
            false => Ok(()),
        }
    }

    /// The source cannot be reached, and the sink this process opened was opened by
    /// another pipeline since.
    pub fn cut_and_superseded(&self) -> bool {
        self.cut && self.superseded
    }

    pub(crate) fn confirm(&mut self, lsn: Lsn) {
        if lsn > self.confirmed {
            self.confirmed = lsn;
            self.record.push(Record::Confirmed { lsn });
        }
    }

    /// Stores events the way the sink's mode does, each with the number of its schema
    /// version, and the schema versions that were made for them.
    pub(crate) fn keep(
        &mut self,
        events: impl IntoIterator<Item = (RowEvent, u32)>,
        schemas: impl IntoIterator<Item = Schema>,
    ) {
        self.schemas.extend(schemas);
        for (event, version) in events {
            let new = self.keys.insert((event.position, event.index));
            if new || !self.mode.drops_repeats() {
                self.store.push(event);
                self.versions.push(version);
            }
        }
    }

    /// Records the position. The events it covers have been stored before.
    pub(crate) fn committed(&mut self, position: Lsn, events: usize) {
        self.checkpoint = self.checkpoint.max(position);
        self.durable = self.durable.max(position);
        self.record.push(Record::Committed { position, events });
    }

    /// Records a change of the record of snapshots. The events that belong to it have been
    /// stored before, in the same transaction.
    pub(crate) fn advanced(&mut self, advance: &Advance, events: usize) {
        // The pipeline checked that the change follows from the record it holds.
        cdc_core::advance(&mut self.snapshots, advance).expect("a change the record allows");
        match advance {
            Advance::Requested { tables } => {
                for table in tables {
                    let marks = self.marks.entry(table.oid).or_default();
                    marks.push(Mark::Requested(self.checkpoint));
                }
            }
            Advance::Finished { oid, .. } => {
                let done = self.snapshots.iter().find(|t| t.table.oid == *oid);
                if let Some(cdc_core::Progress::Done { from, .. }) = done.map(|t| &t.progress) {
                    self.marks.entry(*oid).or_default().push(Mark::Done(*from));
                }
            }
            Advance::Withdrawn { tables } => {
                for table in tables {
                    self.marks
                        .entry(table.oid)
                        .or_default()
                        .push(Mark::Withdrawn);
                }
            }
            Advance::Begun { .. } | Advance::Chunk { .. } => {}
        }
        self.record.push(Record::Advanced { events });
    }

    /// A position for a new slot or snapshot: anywhere in the script at or after the last
    /// one, and now and then exactly where a transaction commits.
    fn make_at(&mut self) -> Lsn {
        // A server makes it now: after everything it has sent, so after every change the
        // sink holds.
        let stored = self.store.iter().filter(|e| e.tx.is_some());
        let stored = stored.map(|e| e.position).max();
        let transactions = &self.script.transactions;
        let count = transactions.len();
        let first = transactions.partition_point(|t| {
            t.commit_lsn < self.made_at || stored.is_some_and(|last| t.commit_lsn <= last)
        });
        let next = self.rng.between(first as u64, count as u64) as usize;
        let low = match next.checked_sub(1) {
            Some(before) => transactions[before].end_lsn,
            None => self.script.origin,
        };
        let high = match transactions.get(next) {
            Some(after) => after.commit_lsn,
            None => self.script.wal_end,
        };
        let at = if next < count && self.rng.one_in(3) {
            high
        } else {
            self.rng.between(low, high)
        };
        self.made_at = at.max(self.made_at);
        self.made_at
    }

    /// The pipeline creates the slot.
    pub(crate) fn create_slot(&mut self) -> Lsn {
        let at = self.make_at();
        self.slot = true;
        self.slot_origin = at;
        self.confirmed = at;
        at
    }

    /// The server makes a snapshot: it shows what committed before the position.
    pub(crate) fn take_snapshot(&mut self) -> Lsn {
        self.make_at()
    }

    /// A sink is opened by the running process: it gets the next generation.
    pub(crate) fn sink_opened(&mut self) -> u64 {
        // What an earlier sink still had under way is decided before the new one exists:
        // afterwards nothing of it may be stored (S6).
        self.land(true);
        if self.superseded {
            self.taken_back += 1;
        }
        self.holds_sink = true;
        self.holder = self.me;
        self.generation += 1;
        self.generation
    }

    /// A commit hangs; what it carries may be stored later.
    pub(crate) fn hang_late(
        &mut self,
        events: Vec<(RowEvent, u32)>,
        schemas: Vec<Schema>,
        position: Option<Lsn>,
        advance: Option<Advance>,
        generation: u64,
    ) {
        self.land(true);
        let at_open = self.rng.one_in(2);
        self.late = Some(Late {
            events,
            schemas,
            position,
            advance,
            generation,
            at_open,
        });
    }

    /// Lets the commit that hangs finish, or with `now` unset only sometimes.
    fn land(&mut self, now: bool) {
        match &self.late {
            None => return,
            Some(late) if !now && (late.at_open || !self.rng.one_in(4)) => return,
            Some(_) => {}
        }
        let Some(late) = self.late.take() else { return };
        // Stored unless the sink was replaced or opened again meanwhile, or the server gave
        // the call up as well.
        let stored =
            self.sink_home.is_some() && self.generation == late.generation && !self.rng.one_in(3);
        let events = late.events.len();
        if stored {
            self.keep(late.events, late.schemas);
            if let Some(advance) = &late.advance {
                self.advanced(advance, events);
            }
            if let Some(position) = late.position {
                self.committed(position, events);
            }
        } else if self.mode == SinkMode::Append && self.sink_home.is_some() {
            // A log keeps any front part of what was written.
            let kept = self.rng.between(0, events as u64) as usize;
            let (events, schemas) = front(late.events, late.schemas, kept);
            self.keep(events, schemas);
        }
        self.record.push(Record::LateCommit {
            position: late.position.unwrap_or(0),
            events,
            stored,
        });
    }

    /// Whether a connection still reads the slot, as the next look at it shows.
    pub(crate) fn slot_in_use(&mut self) -> bool {
        if self.struck == Some(Disaster::SlotTaken) {
            return true;
        }
        let from = *self
            .slot_busy_from
            .get_or_insert_with(tokio::time::Instant::now);
        if from.elapsed() < self.slot_busy {
            self.record.push(Record::SlotBusy);
            return true;
        }
        false
    }

    fn strike(&mut self, disaster: Disaster) {
        if self.struck.is_some() {
            return;
        }
        self.struck = Some(disaster);
        self.record.push(Record::Struck { disaster });
        match disaster {
            Disaster::SlotLost => self.slot_lost = true,
            Disaster::SinkReplaced => {
                self.store.clear();
                self.versions.clear();
                self.schemas.clear();
                self.snapshots.clear();
                self.marks.clear();
                self.keys.clear();
                self.sink_home = None;
                self.checkpoint = 0;
            }
            Disaster::OtherSource => self.source = SourceId::new("another-system", "lab"),
            Disaster::Promoted => self.timeline += 1,
            // What the server reports from now on is derived where it is read.
            Disaster::Rewound | Disaster::SlotTaken => {}
        }
    }
}

/// A handle to the shared state. Cloning it gives another handle to the same state.
#[derive(Clone)]
pub struct World(Arc<Mutex<State>>, Arc<Notify>);

/// The pipeline's meter in a simulated run: it keeps what it is told.
impl Meter for World {
    fn record(&self, measured: Measured) {
        self.state().measured.push(measured);
    }
}

impl World {
    /// `seed` drives the faults and delays; the script has its own seed.
    pub fn new(script: Script, mode: SinkMode, seed: u64) -> Self {
        // As after `cdc setup`: the slot exists and the sink was initialised at its position.
        let confirmed = script.origin;
        let source = SourceId::new("system", "lab");
        let mut first_of = HashMap::new();
        for t in &script.transactions {
            let mut index = 0;
            for step in &t.steps {
                let events = step.events() as u64;
                first_of.extend((1..events).map(|k| ((t.commit_lsn, index + k), index)));
                index += events;
            }
        }
        Self(
            Arc::new(Mutex::new(State {
                script,
                mode,
                careless: false,
                rng: Rng::new(seed),
                faults: Faults::default(),
                source: source.clone(),
                timeline: 1,
                slot: true,
                slot_origin: confirmed,
                confirmed,
                slot_lost: false,
                made_at: confirmed,
                unlisted: None,
                published_late: false,
                chunk_rows: 4,
                slot_busy: Duration::ZERO,
                slot_busy_from: None,
                struck: None,
                sink_home: Some((source, 1)),
                generation: 0,
                holder: 0,
                me: 0,
                names: 0,
                late: None,
                store: vec![],
                versions: vec![],
                schemas: vec![],
                snapshots: vec![],
                marks: HashMap::new(),
                keys: HashSet::new(),
                checkpoint: confirmed,
                durable: confirmed,
                in_flight: 0,
                first_of,
                max_in_flight: 0,
                reports_ahead: vec![],
                holds_sink: false,
                superseded: false,
                cut: false,
                taken_back: 0,
                record: vec![],
                measured: vec![],
                calls: 0,
                plan: Plan::default(),
                crashed: false,
                stop_requested: false,
            })),
            Arc::new(Notify::new()),
        )
    }

    /// The guard must not be held across an `await`.
    pub fn state(&self) -> MutexGuard<'_, State> {
        self.0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// As after `cdc setup sink` alone: there is no slot, and the sink has no position. The
    /// pipeline creates the slot and takes a snapshot of every table the publication
    /// names, which leaves out `unlisted`.
    pub fn unstarted(&self, unlisted: Option<u32>, chunk_rows: usize) {
        let mut state = self.state();
        state.slot = false;
        state.slot_origin = 0;
        state.confirmed = 0;
        state.checkpoint = 0;
        state.durable = 0;
        state.unlisted = unlisted;
        state.chunk_rows = chunk_rows.max(1);
    }

    /// See `State::published_late`.
    pub fn publish_late(&self) {
        self.state().published_late = true;
    }

    /// See `State::careless`.
    pub fn set_careless(&self) {
        self.state().careless = true;
    }

    pub fn set_faults(&self, faults: Faults) {
        self.state().faults = faults;
    }

    /// The server was told that everything in the script is stored, and every snapshot
    /// that was asked for is done.
    pub fn caught_up(&self) -> bool {
        let state = self.state();
        let done = |t: &TableProgress| {
            use cdc_core::Progress::{Done, Withdrawn};
            matches!(t.progress, Done { .. } | Withdrawn { .. })
        };
        state.slot && state.confirmed >= state.script.last_end() && state.snapshots.iter().all(done)
    }

    /// Everything the source has is stored and confirmed: no commit is due.
    pub fn idle(&self) -> bool {
        let state = self.state();
        state.slot && state.confirmed >= state.script.last_end()
    }

    /// Starts a new life of the process: counts calls from zero and follows `plan`.
    pub fn arm(&self, plan: Plan) {
        let mut state = self.state();
        state.calls = 0;
        state.plan = plan;
        state.crashed = false;
        state.stop_requested = false;
        // A new process has a new name and holds nothing, so nothing can be taken from it
        // or back by it.
        state.names += 1;
        state.me = state.names;
        state.holds_sink = false;
        state.superseded = false;
        state.cut = false;
        // The connection of the previous life may still be known to the server.
        let busy = state.faults.slot_busy;
        state.slot_busy = if busy > 0 {
            Duration::from_millis(state.rng.between(0, 1000 * u64::from(busy)))
        } else {
            Duration::ZERO
        };
        state.slot_busy_from = None;
    }

    /// Lets `disaster` happen now, unless one already has.
    pub fn strike(&self, disaster: Disaster) {
        self.state().strike(disaster);
    }

    /// Completes when the process has died.
    pub async fn crashed(&self) {
        self.until(|state| state.crashed).await
    }

    /// Completes when a stop was requested.
    pub async fn stop_requested(&self) {
        self.until(|state| state.stop_requested).await
    }

    async fn until(&self, reached: impl Fn(&State) -> bool) {
        loop {
            // Created before the check, so a signal in between is not missed.
            let signal = self.1.notified();
            if reached(&self.state()) {
                return;
            }
            signal.await;
        }
    }

    /// Counts one call and lets the plan act on it. Does not return once the process died.
    pub(crate) async fn step(&self) {
        let alive = {
            let mut state = self.state();
            state.calls += 1;
            let call = state.calls;
            if let Some((at, disaster)) = state.plan.disaster_at {
                if at == call {
                    state.strike(disaster);
                }
            }
            state.land(false);
            if state.plan.rival_at == Some(call) {
                state.land(true);
                state.names += 1;
                state.holder = state.names;
                state.generation += 1;
                state.superseded = state.holds_sink;
                state.record.push(Record::RivalOpened { call });
                // `cdc snapshot` refuses a sink that cannot store events and record
                // together, and one no pipeline has started on.
                let mask = state.plan.rival_requests;
                if mask != 0 && state.mode.atomic() && state.slot && state.checkpoint != 0 {
                    let wanted = state.script.relations.iter().enumerate();
                    let tables: Vec<cdc_core::TableId> = wanted
                        .filter(|(place, _)| mask >> (place % 64) & 1 == 1)
                        .map(|(_, relation)| cdc_core::TableId::of(relation))
                        .collect();
                    if !tables.is_empty() {
                        let checkpoint = state.checkpoint;
                        state.record.push(Record::SnapshotRequested {
                            tables: tables.len(),
                            checkpoint,
                        });
                        state.advanced(&Advance::Requested { tables }, 0);
                    }
                }
            }
            if state.plan.cut_at == Some(call) {
                state.cut = true;
                state.record.push(Record::SourceCut { call });
            }
            if state.plan.stop_at == Some(call) {
                state.stop_requested = true;
                state.record.push(Record::StopRequested { call });
            }
            if state.plan.crash_at == Some(call) {
                state.crashed = true;
                state.record.push(Record::Crashed { call });
            }
            !state.crashed
        };
        self.1.notify_waiters();
        if !alive {
            std::future::pending::<()>().await;
        }
    }

    /// A slow call of the sink.
    pub(crate) async fn stall(&self) {
        // Longer than a healthy source may be silent, shorter than a call may take.
        let stall = {
            let mut state = self.state();
            let rate = state.faults.sink_stalls;
            state
                .rng
                .one_in(rate)
                .then(|| Duration::from_secs(state.rng.between(1, 25)))
        };
        if let Some(stall) = stall {
            tokio::time::sleep(stall).await;
        }
    }

    /// A point where the process may die, the runtime may run something else, and virtual
    /// time may pass.
    pub(crate) async fn pause(&self) {
        self.step().await;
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
