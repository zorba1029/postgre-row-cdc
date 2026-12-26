use crate::Disaster;
use crate::{snapshot::Held, FakeSnapshot, FakeSource, MemorySink, Record, World};
use cdc_core::{Claim, Connector, Error, Lsn, Opened, SinkState, SlotState, StartState};

pub struct FakeConnector {
    world: World,
    /// The name of this process in the sink, and the holders it may take the sink from:
    /// the rule every connector follows. The connector lives as long as the process.
    claim: Claim,
    /// The snapshot this process holds connections for.
    held: Held,
}

impl FakeConnector {
    pub fn new(world: World) -> Self {
        let me = world.state().me;
        Self {
            world,
            claim: Claim::new(me.to_string()),
            held: Held::default(),
        }
    }

    async fn connect(&self) -> Result<(), Error> {
        let hangs = {
            let mut state = self.world.state();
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
            // The server accepted the connection and says nothing.
            return std::future::pending().await;
        }
        Ok(())
    }
}

impl Connector for FakeConnector {
    type Source = FakeSource;
    type Sink = MemorySink;
    type Snapshot = FakeSnapshot;

    async fn inspect(&mut self) -> Result<StartState, Error> {
        self.world.pause().await;
        self.connect().await?;
        let mut state = self.world.state();
        state.record.push(Record::Inspected);
        // A superseded pipeline must not open the sink again: that would take it back from
        // the pipeline that replaced it (S6). Its commit may have failed without saying so.
        // `open` looks again, for the pipeline that is replaced between here and there.
        // The sink is asked before the source: a superseded pipeline that cannot reach its
        // source would otherwise never learn that it must end.
        self.claim.check(&state.holder.to_string())?;
        state.reach()?;
        // A source that was taken back ends before the position the sink recorded, and its
        // slot went back with it.
        let wal_end = if state.struck == Some(Disaster::Rewound) {
            state.checkpoint.saturating_sub(1)
        } else {
            state.script.wal_end
        };
        let slot = match state.slot {
            true => Some(SlotState {
                confirmed: Some(state.confirmed.min(wal_end)),
                lost: state.slot_lost,
                active_pid: state.slot_in_use().then_some(7),
            }),
            false => None,
        };
        Ok(StartState {
            source: state.source.clone(),
            timeline: state.timeline,
            slot,
            wal_end,
            sink: match &state.sink_home {
                None => SinkState::Uninitialised,
                Some((source, timeline)) => SinkState::Initialised {
                    source: source.clone(),
                    timeline: *timeline,
                    checkpoint: state.checkpoint,
                    snapshots: state.snapshots.clone(),
                },
            },
        })
    }

    async fn open(&mut self, start: Lsn) -> Result<(FakeSource, MemorySink), Error> {
        self.world.pause().await;
        self.connect().await?;
        // Before the sink is opened: the opening may succeed without the answer.
        let found = self.world.state().holder;
        self.claim.attempting(&found.to_string());
        let sink = MemorySink::open(self.world.clone(), &self.claim, Some(start))?;
        {
            let mut state = self.world.state();
            let faults = state.faults;
            if state.rng.one_in(faults.open_unconfirmed) {
                state.record.push(Record::OpenUnconfirmed);
                return Err(Error::transient("fake sink: opened, the answer was lost"));
            }
        }
        // From here on nobody else may have it. The sink is opened even if the source fails.
        self.claim.opened();
        self.connect().await?;
        self.world.state().reach()?;
        Ok((FakeSource::open(self.world.clone(), start), sink))
    }

    async fn open_snapshot(&mut self) -> Result<Opened<FakeSnapshot, MemorySink>, Error> {
        self.world.pause().await;
        self.connect().await?;
        let found = self.world.state().holder;
        self.claim.attempting(&found.to_string());
        let sink = MemorySink::open(self.world.clone(), &self.claim, None)?;
        // Read now that no other sink can commit.
        let tables = {
            let mut state = self.world.state();
            let faults = state.faults;
            if state.rng.one_in(faults.open_unconfirmed) {
                state.record.push(Record::OpenUnconfirmed);
                return Err(Error::transient("fake sink: opened, the answer was lost"));
            }
            state.snapshots.clone()
        };
        self.claim.opened();
        self.connect().await?;
        self.world.state().reach()?;
        let snapshot = FakeSnapshot::open(self.world.clone(), self.held.clone());
        Ok(Opened {
            snapshot,
            sink,
            tables,
        })
    }
}
