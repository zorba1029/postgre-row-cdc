use crate::Disaster;
use crate::{FakeSource, MemorySink, Record, World};
use cdc_core::{Connector, Error, Lsn, SinkState, SlotState, StartState};

pub struct FakeConnector {
    world: World,
    /// The name of this process in the sink,
    me: u64,
    /// and the holders it may take the sink from; `None`: anyone. The connector lives as
    /// long as the process. Once it has tried to open the sink, that is itself and the
    /// holder it found then; once it knows that it opened it, itself only.
    from: Option<Vec<u64>>,
}

impl FakeConnector {
    pub fn new(world: World) -> Self {
        let me = world.state().me;
        Self {
            world,
            me,
            from: None,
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

    async fn inspect(&mut self) -> Result<StartState, Error> {
        self.world.pause().await;
        self.connect().await?;
        let mut state = self.world.state();
        state.record.push(Record::Inspected);
        // A superseded pipeline must not open the sink again: that would take it back from
        // the pipeline that replaced it (S6). Its commit may have failed without saying so.
        // `open` looks again, for the pipeline that is replaced between here and there.
        if self
            .from
            .as_ref()
            .is_some_and(|from| !from.contains(&state.holder))
        {
            return Err(Error::fatal(
                "fake sink: superseded: another sink was opened after the one of this pipeline",
            ));
        }
        // A source that was taken back ends before the position the sink recorded, and its
        // slot went back with it.
        let wal_end = if state.struck == Some(Disaster::Rewound) {
            state.checkpoint.saturating_sub(1)
        } else {
            state.script.wal_end
        };
        let active_pid = state.slot_in_use().then_some(7);
        Ok(StartState {
            source: state.source.clone(),
            timeline: state.timeline,
            slot: Some(SlotState {
                confirmed: Some(state.confirmed.min(wal_end)),
                lost: state.slot_lost,
                active_pid,
            }),
            wal_end,
            sink: match &state.sink_home {
                None => SinkState::Uninitialised,
                Some((source, timeline)) => SinkState::Initialised {
                    source: source.clone(),
                    timeline: *timeline,
                    checkpoint: state.checkpoint,
                },
            },
        })
    }

    async fn open(&mut self, start: Lsn) -> Result<(FakeSource, MemorySink), Error> {
        self.world.pause().await;
        self.connect().await?;
        if self.from.is_none() {
            // Before the sink is opened: the opening may succeed without the answer.
            let found = self.world.state().holder;
            self.from = Some(vec![self.me, found]);
        }
        let sink = MemorySink::open(self.world.clone(), self.from.as_deref())?;
        {
            let mut state = self.world.state();
            let faults = state.faults;
            if state.rng.one_in(faults.open_unconfirmed) {
                state.record.push(Record::OpenUnconfirmed);
                return Err(Error::transient("fake sink: opened, the answer was lost"));
            }
        }
        // From here on nobody else may have it. The sink is opened even if the source fails.
        self.from = Some(vec![self.me]);
        self.connect().await?;
        Ok((FakeSource::open(self.world.clone(), start), sink))
    }
}
