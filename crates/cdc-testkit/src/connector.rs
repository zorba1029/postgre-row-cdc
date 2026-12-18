use crate::Disaster;
use crate::{FakeSource, MemorySink, Record, World};
use cdc_core::{Connector, Error, Lsn, SinkState, SlotState, StartState};

pub struct FakeConnector {
    world: World,
    /// Generation of the sink this connector opened last. The connector lives as long as
    /// the process, so it can tell when another pipeline opened the sink in between.
    held: Option<u64>,
}

impl FakeConnector {
    pub fn new(world: World) -> Self {
        Self { world, held: None }
    }

    fn connect(&self) -> Result<(), Error> {
        let mut state = self.world.state();
        let faults = state.faults;
        if state.rng.one_in(faults.connect_fails) {
            state.record.push(Record::ConnectFailed);
            return Err(Error::transient("fake server: connection refused"));
        }
        Ok(())
    }
}

impl Connector for FakeConnector {
    type Source = FakeSource;
    type Sink = MemorySink;

    async fn inspect(&mut self) -> Result<StartState, Error> {
        self.world.pause().await;
        self.connect()?;
        let mut state = self.world.state();
        state.record.push(Record::Inspected);
        // A superseded pipeline must not open the sink again: that would take it back from
        // the pipeline that replaced it (S6). Its commit may have failed without saying so.
        // `open` looks again, for the pipeline that is replaced between here and there.
        if self.held.is_some_and(|held| held != state.generation) {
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
        self.connect()?;
        let sink = MemorySink::open(self.world.clone(), self.held)?;
        // Remembered before anything else can fail: the sink is opened either way.
        self.held = Some(sink.generation());
        self.connect()?;
        Ok((FakeSource::open(self.world.clone(), start), sink))
    }
}
