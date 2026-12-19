use crate::{FakeSource, MemorySink, Record, World};
use cdc_core::{Connector, Error, Lsn, SlotState, StartState};

pub struct FakeConnector {
    world: World,
}

impl FakeConnector {
    pub fn new(world: World) -> Self {
        Self { world }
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
        Ok(StartState {
            checkpoint: state.checkpoint,
            slot: Some(SlotState {
                confirmed: Some(state.confirmed),
                lost: state.slot_lost,
            }),
            wal_end: state.script.wal_end,
        })
    }

    async fn open(&mut self, start: Lsn) -> Result<(FakeSource, MemorySink), Error> {
        self.world.pause().await;
        self.connect()?;
        let sink = MemorySink::open(self.world.clone());
        self.connect()?;
        Ok((FakeSource::open(self.world.clone(), start), sink))
    }
}
