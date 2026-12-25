//! The pipeline's outside, in memory: a source that follows the replication contract, a sink
//! in three flavours that all follow the sink contract (S1-S6, `cdc_core::Sink`), faults drawn
//! from a seed, and a checker for the invariants of notes/pg-row-dev-plan-spec.md (I1-I6).
//!
//! Everything a run decides comes from the seed, and time is the runtime's, so a run under
//! Tokio's paused clock repeats exactly.
mod check;
mod connector;
mod rng;
mod script;
mod sink;
mod snapshot;
mod source;
mod world;

pub use check::{check, Violation};
pub use connector::FakeConnector;
pub use rng::Rng;
pub use script::{Row, Script, Shape, Step, Transaction};
pub use sink::MemorySink;
pub use snapshot::FakeSnapshot;
pub use source::FakeSource;
pub use world::{Disaster, Faults, Mark, Plan, Record, Schema, SinkMode, World};
