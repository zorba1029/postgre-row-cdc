//! The PostgreSQL sink: a [`cdc_core::Sink`] that writes events and the checkpoint in one
//! transaction. The JSON of an event comes from `cdc-json`, the numbers of schema versions
//! from `cdc-core`: other sinks use the same.
mod sink;

pub use sink::{connect, owner, state, PgSink, INSERT_ROWS};
