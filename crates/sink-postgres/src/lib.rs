//! The PostgreSQL sink: the stored JSON event and a [`cdc_core::Sink`] that writes events
//! and the checkpoint in one transaction.
pub mod event;
mod sink;
mod versions;

pub use sink::{connect, owner, state, Claim, PgSink};
