//! The Kafka sink (notes/v0.6-spec.md): a [`cdc_core::Sink`] that writes the events of one
//! commit of the pipeline, the schema versions they need and the position in one Kafka
//! transaction.
//!
//! - A topic per table, `<prefix>.<schema>.<table>`; the key of a record is the identity of
//!   the row, and this sink computes the partition from it ([`partition_of`]).
//! - `<prefix>.schemas` holds the versions of the tables' schemas, `<prefix>.checkpoint` the
//!   position, the source the sink belongs to and who holds the sink, `<prefix>.snapshots`
//!   how far the snapshot of each table is.
//! - A consumer must read with `isolation.level=read_committed`. It then sees every event
//!   once; any other consumer also sees what was sent and never committed.
//!
//! What a record looks like is the encoder's business (`cdc_core::Encoder`); this crate
//! knows the position record only.
mod config;
mod names;
mod partition;
mod position;
mod progress;
mod reader;
mod sink;

pub use config::{Config, SCHEME};
pub use names::table_topic;
pub use partition::partition_of;
pub use position::{Position, NATIVE};
pub use progress::Recorded;
pub use reader::{snapshots, stored, tail, unsettled, Record};
pub use sink::{initialise, KafkaSink};
