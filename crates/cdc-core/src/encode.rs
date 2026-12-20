//! How an event becomes the bytes a sink stores (notes/v0.6-spec.md 3.7). The interface is
//! here; an implementation needs a library and lives in a crate of its own.
use crate::{Error, RowEvent};

/// One event as a store of keyed records takes it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Encoded {
    /// The identity of the row before the change, the same bytes for the same identity.
    /// `None` when the table's identity names no columns, and for TRUNCATE.
    pub key: Option<Vec<u8>>,
    pub value: Vec<u8>,
}

pub trait Encoder: Send + 'static {
    /// `schema_version`: the number the sink gave the version of the table's schema this
    /// event was made with. An event that cannot be encoded is not a passing failure.
    fn encode(&self, event: &RowEvent, schema_version: i32) -> Result<Encoded, Error>;
}
