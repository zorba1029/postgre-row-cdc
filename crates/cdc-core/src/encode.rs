//! How an event becomes the bytes a sink stores (notes/v0.6-spec.md 3.7). The interface is
//! here; an implementation needs a library and lives in a crate of its own.
use crate::{Error, NewVersion, Relation, RowEvent};

/// One record as a store of keyed records takes it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Encoded {
    /// Of an event: the identity of the row before the change, the same bytes for the same
    /// identity; `None` when the table's identity names no columns, and for TRUNCATE.
    /// Of a schema version: the table and the number.
    pub key: Option<Vec<u8>>,
    pub value: Vec<u8>,
}

pub trait Encoder: Send + Sync + 'static {
    /// `schema_version`: the number the sink gave the version of the table's schema this
    /// event was made with. An event that cannot be encoded is not a passing failure.
    fn encode(&self, event: &RowEvent, schema_version: i32) -> Result<Encoded, Error>;

    /// A version of a table's schema as a record of its own (notes/v0.6-spec.md 3.6): events
    /// only carry its number.
    fn schema(&self, version: &NewVersion) -> Result<Encoded, Error>;

    /// What [`Encoder::schema`] wrote, read back: the definition and its number. A sink
    /// reads the versions it stored when it opens, to go on numbering.
    fn schema_from(&self, value: &[u8]) -> Result<(Relation, i32), Error>;
}
