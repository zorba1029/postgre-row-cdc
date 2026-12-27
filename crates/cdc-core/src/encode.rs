//! How an event becomes the bytes a sink stores (notes/v0.6-spec.md 3.7). The interface is
//! here; an implementation needs a library and lives in a crate of its own.
use crate::{Error, NewVersion, Relation, RowEvent};

/// One record as a store of keyed records takes it.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Encoded {
    /// Of an event: the identity of the row before the change, the same bytes for the same
    /// identity; `None` when neither the table's identity nor [`Keys`] names columns, and
    /// for TRUNCATE.
    /// Of a schema version: the table and the number.
    pub key: Option<Vec<u8>>,
    /// `None`: a tombstone. A store that keeps the newest record of a key forgets the key.
    pub value: Option<Vec<u8>>,
    /// Headers of the encoder's own. The sink adds those that name the event.
    pub headers: Vec<(&'static str, String)>,
    pub place: Place,
}

/// Where a record of an event belongs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Place {
    /// With the events of its table.
    #[default]
    Table,
    /// With the record of snapshots, under a key of its own: a marker that the consumers of
    /// the table's events would not understand.
    Snapshots,
}

/// The columns that key the events of a table whose replica identity names none (FULL and
/// NOTHING), as the operator chose them (notes/v1.0-spec.md 3.3). The catalog could name a
/// primary key, but only the one of now, not the one of the event.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Keys(Vec<(String, String, Vec<String>)>);

impl Keys {
    /// `false`: the table has its columns already.
    pub fn insert(&mut self, schema: &str, table: &str, columns: Vec<String>) -> bool {
        if self.of(schema, table).is_some() {
            return false;
        }
        self.0.push((schema.to_owned(), table.to_owned(), columns));
        self.0.sort();
        true
    }

    pub fn of(&self, schema: &str, table: &str) -> Option<&[String]> {
        // A handful of tables, asked for with every event: no text is put together for it.
        self.0
            .iter()
            .find(|(s, t, _)| s == schema && t == table)
            .map(|(_, _, columns)| columns.as_slice())
    }

    pub fn iter(&self) -> impl Iterator<Item = (&str, &str, &[String])> {
        self.0
            .iter()
            .map(|(schema, table, columns)| (schema.as_str(), table.as_str(), columns.as_slice()))
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

pub trait Encoder: Send + Sync + 'static {
    /// `schema_version`: the number the sink gave the version of the table's schema this
    /// event was made with. The records of the event in the order a consumer is to read
    /// them, at least one; the sink stores all of them or none. An event that cannot be
    /// encoded is not a passing failure.
    fn encode(&self, event: &RowEvent, schema_version: i32) -> Result<Vec<Encoded>, Error>;

    /// A version of a table's schema as a record of its own (notes/v0.6-spec.md 3.6): events
    /// only carry its number.
    fn schema(&self, version: &NewVersion) -> Result<Encoded, Error>;

    /// What [`Encoder::schema`] wrote, read back: the definition and its number. A sink
    /// reads the versions it stored when it opens, to go on numbering.
    fn schema_from(&self, value: &[u8]) -> Result<(Relation, i32), Error>;
}

/// One encoder for every sink a connector opens.
impl<T: Encoder + ?Sized> Encoder for std::sync::Arc<T> {
    fn encode(&self, event: &RowEvent, schema_version: i32) -> Result<Vec<Encoded>, Error> {
        (**self).encode(event, schema_version)
    }

    fn schema(&self, version: &NewVersion) -> Result<Encoded, Error> {
        (**self).schema(version)
    }

    fn schema_from(&self, value: &[u8]) -> Result<(Relation, i32), Error> {
        (**self).schema_from(value)
    }
}
