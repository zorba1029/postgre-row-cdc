//! Events in the form Debezium's PostgreSQL connector gives them, for consumers that were
//! written for it (notes/v1.0-spec.md 3.1, 3.2). The reference is Debezium 3.8.0.Final with
//! one fixed set of settings: no schemas in the records, decimals and intervals as text,
//! TRUNCATE delivered.
//!
//! What differs from it is listed in notes/operations.md. The records carry headers of
//! this engine besides: `oid` and `schema_version` name the version of the table's schema
//! an event was made with, which the values alone do not say.
mod values;

use anyhow::{ensure, Context, Result};
use cdc_core::{
    Column, Encoded, Encoder, Error, Keys, NewVersion, Old, Op, Place, Relation, RowEvent, Tuple,
    Value,
};
use std::time::{SystemTime, UNIX_EPOCH};
use values::{quote, value};

/// Makes the records of an event as Debezium would.
pub struct DebeziumEncoder<E> {
    /// `topic.prefix` of a connector: the prefix of the topics.
    pub name: String,
    /// The source database.
    pub database: String,
    /// A record without a value after each `d` with a key.
    pub tombstones: bool,
    /// What keys the events of tables whose identity names no columns. Debezium reads the
    /// primary key from the catalog.
    pub keys: Keys,
    /// Writes what Debezium has no record for: schema versions and the markers of a
    /// snapshot, which go beside the tables' topics.
    pub own: E,
}

/// The parts of a value that all records of an event share.
struct Envelope<'a> {
    relation: &'a Relation,
    source: String,
    ts: String,
}

impl Envelope<'_> {
    fn record(&self, op: char, before: Option<&Tuple>, after: Option<&Tuple>) -> Vec<u8> {
        let mut out = String::with_capacity(512);
        out.push_str(r#"{"before":"#);
        row(&mut out, self.relation, before);
        out.push_str(r#","after":"#);
        row(&mut out, self.relation, after);
        out.push_str(r#","source":"#);
        out.push_str(&self.source);
        out.push_str(r#","transaction":null,"op":""#);
        out.push(op);
        out.push_str(r#"","#);
        out.push_str(&self.ts);
        out.push('}');
        out.into_bytes()
    }
}

/// A row with every column, in the order of the table; `null` for none.
fn row(out: &mut String, relation: &Relation, row: Option<&Tuple>) {
    let Some(row) = row else {
        out.push_str("null");
        return;
    };
    object(out, relation.columns.iter().zip(row));
}

fn object<'a>(out: &mut String, columns: impl Iterator<Item = (&'a Column, &'a Value)>) {
    out.push('{');
    for (n, (column, cell)) in columns.enumerate() {
        if n > 0 {
            out.push(',');
        }
        quote(out, &column.name);
        out.push(':');
        value(out, column, cell);
    }
    out.push('}');
}

/// `"ts_ms":…,"ts_us":…,"ts_ns":…` of a time in nanoseconds.
fn times(nanos: i64) -> String {
    format!(
        r#""ts_ms":{},"ts_us":{},"ts_ns":{nanos}"#,
        nanos.div_euclid(1_000_000),
        nanos.div_euclid(1_000)
    )
}

/// The wall clock, in nanoseconds.
fn now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |since| since.as_nanos() as i64)
}

impl<E: Encoder> DebeziumEncoder<E> {
    /// Which columns key the table's events; empty for none.
    fn key_columns(&self, relation: &Relation) -> Result<Vec<usize>> {
        let numbered = || relation.columns.iter().enumerate();
        if matches!(relation.identity, b'd' | b'i') {
            return Ok(numbered()
                .filter(|(_, column)| column.is_key)
                .map(|(n, _)| n)
                .collect());
        }
        let Some(names) = self.keys.of(&relation.schema, &relation.name) else {
            return Ok(vec![]);
        };
        for name in names {
            ensure!(
                relation.columns.iter().any(|column| column.name == *name),
                "the key of {}.{} is to be {name}, which is not a column of the table",
                relation.schema,
                relation.name
            );
        }
        Ok(numbered()
            .filter(|(_, column)| names.contains(&column.name))
            .map(|(n, _)| n)
            .collect())
    }

    fn envelope<'a>(&self, event: &'a RowEvent) -> Envelope<'a> {
        let relation = &*event.relation;
        let at = now();
        let mut source = format!(
            r#"{{"version":"{}","connector":"postgresql","name":"#,
            env!("CARGO_PKG_VERSION")
        );
        quote(&mut source, &self.name);
        source.push(',');
        // The time of the commit. A row of a snapshot has none: the time it was read.
        source.push_str(&times(match event.tx {
            Some(tx) => tx.commit_time.saturating_mul(1_000),
            None => at,
        }));
        let snapshot = event.tx.is_none();
        source.push_str(&format!(r#","snapshot":"{snapshot}","db":"#));
        quote(&mut source, &self.database);
        // Two positions that grow together with the order of the stream: that of the
        // commit, and that of the row inside the transaction.
        let sequence = match snapshot {
            true => format!(r#"[null,"{}"]"#, event.lsn),
            false => format!(r#"["{}","{}"]"#, event.position, event.lsn),
        };
        source.push_str(r#","sequence":"#);
        quote(&mut source, &sequence);
        source.push_str(r#","schema":"#);
        quote(&mut source, &relation.schema);
        source.push_str(r#","table":"#);
        quote(&mut source, &relation.name);
        let xid = event.tx.map_or("null".to_owned(), |tx| tx.xid.to_string());
        source.push_str(&format!(
            r#","txId":{xid},"lsn":{},"xmin":null,"origin":null,"origin_lsn":null}}"#,
            event.lsn
        ));
        Envelope {
            relation,
            source,
            ts: times(at),
        }
    }

    fn records(&self, event: &RowEvent, schema_version: i32) -> Result<Vec<Encoded>> {
        let relation = &*event.relation;
        let columns = self.key_columns(relation)?;
        let key = |row: &Tuple| -> Option<Vec<u8>> {
            let mut out = String::new();
            let named = columns.iter().map(|n| (&relation.columns[*n], &row[*n]));
            object(&mut out, named);
            (!columns.is_empty()).then(|| out.into_bytes())
        };
        let envelope = self.envelope(event);
        let headers = vec![
            ("oid", relation.oid.to_string()),
            ("schema_version", schema_version.to_string()),
        ];
        let record = |key: Option<Vec<u8>>, value: Option<Vec<u8>>| Encoded {
            key,
            value,
            headers: headers.clone(),
            place: Place::Table,
        };
        let old = match &event.old {
            Old::None => None,
            Old::Key(row) | Old::Full(row) => Some(row),
        };
        // With the whole old row there, a value the server did not send again is known.
        let mut filled = event.new.clone();
        if let (Some(new), Old::Full(old)) = (&mut filled, &event.old) {
            for (cell, old) in new.iter_mut().zip(old) {
                if *cell == Value::Unchanged {
                    *cell = old.clone();
                }
            }
        }
        let new = filled.as_ref();
        // The end of a row, for a consumer that follows its key.
        let end = |row: &Tuple| {
            let mut records = vec![record(
                key(row),
                Some(envelope.record('d', Some(row), None)),
            )];
            if self.tombstones && !columns.is_empty() {
                records.push(record(key(row), None));
            }
            records
        };
        Ok(match event.op {
            Op::Insert | Op::Read => {
                let new = new.context("a row without its values")?;
                let op = if event.op == Op::Insert { 'c' } else { 'r' };
                vec![record(key(new), Some(envelope.record(op, None, Some(new))))]
            }
            Op::Update => {
                let new = new.context("an UPDATE without the new row")?;
                let moved = old.filter(|old| {
                    columns
                        .iter()
                        .any(|n| new[*n] != Value::Unchanged && new[*n] != old[*n])
                });
                let Some(old_row) = moved else {
                    // A key the server did not send again is that of the old row.
                    let keyed = old.unwrap_or(new);
                    let value = envelope.record('u', old, Some(new));
                    return Ok(vec![record(key(keyed), Some(value))]);
                };
                // Another key is another row to a consumer: the one it knows ends, and one
                // begins.
                let mut after = new.clone();
                for n in &columns {
                    if after[*n] == Value::Unchanged {
                        after[*n] = old_row[*n].clone();
                    }
                }
                let text = |key: Option<Vec<u8>>| {
                    String::from_utf8(key.unwrap_or_default()).context("a key is JSON")
                };
                let (old_key, new_key) = (text(key(old_row))?, text(key(&after))?);
                let mut records = end(old_row);
                for record in &mut records {
                    record
                        .headers
                        .insert(0, ("__debezium.newkey", new_key.clone()));
                }
                let mut begins = record(key(&after), Some(envelope.record('c', None, Some(new))));
                begins.headers.insert(0, ("__debezium.oldkey", old_key));
                records.push(begins);
                records
            }
            Op::Delete => end(old.context("a DELETE without the old row")?),
            Op::Truncate { .. } => {
                vec![record(None, Some(envelope.record('t', None, None)))]
            }
            // Debezium has no such records, so they are kept from its consumers. Each has a
            // key of its own: two attempts at a snapshot can be at the same position.
            Op::SnapshotBegin | Op::SnapshotEnd => {
                let mut records = self.own.encode(event, schema_version)?;
                for record in &mut records {
                    // What the headers `lsn` and `index` say, like the key of any event.
                    let at = cdc_core::lsn(event.position);
                    let key = format!("{}/{at}/{}", relation.oid, event.index);
                    record.key = Some(key.into_bytes());
                    record.place = Place::Snapshots;
                }
                records
            }
        })
    }
}

impl<E: Encoder> Encoder for DebeziumEncoder<E> {
    fn encode(&self, event: &RowEvent, schema_version: i32) -> Result<Vec<Encoded>, Error> {
        self.records(event, schema_version).map_err(Error::fatal)
    }

    fn schema(&self, version: &NewVersion) -> Result<Encoded, Error> {
        self.own.schema(version)
    }

    fn schema_from(&self, value: &[u8]) -> Result<(Relation, i32), Error> {
        self.own.schema_from(value)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cdc_core::TxInfo;
    use serde_json::{json, Value as Json};
    use std::sync::Arc;

    /// Writes a marker as nothing but its operation.
    struct Own;

    impl Encoder for Own {
        fn encode(&self, event: &RowEvent, _: i32) -> Result<Vec<Encoded>, Error> {
            Ok(vec![Encoded {
                value: Some(format!("{:?}", event.op).into_bytes()),
                ..Encoded::default()
            }])
        }

        fn schema(&self, _: &NewVersion) -> Result<Encoded, Error> {
            unreachable!()
        }

        fn schema_from(&self, _: &[u8]) -> Result<(Relation, i32), Error> {
            unreachable!()
        }
    }

    fn encoder() -> DebeziumEncoder<Own> {
        let mut keys = Keys::default();
        keys.insert("public", "by_full", vec!["id".into()]);
        keys.insert("public", "gone", vec!["no".into()]);
        DebeziumEncoder {
            name: "v10".into(),
            database: "row_lab".into(),
            tombstones: true,
            keys,
            own: Own,
        }
    }

    /// `id`, `line` (the key) and `big`.
    fn event(name: &str, identity: u8, op: Op, old: Old, new: Option<Tuple>) -> RowEvent {
        let column = |name: &str, type_oid, is_key| Column {
            name: name.into(),
            type_oid,
            type_name: String::new(),
            type_mod: -1,
            is_key,
        };
        let keyed = matches!(identity, b'd' | b'i');
        RowEvent {
            position: 26_884_300,
            index: 0,
            lsn: 26_884_192,
            tx: Some(TxInfo {
                xid: 769,
                commit_time: 1_798_366_747_221_133,
            }),
            relation: Arc::new(Relation {
                oid: 9,
                schema: "public".into(),
                name: name.into(),
                identity,
                columns: vec![
                    column("id", 23, keyed),
                    column("line", 23, keyed),
                    column("big", 25, false),
                ],
            }),
            op,
            old,
            new,
        }
    }

    fn tuple(id: i64, line: i64, big: Value) -> Tuple {
        vec![Value::Int(id), Value::Int(line), big]
    }

    fn text(text: &str) -> Value {
        Value::Text(text.into())
    }

    fn json_of(record: &Encoded) -> Json {
        serde_json::from_slice(record.value.as_deref().unwrap()).unwrap()
    }

    fn key_of(record: &Encoded) -> &str {
        std::str::from_utf8(record.key.as_deref().unwrap()).unwrap()
    }

    fn header<'a>(record: &'a Encoded, name: &str) -> Option<&'a str> {
        let found = record.headers.iter().find(|(n, _)| *n == name);
        found.map(|(_, value)| value.as_str())
    }

    #[test]
    fn a_change_has_the_envelope_of_debezium() {
        let new = tuple(2, 1, Value::Unchanged);
        let update = event("by_default", b'd', Op::Update, Old::None, Some(new));
        let records = encoder().encode(&update, 4).unwrap();
        assert_eq!(records.len(), 1);
        assert_eq!(key_of(&records[0]), r#"{"id":2,"line":1}"#);
        assert_eq!(header(&records[0], "oid"), Some("9"));
        assert_eq!(header(&records[0], "schema_version"), Some("4"));
        let mut value = json_of(&records[0]);
        for time in ["ts_ms", "ts_us", "ts_ns"] {
            assert!(value[time].as_i64().unwrap() > 1_700_000_000_000);
            value.as_object_mut().unwrap().remove(time);
        }
        assert_eq!(
            value,
            json!({
                "before": null,
                "after": {"id": 2, "line": 1, "big": "__debezium_unavailable_value"},
                "source": {
                    "version": env!("CARGO_PKG_VERSION"), "connector": "postgresql", "name": "v10",
                    "ts_ms": 1798366747221i64, "ts_us": 1798366747221133i64,
                    "ts_ns": 1798366747221133000i64, "snapshot": "false", "db": "row_lab",
                    "sequence": "[\"26884300\",\"26884192\"]", "schema": "public",
                    "table": "by_default", "txId": 769, "lsn": 26884192, "xmin": null,
                    "origin": null, "origin_lsn": null
                },
                "transaction": null,
                "op": "u"
            })
        );
    }

    #[test]
    fn another_key_is_the_end_of_one_row_and_the_begin_of_another() {
        let old = Old::Key(tuple(2, 1, Value::Null));
        let new = tuple(3, 1, Value::Unchanged);
        let moved = event("by_default", b'd', Op::Update, old, Some(new));
        let records = encoder().encode(&moved, 1).unwrap();
        let (before, after) = (r#"{"id":2,"line":1}"#, r#"{"id":3,"line":1}"#);
        let keys: Vec<&str> = records.iter().map(key_of).collect();
        assert_eq!(keys, [before, before, after]);
        assert_eq!(json_of(&records[0])["op"], "d");
        assert_eq!(
            json_of(&records[0])["before"],
            json!({"id": 2, "line": 1, "big": null})
        );
        assert_eq!(json_of(&records[0])["after"], Json::Null);
        assert_eq!(records[1].value, None);
        assert_eq!(json_of(&records[2])["op"], "c");
        assert_eq!(json_of(&records[2])["before"], Json::Null);
        for ended in &records[..2] {
            assert_eq!(header(ended, "__debezium.newkey"), Some(after));
            assert_eq!(header(ended, "__debezium.oldkey"), None);
        }
        assert_eq!(header(&records[2], "__debezium.oldkey"), Some(before));

        // An old row that was sent with the same key is an ordinary change.
        let old = Old::Key(tuple(2, 1, Value::Null));
        let same = tuple(2, 1, text("x"));
        let update = event("by_default", b'd', Op::Update, old, Some(same));
        let records = encoder().encode(&update, 1).unwrap();
        assert_eq!(records.len(), 1);
        assert_eq!(json_of(&records[0])["op"], "u");
    }

    #[test]
    fn a_delete_has_a_tombstone_if_it_has_a_key() {
        let delete = |name: &str, identity| {
            let row = tuple(3, 1, text("short"));
            let old = match identity {
                b'f' => Old::Full(row),
                _ => Old::Key(row),
            };
            event(name, identity, Op::Delete, old, None)
        };
        // The key of a table with identity FULL is the one that was chosen.
        for (name, identity, key) in [
            ("by_default", b'd', r#"{"id":3,"line":1}"#),
            ("by_full", b'f', r#"{"id":3}"#),
        ] {
            let records = encoder().encode(&delete(name, identity), 1).unwrap();
            assert_eq!(records.len(), 2);
            assert_eq!((key_of(&records[0]), key_of(&records[1])), (key, key));
            assert_eq!(json_of(&records[0])["op"], "d");
            assert_eq!(records[1].value, None);
        }
        let old = Old::Full(tuple(3, 1, text("long")));
        let new = tuple(3, 1, Value::Unchanged);
        let update = event("by_full", b'f', Op::Update, old, Some(new));
        let records = encoder().encode(&update, 1).unwrap();
        // What was not sent is known from the old row.
        assert_eq!(json_of(&records[0])["after"]["big"], "long");
        let unkeyed = encoder().encode(&delete("no_key", b'f'), 1).unwrap();
        assert_eq!((unkeyed.len(), &unkeyed[0].key), (1, &None));
        let without = DebeziumEncoder {
            tombstones: false,
            ..encoder()
        };
        let records = without.encode(&delete("by_default", b'd'), 1).unwrap();
        assert_eq!(records.len(), 1);
        // A chosen column that is not there ends the pipeline.
        let gone = encoder().encode(&delete("gone", b'f'), 1).unwrap_err();
        assert!(!gone.is_transient());
    }

    #[test]
    fn a_snapshot_is_reads_and_its_markers_go_elsewhere() {
        let of = |op, new| {
            let mut event = event("by_default", b'd', op, Old::None, new);
            (event.tx, event.index, event.position) = (None, cdc_core::SNAPSHOT_INDEX, 0xFF);
            event.lsn = 0x100;
            encoder().encode(&event, 1).unwrap().remove(0)
        };
        let read = of(Op::Read, Some(tuple(1, 1, text("short"))));
        let value = json_of(&read);
        assert_eq!((&value["op"], read.place), (&json!("r"), Place::Table));
        assert_eq!(value["source"]["snapshot"], "true");
        assert_eq!(value["source"]["sequence"], r#"[null,"256"]"#);
        assert_eq!(value["source"]["txId"], Json::Null);
        assert!(value["source"]["ts_ms"].as_i64().unwrap() > 0);
        for op in [Op::SnapshotBegin, Op::SnapshotEnd] {
            let marker = of(op, None);
            assert_eq!(marker.place, Place::Snapshots);
            assert_eq!(key_of(&marker), "9/0/FF/4294967296");
        }
    }

    #[test]
    fn truncate_has_neither_key_nor_rows() {
        let op = Op::Truncate {
            cascade: false,
            restart_identity: false,
        };
        let records = encoder()
            .encode(&event("by_default", b'd', op, Old::None, None), 1)
            .unwrap();
        let value = json_of(&records[0]);
        assert_eq!((records.len(), &records[0].key), (1, &None));
        assert_eq!(value["op"], "t");
        assert_eq!(
            (&value["before"], &value["after"]),
            (&Json::Null, &Json::Null)
        );
    }
}
