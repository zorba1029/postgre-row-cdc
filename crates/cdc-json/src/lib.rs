//! Events and schema versions as JSON (notes/v0.5-spec.md 3.5, notes/v0.6-spec.md 3.2, 3.7).
//! Every sink that stores JSON uses this, so that an event reads the same wherever it is.
//!
//! An event is version 2: `{"v":2, "op", "key", "before", "after"}` and, when values were
//! not delivered, `"unchanged"`. In this form the table is not named: the PostgreSQL sink
//! keeps the event in a row that points to a version of the table's schema. For a store of
//! records, [`JsonEncoder`] adds `"source"`: where the event is in the source's history and
//! which table and schema version it belongs to.
use anyhow::{bail, ensure, Context, Result};
use cdc_core::{
    lsn, Column, Encoded, Encoder, Error, Keys, NewVersion, Old, Op, Relation, RowEvent, Tuple,
    Value as Cell,
};
use serde_json::{json, Map, Number, Value};

/// `int8` in PostgreSQL's numbering of types.
const INT8: u32 = 20;

/// What a consumer may ask of the JSON.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Options {
    /// Put `"source"` into the event.
    pub source: bool,
    /// Write `int8` values as text. JSON has no limit on a number, but a consumer that reads
    /// numbers as doubles loses digits beyond 2^53.
    pub int8_as_text: bool,
}

pub fn op_name(op: Op) -> &'static str {
    match op {
        Op::Insert => "INSERT",
        Op::Update => "UPDATE",
        Op::Delete => "DELETE",
        Op::Truncate { .. } => "TRUNCATE",
        Op::Read => "READ",
        Op::SnapshotBegin => "SNAPSHOT_BEGIN",
        Op::SnapshotEnd => "SNAPSHOT_END",
    }
}

/// `None`: the value was not delivered.
fn value(cell: &Cell, column: &Column, options: Options) -> Result<Option<Value>> {
    Ok(Some(match cell {
        Cell::Null => Value::Null,
        Cell::Bool(b) => Value::Bool(*b),
        Cell::Int(n) if options.int8_as_text && column.type_oid == INT8 => {
            Value::String(n.to_string())
        }
        Cell::Int(n) => Value::Number((*n).into()),
        Cell::Float(f) => Value::Number(Number::from_f64(*f).context("a number JSON cannot say")?),
        Cell::Text(s) => Value::String(s.clone()),
        Cell::Unchanged => return Ok(None),
    }))
}

fn tuple_of<'a>(relation: &Relation, tuple: &'a Tuple) -> Result<&'a Tuple> {
    ensure!(
        tuple.len() == relation.columns.len(),
        "a row of {} values for {} columns",
        tuple.len(),
        relation.columns.len()
    );
    Ok(tuple)
}

/// The identity columns of a row, or `None` when the table's identity does not name
/// columns. With FULL the server marks every column as key, so it is the setting that
/// decides, not the marks.
///
/// The columns are in the order of their names, whatever the order of the table's columns
/// and however the JSON library keeps an object: the text of a key is what a store of
/// records uses to put a row's changes in one place, so it must never vary.
fn key(relation: &Relation, old: &Old, new: Option<&Tuple>, options: Options) -> Result<Value> {
    if !matches!(relation.identity, b'd' | b'i') {
        return Ok(Value::Null);
    }
    keyed_by(relation, old, new, options, |column| column.is_key)
}

/// The columns of a row that `named` names, in the order of their names.
fn keyed_by(
    relation: &Relation,
    old: &Old,
    new: Option<&Tuple>,
    options: Options,
    named: impl Fn(&Column) -> bool,
) -> Result<Value> {
    // The row before the change if the server sent it; it did not if the identity was not
    // changed, and then the new row has the same key.
    let Some(tuple) = old.tuple().or(new) else {
        return Ok(Value::Null);
    };
    let mut columns = vec![];
    for (column, cell) in relation.columns.iter().zip(tuple_of(relation, tuple)?) {
        if named(column) {
            let value = value(cell, column, options)?
                .with_context(|| format!("key column {} was not delivered", column.name))?;
            columns.push((column.name.clone(), value));
        }
    }
    columns.sort_by(|a, b| a.0.cmp(&b.0));
    let out: Map<String, Value> = columns.into_iter().collect();
    // A table that has DEFAULT as its identity and no primary key names no columns either.
    Ok(if out.is_empty() {
        Value::Null
    } else {
        Value::Object(out)
    })
}

/// The event without `"source"`: what the PostgreSQL sink stores.
pub fn to_json(relation: &Relation, op: Op, old: &Old, new: Option<&Tuple>) -> Result<Value> {
    event(relation, op, old, new, Options::default())
}

fn event(
    relation: &Relation,
    op: Op,
    old: &Old,
    new: Option<&Tuple>,
    options: Options,
) -> Result<Value> {
    if let Op::Truncate {
        cascade,
        restart_identity,
    } = op
    {
        return Ok(json!({
            "v": 2, "op": "TRUNCATE", "key": null, "before": null, "after": null,
            "cascade": cascade, "restart_identity": restart_identity,
        }));
    }
    // The markers of a snapshot carry no row either (notes/v0.7-spec.md 3.6).
    if matches!(op, Op::SnapshotBegin | Op::SnapshotEnd) {
        ensure!(
            new.is_none() && old.tuple().is_none(),
            "a marker of a snapshot with a row"
        );
        return Ok(json!({
            "v": 2, "op": op_name(op), "key": null, "before": null, "after": null,
        }));
    }
    // The whole row before the change, only when the server sent the whole row.
    let full = match old {
        Old::Full(tuple) => Some(tuple_of(relation, tuple)?),
        Old::None | Old::Key(_) => None,
    };
    let before = match full {
        Some(tuple) => {
            let mut out = Map::new();
            for (column, cell) in relation.columns.iter().zip(tuple) {
                let value = value(cell, column, options)?
                    .with_context(|| format!("old value of {} was not delivered", column.name))?;
                out.insert(column.name.clone(), value);
            }
            Value::Object(out)
        }
        None => Value::Null,
    };
    let mut unchanged = vec![];
    let after = match new {
        Some(tuple) => {
            let mut out = Map::new();
            for (i, (column, cell)) in relation
                .columns
                .iter()
                .zip(tuple_of(relation, tuple)?)
                .enumerate()
            {
                // An unchanged value the server left out is in the old row when that is
                // whole: taken from there, it is the value, not a guess.
                let known = match value(cell, column, options)? {
                    Some(value) => Some(value),
                    None => match full {
                        Some(old) => value(&old[i], column, options)?,
                        None => None,
                    },
                };
                match known {
                    Some(value) => {
                        out.insert(column.name.clone(), value);
                    }
                    None => unchanged.push(Value::String(column.name.clone())),
                }
            }
            Value::Object(out)
        }
        None => Value::Null,
    };
    match op {
        Op::Insert => ensure!(new.is_some(), "an INSERT without the new row"),
        Op::Update => ensure!(new.is_some(), "an UPDATE without the new row"),
        Op::Delete => ensure!(
            new.is_none() && old.tuple().is_some(),
            "a DELETE needs the old row or its key, and nothing else"
        ),
        Op::Read => ensure!(
            new.is_some() && old.tuple().is_none() && unchanged.is_empty(),
            "a READ is the whole row and nothing else"
        ),
        Op::Truncate { .. } | Op::SnapshotBegin | Op::SnapshotEnd => bail!("unreachable"),
    }
    let mut event = json!({
        "v": 2,
        "op": op_name(op),
        "key": key(relation, old, new, options)?,
        "before": before,
        "after": after,
    });
    if !unchanged.is_empty() {
        event["unchanged"] = Value::Array(unchanged);
    }
    Ok(event)
}

/// The columns of a schema version as they are recorded:
/// `[{name, type, type_oid, type_mod, key}]`.
pub fn columns_json(relation: &Relation) -> Value {
    relation
        .columns
        .iter()
        .map(|c| {
            json!({
                "name": c.name, "type": c.type_name, "type_oid": c.type_oid,
                "type_mod": c.type_mod, "key": c.is_key,
            })
        })
        .collect()
}

/// The recorded form back into a definition, to compare what arrives with what is stored.
pub fn relation_from(
    oid: u32,
    schema: &str,
    name: &str,
    identity: u8,
    columns: &Value,
) -> Result<Relation> {
    let columns = columns
        .as_array()
        .context("columns of a schema version are not a list")?
        .iter()
        .map(|c| {
            Ok(cdc_core::Column {
                name: c["name"].as_str().context("name")?.to_owned(),
                type_name: c["type"].as_str().context("type")?.to_owned(),
                type_oid: u32::try_from(c["type_oid"].as_u64().context("type_oid")?)?,
                type_mod: i32::try_from(c["type_mod"].as_i64().context("type_mod")?)?,
                is_key: c["key"].as_bool().context("key")?,
            })
        })
        .collect::<Result<_>>()
        .context("a recorded schema version cannot be read")?;
    Ok(Relation {
        oid,
        schema: schema.to_owned(),
        name: name.to_owned(),
        identity,
        columns,
    })
}

/// A schema version as a record: what a row of the PostgreSQL sink's `row_schemas` holds.
fn schema_json(version: &NewVersion) -> Value {
    let relation = &version.relation;
    json!({
        "oid": relation.oid,
        "version": version.number,
        "schema": relation.schema,
        "table": relation.name,
        "replica_identity": char::from(relation.identity).to_string(),
        "columns": columns_json(relation),
        "first_commit_lsn": lsn(version.first),
    })
}

fn schema_from_json(value: &[u8]) -> Result<(Relation, i32)> {
    let record: Value = serde_json::from_slice(value).context("a schema version is not JSON")?;
    let text = |name: &str| record[name].as_str().with_context(|| name.to_owned());
    let identity = text("replica_identity")?;
    ensure!(identity.len() == 1, "replica identity {identity:?}");
    let relation = relation_from(
        u32::try_from(record["oid"].as_u64().context("oid")?)?,
        text("schema")?,
        text("table")?,
        identity.as_bytes()[0],
        &record["columns"],
    )?;
    let number = i32::try_from(record["version"].as_i64().context("version")?)?;
    Ok((relation, number))
}

/// Microseconds since 1970-01-01 UTC as `2026-12-20T05:14:34.975000Z`.
fn timestamp(micros: i64) -> String {
    const DAY: i64 = 86_400_000_000;
    let (days, rest) = (micros.div_euclid(DAY), micros.rem_euclid(DAY));
    // Days to a date of the Gregorian calendar, by 400-year eras that start on 1 March.
    let shifted = days + 719_468;
    let (era, day_of_era) = (shifted.div_euclid(146_097), shifted.rem_euclid(146_097));
    let year_of_era =
        (day_of_era - day_of_era / 1460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let march_month = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * march_month + 2) / 5 + 1;
    let month = if march_month < 10 {
        march_month + 3
    } else {
        march_month - 9
    };
    let year = year_of_era + era * 400 + i64::from(month <= 2);
    let seconds = rest / 1_000_000;
    format!(
        "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}.{:06}Z",
        seconds / 3600,
        seconds / 60 % 60,
        seconds % 60,
        rest % 1_000_000
    )
}

/// Events as JSON for a store of keyed records.
#[derive(Debug, Clone, Default)]
pub struct JsonEncoder {
    pub options: Options,
    /// A DELETE with a key is followed by a tombstone of that key.
    pub tombstones: bool,
    /// The record's key where the identity names none. The event's own `"key"` stays
    /// `null`: it says what the identity is, and the values are in the row beside it.
    pub keys: Keys,
}

impl JsonEncoder {
    /// The key the operator chose for a table whose identity names no columns.
    fn chosen(&self, row: &RowEvent) -> Result<Option<Value>> {
        let relation = &row.relation;
        if matches!(relation.identity, b'd' | b'i')
            || !matches!(row.op, Op::Insert | Op::Update | Op::Delete | Op::Read)
        {
            return Ok(None);
        }
        let Some(names) = self.keys.of(&relation.schema, &relation.name) else {
            return Ok(None);
        };
        for name in names {
            ensure!(
                relation.columns.iter().any(|column| column.name == *name),
                "the key of {}.{} is to be {name}, which is not a column of the table",
                relation.schema,
                relation.name
            );
        }
        let new = row.new.as_ref();
        keyed_by(relation, &row.old, new, self.options, |column| {
            names.contains(&column.name)
        })
        .map(Some)
    }
}

impl Encoder for JsonEncoder {
    fn encode(&self, row: &RowEvent, schema_version: i32) -> Result<Vec<Encoded>, Error> {
        let mut value = event(
            &row.relation,
            row.op,
            &row.old,
            row.new.as_ref(),
            self.options,
        )
        .map_err(Error::fatal)?;
        let key = match &value["key"] {
            Value::Null => self
                .chosen(row)
                .map_err(Error::fatal)?
                .map(|key| key.to_string().into_bytes()),
            key => Some(key.to_string().into_bytes()),
        };
        if self.options.source {
            value["source"] = json!({
                "lsn": lsn(row.position),
                "index": row.index,
                "xid": row.tx.map(|tx| tx.xid),
                "commit_time": row.tx.map(|tx| timestamp(tx.commit_time)),
                "schema": row.relation.schema,
                "table": row.relation.name,
                "oid": row.relation.oid,
                "schema_version": schema_version,
            });
        }
        let tombstone = match (self.tombstones, row.op, &key) {
            (true, Op::Delete, Some(key)) => Some(Encoded {
                key: Some(key.clone()),
                value: None,
                ..Encoded::default()
            }),
            _ => None,
        };
        let mut records = Vec::with_capacity(1 + usize::from(tombstone.is_some()));
        records.push(Encoded {
            key,
            value: Some(value.to_string().into_bytes()),
            ..Encoded::default()
        });
        records.extend(tombstone);
        Ok(records)
    }

    fn schema(&self, version: &NewVersion) -> Result<Encoded, Error> {
        let key = json!({"oid": version.relation.oid, "version": version.number});
        Ok(Encoded {
            key: Some(key.to_string().into_bytes()),
            value: Some(schema_json(version).to_string().into_bytes()),
            ..Encoded::default()
        })
    }

    fn schema_from(&self, value: &[u8]) -> Result<(Relation, i32), Error> {
        schema_from_json(value).map_err(Error::fatal)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cdc_core::{same_schema, Column, TxInfo};
    use std::sync::Arc;

    /// The one record of an event.
    fn one(encoder: &JsonEncoder, event: &RowEvent, version: i32) -> Encoded {
        let mut records = encoder.encode(event, version).unwrap();
        assert_eq!(records.len(), 1);
        records.remove(0)
    }

    fn text(s: &str) -> Cell {
        Cell::Text(s.into())
    }

    /// `id` (the key, bigint), `a`, `b` (text).
    fn relation(name: &str, identity: u8) -> Relation {
        let column = |name: &str, type_oid, type_name: &str, is_key| Column {
            name: name.into(),
            type_oid,
            type_name: type_name.into(),
            type_mod: -1,
            is_key,
        };
        let full = identity == b'f';
        Relation {
            oid: 1,
            schema: "public".into(),
            name: name.into(),
            identity,
            columns: vec![
                column("id", 20, "int8", true),
                column("a", 25, "text", full),
                column("b", 25, "text", full),
            ],
        }
    }

    #[test]
    fn full_identity_has_before_and_no_key() {
        let rel = relation("orders", b'f');
        let old = vec![Cell::Int(5), text("값"), text("x")];
        let new = vec![Cell::Int(5), Cell::Unchanged, Cell::Null];
        // The unchanged value is in the old row: filled in, nothing listed.
        assert_eq!(
            to_json(&rel, Op::Update, &Old::Full(old.clone()), Some(&new)).unwrap(),
            json!({"v":2,"op":"UPDATE","key":null,
                   "before":{"id":5,"a":"값","b":"x"},"after":{"id":5,"a":"값","b":null}})
        );
        assert_eq!(
            to_json(&rel, Op::Insert, &Old::None, Some(&old)).unwrap(),
            json!({"v":2,"op":"INSERT","key":null,"before":null,
                   "after":{"id":5,"a":"값","b":"x"}})
        );
        assert_eq!(
            to_json(&rel, Op::Delete, &Old::Full(old), None).unwrap(),
            json!({"v":2,"op":"DELETE","key":null,
                   "before":{"id":5,"a":"값","b":"x"},"after":null})
        );
    }

    #[test]
    fn default_identity_has_a_key_and_lists_what_was_not_delivered() {
        let rel = relation("items", b'd');
        let new = vec![Cell::Int(5), Cell::Unchanged, text("x")];
        // No old row: the key did not change and is taken from the new row.
        assert_eq!(
            to_json(&rel, Op::Update, &Old::None, Some(&new)).unwrap(),
            json!({"v":2,"op":"UPDATE","key":{"id":5},"before":null,
                   "after":{"id":5,"b":"x"},"unchanged":["a"]})
        );
        // The key changed: the event has the key the row had.
        let old = vec![Cell::Int(4), Cell::Null, Cell::Null];
        assert_eq!(
            to_json(&rel, Op::Update, &Old::Key(old.clone()), Some(&new)).unwrap(),
            json!({"v":2,"op":"UPDATE","key":{"id":4},"before":null,
                   "after":{"id":5,"b":"x"},"unchanged":["a"]})
        );
        assert_eq!(
            to_json(&rel, Op::Delete, &Old::Key(old), None).unwrap(),
            json!({"v":2,"op":"DELETE","key":{"id":4},"before":null,"after":null})
        );
        let row = vec![Cell::Int(6), text(""), Cell::Null];
        assert_eq!(
            to_json(&rel, Op::Insert, &Old::None, Some(&row)).unwrap(),
            json!({"v":2,"op":"INSERT","key":{"id":6},"before":null,
                   "after":{"id":6,"a":"","b":null}})
        );
    }

    #[test]
    fn values_keep_their_kind() {
        let column = |name: &str| Column {
            name: name.into(),
            type_oid: 0,
            type_name: String::new(),
            type_mod: -1,
            is_key: false,
        };
        let rel = Relation {
            oid: 1,
            schema: "public".into(),
            name: "t".into(),
            identity: b'n',
            columns: ["i", "b", "f", "small", "n", "j", "nan"].map(column).into(),
        };
        let row = vec![
            Cell::Int(i64::MIN),
            Cell::Bool(false),
            Cell::Float(1e308),
            Cell::Float(5e-324),
            text("1.50"),
            text("null"),
            text("NaN"),
        ];
        let event = to_json(&rel, Op::Insert, &Old::None, Some(&row)).unwrap();
        assert_eq!(event["key"], Value::Null);
        assert_eq!(
            event["after"].to_string(),
            r#"{"b":false,"f":1e+308,"i":-9223372036854775808,"j":"null","n":"1.50","nan":"NaN","small":5e-324}"#
        );
        // The text survives being written and read as JSON.
        let read: Value = serde_json::from_str(&event.to_string()).unwrap();
        assert_eq!(read["after"]["i"].as_i64(), Some(i64::MIN));
        assert_eq!(read["after"]["small"].as_f64(), Some(5e-324));
        assert_eq!(read["after"]["f"].as_f64(), Some(1e308));
        assert!(to_json(
            &rel,
            Op::Insert,
            &Old::None,
            Some(&vec![Cell::Float(f64::NAN); 7])
        )
        .is_err());
    }

    /// The bytes the PostgreSQL sink stores, for events of every shape. They were taken
    /// from this code before it moved out of `sink-postgres` (Phase 6 Step 2) and must not
    /// change: nothing else compares what is stored byte for byte.
    #[test]
    fn the_stored_bytes_stay_the_same() {
        let full = relation("orders", b'f');
        let keyed = relation("items", b'd');
        let old = vec![Cell::Int(5), text("값 \"q\" \\ \n"), text("x")];
        let new = vec![Cell::Int(5), Cell::Unchanged, Cell::Null];
        let moved = vec![Cell::Int(4), Cell::Null, Cell::Null];
        let kinds = vec![Cell::Int(i64::MAX), text("1.50"), text("NaN")];
        let truncate = Op::Truncate {
            cascade: false,
            restart_identity: true,
        };
        let got = [
            to_json(&full, Op::Update, &Old::Full(old.clone()), Some(&new)),
            to_json(&full, Op::Delete, &Old::Full(old.clone()), None),
            to_json(&full, Op::Insert, &Old::None, Some(&kinds)),
            to_json(&keyed, Op::Update, &Old::None, Some(&new)),
            to_json(&keyed, Op::Update, &Old::Key(moved.clone()), Some(&new)),
            to_json(&keyed, Op::Delete, &Old::Key(moved), None),
            to_json(&keyed, Op::Insert, &Old::None, Some(&old)),
            to_json(&full, truncate, &Old::None, None),
        ]
        .map(|event| event.unwrap().to_string());
        let columns = columns_json(&keyed).to_string();
        let expected = [
            r#"{"after":{"a":"값 \"q\" \\ \n","b":null,"id":5},"before":{"a":"값 \"q\" \\ \n","b":"x","id":5},"key":null,"op":"UPDATE","v":2}"#,
            r#"{"after":null,"before":{"a":"값 \"q\" \\ \n","b":"x","id":5},"key":null,"op":"DELETE","v":2}"#,
            r#"{"after":{"a":"1.50","b":"NaN","id":9223372036854775807},"before":null,"key":null,"op":"INSERT","v":2}"#,
            r#"{"after":{"b":null,"id":5},"before":null,"key":{"id":5},"op":"UPDATE","unchanged":["a"],"v":2}"#,
            r#"{"after":{"b":null,"id":5},"before":null,"key":{"id":4},"op":"UPDATE","unchanged":["a"],"v":2}"#,
            r#"{"after":null,"before":null,"key":{"id":4},"op":"DELETE","v":2}"#,
            r#"{"after":{"a":"값 \"q\" \\ \n","b":"x","id":5},"before":null,"key":{"id":5},"op":"INSERT","v":2}"#,
            r#"{"after":null,"before":null,"cascade":false,"key":null,"op":"TRUNCATE","restart_identity":true,"v":2}"#,
        ];
        assert_eq!(got, expected);
        assert_eq!(
            columns,
            r#"[{"key":true,"name":"id","type":"int8","type_mod":-1,"type_oid":20},{"key":false,"name":"a","type":"text","type_mod":-1,"type_oid":25},{"key":false,"name":"b","type":"text","type_mod":-1,"type_oid":25}]"#
        );
    }

    #[test]
    fn truncate_carries_its_options_and_no_row() {
        let rel = relation("orders", b'f');
        let op = Op::Truncate {
            cascade: true,
            restart_identity: false,
        };
        assert_eq!(
            to_json(&rel, op, &Old::None, None).unwrap(),
            json!({"v":2,"op":"TRUNCATE","key":null,"before":null,"after":null,
                   "cascade":true,"restart_identity":false})
        );
    }

    /// Format 2 with three more values of `op` (notes/v0.7-spec.md 3.6).
    #[test]
    fn the_events_of_a_snapshot() {
        let keyed = relation("items", b'd');
        let whole = vec![Cell::Int(5), text("a"), Cell::Null];
        let got = [
            to_json(&keyed, Op::SnapshotBegin, &Old::None, None),
            to_json(&keyed, Op::Read, &Old::None, Some(&whole)),
            to_json(&keyed, Op::SnapshotEnd, &Old::None, None),
        ]
        .map(|event| event.unwrap().to_string());
        let expected = [
            r#"{"after":null,"before":null,"key":null,"op":"SNAPSHOT_BEGIN","v":2}"#,
            r#"{"after":{"a":"a","b":null,"id":5},"before":null,"key":{"id":5},"op":"READ","v":2}"#,
            r#"{"after":null,"before":null,"key":null,"op":"SNAPSHOT_END","v":2}"#,
        ];
        assert_eq!(got, expected);
        // A row that was read is whole and has no row before it; a marker has no row.
        let gap = vec![Cell::Int(5), Cell::Unchanged, Cell::Null];
        assert!(to_json(&keyed, Op::Read, &Old::None, Some(&gap)).is_err());
        assert!(to_json(&keyed, Op::Read, &Old::None, None).is_err());
        assert!(to_json(&keyed, Op::Read, &Old::Key(whole.clone()), Some(&whole)).is_err());
        assert!(to_json(&keyed, Op::SnapshotBegin, &Old::None, Some(&whole)).is_err());
        assert!(to_json(&keyed, Op::SnapshotEnd, &Old::Key(whole), None).is_err());

        // In a record: no transaction, and an index beyond what a transaction can hold.
        let encoder = JsonEncoder {
            options: Options {
                source: true,
                int8_as_text: false,
            },
            ..JsonEncoder::default()
        };
        let mut event = row(relation("items", b'd'), Op::Read, Old::None, None);
        event.new = Some(vec![Cell::Int(5), text("a"), Cell::Null]);
        event.tx = None;
        event.index = cdc_core::SNAPSHOT_INDEX + 7;
        let record = one(&encoder, &event, 2);
        assert_eq!(record.key.as_deref(), Some(&br#"{"id":5}"#[..]));
        assert_eq!(
            String::from_utf8(record.value.unwrap()).unwrap(),
            r#"{"after":{"a":"a","b":null,"id":5},"before":null,"key":{"id":5},"op":"READ","source":{"commit_time":null,"index":4294967303,"lsn":"1/ACB110","oid":1,"schema":"public","schema_version":2,"table":"items","xid":null},"v":2}"#
        );
    }

    #[test]
    fn refuses_what_cannot_be_an_event() {
        let rel = relation("orders", b'f');
        let row = vec![Cell::Int(1), text("a"), Cell::Null];
        assert!(to_json(&rel, Op::Insert, &Old::None, None).is_err());
        assert!(to_json(&rel, Op::Delete, &Old::None, None).is_err());
        assert!(to_json(&rel, Op::Delete, &Old::Full(row.clone()), Some(&row)).is_err());
        // A row that is not as long as the table is wide.
        assert!(to_json(&rel, Op::Insert, &Old::None, Some(&vec![Cell::Int(1)])).is_err());
        // An old row with a value that was not delivered.
        let gap = vec![Cell::Int(1), Cell::Unchanged, Cell::Null];
        assert!(to_json(&rel, Op::Delete, &Old::Full(gap), None).is_err());
        // A key that was not delivered.
        let items = relation("items", b'd');
        let no_key = vec![Cell::Unchanged, text("a"), Cell::Null];
        assert!(to_json(&items, Op::Update, &Old::None, Some(&no_key)).is_err());
    }

    #[test]
    fn a_schema_version_is_what_the_server_sent() {
        let rel = relation("orders", b'f');
        let stored = columns_json(&rel);
        assert_eq!(
            stored[0],
            json!({"name":"id","type":"int8","type_oid":20,"type_mod":-1,"key":true})
        );
        let read = relation_from(1, "public", "orders", b'f', &stored).unwrap();
        assert_eq!(read, rel);
        assert!(same_schema(&read, &rel));

        // A corrected type name is not another version; everything the server sent is.
        let mut renamed = relation("orders", b'f');
        renamed.columns[0].type_name = "bigint".into();
        assert!(same_schema(&renamed, &rel));
        let changes: [fn(&mut Relation); 8] = [
            |r| r.schema = "other".into(),
            |r| r.name = "orders2".into(),
            |r| r.identity = b'd',
            |r| r.columns[1].name = "c".into(),
            |r| r.columns[1].type_oid = 1043,
            |r| r.columns[1].type_mod = 14,
            |r| r.columns[1].is_key = false,
            |r| {
                r.columns.pop();
            },
        ];
        for change in changes {
            let mut other = relation("orders", b'f');
            change(&mut other);
            assert!(!same_schema(&other, &rel));
        }
        assert!(relation_from(1, "public", "orders", b'f', &json!({})).is_err());
        assert!(relation_from(1, "public", "orders", b'f', &json!([{"name":"x"}])).is_err());
    }

    #[test]
    fn a_commit_time_is_written_as_utc() {
        let cases: [(i64, &str); 5] = [
            (0, "1970-01-01T00:00:00.000000Z"),
            (951782400000000, "2000-02-29T00:00:00.000000Z"),
            (1766207674975000, "2025-12-20T05:14:34.975000Z"),
            (-1, "1969-12-31T23:59:59.999999Z"),
            (4102444799999999, "2099-12-31T23:59:59.999999Z"),
        ];
        for (micros, text) in cases {
            assert_eq!(timestamp(micros), text);
        }
    }

    fn row(relation: Relation, op: Op, old: Old, new: Option<Tuple>) -> RowEvent {
        RowEvent {
            position: (1 << 32) | 0x00AC_B110,
            index: 3,
            lsn: 0,
            tx: Some(TxInfo {
                xid: 2105,
                commit_time: 1766207674975000,
            }),
            relation: Arc::new(relation),
            op,
            old,
            new,
        }
    }

    #[test]
    fn a_record_has_the_identity_as_its_key_and_says_where_it_comes_from() {
        let encoder = JsonEncoder {
            options: Options {
                source: true,
                int8_as_text: false,
            },
            ..JsonEncoder::default()
        };
        let new = vec![Cell::Int(5), text("a"), Cell::Null];
        let moved = vec![Cell::Int(4), Cell::Null, Cell::Null];
        let event = row(
            relation("items", b'd'),
            Op::Update,
            Old::Key(moved),
            Some(new.clone()),
        );
        let record = one(&encoder, &event, 7);
        // The key the row had, not the one it has now.
        assert_eq!(record.key.as_deref(), Some(&br#"{"id":4}"#[..]));
        assert_eq!(
            String::from_utf8(record.value.unwrap()).unwrap(),
            r#"{"after":{"a":"a","b":null,"id":5},"before":null,"key":{"id":4},"op":"UPDATE","source":{"commit_time":"2025-12-20T05:14:34.975000Z","index":3,"lsn":"1/ACB110","oid":1,"schema":"public","schema_version":7,"table":"items","xid":2105},"v":2}"#
        );
        // Without `source` the value is what the PostgreSQL sink stores.
        let plain = one(&JsonEncoder::default(), &event, 7);
        assert_eq!(
            String::from_utf8(plain.value.unwrap()).unwrap(),
            to_json(&event.relation, event.op, &event.old, event.new.as_ref())
                .unwrap()
                .to_string()
        );
        // No columns to name a row by: no key.
        let full = row(relation("orders", b'f'), Op::Insert, Old::None, Some(new));
        assert_eq!(one(&encoder, &full, 1).key, None);
        let truncate = Op::Truncate {
            cascade: false,
            restart_identity: false,
        };
        let emptied = row(relation("items", b'd'), truncate, Old::None, None);
        assert_eq!(one(&encoder, &emptied, 1).key, None);
        // A row that was not read from the stream has no transaction.
        let mut copied = row(
            relation("items", b'd'),
            Op::Delete,
            Old::Key(vec![Cell::Int(4), Cell::Null, Cell::Null]),
            None,
        );
        copied.tx = None;
        let value: Value =
            serde_json::from_slice(&one(&encoder, &copied, 1).value.unwrap()).unwrap();
        assert_eq!(value["source"]["xid"], Value::Null);
        assert_eq!(value["source"]["commit_time"], Value::Null);
    }

    #[test]
    fn key_columns_are_in_the_order_of_their_names() {
        let column = |name: &str, is_key| Column {
            name: name.into(),
            type_oid: 23,
            type_name: "int4".into(),
            type_mod: -1,
            is_key,
        };
        let table = Relation {
            oid: 9,
            schema: "public".into(),
            name: "lines".into(),
            identity: b'd',
            columns: vec![
                column("line", true),
                column("note", false),
                column("order_id", true),
                column("a", true),
            ],
        };
        let new = vec![Cell::Int(1), Cell::Null, Cell::Int(5), Cell::Int(2)];
        let event = row(table, Op::Insert, Old::None, Some(new));
        let record = one(&JsonEncoder::default(), &event, 1);
        assert_eq!(
            record.key.as_deref(),
            Some(&br#"{"a":2,"line":1,"order_id":5}"#[..])
        );
    }

    #[test]
    fn int8_can_be_written_as_text() {
        let encoder = JsonEncoder {
            options: Options {
                source: false,
                int8_as_text: true,
            },
            ..JsonEncoder::default()
        };
        let mut table = relation("items", b'd');
        // `a` becomes an int4: only int8 is written as text.
        table.columns[1].type_oid = 23;
        let new = vec![Cell::Int(i64::MAX), Cell::Int(7), Cell::Null];
        let event = row(table, Op::Insert, Old::None, Some(new));
        let record = one(&encoder, &event, 1);
        assert_eq!(
            record.key.as_deref(),
            Some(&br#"{"id":"9223372036854775807"}"#[..])
        );
        assert_eq!(
            String::from_utf8(record.value.unwrap()).unwrap(),
            r#"{"after":{"a":7,"b":null,"id":"9223372036854775807"},"before":null,"key":{"id":"9223372036854775807"},"op":"INSERT","v":2}"#
        );
    }

    #[test]
    fn a_schema_version_is_a_record_that_can_be_read_back() {
        let version = NewVersion {
            relation: Arc::new(relation("items", b'd')),
            number: 3,
            first: (1 << 32) | 0x00AC_B110,
        };
        let encoder = JsonEncoder::default();
        let record = encoder.schema(&version).unwrap();
        assert_eq!(
            record.key.as_deref(),
            Some(&br#"{"oid":1,"version":3}"#[..])
        );
        assert_eq!(
            String::from_utf8(record.value.clone().unwrap()).unwrap(),
            r#"{"columns":[{"key":true,"name":"id","type":"int8","type_mod":-1,"type_oid":20},{"key":false,"name":"a","type":"text","type_mod":-1,"type_oid":25},{"key":false,"name":"b","type":"text","type_mod":-1,"type_oid":25}],"first_commit_lsn":"1/ACB110","oid":1,"replica_identity":"d","schema":"public","table":"items","version":3}"#
        );
        let (relation, number) = encoder.schema_from(&record.value.unwrap()).unwrap();
        assert_eq!(number, 3);
        assert_eq!(relation, *version.relation);
        assert!(encoder.schema_from(b"{}").is_err());
        assert!(encoder.schema_from(b"not json").is_err());
    }

    #[test]
    fn a_delete_with_a_key_is_followed_by_a_tombstone_if_asked_for() {
        let old = || Old::Key(vec![Cell::Int(4), Cell::Null, Cell::Null]);
        let delete = row(relation("items", b'd'), Op::Delete, old(), None);
        let plain = one(&JsonEncoder::default(), &delete, 1);
        let encoder = JsonEncoder {
            tombstones: true,
            ..JsonEncoder::default()
        };
        let records = encoder.encode(&delete, 1).unwrap();
        // The event is the same with and without; what follows has its key and no value.
        assert_eq!(records.len(), 2);
        assert_eq!(records[0], plain);
        assert_eq!(records[1].key, plain.key);
        assert_eq!(records[1].value, None);
        // Nothing to forget without a key, and no other operation ends a row.
        let whole = vec![Cell::Int(4), text("a"), Cell::Null];
        let full = Old::Full(whole.clone());
        one(
            &encoder,
            &row(relation("orders", b'f'), Op::Delete, full, None),
            1,
        );
        let update = row(relation("items", b'd'), Op::Update, old(), Some(whole));
        one(&encoder, &update, 1);
    }

    #[test]
    fn a_table_without_a_key_of_its_own_gets_the_one_that_was_chosen() {
        let mut keys = Keys::default();
        assert!(keys.insert("public", "orders", vec!["id".into()]));
        assert!(!keys.insert("public", "orders", vec!["a".into()]));
        assert!(keys.insert("public", "items", vec!["a".into()]));
        assert!(keys.insert("public", "gone", vec!["no".into()]));
        let encoder = JsonEncoder {
            tombstones: true,
            keys,
            ..JsonEncoder::default()
        };
        let before = vec![Cell::Int(4), text("a"), Cell::Null];
        let after = vec![Cell::Int(5), Cell::Unchanged, Cell::Null];
        let full = |op, new| {
            let old = Old::Full(before.clone());
            row(relation("orders", b'f'), op, old, new)
        };
        let update = full(Op::Update, Some(after));
        let record = one(&encoder, &update, 1);
        // The key the row had; the event itself is as without the setting.
        assert_eq!(record.key.as_deref(), Some(&br#"{"id":4}"#[..]));
        assert_eq!(record.value, one(&JsonEncoder::default(), &update, 1).value);
        let deleted = encoder.encode(&full(Op::Delete, None), 1).unwrap();
        assert_eq!(deleted.len(), 2);
        assert_eq!(deleted[1].key.as_deref(), Some(&br#"{"id":4}"#[..]));
        // Where the identity names the key, it is that.
        let keyed = row(
            relation("items", b'd'),
            Op::Insert,
            Old::None,
            Some(before.clone()),
        );
        assert_eq!(
            one(&encoder, &keyed, 1).key.as_deref(),
            Some(&br#"{"id":4}"#[..])
        );
        // Not for what carries no row, and a column that is not there is an error for good.
        let begin = row(relation("orders", b'f'), Op::SnapshotBegin, Old::None, None);
        assert_eq!(one(&encoder, &begin, 1).key, None);
        let gone = row(
            relation("gone", b'n'),
            Op::Insert,
            Old::None,
            Some(before.clone()),
        );
        assert!(!encoder.encode(&gone, 1).unwrap_err().is_transient());
    }
}
