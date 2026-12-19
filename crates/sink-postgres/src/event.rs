//! How an event and a table's schema are stored (notes/v0.5-spec.md 3.5).
//!
//! An event is version 2: `{"v":2, "op", "key", "before", "after"}` and, when values were
//! not delivered, `"unchanged"`. The table is not named in the event: the row that holds it
//! points to a version of the table's schema.
use anyhow::{bail, ensure, Context, Result};
use cdc_core::{Old, Op, Relation, Tuple, Value as Cell};
use serde_json::{json, Map, Number, Value};

/// The only table this version stores.
pub fn ensure_supported(relation: &Relation) -> Result<()> {
    ensure!(
        relation.schema == "public" && relation.name == "orders",
        "unsupported relation {}.{}",
        relation.schema,
        relation.name
    );
    ensure!(relation.identity == b'f', "REPLICA IDENTITY FULL required");
    Ok(())
}

pub fn op_name(op: Op) -> &'static str {
    match op {
        Op::Insert => "INSERT",
        Op::Update => "UPDATE",
        Op::Delete => "DELETE",
        Op::Truncate { .. } => "TRUNCATE",
    }
}

/// `None`: the value was not delivered.
fn value(cell: &Cell) -> Result<Option<Value>> {
    Ok(Some(match cell {
        Cell::Null => Value::Null,
        Cell::Bool(b) => Value::Bool(*b),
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
fn key(relation: &Relation, old: &Old, new: Option<&Tuple>) -> Result<Value> {
    if !matches!(relation.identity, b'd' | b'i') {
        return Ok(Value::Null);
    }
    // The row before the change if the server sent it; it did not if the identity was not
    // changed, and then the new row has the same key.
    let Some(tuple) = old.tuple().or(new) else {
        return Ok(Value::Null);
    };
    let mut out = Map::new();
    for (column, cell) in relation.columns.iter().zip(tuple_of(relation, tuple)?) {
        if column.is_key {
            let value = value(cell)?
                .with_context(|| format!("key column {} was not delivered", column.name))?;
            out.insert(column.name.clone(), value);
        }
    }
    Ok(Value::Object(out))
}

/// The stored form of an event.
pub fn to_json(relation: &Relation, op: Op, old: &Old, new: Option<&Tuple>) -> Result<Value> {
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
    // The whole row before the change, only when the server sent the whole row.
    let full = match old {
        Old::Full(tuple) => Some(tuple_of(relation, tuple)?),
        Old::None | Old::Key(_) => None,
    };
    let before = match full {
        Some(tuple) => {
            let mut out = Map::new();
            for (column, cell) in relation.columns.iter().zip(tuple) {
                let value = value(cell)?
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
                let known = match value(cell)? {
                    Some(value) => Some(value),
                    None => match full {
                        Some(old) => value(&old[i])?,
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
        Op::Truncate { .. } => bail!("unreachable"),
    }
    let mut event = json!({
        "v": 2,
        "op": op_name(op),
        "key": key(relation, old, new)?,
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

/// Whether two definitions are the same version of a table: what the server sent is equal.
/// The names of types are not compared; for built-in types they come from a table in this
/// program, and correcting that table must not make new versions.
pub fn same_schema(a: &Relation, b: &Relation) -> bool {
    a.oid == b.oid
        && a.schema == b.schema
        && a.name == b.name
        && a.identity == b.identity
        && a.columns.len() == b.columns.len()
        && a.columns.iter().zip(&b.columns).all(|(x, y)| {
            x.name == y.name
                && x.type_oid == y.type_oid
                && x.type_mod == y.type_mod
                && x.is_key == y.is_key
        })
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

#[cfg(test)]
mod tests {
    use super::*;
    use cdc_core::Column;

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

        assert!(ensure_supported(&rel).is_ok());
        assert!(ensure_supported(&relation("customers", b'f')).is_err());
        assert!(ensure_supported(&relation("orders", b'd')).is_err());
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
}
