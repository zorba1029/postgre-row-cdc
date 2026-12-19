//! Turns decoded rows into the stored JSON event. Kept apart from the decoder so that the
//! stored format and the list of supported tables can change without touching the protocol code.
use anyhow::{bail, ensure, Context, Result};
use cdc_core::{Old, Op, Relation, Tuple, Value as Cell};
use serde_json::{json, Map, Value};

/// v0.2 handles one table with full replica identity; anything else stops the consumer.
pub fn ensure_supported(relation: &Relation) -> Result<()> {
    ensure!(
        relation.schema == "public" && relation.name == "orders" && relation.identity == b'f',
        "expected public.orders with FULL identity, got {}.{} (identity {})",
        relation.schema,
        relation.name,
        relation.identity as char
    );
    Ok(())
}

fn row(relation: &Relation, tuple: &Tuple, old: Option<&Tuple>) -> Result<Value> {
    let mut out = Map::new();
    for (i, (column, cell)) in relation.columns.iter().zip(tuple).enumerate() {
        // The server omits an unchanged TOAST value; with FULL identity the old tuple has it.
        let cell = match cell {
            Cell::Unchanged => old
                .and_then(|t| t.get(i))
                .context("missing unchanged TOAST value")?,
            cell => cell,
        };
        let value = match cell {
            Cell::Null => Value::Null,
            Cell::Text(s) => Value::String(s.clone()),
            other => bail!("column {}: {other:?} cannot be stored yet", column.name),
        };
        out.insert(column.name.clone(), value);
    }
    Ok(Value::Object(out))
}

/// `{"op", "table", "before", "after"}` with PostgreSQL text values kept as strings.
pub fn to_json(relation: &Relation, op: Op, old: &Old, new: Option<&Tuple>) -> Result<Value> {
    let name = match op {
        Op::Insert => "INSERT",
        Op::Update => "UPDATE",
        Op::Delete => "DELETE",
        Op::Truncate { .. } => bail!("TRUNCATE cannot be stored yet"),
    };
    let before = old.tuple();
    let old = before.map(|t| row(relation, t, None)).transpose()?;
    let new = new.map(|t| row(relation, t, before)).transpose()?;
    Ok(json!({
        "op": name,
        "table": format!("{}.{}", relation.schema, relation.name),
        "before": old,
        "after": new,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use cdc_core::Column;

    fn text(s: &str) -> Cell {
        Cell::Text(s.into())
    }

    fn relation(schema: &str, name: &str, identity: u8) -> Relation {
        let column = |name: &str| Column {
            name: name.into(),
            type_oid: 25,
            type_name: "text".into(),
            type_mod: -1,
            is_key: false,
        };
        Relation {
            oid: 1,
            schema: schema.into(),
            name: name.into(),
            identity,
            columns: vec![column("a"), column("b")],
        }
    }

    #[test]
    fn update_keeps_v01_format_and_fills_unchanged_toast() {
        let rel = relation("public", "orders", b'f');
        let old = vec![text("값"), text("x")];
        let new = vec![Cell::Unchanged, Cell::Null];
        assert_eq!(
            to_json(&rel, Op::Update, &Old::Full(old), Some(&new)).unwrap(),
            json!({"op":"UPDATE","table":"public.orders","before":{"a":"값","b":"x"},"after":{"a":"값","b":null}})
        );
    }

    #[test]
    fn insert_and_delete_have_null_sides() {
        let rel = relation("public", "orders", b'f');
        let t = vec![text("1"), Cell::Null];
        assert_eq!(
            to_json(&rel, Op::Insert, &Old::None, Some(&t)).unwrap(),
            json!({"op":"INSERT","table":"public.orders","before":null,"after":{"a":"1","b":null}})
        );
        assert_eq!(
            to_json(&rel, Op::Delete, &Old::Full(t.clone()), None).unwrap(),
            json!({"op":"DELETE","table":"public.orders","before":{"a":"1","b":null},"after":null})
        );
    }

    #[test]
    fn rejects_unrecoverable_toast_and_unsupported_relations() {
        let rel = relation("public", "orders", b'f');
        let new = vec![Cell::Unchanged, Cell::Null];
        assert!(to_json(&rel, Op::Update, &Old::None, Some(&new)).is_err());
        assert!(to_json(&rel, Op::Delete, &Old::Full(new.clone()), None).is_err());

        assert!(ensure_supported(&rel).is_ok());
        assert!(ensure_supported(&relation("public", "customers", b'f')).is_err());
        assert!(ensure_supported(&relation("public", "orders", b'd')).is_err());
    }
}
