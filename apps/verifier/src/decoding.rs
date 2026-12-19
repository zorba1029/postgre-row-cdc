//! Reads the text the `test_decoding` plugin prints, the reference the pipeline's events are
//! compared with. A parser of its own: the pipeline reads `pgoutput`, a different format
//! through a different plugin, and none of its code is used here.
//!
//! The lines look like this (with the option `include-xids`):
//!
//! ```text
//! BEGIN 742
//! table public.orders: INSERT: id[bigint]:1 customer[text]:'it''s' note[text]:null
//! table public.orders: UPDATE: old-key: id[bigint]:1 ... new-tuple: id[bigint]:1 ...
//! table public.order_items: UPDATE: order_id[bigint]:5 line[integer]:1 memo[text]:unchanged-toast-datum
//! table public.orders: DELETE: id[bigint]:1 customer[text]:'it''s'
//! table public.a, public.b: TRUNCATE: restart_seqs cascade
//! COMMIT 742
//! ```
//!
//! The plugin knows nothing of publications and prints the changes of every table; the old
//! row of an UPDATE or DELETE comes without its NULL columns, and without a word on whether
//! it is the whole row or the key. What the pipeline must have stored for a change follows
//! from the line and from how the table identifies its rows, which the caller reads from the
//! source's catalog ([`Table`]).
//!
//! A value becomes what the stored events have for its type (notes/v0.5-spec.md 3.3):
//! booleans and numbers are JSON values, everything else is the type's text. The table of
//! types here is this program's own, by the names the plugin prints; the pipeline has
//! another one, by the types' numbers.
use anyhow::{bail, ensure, Context, Result};
use serde_json::{json, Map, Number, Value};
use std::collections::HashMap;

/// What the plugin prints for a value stored out of line that an UPDATE did not change.
const UNCHANGED: &str = "unchanged-toast-datum";

/// How a published table identifies its rows.
#[derive(Debug, Clone, PartialEq)]
pub struct Table {
    /// `pg_class.relreplident`: `d` primary key, `i` an index, `f` the whole row, `n` nothing.
    pub identity: char,
    /// The columns of the key or index; empty for `f` and `n`.
    pub key: Vec<String>,
}

/// What the lines are read with.
#[derive(Debug, Default)]
pub struct Catalog {
    /// The published tables, by their name as the plugin prints it (`public.orders`).
    pub tables: HashMap<String, Table>,
    /// A domain's name as the plugin prints it, to the name of the type under it.
    pub domains: HashMap<String, String>,
    /// For a table whose identity was changed while the reference was taken: the name and
    /// the identity it had at a change, by the transaction and the place of the change in
    /// it (from 1). The catalog has the identity of now only.
    pub then: HashMap<(u32, i32), (String, Table)>,
}

/// A change as the pipeline must have stored it.
#[derive(Debug, PartialEq)]
pub struct Change {
    pub table: String,
    pub op: String,
    pub key: Option<Value>,
    /// Without the columns that are NULL: the plugin leaves them out.
    pub before: Option<Value>,
    pub after: Option<Value>,
    /// Columns of the new row that were not delivered.
    pub unchanged: Option<Value>,
    /// The options of a TRUNCATE.
    pub flags: Option<Value>,
}

#[derive(Debug, PartialEq)]
pub enum Line {
    Begin(u32),
    Commit(u32),
    /// Changes of published tables: one, or one for each table of a TRUNCATE.
    Changes(Vec<Change>),
    /// A change of a table that is not published, or a line that carries no change.
    Other,
}

#[derive(Debug, PartialEq)]
enum Cell {
    Null,
    Unchanged,
    Value(Value),
}

/// The value of a type as an event carries it. `data_type` is the name the plugin prints,
/// which is the one `format_type` gives; a domain has been replaced by the type under it.
fn typed(text: &str, data_type: &str) -> Result<Value> {
    Ok(match data_type {
        "boolean" => match text {
            "true" | "t" => Value::Bool(true),
            "false" | "f" => Value::Bool(false),
            _ => bail!("not a boolean: {text}"),
        },
        "smallint" | "integer" | "bigint" | "oid" => {
            let number: i64 = text
                .parse()
                .with_context(|| format!("not an integer: {text}"))?;
            Value::Number(number.into())
        }
        "real" | "double precision" => {
            // What no JSON number says, and what a number in jsonb does not keep (the sign
            // of zero), is carried as text.
            let number: f64 = match text {
                "NaN" | "Infinity" | "-Infinity" => return Ok(Value::String(text.into())),
                _ => text
                    .parse()
                    .with_context(|| format!("not a number: {text}"))?,
            };
            if number == 0.0 && number.is_sign_negative() {
                Value::String(text.into())
            } else {
                Value::Number(Number::from_f64(number).context("not a finite number")?)
            }
        }
        _ => Value::String(text.into()),
    })
}

/// A name as the plugin prints it: quoted like an SQL identifier when it has to be.
fn name(input: &str) -> Result<(String, &str)> {
    let Some(quoted) = input.strip_prefix('"') else {
        let end = input.find('[').context("column without a type")?;
        return Ok((input[..end].to_string(), &input[end..]));
    };
    let mut out = String::new();
    let mut chars = quoted.char_indices();
    while let Some((at, c)) = chars.next() {
        if c != '"' {
            out.push(c);
        } else if quoted[at + 1..].starts_with('"') {
            out.push('"');
            chars.next();
        } else {
            return Ok((out, &quoted[at + 1..]));
        }
    }
    bail!("quoted name without an end")
}

/// The value after `name[type]:`. Quoted values double the quote; numbers, `null` and the
/// unchanged marker are not quoted, so the text `'null'` is not mistaken for NULL.
fn value<'a>(input: &'a str, data_type: &str) -> Result<(Cell, &'a str)> {
    let Some(quoted) = input.strip_prefix('\'') else {
        let end = input.find(' ').unwrap_or(input.len());
        let cell = match &input[..end] {
            "null" => Cell::Null,
            UNCHANGED => Cell::Unchanged,
            // The plugin spells booleans out; every other output is the type's own text.
            text => Cell::Value(typed(text, data_type)?),
        };
        return Ok((cell, &input[end..]));
    };
    let mut out = String::new();
    let mut chars = quoted.char_indices();
    while let Some((at, c)) = chars.next() {
        if c != '\'' {
            out.push(c);
        } else if quoted[at + 1..].starts_with('\'') {
            out.push('\'');
            chars.next();
        } else {
            return Ok((Cell::Value(typed(&out, data_type)?), &quoted[at + 1..]));
        }
    }
    bail!("quoted value without an end")
}

/// Columns up to the end of the line or to `new-tuple:`.
fn tuple<'a>(mut input: &'a str, catalog: &Catalog) -> Result<(Vec<(String, Cell)>, &'a str)> {
    let mut cells = vec![];
    loop {
        input = input.trim_start_matches(' ');
        if input.is_empty() || input.starts_with("new-tuple:") {
            return Ok((cells, input));
        }
        let (column, rest) = name(input)?;
        let rest = rest.strip_prefix('[').context("column without a type")?;
        // A type may contain brackets itself (`integer[]`); `]:` ends it.
        let end = rest.find("]:").context("type without an end")?;
        let data_type = &rest[..end];
        let data_type = catalog
            .domains
            .get(data_type)
            .map_or(data_type, String::as_str);
        let (cell, rest) = value(&rest[end + 2..], data_type)?;
        cells.push((column, cell));
        input = rest;
    }
}

fn xid(text: &str) -> Result<u32> {
    // `COMMIT 742 (at 2026-...)` with the option include-timestamp.
    let number = text.split(' ').next().unwrap_or(text);
    number
        .parse()
        .with_context(|| format!("transaction id {text:?}"))
}

/// The length of one part of a table's name: as it is, or quoted like an SQL identifier.
fn identifier(input: &str) -> Result<usize> {
    if !input.starts_with('"') {
        let end = input
            .find(|c: char| !(c.is_alphanumeric() || c == '_' || c == '$'))
            .unwrap_or(input.len());
        ensure!(end > 0, "no name at {input:.40}");
        return Ok(end);
    }
    let mut chars = input.char_indices().skip(1);
    while let Some((at, c)) = chars.next() {
        if c == '"' {
            if input[at + 1..].starts_with('"') {
                chars.next();
            } else {
                return Ok(at + 1);
            }
        }
    }
    bail!("quoted name without an end")
}

/// The tables a line is about (more than one for a TRUNCATE), as printed, and what follows
/// `: `.
fn tables(mut input: &str) -> Result<(Vec<&str>, &str)> {
    let mut names = vec![];
    loop {
        let schema = identifier(input)?;
        ensure!(input[schema..].starts_with('.'), "a table without a schema");
        let end = schema + 1 + identifier(&input[schema + 1..])?;
        names.push(&input[..end]);
        input = &input[end..];
        if let Some(rest) = input.strip_prefix(", ") {
            input = rest;
        } else {
            let rest = input
                .strip_prefix(": ")
                .context("no change after the table")?;
            return Ok((names, rest));
        }
    }
}

/// The change of one row as the pipeline must have stored it (notes/v0.5-spec.md 3.5).
/// `old` is what the plugin printed of the row before the change, `new` the row after it.
fn row(
    name: &str,
    table: &Table,
    op: &str,
    old: Option<Vec<(String, Cell)>>,
    new: Option<Vec<(String, Cell)>>,
) -> Result<Change> {
    let mut old_values = Map::new();
    for (column, cell) in old.iter().flatten() {
        match cell {
            Cell::Value(value) => old_values.insert(column.clone(), value.clone()),
            Cell::Null => None,
            Cell::Unchanged => bail!("an old row with a value that was not delivered"),
        };
    }
    let full = table.identity == 'f';
    let mut unchanged = vec![];
    let after = new.map(|cells| {
        let mut out = Map::new();
        for (column, cell) in cells {
            let value = match cell {
                Cell::Null => Some(Value::Null),
                Cell::Value(value) => Some(value),
                // The whole old row has the value; a key has not, and then the event says
                // that the column was not delivered.
                Cell::Unchanged if full => {
                    Some(old_values.get(&column).cloned().unwrap_or(Value::Null))
                }
                Cell::Unchanged => None,
            };
            match value {
                Some(value) => {
                    out.insert(column, value);
                }
                None => unchanged.push(Value::String(column)),
            }
        }
        Value::Object(out)
    });
    // The key is that of the row before the change. The server sends it when the change
    // touched it; otherwise the new row has the same one.
    let key = if matches!(table.identity, 'd' | 'i') && !table.key.is_empty() {
        let from = match (&old, &after) {
            (Some(_), _) => &old_values,
            (None, Some(Value::Object(new))) => new,
            _ => bail!("a change without a row"),
        };
        let mut out = Map::new();
        for column in &table.key {
            let value = from
                .get(column)
                .with_context(|| format!("no key column {column} in the row"))?;
            out.insert(column.clone(), value.clone());
        }
        Some(Value::Object(out))
    } else {
        None
    };
    Ok(Change {
        table: name.to_string(),
        op: op.to_string(),
        key,
        before: (full && old.is_some()).then_some(Value::Object(old_values)),
        after,
        unchanged: (!unchanged.is_empty()).then_some(Value::Array(unchanged)),
        flags: None,
    })
}

/// A change that has no row.
fn bare(name: &str, op: &str, flags: Option<Value>) -> Change {
    Change {
        table: name.to_string(),
        op: op.to_string(),
        key: None,
        before: None,
        after: None,
        unchanged: None,
        flags,
    }
}

/// One line of the plugin's output, read with the catalog as it is now.
#[cfg(test)]
pub fn line(data: &str, catalog: &Catalog) -> Result<Line> {
    line_at(data, catalog, None)
}

/// One line of the plugin's output. `at`: the transaction of the line and the place its
/// change has among the changes of published tables in it.
pub fn line_at(data: &str, catalog: &Catalog, at: Option<(u32, i32)>) -> Result<Line> {
    if let Some(rest) = data.strip_prefix("BEGIN ") {
        return Ok(Line::Begin(xid(rest)?));
    }
    if let Some(rest) = data.strip_prefix("COMMIT ") {
        return Ok(Line::Commit(xid(rest)?));
    }
    let Some(rest) = data.strip_prefix("table ") else {
        return Ok(Line::Other);
    };
    let (names, change) = tables(rest)?;
    let (op, rest) = change.split_once(':').context("change without a kind")?;
    if op == "TRUNCATE" {
        // One event for each published table, in the order of the line.
        let words: Vec<&str> = rest.split_whitespace().collect();
        ensure!(
            words
                .iter()
                .all(|w| matches!(*w, "restart_seqs" | "cascade" | "(no-flags)")),
            "unknown option of TRUNCATE: {rest}"
        );
        let flags = json!({"cascade": words.contains(&"cascade"),
                           "restart_identity": words.contains(&"restart_seqs")});
        let changes: Vec<Change> = names
            .iter()
            .filter(|name| catalog.tables.contains_key(**name))
            .map(|name| bare(name, op, Some(flags.clone())))
            .collect();
        return Ok(if changes.is_empty() {
            Line::Other
        } else {
            Line::Changes(changes)
        });
    }
    let [name] = names[..] else {
        bail!("{op} of more than one table")
    };
    let Some(table) = catalog.tables.get(name) else {
        return Ok(Line::Other);
    };
    // How the table identified its rows when this change was made, if that is known and
    // may differ from now.
    let table = match at.and_then(|at| catalog.then.get(&at)) {
        Some((then, table)) if then == name => table,
        _ => table,
    };
    let change = match op {
        "INSERT" => row(name, table, op, None, Some(tuple(rest, catalog)?.0))?,
        "DELETE" => {
            ensure!(
                !rest.contains("(no-tuple-data)"),
                "a DELETE without the old row or its key"
            );
            row(name, table, op, Some(tuple(rest, catalog)?.0), None)?
        }
        "UPDATE" => match rest.trim_start_matches(' ').strip_prefix("old-key:") {
            Some(old) => {
                let (old, rest) = tuple(old, catalog)?;
                let new = rest.strip_prefix("new-tuple:").context("no new-tuple")?;
                row(name, table, op, Some(old), Some(tuple(new, catalog)?.0))?
            }
            // The identity did not change, so the server sent no old row.
            None => {
                ensure!(
                    table.identity != 'f',
                    "an UPDATE without the old row in a table with replica identity FULL"
                );
                row(name, table, op, None, Some(tuple(rest, catalog)?.0))?
            }
        },
        // Whatever else: kept by name, so that it shows as a difference.
        _ => bare(name, op, None),
    };
    Ok(Line::Changes(vec![change]))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn catalog() -> Catalog {
        let table = |identity: char, key: &[&str]| Table {
            identity,
            key: key.iter().map(|k| (*k).to_string()).collect(),
        };
        Catalog {
            tables: HashMap::from([
                ("public.orders".to_string(), table('f', &[])),
                (
                    "public.order_items".to_string(),
                    table('d', &["order_id", "line"]),
                ),
                ("public.accounts".to_string(), table('i', &["code"])),
                ("public.log".to_string(), table('n', &[])),
                (r#""Odd"."a, b: c""#.to_string(), table('d', &["id"])),
            ]),
            domains: HashMap::from([
                ("cents".to_string(), "bigint".to_string()),
                ("flag".to_string(), "boolean".to_string()),
            ]),
            then: HashMap::new(),
        }
    }

    fn change(data: &str) -> Change {
        match line(data, &catalog()).unwrap() {
            Line::Changes(mut changes) if changes.len() == 1 => changes.remove(0),
            other => panic!("{other:?}"),
        }
    }

    fn failed(data: &str) -> bool {
        line(data, &catalog()).is_err()
    }

    #[test]
    fn transaction_lines_and_tables_that_are_not_published() {
        let catalog = catalog();
        assert_eq!(line("BEGIN 742", &catalog).unwrap(), Line::Begin(742));
        assert_eq!(line("COMMIT 742", &catalog).unwrap(), Line::Commit(742));
        assert_eq!(
            line("COMMIT 742 (at 2026-12-19 10:00:00+00)", &catalog).unwrap(),
            Line::Commit(742)
        );
        // Not read any further: a row of a table that is not compared may be anything.
        for other in [
            "table public.load_other: INSERT: x[integer]:1",
            "table public.orders_old: INSERT: x[integer]:1",
            "table other.orders: DELETE: (no-tuple-data)",
            "table public.load_other, other.orders: TRUNCATE: (no-flags)",
        ] {
            assert_eq!(line(other, &catalog).unwrap(), Line::Other, "{other}");
        }
    }

    #[test]
    fn insert_with_quotes_null_and_the_word_null() {
        let c = change(
            "table public.orders: INSERT: id[bigint]:7 customer[text]:'it''s a ''test''' \
             total_cents[bigint]:0 status[text]:'null' note[text]:null origin[text]:''",
        );
        assert_eq!(
            (c.op.as_str(), c.key, c.before, c.unchanged),
            ("INSERT", None, None, None)
        );
        assert_eq!(
            c.after.unwrap(),
            json!({"id":7,"customer":"it's a 'test'","total_cents":0,"status":"null",
                   "note":null,"origin":""})
        );
    }

    #[test]
    fn values_with_spaces_brackets_and_the_separator() {
        let c = change(
            "table public.orders: INSERT: note[text]:'a b]: c[text]:''x'' new-tuple: d' \
             tags[integer[]]:'{1,2}' at[timestamp with time zone]:'2026-12-19 10:00:00+00' \
             \"odd \"\"name\"\"[\"[character varying]:'v' ok[boolean]:true",
        );
        assert_eq!(
            c.after.unwrap(),
            json!({"note":"a b]: c[text]:'x' new-tuple: d","tags":"{1,2}",
                   "at":"2026-12-19 10:00:00+00","odd \"name\"[":"v","ok":true})
        );
        // A table whose name has everything in it that separates the parts of a line.
        let c = change(r#"table "Odd"."a, b: c": INSERT: id[integer]:1"#);
        assert_eq!(
            (c.table.as_str(), c.key),
            (r#""Odd"."a, b: c""#, Some(json!({"id":1})))
        );
    }

    #[test]
    fn the_whole_old_row_fills_in_what_was_not_delivered() {
        let c = change(
            "table public.orders: UPDATE: old-key: id[bigint]:1 note[text]:'long' status[text]:'a' \
             new-tuple: id[bigint]:1 note[text]:unchanged-toast-datum status[text]:'b' gone[text]:null",
        );
        assert_eq!((c.op.as_str(), c.key, c.unchanged), ("UPDATE", None, None));
        assert_eq!(
            c.before.unwrap(),
            json!({"id":1,"note":"long","status":"a"})
        );
        assert_eq!(
            c.after.unwrap(),
            json!({"id":1,"note":"long","status":"b","gone":null})
        );
        let c = change("table public.orders: DELETE: id[bigint]:1 note[text]:null");
        assert_eq!((c.op.as_str(), c.key, c.after), ("DELETE", None, None));
        assert_eq!(c.before.unwrap(), json!({"id":1}));
    }

    #[test]
    fn a_key_is_that_of_the_row_before_the_change() {
        // No old row: the key did not change and is in the new row.
        let c = change(
            "table public.order_items: UPDATE: order_id[bigint]:5 line[integer]:1 sku[text]:'A' \
             memo[text]:unchanged-toast-datum",
        );
        assert_eq!(c.key.unwrap(), json!({"order_id":5,"line":1}));
        assert_eq!(c.before, None);
        assert_eq!(c.after.unwrap(), json!({"order_id":5,"line":1,"sku":"A"}));
        assert_eq!(c.unchanged.unwrap(), json!(["memo"]));
        // The key changed: the old one is sent, and only that.
        let c = change(
            "table public.order_items: UPDATE: old-key: order_id[bigint]:5 line[integer]:1 \
             new-tuple: order_id[bigint]:5 line[integer]:2 sku[text]:'A' memo[text]:null",
        );
        assert_eq!(c.key.unwrap(), json!({"order_id":5,"line":1}));
        assert_eq!((c.before, c.unchanged), (None, None));
        assert_eq!(
            c.after.unwrap(),
            json!({"order_id":5,"line":2,"sku":"A","memo":null})
        );
        let c = change("table public.accounts: DELETE: code[text]:'k1'");
        assert_eq!(
            (c.key, c.before, c.after),
            (Some(json!({"code":"k1"})), None, None)
        );
        let c = change(
            "table public.accounts: INSERT: code[text]:'k1' origin[text]:null balance[bigint]:3",
        );
        assert_eq!(c.key.unwrap(), json!({"code":"k1"}));
        // A table that identifies no row takes INSERT only.
        let c = change("table public.log: INSERT: v[integer]:1");
        assert_eq!(
            (c.key, c.before, c.after),
            (None, None, Some(json!({"v":1})))
        );
    }

    /// A table whose identity was the whole row at one change and is its key now.
    #[test]
    fn a_change_is_read_with_the_identity_the_table_had_then() {
        let mut catalog = catalog();
        let name = catalog
            .tables
            .iter()
            .find(|(_, t)| t.identity == 'd' && t.key.len() == 1)
            .map(|(name, t)| (name.clone(), t.key[0].clone()));
        let (name, key) = name.expect("a table with a key of one column");
        let full = Table {
            identity: 'f',
            key: vec![],
        };
        catalog.then.insert((7, 2), (name.clone(), full));
        let data =
            format!("table {name}: UPDATE: old-key: {key}[bigint]:1 new-tuple: {key}[bigint]:1");
        let read = |at| match line_at(&data, &catalog, at).unwrap() {
            Line::Changes(mut changes) => changes.remove(0),
            other => panic!("{other:?}"),
        };
        // Then: the old row, and no key.
        let then = read(Some((7, 2)));
        assert_eq!(
            (then.key, then.before),
            (None, Some(json!({key.clone(): 1})))
        );
        // At another change, and without a place: as the catalog says now.
        for at in [Some((7, 3)), None] {
            let now = read(at);
            assert_eq!((now.key, now.before), (Some(json!({key.clone(): 1})), None));
        }
    }

    #[test]
    fn truncate_is_one_change_for_each_published_table() {
        let changes = match line(
            "table public.accounts, public.load_other, public.orders: TRUNCATE: restart_seqs cascade",
            &catalog(),
        )
        .unwrap()
        {
            Line::Changes(changes) => changes,
            other => panic!("{other:?}"),
        };
        let seen: Vec<_> = changes
            .iter()
            .map(|c| (c.table.as_str(), c.op.as_str()))
            .collect();
        assert_eq!(
            seen,
            [
                ("public.accounts", "TRUNCATE"),
                ("public.orders", "TRUNCATE")
            ]
        );
        assert_eq!(
            changes[0].flags,
            Some(json!({"cascade":true,"restart_identity":true}))
        );
        let c = change("table public.orders: TRUNCATE: (no-flags)");
        assert_eq!(
            c.flags,
            Some(json!({"cascade":false,"restart_identity":false}))
        );
        assert_eq!((c.key, c.before, c.after), (None, None, None));
        assert!(failed("table public.orders: TRUNCATE: sideways"));
    }

    #[test]
    fn values_are_what_an_event_carries_for_their_type() {
        let c = change(
            "table public.orders: INSERT: a[smallint]:-32768 b[integer]:2147483647 \
             c[bigint]:-9223372036854775808 d[oid]:4294967295 e[boolean]:false \
             f[double precision]:5e-324 g[double precision]:1e+308 h[real]:0.1 \
             i[double precision]:NaN j[real]:-Infinity k[double precision]:-0 \
             l[numeric]:1.50 m[numeric]:NaN n[jsonb]:'null' o[json]:'{\"a\": 1,  \"a\": 2}' \
             p[bigint[]]:'{1,2}' q[character varying]:'12' r[text]:'true' s[bytea]:'\\x00ff' \
             t[cents]:'5' u[flag]:'t' v[mood]:'ok'",
        );
        assert_eq!(
            c.after.unwrap().to_string(),
            r#"{"a":-32768,"b":2147483647,"c":-9223372036854775808,"d":4294967295,"e":false,"#
                .to_owned()
                + r#""f":5e-324,"g":1e+308,"h":0.1,"i":"NaN","j":"-Infinity","k":"-0","#
                + r#""l":"1.50","m":"NaN","n":"null","o":"{\"a\": 1,  \"a\": 2}","#
                + r#""p":"{1,2}","q":"12","r":"true","s":"\\x00ff","t":5,"u":true,"v":"ok"}"#
        );
        // A text that does not fit its type is not passed on as something else.
        assert!(failed("table public.orders: INSERT: a[integer]:x"));
        assert!(failed("table public.orders: INSERT: a[boolean]:1"));
        assert!(failed("table public.orders: INSERT: a[real]:one"));
        assert!(failed("table public.orders: INSERT: a[cents]:'x'"));
    }

    #[test]
    fn what_cannot_be_compared_is_an_error_or_a_difference() {
        assert!(failed("table public.orders: DELETE: (no-tuple-data)"));
        assert!(failed("table public.orders: UPDATE: id[bigint]:1"));
        assert!(failed("table public.orders: INSERT: note[text]:'open"));
        assert!(failed("table public.order_items: UPDATE: line[integer]:1"));
        assert!(failed("table orders: INSERT: id[bigint]:1"));
        let c = change("table public.orders: MESSAGE: whatever");
        assert_eq!((c.op.as_str(), c.before, c.after), ("MESSAGE", None, None));
    }
}
