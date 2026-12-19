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
//! table public.orders: DELETE: id[bigint]:1 customer[text]:'it''s' note[text]:null
//! COMMIT 742
//! ```
//!
//! The old row of an UPDATE or DELETE comes without its NULL columns; the new row and an
//! inserted row have every column.
//!
//! A value becomes what the stored events have for its type (notes/v0.5-spec.md 3.3):
//! booleans and numbers are JSON values, everything else is the type's text. The table of
//! types here is this program's own, by the names the plugin prints; the pipeline has
//! another one, by the types' numbers.
use anyhow::{bail, ensure, Context, Result};
use serde_json::{Map, Number, Value};

/// What the plugin prints for a value stored out of line that an UPDATE did not change.
const UNCHANGED: &str = "unchanged-toast-datum";

#[derive(Debug, PartialEq)]
pub enum Line {
    Begin(u32),
    Commit(u32),
    /// A change of the table asked for. A row is a JSON object of column name to value: the
    /// form the stored events have.
    Change {
        op: String,
        before: Option<Value>,
        after: Option<Value>,
    },
    /// A change of another table, or a line that carries no change.
    Other,
}

#[derive(Debug, PartialEq)]
enum Cell {
    Null,
    Unchanged,
    Value(Value),
}

/// The value of a type as an event carries it. `data_type` is the name the plugin prints,
/// which is the one `format_type` gives.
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
fn tuple(mut input: &str) -> Result<(Vec<(String, Cell)>, &str)> {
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
        let (cell, rest) = value(&rest[end + 2..], &rest[..end])?;
        cells.push((column, cell));
        input = rest;
    }
}

/// An unchanged value is taken from the old row, which has it when the table's replica
/// identity is FULL. The pipeline fills it in the same way; see the limits in the spec.
fn object(cells: Vec<(String, Cell)>, old: Option<&Value>) -> Value {
    let mut out = Map::new();
    for (column, cell) in cells {
        let value = match cell {
            Cell::Null => Value::Null,
            Cell::Value(value) => value,
            Cell::Unchanged => old
                .and_then(|old| old.get(&column))
                .cloned()
                .unwrap_or_else(|| Value::String(UNCHANGED.into())),
        };
        out.insert(column, value);
    }
    Value::Object(out)
}

fn xid(text: &str) -> Result<u32> {
    // `COMMIT 742 (at 2026-...)` with the option include-timestamp.
    let number = text.split(' ').next().unwrap_or(text);
    number
        .parse()
        .with_context(|| format!("transaction id {text:?}"))
}

/// One line of the plugin's output. `table` is the name as the plugin prints it, such as
/// `public.orders`.
pub fn line(data: &str, table: &str) -> Result<Line> {
    if let Some(rest) = data.strip_prefix("BEGIN ") {
        return Ok(Line::Begin(xid(rest)?));
    }
    if let Some(rest) = data.strip_prefix("COMMIT ") {
        return Ok(Line::Commit(xid(rest)?));
    }
    let Some(change) = data
        .strip_prefix("table ")
        .and_then(|rest| rest.strip_prefix(table))
        .and_then(|rest| rest.strip_prefix(": "))
    else {
        return Ok(Line::Other);
    };
    let (op, rest) = change.split_once(':').context("change without a kind")?;
    let change = |before, after| Line::Change {
        op: op.to_string(),
        before,
        after,
    };
    Ok(match op {
        "INSERT" => change(None, Some(object(tuple(rest)?.0, None))),
        "DELETE" => {
            ensure!(
                !rest.contains("(no-tuple-data)"),
                "a DELETE without the old row: the table's replica identity is not FULL"
            );
            change(Some(object(tuple(rest)?.0, None)), None)
        }
        "UPDATE" => {
            let old = rest
                .trim_start_matches(' ')
                .strip_prefix("old-key:")
                .context(
                    "an UPDATE without the old row: the table's replica identity is not FULL",
                )?;
            let (old, rest) = tuple(old)?;
            let new = rest.strip_prefix("new-tuple:").context("no new-tuple")?;
            let before = object(old, None);
            let after = object(tuple(new)?.0, Some(&before));
            change(Some(before), Some(after))
        }
        // TRUNCATE and whatever else: kept by name, so that it shows as a difference.
        _ => change(None, None),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const TABLE: &str = "public.orders";

    fn change(data: &str) -> (String, Option<Value>, Option<Value>) {
        match line(data, TABLE).unwrap() {
            Line::Change { op, before, after } => (op, before, after),
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn transaction_lines() {
        assert_eq!(line("BEGIN 742", TABLE).unwrap(), Line::Begin(742));
        assert_eq!(line("COMMIT 742", TABLE).unwrap(), Line::Commit(742));
        assert_eq!(
            line("COMMIT 742 (at 2026-12-19 10:00:00+00)", TABLE).unwrap(),
            Line::Commit(742)
        );
        assert_eq!(
            line("table public.load_other: INSERT: x[integer]:1", TABLE).unwrap(),
            Line::Other
        );
        // Another table whose name only starts the same.
        assert_eq!(
            line("table public.orders_old: INSERT: x[integer]:1", TABLE).unwrap(),
            Line::Other
        );
    }

    #[test]
    fn insert_with_quotes_null_and_the_word_null() {
        let (op, before, after) = change(
            "table public.orders: INSERT: id[bigint]:7 customer[text]:'it''s a ''test''' \
             total_cents[bigint]:0 status[text]:'null' note[text]:null origin[text]:''",
        );
        assert_eq!((op.as_str(), before), ("INSERT", None));
        assert_eq!(
            after.unwrap(),
            json!({"id":7,"customer":"it's a 'test'","total_cents":0,"status":"null",
                   "note":null,"origin":""})
        );
    }

    #[test]
    fn values_with_spaces_brackets_and_the_separator() {
        let (_, _, after) = change(
            "table public.orders: INSERT: note[text]:'a b]: c[text]:''x'' new-tuple: d' \
             tags[integer[]]:'{1,2}' at[timestamp with time zone]:'2026-12-19 10:00:00+00' \
             \"odd \"\"name\"\"[\"[character varying]:'v' ok[boolean]:true",
        );
        assert_eq!(
            after.unwrap(),
            json!({"note":"a b]: c[text]:'x' new-tuple: d","tags":"{1,2}",
                   "at":"2026-12-19 10:00:00+00","odd \"name\"[":"v","ok":true})
        );
    }

    #[test]
    fn update_takes_an_unchanged_value_from_the_old_row() {
        let (op, before, after) = change(
            "table public.orders: UPDATE: old-key: id[bigint]:1 note[text]:'long' status[text]:'a' \
             new-tuple: id[bigint]:1 note[text]:unchanged-toast-datum status[text]:'b'",
        );
        assert_eq!(op, "UPDATE");
        assert_eq!(before.unwrap(), json!({"id":1,"note":"long","status":"a"}));
        assert_eq!(after.unwrap(), json!({"id":1,"note":"long","status":"b"}));
    }

    #[test]
    fn values_are_what_an_event_carries_for_their_type() {
        let (_, _, after) = change(
            "table public.orders: INSERT: a[smallint]:-32768 b[integer]:2147483647 \
             c[bigint]:-9223372036854775808 d[oid]:4294967295 e[boolean]:false \
             f[double precision]:5e-324 g[double precision]:1e+308 h[real]:0.1 \
             i[double precision]:NaN j[real]:-Infinity k[double precision]:-0 \
             l[numeric]:1.50 m[numeric]:NaN n[jsonb]:'null' o[json]:'{\"a\": 1,  \"a\": 2}' \
             p[bigint[]]:'{1,2}' q[character varying(3)]:'12' r[text]:'true' s[bytea]:'\\x00ff'",
        );
        assert_eq!(
            after.unwrap().to_string(),
            r#"{"a":-32768,"b":2147483647,"c":-9223372036854775808,"d":4294967295,"e":false,"#
                .to_owned()
                + r#""f":5e-324,"g":1e+308,"h":0.1,"i":"NaN","j":"-Infinity","k":"-0","#
                + r#""l":"1.50","m":"NaN","n":"null","o":"{\"a\": 1,  \"a\": 2}","#
                + r#""p":"{1,2}","q":"12","r":"true","s":"\\x00ff"}"#
        );
        // A text that does not fit its type is not passed on as something else.
        assert!(line("table public.orders: INSERT: a[integer]:x", TABLE).is_err());
        assert!(line("table public.orders: INSERT: a[boolean]:1", TABLE).is_err());
        assert!(line("table public.orders: INSERT: a[real]:one", TABLE).is_err());
    }

    #[test]
    fn delete_has_the_old_row_only() {
        let (op, before, after) =
            change("table public.orders: DELETE: id[bigint]:1 note[text]:null");
        assert_eq!((op.as_str(), after), ("DELETE", None));
        assert_eq!(before.unwrap(), json!({"id":1,"note":null}));
    }

    #[test]
    fn what_cannot_be_compared_is_an_error_or_a_difference() {
        assert!(line("table public.orders: DELETE: (no-tuple-data)", TABLE).is_err());
        assert!(line("table public.orders: UPDATE: id[bigint]:1", TABLE).is_err());
        assert!(line("table public.orders: INSERT: note[text]:'open", TABLE).is_err());
        let (op, before, after) = change("table public.orders: TRUNCATE: (no-flags)");
        assert_eq!((op.as_str(), before, after), ("TRUNCATE", None, None));
    }
}
